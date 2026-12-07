//! The minimizers of a whole buffer of sequences at once. The SIMD minimizer queue runs on the
//! buffer's bases split into lanes, the gaps between its sequences included, and each run of
//! windows it finds, a super-k-mer to be, is trimmed to the sequences it has windows of, and to
//! the lane: the windows that cross from a sequence to the next, or lie in the gaps, are hashed
//! for nothing and always dropped. Lanes overlap by `k - 1` bases, so that each k-mer is whole in
//! one lane only: a sequence that goes on from a lane to the next is two parts, overlapping by
//! `k - 1` bases, as a sequence too long for a buffer is two sequences. Each part has the runs a
//! queue on it alone finds.

use hashes::simd::minqueue::BatchMinQueueLanes;
use hashes::simd::nthash::CanonicalNtHashLanes;
use hashes::simd::{BaseLanes, HashKernel, PackedLanes, SIMD_LANES};
use io::simd::{SequenceBuffer, SequenceDescription};

/// A run of windows that share a minimizer, of the part of a sequence one lane holds.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SequenceRun {
    /// The lane that found it.
    pub lane: usize,
    /// The sequence, by its index in the buffer's descriptions.
    pub sequence: usize,
    /// The part: `bases` bases of the sequence from its base `offset`. The whole sequence, but
    /// where it goes on from a lane to the next.
    pub offset: usize,
    pub bases: usize,
    /// Its windows, counted from the part's first: `start..end`, of the part's `windows`.
    pub start: usize,
    pub end: usize,
    pub windows: usize,
    /// The minimizer's canonical hash, its unique flag in bit 0.
    pub value: u32,
    /// The minimizer's m-mer, by its index in the part. For a duplicated minimizer, its unique
    /// flag cleared by duplicate checking, whose run does not follow its position: that of the
    /// run's last window, moved into the part if outside it.
    pub position: usize,
    /// Whether the minimizer's forward strand is the canonical one.
    pub is_forward: bool,
    /// With duplicate positions (`runs_with`), whether the run before it in the part has the same
    /// duplicated minimizer, its copy changed at `start`, and whether the run after it has,
    /// at `end`: splits its caller cuts so that no k-mer is in both runs' superkmers.
    pub cut_before: bool,
    pub cut_after: bool,
}

/// The part of a sequence a lane holds, a k-mer at least, with its windows in the buffer: those
/// from `start`, its first base, to `start + windows`.
#[derive(Copy, Clone)]
struct LanePart {
    /// The sequence, by its index in the buffer's descriptions.
    sequence: usize,
    start: usize,
    /// Its first base in the sequence.
    offset: usize,
    bases: usize,
    windows: usize,
}

impl LanePart {
    /// Past the lane's last part: no window of the buffer is in it.
    const NONE: Self = Self {
        sequence: usize::MAX,
        start: usize::MAX,
        offset: 0,
        bases: 0,
        windows: 0,
    };

    /// The first part a k-mer long at least, in the lane of the bases from `lane_start` to
    /// `lane_end`, of the sequences of `descriptions` from `index` on: those of windows of
    /// `window_bases` bases.
    fn first_from(
        descriptions: &[SequenceDescription],
        mut index: usize,
        (lane_start, lane_end): (usize, usize),
        k: usize,
        window_bases: usize,
    ) -> Self {
        while let Some(sequence) = descriptions.get(index) {
            if sequence.bases_start >= lane_end {
                break;
            }
            let start = sequence.bases_start.max(lane_start);
            let end = (sequence.bases_start + sequence.bases_len).min(lane_end);
            if end >= start + k {
                return Self {
                    sequence: index,
                    start,
                    offset: start - sequence.bases_start,
                    bases: end - start,
                    windows: end - start + 1 - window_bases,
                };
            }
            index += 1;
        }
        Self::NONE
    }

    /// Where its windows end in the buffer.
    fn windows_end(&self) -> usize {
        self.start + self.windows
    }
}

/// Where a lane is in the buffer's sequences.
#[derive(Copy, Clone)]
struct LaneCursor {
    /// The lane's first part whose windows do not all come before its next run: the parts'
    /// windows come one after the other, in the order of the sequences, as the runs do.
    part: LanePart,
    /// The window that starts the lane's next run, counted from the lane's first.
    run_start: usize,
    /// With duplicate positions, whether the lane's next run has the same duplicated minimizer
    /// as the run before it.
    continues: bool,
}

/// The SIMD minimizer queue on whole buffers, for super-k-mers of `k`-mers in windows of
/// `window` m-mers of `m` bases.
pub struct BufferMinimizers {
    queue: BatchMinQueueLanes,
    kernel: HashKernel,
    k: usize,
    m: usize,
    window: usize,
}

impl BufferMinimizers {
    /// For `k`-mers, and windows of `window` m-mers, two at least, of `m` bases, a k-mer's or
    /// less: on the vectors of `kernel`, which this CPU has to support.
    pub fn new(k: usize, m: usize, window: usize, kernel: HashKernel) -> Self {
        assert!(
            window + m - 1 <= k,
            "windows of {window} {m}-mers longer than a {k}-mer"
        );
        Self {
            queue: BatchMinQueueLanes::new(window),
            kernel,
            k,
            m,
            window,
        }
    }

    /// Calls `on_run` with every run of windows that share a minimizer of every part of every
    /// sequence of `buffer`, with duplicate checking or not: in order within each lane, the
    /// lanes' runs interleaved. A part's runs are those a queue on it alone finds, as
    /// [`BatchMinQueue`]'s `get_minimizer_splits` splits it with its m-mers' index and strand as
    /// their `X`. A part shorter than a k-mer has none.
    ///
    /// [`BatchMinQueue`]: hashes::rolling::batch_minqueue::BatchMinQueue
    pub fn runs<const DUPLICATES: bool>(
        &mut self,
        buffer: &SequenceBuffer,
        on_run: impl FnMut(&SequenceRun),
    ) {
        self.runs_with::<DUPLICATES, false>(buffer, on_run);
    }

    /// [`Self::runs`], with `DUPLICATE_POSITIONS` as the queue's `get_minimizer_splits_with`:
    /// a duplicated minimizer's runs follow its rightmost copy, and span at most a window's
    /// m-mers, as a unique minimizer's.
    pub fn runs_with<const DUPLICATES: bool, const DUPLICATE_POSITIONS: bool>(
        &mut self,
        buffer: &SequenceBuffer,
        mut on_run: impl FnMut(&SequenceRun),
    ) {
        let descriptions = buffer.descriptions();
        let (Some(first), Some(last)) = (descriptions.first(), descriptions.last()) else {
            return;
        };
        let (k, m, window_bases) = (self.k, self.m, self.window + self.m - 1);
        let start = first.bases_start;
        let count = last.bases_start + last.bases_len - start;
        // Each lane's bases: from its start to `k - 1` bases past the next one's, so that each
        // k-mer is whole in one lane only. The packets of a stream with counted LZ copies place
        // their lanes' starts (see `SequenceBuffer::lane_starts_in_buffer`), so that no copy's
        // margin is cut by a lane's edge; any other buffer is split evenly.
        let (lanes, bounds) = match buffer.lane_starts_in_buffer() {
            [] => {
                let lanes = PackedLanes::<SIMD_LANES>::new(buffer.bases(), start, count, k - 1);
                let lane_bases = lanes.lane_bases();
                (lanes, lanes.offsets().map(|offset| (offset, offset + lane_bases)))
            }
            starts => {
                let starts: [usize; SIMD_LANES] = starts.try_into().unwrap_or_else(|_| {
                    panic!("{} lane starts for {SIMD_LANES} lanes", starts.len())
                });
                let end = start + count;
                let lanes = PackedLanes::with_lane_starts(buffer.bases(), starts, end, k - 1);
                let bounds = std::array::from_fn(|lane| match lane + 1 < SIMD_LANES {
                    true => (starts[lane], (starts[lane + 1] + k - 1).min(end)),
                    false => (starts[lane], end),
                });
                (lanes, bounds)
            }
        };
        // Lanes shorter than an m-mer have no window either.
        let Ok(hashes) = CanonicalNtHashLanes::new(lanes, m) else {
            return;
        };
        let offsets = lanes.offsets();
        let next_part = |index, lane: usize| {
            LanePart::first_from(descriptions, index, bounds[lane], k, window_bases)
        };
        let mut cursors: [LaneCursor; SIMD_LANES] = std::array::from_fn(|lane| LaneCursor {
            part: next_part(
                descriptions.partition_point(|sequence| {
                    sequence.bases_start + sequence.bases_len <= bounds[lane].0
                }),
                lane,
            ),
            run_start: 0,
            continues: false,
        });
        self.queue.get_minimizer_splits_with::<_, DUPLICATES, DUPLICATE_POSITIONS>(
            hashes,
            self.kernel,
            0,
            0,
            |lane, end, (value, extra), is_last, continues| {
                let cursor = &mut cursors[lane];
                // The run's windows in the buffer: the last run ends at the lane's last window,
                // the others where the next starts.
                let offset = offsets[lane];
                let run_start = offset + cursor.run_start;
                let run_end = offset + end + is_last as usize;
                cursor.run_start = end;
                let continued = std::mem::replace(&mut cursor.continues, continues);
                // The lane's runs come in order: the parts whose windows all come before this
                // run are done with.
                while cursor.part.windows_end() <= run_start {
                    cursor.part = next_part(cursor.part.sequence + 1, lane);
                }
                // The run trimmed to each part it has windows of: nearly always all in the
                // cursor's. A unique minimizer is in every window of its run, so in one part
                // only; the run of a duplicated one does not follow its position, and can go on
                // from a sequence to the next.
                let position = offset + (extra >> 1) as usize;
                loop {
                    let part = cursor.part;
                    let start = run_start.max(part.start);
                    let end = run_end.min(part.windows_end());
                    if start >= end {
                        break;
                    }
                    on_run(&SequenceRun {
                        lane,
                        sequence: part.sequence,
                        offset: part.offset,
                        bases: part.bases,
                        start: start - part.start,
                        end: end - part.start,
                        windows: part.windows,
                        value,
                        position: position.clamp(part.start, part.start + part.bases - m)
                            - part.start,
                        is_forward: extra & 1 == 1,
                        // Only where the run's own edge falls strictly inside the part: a part's
                        // edges include their k-mers anyway.
                        cut_before: DUPLICATE_POSITIONS
                            && continued
                            && start == run_start
                            && start > part.start,
                        cut_after: DUPLICATE_POSITIONS
                            && continues
                            && end == run_end
                            && end < part.windows_end(),
                    });
                    if run_end <= part.windows_end() {
                        break;
                    }
                    // The run goes on past the part, which no later run reaches.
                    cursor.part = next_part(part.sequence + 1, lane);
                }
            },
        );
    }
}

#[cfg(test)]
#[path = "../../../dev/minimizer_bucketing/buffer_minimizers/tests.rs"]
mod tests;
