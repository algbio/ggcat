use super::*;
use io::simd::SequenceParser;
use splits_reference::minimizer_splits;
use std::collections::BTreeMap;
use utils::dna_sequence::DnaSequencesFileType;

#[path = "../../hashes/rolling/splits_reference.rs"]
mod splits_reference;

fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Buffers of `records` records of up to `longest` bases, from `seed`, with an N now and
/// then; random bases, or with `low_entropy` stretches of short periods, for windows to hold
/// the same m-mer twice. Sequences shorter than `min_seqlen` are left out.
fn buffers(
    seed: u64,
    records: usize,
    longest: usize,
    low_entropy: bool,
    min_seqlen: usize,
) -> Vec<SequenceBuffer> {
    let mut state = seed | 1;
    let mut parser = SequenceParser::new(false, None, min_seqlen);
    parser.reset_for_records(DnaSequencesFileType::FASTA);
    let mut buffers = Vec::new();
    let mut keep = |buffer: SequenceBuffer| {
        buffers.push(buffer);
        SequenceBuffer::new()
    };
    for _ in 0..records {
        let length = (next(&mut state) % longest as u64) as usize + 1;
        let mut bases = Vec::with_capacity(length);
        while bases.len() < length {
            let stretch = (next(&mut state) % 60 + 1) as usize;
            let period = if low_entropy && next(&mut state) % 2 == 0 {
                (next(&mut state) % 3 + 1) as usize
            } else {
                stretch
            };
            let motif: Vec<u8> = (0..period)
                .map(|_| b"ACGT"[(next(&mut state) % 4) as usize])
                .collect();
            bases.extend((0..stretch).map(|index| motif[index % period]));
            if next(&mut state) % 50 == 0 {
                bases.push(b'N');
            }
        }
        bases.truncate(length);
        parser.process_memory_record(b">record", &bases, &mut keep);
    }
    parser.finish(&mut keep);
    buffers
}

/// A run, without the lane that found it or its part.
type Run = (usize, usize, u32, usize, bool);

/// `run` with the position and strand of a duplicated minimizer left out if `dup` (without
/// duplicate positions its run does not follow them).
fn comparable_if(dup: bool, run: Run) -> Run {
    if dup && run.2 & 1 == 0 {
        (run.0, run.1, run.2, 0, false)
    } else {
        run
    }
}

/// The parts of the sequences of `buffer`, by sequence and offset, their bases: each
/// sequence cut in the lanes of `k`-mers the queue splits the buffer into, evenly, or from the
/// lanes' starts the buffer places.
fn parts(buffer: &SequenceBuffer, k: usize) -> BTreeMap<(usize, usize), usize> {
    let descriptions = buffer.descriptions();
    let start = descriptions[0].bases_start;
    let end = descriptions
        .last()
        .map_or(0, |last| last.bases_start + last.bases_len);
    let bounds: Vec<(usize, usize)> = match buffer.lane_starts_in_buffer() {
        [] => {
            let lanes = PackedLanes::<SIMD_LANES>::new(buffer.bases(), start, end - start, k - 1);
            (lanes.offsets().iter())
                .map(|&offset| (offset, offset + lanes.lane_bases()))
                .collect()
        }
        starts => (0..starts.len())
            .map(|lane| match starts.get(lane + 1) {
                Some(&next) => (starts[lane], (next + k - 1).min(end)),
                None => (starts[lane], end),
            })
            .collect(),
    };
    let mut parts = BTreeMap::new();
    for (index, sequence) in descriptions.iter().enumerate() {
        for &(lane_start, lane_end) in &bounds {
            let part_start = sequence.bases_start.max(lane_start);
            let part_end = (sequence.bases_start + sequence.bases_len).min(lane_end);
            if part_end >= part_start + k {
                parts.insert(
                    (index, part_start - sequence.bases_start),
                    part_end - part_start,
                );
            }
        }
    }
    parts
}

/// The canonical hashes and extras of the m-mers of `bases` packed bases from base `first`.
fn items(buffer: &SequenceBuffer, first: usize, bases: usize, m: usize) -> Vec<(u64, u32)> {
    let lane = PackedLanes::<1>::new(buffer.bases(), first, bases, 0);
    let mut items = Vec::new();
    CanonicalNtHashLanes::new(lane, m)
        .unwrap()
        .for_each(HashKernel::Portable, |position, hash| {
            let extra = (position as u32) << 1 | (hash.forward & 1);
            items.push((hash.canonical[0] as u64, extra));
        });
    items
}

/// The runs of each part of the sequences of `buffer` alone, from the brute-force splits of
/// its m-mers, with the one-lane hash and each m-mer's index and strand as their `X`.
fn reference_runs<const DUP: bool>(
    buffer: &SequenceBuffer,
    k: usize,
    m: usize,
    window: usize,
) -> BTreeMap<(usize, usize), Vec<Run>> {
    reference_runs_with::<DUP, false>(buffer, k, m, window)
}

/// [`reference_runs`], with `POSITIONS` as `get_minimizer_splits_with`: duplicated minimizers'
/// runs keep their position and strand, as they follow them.
fn reference_runs_with<const DUP: bool, const POSITIONS: bool>(
    buffer: &SequenceBuffer,
    k: usize,
    m: usize,
    window: usize,
) -> BTreeMap<(usize, usize), Vec<Run>> {
    let descriptions = buffer.descriptions();
    let mut runs = BTreeMap::new();
    for (&(sequence, offset), &bases) in &parts(buffer, k) {
        let items = items(
            buffer,
            descriptions[sequence].bases_start + offset,
            bases,
            m,
        );
        let (mut start, mut found) = (0, Vec::new());
        for (end, (value, extra), is_last, _) in
            minimizer_splits::<_, DUP, POSITIONS>(&items, window, 0, 0)
        {
            let end = end + is_last as usize;
            let run = (
                start,
                end,
                value as u32,
                (extra >> 1) as usize,
                extra & 1 == 1,
            );
            found.push(comparable_if(DUP && !POSITIONS, run));
            start = end;
        }
        runs.insert((sequence, offset), found);
    }
    runs
}

/// The runs of each part of the sequences of `buffer` from the whole-buffer queue on
/// `kernel`, in order.
fn buffer_runs<const DUP: bool>(
    buffer: &SequenceBuffer,
    k: usize,
    m: usize,
    window: usize,
    kernel: HashKernel,
) -> BTreeMap<(usize, usize), Vec<Run>> {
    buffer_runs_with::<DUP, false>(buffer, k, m, window, kernel)
}

/// [`buffer_runs`], from `runs_with`, as [`reference_runs_with`].
fn buffer_runs_with<const DUP: bool, const POSITIONS: bool>(
    buffer: &SequenceBuffer,
    k: usize,
    m: usize,
    window: usize,
    kernel: HashKernel,
) -> BTreeMap<(usize, usize), Vec<Run>> {
    let parts = parts(buffer, k);
    let mut runs: BTreeMap<_, Vec<Run>> = BTreeMap::new();
    BufferMinimizers::new(k, m, window, kernel).runs_with::<DUP, POSITIONS>(buffer, |run| {
        assert!(run.start < run.end && run.end <= run.windows, "{run:?}");
        assert_eq!(
            parts.get(&(run.sequence, run.offset)),
            Some(&run.bases),
            "{run:?}"
        );
        assert_eq!(run.windows, run.bases + 2 - window - m, "{run:?}");
        let part = runs.entry((run.sequence, run.offset)).or_default();
        let found = (run.start, run.end, run.value, run.position, run.is_forward);
        part.push(comparable_if(DUP && !POSITIONS, found));
    });
    runs
}

/// Windows of a k-mer's m-mers, as the querier's, and of a k-mer's less one, as the
/// assembler's: `(k, m, window)`.
const SHAPES: [(usize, usize, usize); 4] = [(31, 15, 17), (31, 15, 16), (17, 15, 2), (32, 11, 22)];

#[test]
fn each_part_has_the_runs_of_a_queue_on_it_alone() {
    // Random bases and long m-mers: windows hardly ever hold one twice, so that where the
    // batches start does not choose between equal minima.
    for (seed, records, longest) in [(1, 1, 30_000), (2, 60, 3000), (3, 400, 300), (4, 2000, 40)] {
        for (k, m, window) in SHAPES {
            for buffer in buffers(seed, records, longest, false, k) {
                let expected = reference_runs::<true>(&buffer, k, m, window);
                for kernel in HashKernel::supported() {
                    assert_eq!(
                        buffer_runs::<true>(&buffer, k, m, window, kernel),
                        expected,
                        "{kernel:?}, seed {seed}, k {k}, m {m}, window {window}"
                    );
                }
                let expected = reference_runs::<false>(&buffer, k, m, window);
                let found = buffer_runs::<false>(&buffer, k, m, window, HashKernel::detect());
                assert_eq!(found, expected, "no duplicates, seed {seed}, k {k}, m {m}");
            }
        }
    }
}

/// Lanes placed by the buffer (see `SequenceBuffer::lane_starts_in_buffer`), unevenly: at the even
/// split, near it at any phase, at the first base of the sequence holding it, or empty. Each part
/// still has the runs of a queue on it alone.
#[test]
fn placed_lanes_give_each_part_the_runs_of_a_queue_on_it_alone() {
    for (seed, records, longest) in [(11, 60, 3000), (12, 400, 300), (13, 1, 30_000)] {
        for (k, m, window) in SHAPES {
            for mut buffer in buffers(seed, records, longest, false, k) {
                let descriptions = buffer.descriptions();
                let first = descriptions[0].bases_start;
                let last = descriptions.last().unwrap();
                let end = last.bases_start + last.bases_len;
                let mut state = seed * 977 + k as u64;
                let mut starts = vec![first];
                for lane in 1..SIMD_LANES {
                    let ideal = first + lane * (end - first) / SIMD_LANES;
                    let previous = *starts.last().unwrap();
                    let start = match next(&mut state) % 4 {
                        0 => ideal,
                        1 => (ideal + (next(&mut state) % 200) as usize).saturating_sub(100),
                        2 => {
                            let index = descriptions.partition_point(|sequence| {
                                sequence.bases_start + sequence.bases_len <= ideal
                            });
                            descriptions.get(index).map_or(end, |sequence| sequence.bases_start)
                        }
                        _ => previous,
                    };
                    starts.push(start.clamp(previous, end));
                }
                buffer.test_set_lane_starts_in_buffer(&starts);
                let at = format!("seed {seed}, k {k}, m {m}, window {window}, lanes {starts:?}");
                let expected = reference_runs::<true>(&buffer, k, m, window);
                for kernel in HashKernel::supported() {
                    let found = buffer_runs::<true>(&buffer, k, m, window, kernel);
                    assert_eq!(found, expected, "{kernel:?}, {at}");
                }
                let expected = reference_runs::<false>(&buffer, k, m, window);
                let found = buffer_runs::<false>(&buffer, k, m, window, HashKernel::detect());
                assert_eq!(found, expected, "no duplicates, {at}");
            }
        }
    }
}

#[test]
fn every_kmer_is_in_one_part_and_every_window_in_one_run_with_its_minimum() {
    for (seed, records, longest) in [(5, 80, 2000), (6, 1000, 60)] {
        for (k, m, window) in [(7, 3, 5), (8, 3, 5), (25, 7, 19), (31, 12, 20)] {
            // Sequences shorter than a k-mer too: they have no part.
            for buffer in buffers(seed, records, longest, true, m) {
                let descriptions = buffer.descriptions();
                let parts = parts(&buffer, k);
                // A sequence's parts overlap by k - 1 bases: each k-mer is in one.
                for (index, sequence) in descriptions.iter().enumerate() {
                    let mut next_kmer = 0;
                    for (_, (&(_, offset), &bases)) in
                        parts.range((index, 0)..(index + 1, 0)).enumerate()
                    {
                        assert_eq!(offset, next_kmer, "k {k}, sequence {index}: {parts:?}");
                        next_kmer = offset + bases + 1 - k;
                    }
                    assert_eq!(
                        next_kmer,
                        (sequence.bases_len + 1).saturating_sub(k),
                        "k {k}, sequence {index}"
                    );
                }
                for kernel in HashKernel::supported() {
                    let runs = buffer_runs::<true>(&buffer, k, m, window, kernel);
                    for (&(index, offset), &bases) in &parts {
                        let first = descriptions[index].bases_start + offset;
                        let canonical: Vec<u32> = items(&buffer, first, bases, m)
                            .iter()
                            .map(|&(value, _)| value as u32)
                            .collect();
                        let windows = bases + 2 - window - m;
                        let mut next_window = 0;
                        for &(start, end, value, position, _) in
                            runs.get(&(index, offset)).map_or(&[][..], |runs| runs)
                        {
                            assert_eq!(
                                start, next_window,
                                "{kernel:?}, k {k}, part {index} {offset}"
                            );
                            for first in start..end {
                                let keys: Vec<u32> = canonical[first..first + window]
                                    .iter()
                                    .map(|value| value & !1)
                                    .collect();
                                let minimum = *keys.iter().min().unwrap();
                                assert_eq!(
                                    value & !1,
                                    minimum,
                                    "{kernel:?}, k {k}, window {first}"
                                );
                                // A unique minimizer is held once by every window of its run,
                                // at its position; the run of a duplicated one does not split
                                // where its position moves.
                                if value & 1 == 1 {
                                    let copies = keys.iter().filter(|&&key| key == minimum).count();
                                    assert_eq!(copies, 1, "{kernel:?}, k {k}, window {first}");
                                    assert!((first..first + window).contains(&position));
                                }
                            }
                            next_window = end;
                        }
                        assert_eq!(
                            next_window, windows,
                            "{kernel:?}, k {k}, part {index} {offset}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn duplicate_position_runs_follow_their_rightmost_copy_in_every_window() {
    for (seed, records, longest) in [(7, 60, 3000), (8, 1000, 80)] {
        for (k, m, window) in [(7, 3, 4), (25, 7, 18), (31, 12, 19), (31, 15, 16)] {
            for buffer in buffers(seed, records, longest, true, k) {
                let expected = reference_runs_with::<true, true>(&buffer, k, m, window);
                let descriptions = buffer.descriptions();
                for kernel in HashKernel::supported() {
                    let runs = buffer_runs_with::<true, true>(&buffer, k, m, window, kernel);
                    assert_eq!(runs, expected, "{kernel:?}, seed {seed}, k {k}, m {m}");
                    for (&(index, offset), part_runs) in &runs {
                        let first = descriptions[index].bases_start + offset;
                        let bases = buffer_part_bases(&buffer, k, index, offset);
                        let keys: Vec<u32> = items(&buffer, first, bases, m)
                            .iter()
                            .map(|&(value, _)| value as u32 & !1)
                            .collect();
                        for &(start, end, value, position, _) in part_runs {
                            // At most a window of m-mers' windows, each holding the run's copy
                            // as its rightmost copy of the minimum.
                            assert!(end - start <= window, "{kernel:?}, k {k}: {start}..{end}");
                            for first in start..end {
                                let window_keys = &keys[first..first + window];
                                let minimum = *window_keys.iter().min().unwrap();
                                assert_eq!(value & !1, minimum);
                                let rightmost = (first..first + window)
                                    .rev()
                                    .find(|&i| keys[i] == minimum)
                                    .unwrap();
                                assert_eq!(position, rightmost, "{kernel:?}, k {k}, window {first}");
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The bases of the part of sequence `index` at `offset`.
fn buffer_part_bases(buffer: &SequenceBuffer, k: usize, index: usize, offset: usize) -> usize {
    parts(buffer, k)[&(index, offset)]
}

#[test]
fn duplicate_position_runs_are_cut_where_the_same_duplicated_minimizer_goes_on() {
    for (seed, records, longest) in [(9, 60, 3000), (10, 1000, 80)] {
        for (k, m, window) in [(7, 3, 4), (25, 7, 18), (31, 12, 19)] {
            for buffer in buffers(seed, records, longest, true, k) {
                let descriptions = buffer.descriptions();
                // Each part's cuts from the brute-force splits of it alone: after a run whose next has
                // the same duplicated value, and before that next.
                let mut expected: BTreeMap<(usize, usize), Vec<(usize, bool, bool)>> =
                    BTreeMap::new();
                for (&(sequence, offset), &bases) in &parts(&buffer, k) {
                    let items = items(&buffer, descriptions[sequence].bases_start + offset, bases, m);
                    let (mut start, mut before, mut cuts) = (0, false, Vec::new());
                    for (end, _, is_last, continues) in
                        minimizer_splits::<_, true, true>(&items, window, 0, 0)
                    {
                        cuts.push((start, before, continues));
                        assert!(!(is_last && continues));
                        (start, before) = (end, continues);
                    }
                    expected.insert((sequence, offset), cuts);
                }
                for kernel in HashKernel::supported() {
                    let mut found: BTreeMap<_, Vec<_>> = BTreeMap::new();
                    BufferMinimizers::new(k, m, window, kernel).runs_with::<true, true>(
                        &buffer,
                        |run| {
                            if run.cut_before || run.cut_after {
                                // Only between runs of one duplicated value.
                                assert_eq!(run.value & 1, 0, "{run:?}");
                            }
                            found
                                .entry((run.sequence, run.offset))
                                .or_default()
                                .push((run.start, run.cut_before, run.cut_after));
                        },
                    );
                    assert_eq!(found, expected, "{kernel:?}, seed {seed}, k {k}, m {m}");
                    // Without positions, no cut.
                    BufferMinimizers::new(k, m, window, kernel).runs::<true>(&buffer, |run| {
                        assert!(!run.cut_before && !run.cut_after, "{run:?}");
                    });
                }
            }
        }
    }
}
