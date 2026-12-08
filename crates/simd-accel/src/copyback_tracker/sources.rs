//! Where the copies' sources lie, for the packets of a stream whose copies are counted: the bases
//! covered by at least one copy's source, the only ones a skipped copy can count through. A
//! superkmer outside them needs no count from any copy (see `SequenceBuffer::source_base_ranges`).
//!
//! The tracker records where each copy's source starts and ends, as stream offsets, as it takes the
//! copies out of the decoder's queue ([`SourceEventRecorder`]); the parser's writer turns them into
//! base ranges as the parser passes their bytes, and gives each packet its own
//! ([`SourceRangeBuilder`]).
//!
//! Every source is known before the parser reaches its bytes: a chunk goes out once the decoder
//! has decoded its window past it, and its copies' admission lag, so every copy whose source
//! touches the chunk is in the queue when the tracker takes the chunk's copies out (see
//! io's `GenericBinaryReader::new`). The copy left in the queue, the last, can still grow: its
//! start is recorded at once, its end once it is final, the source open in between. A copy
//! still growing ends where the decoder is, a window past the chunk, so its source covers the
//! chunk to its end; one that is final already only keeps a few bases more in its source than
//! it has.

use lz_copyback::Copyback;
use std::collections::VecDeque;
use std::ops::Range;

/// A copy's source as the tracker records it, for the writer, in stream offsets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SourceEvent {
    /// The source `[start, end)` of a copy taken out final.
    Complete(u64, u64),
    /// The held copy's source starts at this offset, its end not known yet.
    HeldStart(u64),
    /// The held copy's source ends at this offset.
    HeldEnd(u64),
}

/// The tracker's side: the sources of the copies taken out of the decoder's queue since the
/// parser's writer took the last ones (see [`SourceRangeBuilder::push_source_events`]).
pub(crate) struct SourceEventRecorder {
    /// The sources recorded, in the order recorded.
    pub(crate) events: Vec<SourceEvent>,
    /// The copy left in the queue at the last chunk, whose source start is recorded and its end
    /// not yet.
    held_copy: Option<Copyback>,
    /// Where the last chunk with copies ended: no copy seen for the first time has its source
    /// start before it, in bytes the parser passed.
    debug_last_chunk_end_offset: u64,
}

impl SourceEventRecorder {
    pub(crate) fn new() -> Self {
        Self {
            events: Vec::new(),
            held_copy: None,
            debug_last_chunk_end_offset: 0,
        }
    }

    /// Forgets every source: a new stream starts.
    pub(crate) fn clear(&mut self) {
        self.events.clear();
        self.held_copy = None;
        self.debug_last_chunk_end_offset = 0;
    }

    /// The chunk ending at stream offset `debug_last_chunk_end_offset` comes, its copies about to
    /// be taken out of the queue whose first copy is `queue_front`: if the copy held at the last
    /// chunk is gone from the queue unseen, dropped as it lands in bytes handed out with no copies
    /// (see io's `InPlaceStream::drop_copybacks_behind`), its source ends at its destination at the
    /// latest, as a copy is no longer than its offset.
    #[inline(always)]
    pub(crate) fn handle_crossing_copy(&mut self, queue_front: Option<&Copyback>) {
        if let Some(held) = self.held_copy
            && queue_front.is_none_or(|front| front.destination != held.destination)
        {
            self.events.push(SourceEvent::HeldEnd(held.destination));
            self.held_copy = None;
        }
    }

    /// `copy` is taken out of the queue, final: its source whole, or its end if it was held.
    #[inline(always)]
    pub(crate) fn push_copy(&mut self, copy: &Copyback) {
        let end = copy.source() + copy.len as u64;
        if self
            .held_copy
            .is_some_and(|held| held.destination == copy.destination)
        {
            self.held_copy = None;
            self.events.push(SourceEvent::HeldEnd(end));
        } else {
            self.debug_assert_source_unparsed(copy);
            self.events.push(SourceEvent::Complete(copy.source(), end));
        }
    }

    /// The chunk ending at stream offset `chunk_end_offset` had its copies taken out, the queue
    /// left with `remaining_copy`, if any: its source start is recorded, if not already.
    #[inline(always)]
    pub(crate) fn set_crossing_copy_start(
        &mut self,
        remaining_copy: Option<&Copyback>,
        chunk_end_offset: u64,
    ) {
        if let Some(last) = remaining_copy
            && self.held_copy.is_none()
        {
            self.debug_assert_source_unparsed(last);
            self.events.push(SourceEvent::HeldStart(last.source()));
            self.held_copy = Some(*last);
        }
        self.debug_last_chunk_end_offset = chunk_end_offset;
    }

    /// Checks that the source of `copy`, seen for the first time, starts no earlier than the last
    /// chunk's end, as the decoder was a window past it when its copies were taken out.
    #[inline(always)]
    fn debug_assert_source_unparsed(&self, copy: &Copyback) {
        debug_assert!(
            copy.source() >= self.debug_last_chunk_end_offset,
            "{copy:?}: a copy seen only after its source was parsed, up to {}",
            self.debug_last_chunk_end_offset
        );
    }
}

/// The stream bytes of a bucket of [`SourceRangeBuilder::pending_by_start_bucket`], as a shift: few
/// enough sources to sort in cache when the parser reaches them, and few enough buckets for a
/// window ahead.
const PENDING_BUCKET_SHIFT: u32 = 16;

/// The writer's side, for the packets of one stream: the sources taken from the tracker, turned
/// into base ranges as the parser passes their bytes, and the ranges of the packet being filled.
///
/// A source starting or ending at a byte of a sequence line does so at the line's base there:
/// the bytes of a sequence line are its bases, one each. One elsewhere, in a line end, a header
/// or a comment, at the next base, as no base lies between. One inside a skip starts at the
/// skip's first base and ends past its last: no superkmer lies inside a skip, as the parser cuts
/// the sequence there, so this widens a range only over bases no superkmer has.
///
/// The ranges are the union of the sources, merged as the parser passes their starts in order:
/// the range open goes on as long as the next start is not past the furthest end of its sources.
pub(crate) struct SourceRangeBuilder {
    /// The whole sources whose start the parser has not passed, by start: bucket `i` holds those
    /// starting in the stream bytes from `(front_bucket_number + i) << PENDING_BUCKET_SHIFT`, in no
    /// order but for the first, sorted from `front_bucket_consumed` on once
    /// `is_front_bucket_sorted`. The first bucket is never behind the parser: a source starting
    /// behind `swept_offset` is taken as starting there.
    pending_by_start_bucket: VecDeque<Vec<(u64, u64)>>,
    front_bucket_number: u64,
    front_bucket_consumed: usize,
    is_front_bucket_sorted: bool,
    /// Buckets emptied, their capacity kept.
    spare_buckets_pool: Vec<Vec<(u64, u64)>>,
    /// The held copy's source start, while the parser has not passed it.
    held_start_offset: Option<u64>,
    /// Whether the held copy's source is in the range open: the range covers all the parser
    /// passes until its end is known.
    is_held_source_open: bool,
    /// The furthest end of the whole sources in the range open.
    open_end_offset: u64,
    /// Where the sources taken in end: the stream offset all of them are below, and its base. A
    /// source starting below it starts there: a skip can take the parser past the end of the
    /// chunk whose copies came last, over bytes a later source starts in, and no superkmer lies
    /// in a skip. A held copy's source ending below it is kept open up to there, as the parser
    /// has passed those bytes with it open.
    swept_offset: u64,
    swept_base: u64,
    /// The base of the last start or end taken in: the bases never go back.
    last_mapped_base: u64,
    /// The sequence line the parser is in: its first byte's stream offset and its first base.
    current_line_boundaries: Option<(u64, u64)>,
    /// The first base of the range open.
    open_start_base: Option<u64>,
    /// The ranges closed since the last packet, in stream order, not overlapping.
    closed_base_ranges: Vec<Range<u64>>,
}

impl SourceRangeBuilder {
    pub(crate) fn new() -> Self {
        Self {
            pending_by_start_bucket: VecDeque::new(),
            front_bucket_number: 0,
            front_bucket_consumed: 0,
            is_front_bucket_sorted: false,
            spare_buckets_pool: Vec::new(),
            held_start_offset: None,
            is_held_source_open: false,
            open_end_offset: 0,
            swept_offset: 0,
            swept_base: 0,
            last_mapped_base: 0,
            current_line_boundaries: None,
            open_start_base: None,
            closed_base_ranges: Vec::new(),
        }
    }

    /// Takes the sources the tracker recorded, see [`SourceEventRecorder`].
    pub(crate) fn push_source_events(&mut self, events: &mut Vec<SourceEvent>) {
        for source in events.drain(..) {
            match source {
                SourceEvent::Complete(start, end) => self.push_pending_source(start, end),
                SourceEvent::HeldStart(start) => {
                    debug_assert!(
                        self.held_start_offset.is_none() && !self.is_held_source_open,
                        "two copies held"
                    );
                    self.held_start_offset = Some(start.max(self.swept_offset));
                }
                SourceEvent::HeldEnd(end) => match self.held_start_offset.take() {
                    // Its start not passed yet: a whole source.
                    Some(start) => self.push_pending_source(start, end.max(start)),
                    None => {
                        debug_assert!(
                            self.is_held_source_open,
                            "a held source ending that did not start"
                        );
                        self.is_held_source_open = false;
                        self.open_end_offset = self.open_end_offset.max(end).max(self.swept_offset);
                    }
                },
            }
        }
    }

    /// Adds the whole source `[start_offset, end_offset)` to the pending ones.
    #[inline(always)]
    fn push_pending_source(&mut self, start_offset: u64, end_offset: u64) {
        let start = start_offset.max(self.swept_offset);
        if start >= end_offset {
            return;
        }
        if self.pending_by_start_bucket.is_empty() {
            self.front_bucket_number = self.swept_offset >> PENDING_BUCKET_SHIFT;
            self.front_bucket_consumed = 0;
            self.is_front_bucket_sorted = false;
        }
        let bucket = ((start >> PENDING_BUCKET_SHIFT) - self.front_bucket_number) as usize;
        while self.pending_by_start_bucket.len() <= bucket {
            let empty = self.spare_buckets_pool.pop().unwrap_or_default();
            self.pending_by_start_bucket.push_back(empty);
        }
        self.pending_by_start_bucket[bucket].push((start, end_offset));
        self.is_front_bucket_sorted &= bucket != 0;
    }

    /// The pending whole source with the first start below `limit_offset`, if any; the buckets the
    /// parser passes whole, up to `limit_offset`, are dropped.
    #[inline(always)]
    fn peek_first_pending_source_below(&mut self, limit_offset: u64) -> Option<(u64, u64)> {
        while let Some(first) = self.pending_by_start_bucket.front_mut() {
            if self.front_bucket_consumed < first.len() {
                if !self.is_front_bucket_sorted {
                    first.drain(..self.front_bucket_consumed);
                    first.sort_unstable_by_key(|&(start, _)| start);
                    (self.front_bucket_consumed, self.is_front_bucket_sorted) = (0, true);
                }
                let source = first[self.front_bucket_consumed];
                return (source.0 < limit_offset).then_some(source);
            }
            if (self.front_bucket_number + 1) << PENDING_BUCKET_SHIFT > limit_offset {
                return None;
            }
            let mut emptied = self
                .pending_by_start_bucket
                .pop_front()
                .expect("the first bucket");
            emptied.clear();
            self.spare_buckets_pool.push(emptied);
            self.front_bucket_number += 1;
            (self.front_bucket_consumed, self.is_front_bucket_sorted) = (0, false);
        }
        None
    }

    /// The base of the start (`is_start`) or end of a source at stream offset `offset`, by
    /// `offset_to_base` past `swept_offset`: the bases never go back.
    #[inline(always)]
    fn map_offset_to_base(
        &mut self,
        offset: u64,
        is_start: bool,
        offset_to_base: &impl Fn(u64, bool) -> u64,
    ) -> u64 {
        let base = match offset <= self.swept_offset {
            true => self.swept_base,
            false => offset_to_base(offset, is_start),
        };
        let base = base.max(self.last_mapped_base);
        self.last_mapped_base = base;
        base
    }

    /// Takes in the starts and ends below stream offset `limit_offset`, at base `limit_base`,
    /// `offset_to_base` giving the base of a start or end past where the last call ended.
    #[inline(always)]
    fn advance_sweep_to(
        &mut self,
        limit_offset: u64,
        limit_base: u64,
        offset_to_base: impl Fn(u64, bool) -> u64,
    ) {
        loop {
            let whole = self.peek_first_pending_source_below(limit_offset);
            let held = self.held_start_offset.filter(|&start| start < limit_offset);
            let next = match (whole, held) {
                (Some(whole), Some(held)) if held < whole.0 => Some((held, None)),
                (Some((start, end)), _) => Some((start, Some(end))),
                (None, Some(held)) => Some((held, None)),
                (None, None) => None,
            };
            if let Some(open) = self.open_start_base {
                let end = match self.is_held_source_open {
                    true => u64::MAX,
                    false => self.open_end_offset,
                };
                // The range closes before the next start: one starting at its end goes on with it.
                if next.is_none_or(|(start, _)| end < start) {
                    if end >= limit_offset {
                        break;
                    }
                    let base = self.map_offset_to_base(end, false, &offset_to_base);
                    if open < base {
                        self.closed_base_ranges.push(open..base);
                    }
                    self.open_start_base = None;
                    continue;
                }
            }
            let Some((start, end)) = next else { break };
            match end {
                Some(_) => self.front_bucket_consumed += 1,
                None => (self.held_start_offset, self.is_held_source_open) = (None, true),
            }
            if self.open_start_base.is_none() {
                let base = self.map_offset_to_base(start, true, &offset_to_base);
                // A range touching the last one goes on with it.
                self.open_start_base = match self.closed_base_ranges.last() {
                    Some(last) if last.end == base => {
                        Some(self.closed_base_ranges.pop().unwrap().start)
                    }
                    _ => Some(base),
                };
                self.open_end_offset = start;
            }
            if let Some(end) = end {
                self.open_end_offset = self.open_end_offset.max(end);
            }
        }
        if limit_offset > self.swept_offset {
            (self.swept_offset, self.swept_base) = (limit_offset, limit_base);
        }
    }

    /// Takes in the starts and ends of the bytes the parser passed, its next base `front_base`: in
    /// the line it is in, those of its bases before `front_base`; between lines, none, as those
    /// wait for the next line's start, at the same base.
    #[inline(always)]
    fn advance_sweep_to_front(&mut self, front_base: u64) {
        if let Some((offset, bases)) = self.current_line_boundaries {
            let limit = offset + (front_base - bases);
            self.advance_sweep_to(limit, front_base, |at, _| bases + (at - offset));
        }
    }

    /// A sequence line starts at stream offset `line_start_offset`, its first base
    /// `line_start_base`: the starts and ends before it are at that base.
    #[inline(always)]
    pub(crate) fn start_line(&mut self, line_start_offset: u64, line_start_base: u64) {
        debug_assert!(
            self.current_line_boundaries.is_none(),
            "a line starting in another"
        );
        self.advance_sweep_to(line_start_offset, line_start_base, |_, _| line_start_base);
        self.current_line_boundaries = Some((line_start_offset, line_start_base));
    }

    /// The sequence line the parser is in ends at stream offset `newline_offset`, past the base
    /// before `line_end_base`.
    #[inline(always)]
    pub(crate) fn end_line(&mut self, newline_offset: u64, line_end_base: u64) {
        let (offset, line_bases) = self
            .current_line_boundaries
            .take()
            .expect("a line ending that did not start");
        debug_assert_eq!(
            line_end_base - line_bases,
            newline_offset - offset,
            "a line not one base a byte"
        );
        self.advance_sweep_to(newline_offset, line_end_base, |at, _| {
            line_bases + (at - offset)
        });
    }

    /// The parser skips the bytes `[skip_start_offset, skip_end_offset)`, the bases
    /// `[skip_start_base, skip_end_base)`: the starts and ends before them are taken in, those
    /// inside at the skip's first base or past its last, and the parser goes on in the line the
    /// skip ends in.
    pub(crate) fn advance_over_skip(
        &mut self,
        skip_start_offset: u64,
        skip_end_offset: u64,
        skip_start_base: u64,
        skip_end_base: u64,
    ) {
        self.advance_sweep_to_front(skip_start_base);
        self.advance_sweep_to(skip_start_offset, skip_start_base, |_, _| skip_start_base);
        self.advance_sweep_to(
            skip_end_offset,
            skip_end_base,
            |_, is_start| match is_start {
                true => skip_start_base,
                false => skip_end_base,
            },
        );
        self.current_line_boundaries = Some((skip_end_offset, skip_end_base));
    }

    /// The parser leaves the input it was in, its next base `front_base`: the line it is in ends
    /// with it, its starts and ends before `front_base` taken in.
    pub(crate) fn end_input(&mut self, front_base: u64) {
        self.advance_sweep_to_front(front_base);
        self.current_line_boundaries = None;
    }

    /// A packet is handed over, its bases up to `packet_end_base`: its source ranges go to
    /// `packet_ranges`, the range open cut at `packet_end_base`. The next packet repeats the bases
    /// from `carry_from_base` (a record split in the middle), so it starts with the ranges over
    /// them, and the range open goes on from there whole, not cut at `packet_end_base`: a superkmer
    /// over the cut has to be inside one range.
    pub(crate) fn emit_packet_ranges(
        &mut self,
        packet_end_base: u64,
        carry_from_base: u64,
        packet_ranges: &mut Vec<Range<u64>>,
    ) {
        self.advance_sweep_to_front(packet_end_base);
        packet_ranges.clear();
        packet_ranges.extend_from_slice(&self.closed_base_ranges);
        self.closed_base_ranges.retain_mut(|range| {
            range.start = range.start.max(carry_from_base);
            range.end > carry_from_base
        });
        if let Some(start) = self.open_start_base
            && start < packet_end_base
        {
            packet_ranges.push(start..packet_end_base);
            self.open_start_base = Some(start.max(carry_from_base));
        }
    }

    /// The stream offset the sources taken in are below: right after [`Self::emit_packet_ranges`]
    /// at the front, the offset of the front's base, the first a source at or past it can start
    /// at.
    pub(crate) fn swept_offset(&self) -> u64 {
        self.swept_offset
    }

    /// A cut starts a new counting stream at the front, base `front`, its base 0 the base
    /// `origin`, right after [`Self::emit_packet_ranges`] there, with `origin` as the bases
    /// carried from: the base coordinates are rebased to it, the line the parser is in going on
    /// from the front. The stream offsets, and the sources pending in them, stay. A base below
    /// `origin` (none is expected) goes to 0: the ranges only widen, which is safe for them.
    pub(crate) fn rebase(&mut self, origin: u64, front: u64) {
        self.swept_base = self.swept_base.saturating_sub(origin);
        self.last_mapped_base = self.last_mapped_base.saturating_sub(origin);
        self.current_line_boundaries = (self.current_line_boundaries).map(|(offset, bases)| {
            debug_assert!(bases <= front, "the line the parser is in starting past it");
            (offset + (front - bases), front - origin)
        });
        self.open_start_base = (self.open_start_base).map(|start| start.saturating_sub(origin));
        self.closed_base_ranges.retain_mut(|range| {
            *range = range.start.saturating_sub(origin)..range.end.saturating_sub(origin);
            !range.is_empty()
        });
    }

    /// After [`Self::rebase`], with the front at base `front`: no base past it.
    pub(crate) fn debug_check_rebased(&self, front: u64) {
        debug_assert!(self.swept_base <= front && self.last_mapped_base <= front);
        debug_assert!((self.current_line_boundaries).is_none_or(|(_, bases)| bases <= front));
        debug_assert!(self.open_start_base.is_none_or(|start| start <= front));
        debug_assert!((self.closed_base_ranges.iter()).all(|range| range.end <= front));
    }
}

#[cfg(test)]
#[path = "../../../../dev/simd-accel/copyback_tracker/sources/tests.rs"]
mod tests;
