//! The copyback tracker: follows the LZ copies of a stream as the parser reads it, and tells the
//! parser where to stop and what it may skip. The parser stops at each copy's destination,
//! where [`CopybackTracker::prepare_skip`] picks the part of the copy to skip, and at that
//! part's start, where [`CopybackTracker::replay_skip`] skips it.

use crate::sequence_buffer::CopyDestination;
use crate::sequence_parser::{CopyStops, Skip, StopLine};
use line_markings::LineMarkings;
use lz_copyback::Copyback;
use sources::SourceEventRecorder;
use std::collections::VecDeque;

mod line_markings;
pub(crate) mod sources;

/// A skip prepared at a copy's destination, see [`CopybackTracker::prepare_skip`]: the bytes
/// `[start, end)` of the stream, which repeat those `offset` bytes before; and its margins, the
/// bases of the copy around it, in the same record, that the parser parses: see
/// [`CopyDestination`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingSkip {
    pub(crate) start: u64,
    pub(crate) end: u64,
    pub(crate) offset: u64,
    pub(crate) margin_before: u32,
    pub(crate) margin_after: u32,
}

/// The copies of one stream.
pub struct CopybackTracker {
    /// The copies taken out of the decoder's queue, final, in destination order.
    copies: VecDeque<Copyback>,
    /// The first of `copies` whose destination the parser has not passed: where it stops next.
    next_copy: usize,
    /// The sequence lines parsed, to look a skip's lines up in and replay them.
    lines: LineMarkings,
    /// The skip prepared at the last copy's destination, until the parser reaches its start.
    pending: Option<PendingSkip>,
    /// The stream offset the file being read ends at: a skip ends there at the latest.
    file_end: u64,
    /// How many bases a skip leaves to parse at each end of its copy, for the k-mers over its
    /// edges: see [`crate::sequence_parser::LzMode::copy_margin`].
    margin: u64,
    /// Whether the stream's copies are counted: then a skip's front margin is left out only at a
    /// record start the source shares, see [`Self::skip_start`]; and the copies' sources are
    /// recorded, for the packets' source ranges.
    counting: bool,
    /// Counting, where the sources of the copies taken out start and end, see
    /// [`SourceEventRecorder`].
    source_recorder: SourceEventRecorder,
}

impl CopybackTracker {
    pub fn new() -> Self {
        Self {
            copies: VecDeque::new(),
            next_copy: 0,
            lines: LineMarkings::new(),
            pending: None,
            file_end: u64::MAX,
            margin: 0,
            counting: false,
            source_recorder: SourceEventRecorder::new(),
        }
    }

    /// A new stream starts, each skip leaving `margin` bases to parse at each end of its copy,
    /// its copies `counting` or not: the copies and lines of the stream before are forgotten, as
    /// the new stream's decoder has a queue of its own.
    pub fn start_stream(&mut self, margin: u32, counting: bool) {
        self.copies.clear();
        self.next_copy = 0;
        self.lines.clear();
        self.pending = None;
        self.file_end = u64::MAX;
        self.margin = margin as u64;
        self.counting = counting;
        self.source_recorder.clear();
    }

    /// The stream's LZ window is at least `window` bytes, as its decoder declared it: at the
    /// stream's start, and again when a later header declares a larger one. It only grows.
    pub fn set_lz_window(&mut self, window: u64) {
        self.lines.window = self.lines.window.max(window);
    }

    /// Takes the copies out of the decoder's queue `queue` for the chunk of `chunk_len` bytes at
    /// stream offset `chunk_offset`, which comes with it. The tracker is the only one taking
    /// copies out of the queue while the stream's chunks come with copybacks; between them (a
    /// file of the stream handed out without, as a FASTQ member), the reader drops those it
    /// passes, but the last.
    ///
    /// The queue is in destination order, and only its last copy can still grow, by a match
    /// continuing it. So all copies but the last are taken out, final; the last stays in the
    /// queue until a newer copy follows it, or until its destination is in the chunk: a copy
    /// whose destination starts before the chunk's end is final, as the decoder has decoded a
    /// window past the chunk and a copy is at most a window long.
    ///
    /// The copies stay until the parser passes their destination, see [`Self::prepare_skip`].
    /// Counting, their sources are recorded as they are taken out, the last one's start at once
    /// (see [`SourceEventRecorder`]).
    pub fn process_copybacks(
        &mut self,
        queue: &mut VecDeque<Copyback>,
        chunk_offset: u64,
        chunk_len: usize,
    ) {
        let chunk_end = chunk_offset + chunk_len as u64;
        if self.counting {
            self.source_recorder.handle_crossing_copy(queue.front());
        }
        while let Some(front) = queue.front()
            && (queue.len() > 1 || front.destination < chunk_end)
        {
            let copy = queue.pop_front().expect("a copy to take");
            debug_assert!(copy.len <= copy.offset, "{copy:?}: its source runs into it");
            debug_assert!(
                (self.copies.back())
                    .is_none_or(|last| last.destination + last.len as u64 <= copy.destination),
                "{copy:?}: copies out of destination order"
            );
            if self.counting {
                self.source_recorder.push_copy(&copy);
            }
            self.copies.push_back(copy);
        }
        if self.counting {
            self.source_recorder
                .set_crossing_copy_start(queue.front(), chunk_end);
        }
    }

    /// Counting, the sources recorded since the last call's were taken, for the parser's writer
    /// to take (see [`sources::SourceRangeBuilder::push_source_events`]).
    pub(crate) fn source_events_mut(&mut self) -> &mut Vec<sources::SourceEvent> {
        &mut self.source_recorder.events
    }

    /// A file of the stream starts, ending at stream offset `end_offset` if it is a member of an
    /// archive whose stream goes on past it.
    pub fn start_file(&mut self, end_offset: Option<u64>) {
        self.file_end = end_offset.unwrap_or(u64::MAX);
    }

    /// The file being read ends, after the stream's first `bases` bases: a line the file ends
    /// in, with no line end, ends there.
    pub fn end_file(&mut self, bases: u64) {
        self.lines.end_file(bases);
    }
}

impl CopyStops for CopybackTracker {
    const TRACKS: bool = true;

    /// Where the parser stops next, at stream offset: the start of the skip prepared, else the
    /// destination of the first copy it has not passed, `u64::MAX` for none.
    #[inline(always)]
    fn next_skip_start(&self) -> u64 {
        match &self.pending {
            Some(pending) => pending.start,
            None => (self.copies.get(self.next_copy)).map_or(u64::MAX, |copy| copy.destination),
        }
    }

    #[inline(always)]
    fn has_pending_skip(&self) -> bool {
        self.pending.is_some()
    }

    /// Prepares the skip of the next copy, the parser stopped at its destination (or past it, at
    /// stream offset `position`) in a line `stop`; the copies passed whole are dropped, and the
    /// one stopped at is passed, as the parser does not stop there again: the part of the copy
    /// whose source bases the tracker knows to lie in the same lines at both ends, less the
    /// stream's margin at each end, where a k-mer could reach over an edge. Returns the bytes the parser
    /// parses before the skip, which then starts at [`Self::next_skip_start`]; `None` if nothing
    /// is left to skip.
    ///
    /// The source ends before the destination starts, so all its lines are known: the marks and
    /// the open line, whose bases reach `position` at least. The skip's start is found from the
    /// copy's start by [`Self::skip_start`], its end from the copy's end by [`Self::skip_end`];
    /// both ends fall next to a base: the start on one, the end right after one.
    fn prepare_skip(&mut self, position: u64, stop: StopLine) -> Option<u64> {
        debug_assert!(self.pending.is_none(), "a skip prepared at another's stop");
        let copy = self.take_copy_at(position)?;
        let offset = copy.offset as u64;
        debug_assert!(
            self.lines.window == 0 || offset <= self.lines.window,
            "{copy:?}: a source past the LZ window, {}",
            self.lines.window
        );
        // Not past the file's end: what follows there is not the file's.
        let copy_end = (copy.destination + copy.len as u64).min(self.file_end);
        let start = copy.destination.max(position);
        if start >= copy_end {
            return None;
        }
        let (source_start, source_end) = (start - offset, copy_end - offset);
        let (start, margin_before) = self.skip_start(source_start, stop)?;
        if start >= source_end {
            return None;
        }
        let (end, margin_after) = self.skip_end(source_end)?;
        if end <= start {
            return None;
        }
        let margin_u32 = |bases: u64| u32::try_from(bases).expect("a margin of 2^32 bases");
        self.pending = Some(PendingSkip {
            start: start + offset,
            end: end + offset,
            offset,
            margin_before: margin_u32(margin_before),
            margin_after: margin_u32(margin_after),
        });
        Some(start + offset - position)
    }

    /// Skips the skip prepared, the parser at its start, stream offset `position`, its next
    /// base the stream's base `bases`, in a sequence line or at the start of one, in the record
    /// of the sequence line before it if `continues`: replays the skipped lines (see
    /// [`LineMarkings::replay`]) and returns the bytes and the bases skipped. The parser goes on
    /// where the skip ends, in a sequence line, the one the skip ends in. With `destinations`,
    /// the packet being filled's, the skip's record goes there: the packet's base range holds
    /// its full copy, the parser handing over none inside it.
    fn replay_skip(
        &mut self,
        position: u64,
        bases: u64,
        continues: bool,
        destinations: Option<&mut Vec<CopyDestination>>,
    ) -> Skip {
        let pending = self.pending.take().expect("a skip to replay");
        debug_assert_eq!(
            pending.start, position,
            "a skip replayed away from its start"
        );
        let offset = pending.offset;
        let (source_bases, bases_skipped) = (self.lines).replay(
            pending.start - offset,
            pending.end - offset,
            offset,
            bases,
            continues,
        );
        if let Some(destinations) = destinations {
            destinations.push(CopyDestination {
                start_base: bases,
                source_start_base: source_bases,
                bases: bases_skipped
                    .try_into()
                    .expect("a skip of 2^32 bases or more"),
                margin_before: pending.margin_before,
                margin_after: pending.margin_after,
            });
        }
        Skip {
            bytes: pending.end - pending.start,
            bases: bases_skipped,
        }
    }

    /// A FASTA sequence line starts at stream offset `offset`, its first base the stream's base
    /// `bases`, in the record of the sequence line before it if `continues` (no header between).
    /// See [`LineMarkings::start_line`].
    #[inline(always)]
    fn on_sequence_line_start(&mut self, offset: u64, bases: u64, continues: bool) {
        self.lines.start_line(offset, bases, continues);
    }

    /// The FASTA sequence line the parser is in ends at stream offset `newline`, its line end's
    /// first byte, its last base the one before the stream's base `bases`.
    #[inline(always)]
    fn on_sequence_line_end(&mut self, newline: u64, bases: u64) {
        self.lines.end_line(newline, bases);
    }
}

/// The parts of [`CopyStops::prepare_skip`].
impl CopybackTracker {
    /// Drops the copies the parser passed whole, stopped at stream offset `position`, and takes
    /// the one it stopped at, which it does not stop at again: `None` if the stop is at none,
    /// that copy passed whole too and the next one ahead.
    #[inline(always)]
    fn take_copy_at(&mut self, position: u64) -> Option<Copyback> {
        // In destination order, not overlapping: the copies passed whole are the first ones.
        while (self.copies.front())
            .is_some_and(|copy| copy.destination + copy.len as u64 <= position)
        {
            self.copies.pop_front();
            self.next_copy = self.next_copy.saturating_sub(1);
        }
        let copy = *self.copies.get(self.next_copy)?;
        if copy.destination > position {
            return None;
        }
        self.next_copy += 1;
        Some(copy)
    }

    /// Where the skip starts in the source, the copy's source starting at `source_start` and
    /// the parser stopped in a line `stop` at the destination, and the bases of its margin
    /// before it: `None` if no base of a source line follows.
    ///
    /// In a sequence line, the skip starts at the first byte of the source that is a base of a
    /// source line, those before it (bytes of other lines at the source) parsed. In a header or
    /// a comment line, the bytes up to the first newline belong to that line at the destination,
    /// whatever they are at the source: the skip starts at the first source line past it. Then
    /// the stream's margin more, unless the start is a record's first base at the destination:
    /// after a header, or after a comment whose next source line follows a header in the copy.
    /// Without the header lines, a start that is not in a source line takes the margin, as one
    /// in a comment line whose source line is not known. A margin a record starts in is cut
    /// there, the skip starting at that record's first base, which the copy holds at both ends.
    ///
    /// Counting, the margin is left out only at a record's first base the source shares, a
    /// source line that starts a record: the copies' counts are taken through the source's
    /// superkmers between the copy's edges, and the edge of a skip with no margin, its start,
    /// has to be a superkmer's start at the source too. A record the destination starts there
    /// while the source's goes on gets the margin in it, the skip starting that far into it.
    #[inline(always)]
    fn skip_start(&self, source_start: u64, stop: StopLine) -> Option<(u64, u64)> {
        let (margin, counting) = (self.margin, self.counting);
        // The line the skip starts in, and whether a base of the same record comes before it at
        // the destination.
        let (mut at, record_before) = match stop {
            StopLine::Sequence { bases_before } => {
                let at = self.lines.line_with_base_from(source_start)?;
                (at, at.start > source_start || bases_before)
            }
            StopLine::Comment { bases_before } => {
                let at = self.lines.line_after(source_start)?;
                // A header between the source line the stop is in and the next one shows: it is
                // in the copy. Otherwise it may lie before the copy, and not at the destination.
                let in_line =
                    (self.lines.prev(&at)).is_some_and(|before| before.end >= source_start);
                (at, bases_before && (at.continues || !in_line))
            }
            StopLine::Header => (self.lines.line_after(source_start)?, false),
        };
        let mut start = at.start.max(source_start);
        // The margin before the skip: `margin` bases, all of the same record; none at a record's
        // first base, and counting, only at one the source shares.
        let shared_start = start == at.start && !at.continues;
        let mut margin_before: u64 = 0;
        if record_before || (counting && !shared_start) {
            let mut left = margin;
            loop {
                let available = at.end - start;
                if left < available {
                    start += left;
                    margin_before = margin;
                    break;
                }
                left -= available;
                at = self.lines.next(&at)?;
                start = at.start;
                if !at.continues {
                    // A record starts: no k-mer reaches over into it, and it starts at both ends.
                    break;
                }
            }
        }
        // On a base: past the empty lines it can be at.
        while start >= at.end {
            at = self.lines.next(&at)?;
            start = at.start;
        }
        Some((start, margin_before))
    }

    /// Where the skip ends in the source, the copy's source ending at `source_end`, and the
    /// bases of its margin after it: `None` if no base of a source line comes before.
    ///
    /// At the copy's end if it is a base of a source line, else just past the last source line's
    /// bases in it. Then the stream's margin back, always (the bytes past the copy at the
    /// destination are not parsed yet), unless a record starts in them: the skip then ends with
    /// the record before, with no margin: a record start in the copy is one at both ends.
    #[inline(always)]
    fn skip_end(&self, source_end: u64) -> Option<(u64, u64)> {
        let margin = self.margin;
        // In the last source line starting before it, cropped to its bases.
        let mut at = self.lines.line_at_or_before(source_end - 1)?;
        let mut end = source_end.min(at.end);
        // The margin after it: likewise, none at a record's last base.
        let mut margin_after = 0;
        let mut left = margin;
        loop {
            let available = end - at.start;
            if left < available {
                end -= left;
                margin_after = margin;
                break;
            }
            let line = at;
            at = self.lines.prev(&at)?;
            end = at.end;
            if !line.continues {
                // The record started within the margin: the skip ends with the record before.
                break;
            }
            left -= available;
        }
        // Right after a base: before the empty lines it can be at.
        while end <= at.start {
            at = self.lines.prev(&at)?;
            end = at.end;
        }
        Some((end, margin_after))
    }
}

#[cfg(test)]
#[path = "../../../dev/simd-accel/copyback_tracker/tests.rs"]
mod tests;
