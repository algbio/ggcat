//! The layout of the sequence lines a stream's parser went through, which the tracker looks up
//! for a skip's lines and replays over the bytes it skips: the lines ended, as run-length marks,
//! and the line the parser is in.

use std::collections::VecDeque;

/// `count` sequence lines of the stream in a row, `len` bases each, each line's first byte `gap`
/// bytes past the last base of the line before (its line end, and any comment lines after it):
/// the layout the tracker keeps of the bytes parsed, to replay it over the bytes it skips.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct LineMark {
    /// The first line's stream offset, in bytes, shifted left by 7: bits 1 to 6 the gap, 0 while
    /// the mark holds one line (its second line sets it), bit 0 set when the first line
    /// continues the record of the sequence line before it (no header between: the same
    /// record, the same header).
    offset_flags: u64,
    /// The base index of the first line's first base.
    pub(super) bases: u64,
    /// The bases of each line, the bytes that are not ACGT included.
    pub(super) len: u32,
    /// How many lines in a row, all `len` bases long and the same gap apart. Every line but the
    /// first continues the record of the line before it.
    pub(super) count: u32,
}

/// The marks' capacity from the start, kept across streams: the marks are pruned only when they
/// fill it, so a capacity this large lets each pruning drop many marks at once, not one at a
/// time.
const MIN_MARKS_CAPACITY: usize = 4096;

const CONTINUES_FLAG: u64 = 1;
const GAP_SHIFT: u32 = 1;
const OFFSET_SHIFT: u32 = 7;
/// The widest gap a mark's lines can have: lines farther apart make marks of their own.
const MAX_GAP: u64 = (1 << (OFFSET_SHIFT - GAP_SHIFT)) - 1;

impl LineMark {
    /// `count` lines from stream offset `offset`, the first one's first base the base `bases`,
    /// of `len` bases each and `gap` bytes apart (see [`LineMark`]), the first one in the record
    /// of the sequence line before it if `continues`.
    pub(super) fn new(
        offset: u64,
        bases: u64,
        len: u32,
        continues: bool,
        count: u32,
        gap: u64,
    ) -> Self {
        debug_assert!(
            offset < 1 << (64 - OFFSET_SHIFT),
            "a stream offset past 2^57"
        );
        debug_assert!(
            gap <= MAX_GAP && (count == 1 || gap > 0),
            "{count} lines {gap} apart"
        );
        Self {
            offset_flags: offset << OFFSET_SHIFT | gap << GAP_SHIFT | continues as u64,
            bases,
            len,
            count,
        }
    }

    /// One line, see [`Self::new`].
    pub(super) fn line(offset: u64, bases: u64, len: u32, continues: bool) -> Self {
        Self::new(offset, bases, len, continues, 1, 0)
    }

    /// The first line's stream offset, in bytes.
    #[inline(always)]
    pub(super) fn offset(&self) -> u64 {
        self.offset_flags >> OFFSET_SHIFT
    }

    /// Whether the first line continues the record of the sequence line before it.
    #[inline(always)]
    pub(super) fn continues_record(&self) -> bool {
        self.offset_flags & CONTINUES_FLAG != 0
    }

    /// The bytes from one line's last base to the next line's first, 0 for a single line.
    #[inline(always)]
    pub(super) fn gap(&self) -> u64 {
        (self.offset_flags >> GAP_SHIFT) & MAX_GAP
    }

    /// The bytes from one line's start to the next's.
    #[inline(always)]
    pub(super) fn stride(&self) -> u64 {
        self.len as u64 + self.gap()
    }

    /// Where the last line's bases end: its line end.
    #[inline(always)]
    fn end(&self) -> u64 {
        self.offset() + (self.count - 1) as u64 * self.stride() + self.len as u64
    }

    /// Takes the lines of `line` as more lines of the mark if they continue the record, with
    /// the same length, follow the mark's last line in bases, and start the mark's gap after it,
    /// or any gap up to [`MAX_GAP`] when the mark holds one line, which sets it.
    #[inline(always)]
    fn extend_with(&mut self, line: &LineMark) -> bool {
        let gap = line.offset() - self.end();
        let follows = line.continues_record()
            && self.len == line.len
            && self.bases + self.count as u64 * self.len as u64 == line.bases
            && (1..=MAX_GAP).contains(&gap)
            && (self.count == 1 || gap == self.gap())
            && (line.count == 1 || gap == line.gap())
            && self.count.checked_add(line.count).is_some();
        if follows {
            self.offset_flags = self.offset_flags & !(MAX_GAP << GAP_SHIFT) | gap << GAP_SHIFT;
            self.count += line.count;
        }
        follows
    }
}

/// One sequence line as the tracker knows it: from stream offset `start` to `end`, where its
/// bases end (`u64::MAX` for the open line, still going on), its first base the stream's base
/// `bases`, in the record of the sequence line before it if `continues`; line `line` of the
/// mark `mark`, or, `mark` the number of marks, the open line.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct SeqLine {
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) bases: u64,
    pub(super) continues: bool,
    mark: usize,
    line: u32,
}

/// The sequence line the parser is in: where it starts, in bytes (`start`) and in bases
/// (`bases`, its first base's index), and whether it continues the record of the sequence line
/// before it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct OpenLine {
    pub(super) start: u64,
    pub(super) bases: u64,
    pub(super) continues: bool,
}

/// The sequence lines of the stream, in stream order: those ended, run-length encoded, then the
/// line the parser is in.
pub(super) struct LineMarkings {
    /// The layout of the sequence lines ended, in stream order, run-length encoded.
    pub(super) marks: VecDeque<LineMark>,
    /// The sequence line the parser is in, if any.
    pub(super) open_line: Option<OpenLine>,
    /// The runs of whole lines a replay pushes, gathered before it pushes them.
    replayed: Vec<LineMark>,
    /// The stream's LZ window, in bytes, 0 if not known yet: no copy's source lies farther
    /// before its destination, so the marks ending that far before the newest line can go.
    pub(super) window: u64,
}

impl LineMarkings {
    pub(super) fn new() -> Self {
        Self {
            marks: VecDeque::with_capacity(MIN_MARKS_CAPACITY),
            open_line: None,
            replayed: Vec::new(),
            window: 0,
        }
    }

    /// Forgets every line: a new stream starts.
    pub(super) fn clear(&mut self) {
        self.marks.clear();
        self.open_line = None;
        self.window = 0;
    }

    /// A cut starts a new counting stream at the base `front`, its base 0 the base `origin`: the
    /// marks go, as no source of the new one lies in their lines (its sources start at the front
    /// or later), and the line the parser is in goes on from the front, its first base `front -
    /// origin`. Continuing its record, unless it starts right at the front: the record's start
    /// lies in the old counting stream. The window stays, and the marks' capacity.
    pub(super) fn restart_at(&mut self, origin: u64, front: u64) {
        self.marks.clear();
        self.open_line = self.open_line.map(|open| {
            debug_assert!(
                open.bases <= front,
                "the line the parser is in starting past it"
            );
            OpenLine {
                start: open.start + (front - open.bases),
                bases: front - origin,
                continues: open.continues || open.bases < front,
            }
        });
    }

    /// Records the sequence lines of `line`, after every one recorded so far: as more lines of
    /// the last mark when they go on with it (see [`LineMark::extend_with`]). A new mark that
    /// would grow the marks' capacity first drops the old ones it can, see [`Self::prune`].
    pub(super) fn push(&mut self, line: LineMark) {
        debug_assert!(
            (self.marks.back()).is_none_or(|last| last.end() < line.offset()),
            "{line:?}: a line before the last recorded"
        );
        if (self.marks.back_mut()).is_some_and(|last| last.extend_with(&line)) {
            return;
        }
        if self.marks.len() == self.marks.capacity() {
            self.prune(line.offset());
        }
        self.marks.push_back(line);
    }

    /// Drops the first marks whose lines all end a window or more before stream offset `front`,
    /// the newest line: no copy's source, which lies at most a window before its destination,
    /// at or past `front`, reaches back to them. Probes the marks 0, 1, 2, 4, 8, ... while they
    /// can go, and drops up to the last probed: a few marks looked at, not all those that can go.
    pub(super) fn prune(&mut self, front: u64) {
        if self.window == 0 {
            // Not known yet: no source is too far.
            return;
        }
        let Some(cutoff) = front.checked_sub(self.window) else {
            return;
        };
        let gone = |mark: &LineMark| mark.end() <= cutoff;
        if !(self.marks.front()).is_some_and(gone) {
            return;
        }
        let (mut last, mut probe) = (0, 1);
        while probe < self.marks.len() && gone(&self.marks[probe]) {
            last = probe;
            probe *= 2;
        }
        self.marks.drain(..=last);
    }

    /// A sequence line starts at stream offset `offset`, its first base the stream's base
    /// `bases`, in the record of the sequence line before it if `continues` (no header between).
    #[inline(always)]
    pub(super) fn start_line(&mut self, offset: u64, bases: u64, continues: bool) {
        debug_assert!(self.open_line.is_none(), "a line starting inside a line");
        self.open_line = Some(OpenLine {
            start: offset,
            bases,
            continues,
        });
    }

    /// The sequence line the parser is in ends at stream offset `newline`, its line end's first
    /// byte, its last base the one before the stream's base `bases`: it is recorded.
    #[inline(always)]
    pub(super) fn end_line(&mut self, newline: u64, bases: u64) {
        let OpenLine {
            start,
            bases: start_bases,
            continues,
        } = self.open_line.take().expect("a line ending out of a line");
        debug_assert_eq!(
            bases - start_bases,
            newline - start,
            "a sequence line's bytes are all bases"
        );
        let len = (newline - start)
            .try_into()
            .expect("a sequence line of 2^32 bases or more");
        self.push(LineMark::line(start, start_bases, len, continues));
    }

    /// The file ends, after the stream's first `bases` bases: a line the file ends in, with no
    /// line end, ends there.
    pub(super) fn end_file(&mut self, bases: u64) {
        if let Some(open) = self.open_line {
            self.end_line(open.start + (bases - open.bases), bases);
        }
    }

    /// Replays the lines of a skip, as the parser's line events would have recorded them: the
    /// parser skips the stream bytes `[from + offset, to + offset)`, the same as the source bytes
    /// `[from, to)`, the first of them the stream's base `bases`. `from` is a base of a source
    /// line, `to` right after one or at its line end.
    ///
    /// The line the parser is in goes on over the skip's first line; at a line start, a line
    /// starts at the skip, in the record of the sequence line before it if `continues`. The
    /// source lines after the first follow, shifted by `offset` in bytes and by as many bases as
    /// the first base, the whole ones a run of each mark at a time, each with its own record
    /// flag; the last, which the skip ends in, is left open, where the parser goes on. Returns
    /// the base coordinate of `from` and the bases skipped.
    pub(super) fn replay(
        &mut self,
        from: u64,
        to: u64,
        offset: u64,
        bases: u64,
        continues: bool,
    ) -> (u64, u64) {
        let first = self.line_at_or_before(from).expect("the skip's first line");
        let last = (self.line_at_or_before(to - 1)).expect("the skip's last line");
        debug_assert!(
            from < first.end && last.start < to && to <= last.end,
            "a skip [{from}, {to}) not from a base to right after one: {first:?}, {last:?}"
        );
        let from_bases = first.bases + (from - first.start);
        let skipped = last.bases + (to - last.start) - from_bases;
        let shift = bases - from_bases;

        // The whole lines between the first and the last: all in marks, as the open line is the
        // last line.
        let mut replayed = std::mem::take(&mut self.replayed);
        replayed.clear();
        if first != last {
            let mut at = self.next(&first).expect("the skip's last line");
            while at != last {
                let mark = self.marks[at.mark];
                let in_last = at.mark == last.mark;
                let end = if in_last { last.line } else { mark.count };
                replayed.push(LineMark::new(
                    at.start + offset,
                    at.bases + shift,
                    mark.len,
                    at.continues,
                    end - at.line,
                    if end - at.line > 1 { mark.gap() } else { 0 },
                ));
                at = if in_last {
                    last
                } else {
                    let mark_last = self.line_of(at.mark, mark.count - 1);
                    self.next(&mark_last).expect("the skip's last line")
                };
            }
        }

        if self.open_line.is_none() {
            self.start_line(from + offset, bases, continues);
        }
        if first != last {
            self.end_line(first.end + offset, bases + (first.end - from));
            for &run in &replayed {
                self.push(run);
            }
            self.start_line(last.start + offset, last.bases + shift, last.continues);
        }
        self.replayed = replayed;
        (from_bases, skipped)
    }

    /// Line `line` of the mark `mark`, or, `mark` the number of marks, the open line.
    fn line_of(&self, mark: usize, line: u32) -> SeqLine {
        match self.marks.get(mark) {
            Some(found) => {
                let start = found.offset() + line as u64 * found.stride();
                SeqLine {
                    start,
                    end: start + found.len as u64,
                    bases: found.bases + line as u64 * found.len as u64,
                    continues: line > 0 || found.continues_record(),
                    mark,
                    line,
                }
            }
            None => {
                let open = self.open_line.expect("the open line");
                SeqLine {
                    start: open.start,
                    end: u64::MAX,
                    bases: open.bases,
                    continues: open.continues,
                    mark,
                    line: 0,
                }
            }
        }
    }

    /// The first sequence line of the mark `mark`, or of the open line past the marks: `None`
    /// past them both.
    #[inline(always)]
    fn first_of(&self, mark: usize) -> Option<SeqLine> {
        (mark < self.marks.len() || (mark == self.marks.len() && self.open_line.is_some()))
            .then(|| self.line_of(mark, 0))
    }

    /// The sequence line after `line`.
    pub(super) fn next(&self, line: &SeqLine) -> Option<SeqLine> {
        match self.marks.get(line.mark) {
            Some(mark) if line.line + 1 < mark.count => {
                Some(self.line_of(line.mark, line.line + 1))
            }
            _ => self.first_of(line.mark + 1),
        }
    }

    /// The sequence line before `line`.
    pub(super) fn prev(&self, line: &SeqLine) -> Option<SeqLine> {
        if line.line > 0 {
            return Some(self.line_of(line.mark, line.line - 1));
        }
        let mark = line.mark.checked_sub(1)?;
        Some(self.line_of(mark, self.marks[mark].count - 1))
    }

    /// The last sequence line starting at or before stream offset `offset`.
    pub(super) fn line_at_or_before(&self, offset: u64) -> Option<SeqLine> {
        if self.open_line.is_some_and(|open| open.start <= offset) {
            return Some(self.line_of(self.marks.len(), 0));
        }
        let mark = self.marks.partition_point(|mark| mark.offset() <= offset);
        let mark = mark.checked_sub(1)?;
        let found = &self.marks[mark];
        let line = match found.count {
            // No stride: maybe an empty line.
            1 => 0,
            count => ((offset - found.offset()) / found.stride()).min(count as u64 - 1),
        };
        Some(self.line_of(mark, line as u32))
    }

    /// The first sequence line starting past stream offset `offset`.
    pub(super) fn line_after(&self, offset: u64) -> Option<SeqLine> {
        match self.line_at_or_before(offset) {
            Some(line) => self.next(&line),
            None => self.first_of(0),
        }
    }

    /// The first sequence line with a base at or past stream offset `offset`: the one it is a
    /// base of, or the next one.
    pub(super) fn line_with_base_from(&self, offset: u64) -> Option<SeqLine> {
        match self.line_at_or_before(offset) {
            Some(line) if line.end > offset => Some(line),
            Some(line) => self.next(&line),
            None => self.first_of(0),
        }
    }
}
