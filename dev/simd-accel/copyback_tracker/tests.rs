use super::line_markings::{LineMark, OpenLine};
use super::*;
use std::collections::HashSet;

fn copy(destination: u64, offset: u32, len: u32) -> Copyback {
    Copyback {
        destination,
        offset,
        len,
    }
}

#[test]
fn all_copies_but_the_last_are_taken_and_the_last_stays_in_the_queue() {
    let mut tracker = CopybackTracker::new();
    let mut queue = VecDeque::from([copy(1000, 100, 50), copy(2000, 300, 20), copy(5000, 40, 30)]);
    tracker.process_copybacks(&mut queue, 0, 512);
    assert_eq!(queue, [copy(5000, 40, 30)], "the last stays in the queue");
    assert_eq!(tracker.copies, [copy(1000, 100, 50), copy(2000, 300, 20)]);
}

#[test]
fn the_last_copy_is_taken_as_it_grew_once_a_newer_one_follows_it() {
    let mut tracker = CopybackTracker::new();
    let mut queue = VecDeque::from([copy(5000, 40, 30)]);
    tracker.process_copybacks(&mut queue, 0, 512);
    // Alone and ahead: it can still grow, it stays.
    queue[0].len = 35;
    tracker.process_copybacks(&mut queue, 512, 512);
    assert!(tracker.copies.is_empty());
    // It grew again, then a newer copy came: taken as it is now.
    queue[0].len = 40;
    queue.push_back(copy(9000, 500, 100));
    tracker.process_copybacks(&mut queue, 1024, 512);
    assert_eq!(tracker.copies, [copy(5000, 40, 40)]);
    assert_eq!(queue, [copy(9000, 500, 100)]);
}

#[test]
fn a_last_copy_whose_destination_is_reached_is_taken() {
    let mut tracker = CopybackTracker::new();
    let mut queue = VecDeque::from([copy(700, 100, 60)]);
    tracker.process_copybacks(&mut queue, 0, 512);
    assert_eq!(queue, [copy(700, 100, 60)]);
    // Its destination starts before the chunk's end: final, taken though it is the last.
    tracker.process_copybacks(&mut queue, 512, 512);
    assert!(queue.is_empty());
    assert_eq!(tracker.copies, [copy(700, 100, 60)]);
    // A last copy already reached when it first comes is taken at once.
    queue.push_back(copy(1100, 200, 10));
    tracker.process_copybacks(&mut queue, 1024, 512);
    assert!(queue.is_empty());
    assert_eq!(tracker.copies.back(), Some(&copy(1100, 200, 10)));
}

#[test]
fn a_copy_the_reader_dropped_is_never_taken() {
    let mut tracker = CopybackTracker::new();
    let mut queue = VecDeque::from([copy(5000, 40, 30)]);
    tracker.process_copybacks(&mut queue, 0, 512);
    // A file without copybacks: the reader dropped it, and a newer copy is at the front.
    queue.clear();
    queue.push_back(copy(8000, 1000, 200));
    queue.push_back(copy(9000, 50, 50));
    tracker.process_copybacks(&mut queue, 7000, 512);
    assert_eq!(tracker.copies, [copy(8000, 1000, 200)]);
    assert_eq!(queue, [copy(9000, 50, 50)]);
}

#[test]
fn stops_move_from_copy_to_copy_and_drop_the_passed_ones() {
    let mut tracker = CopybackTracker::new();
    let mut queue = VecDeque::from([
        copy(1000, 100, 50),
        copy(1020 + 30, 200, 80),
        copy(2000, 300, 10),
        copy(9000, 40, 30),
    ]);
    tracker.process_copybacks(&mut queue, 0, 512);
    assert_eq!(tracker.next_skip_start(), 1000);
    // No lines, so no skips. At the first copy's start: it is passed as a stop, but its
    // destination goes on.
    let stop = StopLine::Sequence { bases_before: true };
    assert_eq!(tracker.prepare_skip(1000, stop), None);
    assert_eq!(tracker.next_skip_start(), 1050);
    assert_eq!(tracker.copies.len(), 3);
    // Past the second copy's start and the first's end: the first is done with.
    assert_eq!(tracker.prepare_skip(1060, stop), None);
    assert_eq!(tracker.next_skip_start(), 2000);
    assert_eq!(tracker.copies, [copy(1050, 200, 80), copy(2000, 300, 10)]);
    // A stop past every copy's end: all done with, no stop left until the last one is taken.
    assert_eq!(tracker.prepare_skip(5000, stop), None);
    assert!(tracker.copies.is_empty());
    assert_eq!(tracker.next_skip_start(), u64::MAX);
    tracker.process_copybacks(&mut queue, 8800, 512);
    assert_eq!(tracker.next_skip_start(), 9000);
}

#[test]
fn equal_lines_in_a_row_make_one_mark() {
    let mut tracker = CopybackTracker::new();
    // A record's three lines of 60 bases (`\n`), then its shorter last line.
    tracker.lines.push(LineMark::line(20, 0, 60, false));
    tracker.lines.push(LineMark::line(81, 60, 60, true));
    tracker.lines.push(LineMark::line(142, 120, 60, true));
    tracker.lines.push(LineMark::line(203, 180, 17, true));
    let marks: Vec<_> = tracker.lines.marks.iter().copied().collect();
    assert_eq!(marks.len(), 2);
    assert_eq!(
        (
            marks[0].offset(),
            marks[0].bases,
            marks[0].len,
            marks[0].count
        ),
        (20, 0, 60, 3)
    );
    assert!(!marks[0].continues_record() && marks[1].continues_record());
    assert_eq!((marks[0].stride(), marks[0].gap()), (61, 1));
    assert_eq!(
        (
            marks[1].offset(),
            marks[1].bases,
            marks[1].len,
            marks[1].count
        ),
        (203, 180, 17, 1)
    );
    // A record's first line never goes on in the mark before, even right after it.
    tracker.lines.push(LineMark::line(221, 197, 17, false));
    assert_eq!(tracker.lines.marks.len(), 3);
}

#[test]
fn lines_go_on_in_a_mark_at_its_gap_right_after_in_bases() {
    let mut tracker = CopybackTracker::new();
    // Lines of 10 bases: the second sets the gap, 2 (a `\r\n`), the stride 12.
    tracker.lines.push(LineMark::line(0, 0, 10, false));
    tracker.lines.push(LineMark::line(12, 10, 10, true));
    assert_eq!(tracker.lines.marks.len(), 1);
    assert_eq!(tracker.lines.marks[0].stride(), 12);
    // At the same gap: one more, whatever its own line end.
    tracker.lines.push(LineMark::line(24, 20, 10, true));
    assert_eq!(tracker.lines.marks[0].count, 3);
    // Another gap: another mark, though of the same length.
    tracker.lines.push(LineMark::line(35, 30, 10, true));
    assert_eq!(tracker.lines.marks.len(), 2);
    // Its second line sets its gap, wider (a comment line between): 5.
    tracker.lines.push(LineMark::line(50, 40, 10, true));
    assert_eq!(tracker.lines.marks.len(), 2);
    assert_eq!(
        (tracker.lines.marks[1].count, tracker.lines.marks[1].gap()),
        (2, 5)
    );
    // A gap of bases (a skip's replay elsewhere): another mark.
    tracker.lines.push(LineMark::line(65, 55, 10, true));
    assert_eq!(tracker.lines.marks.len(), 3);
    // A gap of bytes past the widest a mark takes: another mark too.
    tracker.lines.push(LineMark::line(200, 65, 10, true));
    assert_eq!(tracker.lines.marks.len(), 4);
    tracker.start_stream(30, false);
    assert!(tracker.lines.marks.is_empty());
}

/// Feeds `text`, from stream offset 0, to `tracker` as the parser does: each sequence line's
/// start (in the record of the line before it unless a header came between) and end (its
/// newline), with the stream's bases so far, then the file's end. Lines that start with `>` or
/// `;` are not sequence lines; `\r\n` and `\n` end lines, as a lone `\r`.
fn feed_lines(tracker: &mut CopybackTracker, text: &[u8]) {
    let bases = feed_stream(tracker, text);
    tracker.end_file(bases);
}

/// The line events of `text`, the stream left open: a last line with no line end stays the
/// open line, and the line ended last is not flushed into a mark. Returns the bases counted.
fn feed_stream(tracker: &mut CopybackTracker, text: &[u8]) -> u64 {
    let (mut at, mut bases, mut record_has_line) = (0, 0u64, false);
    while at < text.len() {
        let end = (text[at..].iter())
            .position(|&byte| byte == b'\n' || byte == b'\r')
            .map_or(text.len(), |len| at + len);
        let sequence = !matches!(text[at], b'>' | b';');
        if text[at] == b'>' {
            record_has_line = false;
        }
        if sequence {
            tracker.on_sequence_line_start(at as u64, bases, record_has_line);
            record_has_line = true;
            bases += (end - at) as u64;
        }
        if end == text.len() {
            break;
        }
        if sequence {
            tracker.on_sequence_line_end(end as u64, bases);
        }
        at = end + 1 + (text[end] == b'\r' && text.get(end + 1) == Some(&b'\n')) as usize;
    }
    bases
}

/// Each mark: offset, bases, length, count, gap, continues its record.
fn marks(tracker: &CopybackTracker) -> Vec<(u64, u64, u32, u32, u64, bool)> {
    (tracker.lines.marks.iter())
        .map(|mark| {
            let gap = mark.gap();
            (
                mark.offset(),
                mark.bases,
                mark.len,
                mark.count,
                gap,
                mark.continues_record(),
            )
        })
        .collect()
}

#[test]
fn line_events_make_marks_of_the_lines_ended() {
    let mut tracker = CopybackTracker::new();
    feed_lines(&mut tracker, b">r1\nACGTA\nACGTA\nAC\n>r2\nACGTA\nAC");
    assert_eq!(
        marks(&tracker),
        [
            // Two lines of 5 bases, 1 byte apart (`\n`), then the record's last line.
            (4, 0, 5, 2, 1, false),
            (16, 10, 2, 1, 0, true),
            // The next record: its last line has no line end, the file ends in it.
            (23, 12, 5, 1, 0, false),
            (29, 17, 2, 1, 0, true),
        ]
    );
    let mut crlf = CopybackTracker::new();
    feed_lines(&mut crlf, b">r1\r\nACG\r\nACG\r\nACG\r\nA\r\n");
    assert_eq!(
        marks(&crlf),
        [(5, 0, 3, 3, 2, false), (20, 9, 1, 1, 0, true)]
    );
}

#[test]
fn a_header_after_a_record_changes_nothing_in_its_mark() {
    // `\r\n` lines, records ending on a full line: each mark's gap is its lines' own.
    let mut tracker = CopybackTracker::new();
    feed_lines(&mut tracker, b">a\r\nACG\r\nACG\r\n>b\r\nACG\r\nACG\r\n");
    assert_eq!(
        marks(&tracker),
        [(4, 0, 3, 2, 2, false), (18, 6, 3, 2, 2, false)]
    );
}

#[test]
fn an_empty_line_splits_the_marks_and_a_comment_widens_the_gap() {
    let mut tracker = CopybackTracker::new();
    feed_lines(&mut tracker, b"ACG\nACG\n\nACG\n;c\nACG\nACG\n");
    assert_eq!(
        marks(&tracker),
        [
            (0, 0, 3, 2, 1, false),
            // The empty line: a sequence line of no base, in the same record.
            (8, 6, 0, 1, 0, true),
            // The comment line: the record goes on, 4 bytes after the line before.
            (9, 6, 3, 2, 4, true),
            (20, 12, 3, 1, 0, true),
        ]
    );
}

/// Two records: `>r` with three lines of 10 bases (at 3, 14 and 25, one mark), `>s` with two
/// (at 39 and 50). Closed, the lines are all marks; open, without its last byte, the last one is
/// the open line, which has no end yet.
const SKIP_TEXT: &[u8] = b">r\nAAAAAAAAAA\nCCCCCCCCCC\nGGGGGGGGGG\n>s\nTTTTTTTTTT\nACGTACGTAC\n";

/// The skip prepared at the copy `copy`, stopping at its destination in `stop`, with `margin`,
/// over [`SKIP_TEXT`] closed and open: the padding and the pending skip's bytes, the same in
/// both. Skipping only; see [`prepare_counting`].
fn prepare(copy: Copyback, stop: StopLine, margin: u64) -> Option<(u64, SkipBytes)> {
    prepare_as(copy, stop, margin, false)
}

/// As [`prepare`], counting.
fn prepare_counting(copy: Copyback, stop: StopLine, margin: u64) -> Option<(u64, SkipBytes)> {
    prepare_as(copy, stop, margin, true)
}

fn prepare_as(
    copy: Copyback,
    stop: StopLine,
    margin: u64,
    counting: bool,
) -> Option<(u64, SkipBytes)> {
    let results = [true, false].map(|closed| {
        let mut tracker = CopybackTracker::new();
        tracker.start_stream(margin as u32, counting);
        if closed {
            feed_lines(&mut tracker, SKIP_TEXT);
        } else {
            feed_stream(&mut tracker, &SKIP_TEXT[..SKIP_TEXT.len() - 1]);
            assert!(tracker.lines.open_line.is_some());
        }
        tracker.copies.push_back(copy);
        let padding = tracker.prepare_skip(copy.destination, stop);
        let pending = padding.map(|padding| {
            let pending = tracker.pending.expect("a pending skip");
            assert_eq!(tracker.next_skip_start(), pending.start);
            assert_eq!(pending.start, copy.destination + padding);
            (padding, skip_bytes(pending))
        });
        if pending.is_none() {
            // The copy passed, the only one.
            assert_eq!(tracker.pending, None);
            assert_eq!(tracker.next_skip_start(), u64::MAX);
        }
        pending
    });
    assert_eq!(results[0], results[1]);
    results[0]
}

/// A pending skip's bytes: start, end, and how far back they repeat.
type SkipBytes = (u64, u64, u64);

fn skip_bytes(pending: PendingSkip) -> SkipBytes {
    (pending.start, pending.end, pending.offset)
}

fn pending(start: u64, end: u64, offset: u64) -> SkipBytes {
    (start, end, offset)
}

#[test]
fn a_skip_in_a_sequence_line_starts_at_the_source_and_keeps_the_margins() {
    // The source [5, 45): from the first line of `>r` into the first of `>s`.
    let whole = copy(100, 95, 40);
    let sequence = StopLine::Sequence { bases_before: true };
    assert_eq!(
        prepare(whole, sequence, 3),
        Some((3, pending(103, 137, 95)))
    );
    // The first base of a record: no k-mer reaches over the front.
    let first = StopLine::Sequence {
        bases_before: false,
    };
    assert_eq!(prepare(whole, first, 3), Some((0, pending(100, 137, 95))));
    // A margin over a line end goes on in the next line; at the end, one over the start of
    // `>s` ends the skip with `>r`.
    assert_eq!(
        prepare(whole, sequence, 12),
        Some((13, pending(113, 130, 95)))
    );
}

#[test]
fn a_skip_in_a_header_or_comment_line_starts_at_the_next_source_line() {
    let whole = copy(100, 95, 40);
    // The bytes up to the first line end belong to the header: the skip starts at the line
    // at 14, the record's first bases at the destination.
    assert_eq!(
        prepare(whole, StopLine::Header, 3),
        Some((9, pending(109, 137, 95)))
    );
    // In a comment the record goes on: the margin too, if it had bases.
    let comment = StopLine::Comment { bases_before: true };
    assert_eq!(
        prepare(whole, comment, 3),
        Some((12, pending(112, 137, 95)))
    );
    let first = StopLine::Comment {
        bases_before: false,
    };
    assert_eq!(prepare(whole, first, 3), Some((9, pending(109, 137, 95))));
    // A header in the copy, between the comment and the next source line, starts a record.
    // Counting, the margin goes on where the source does not start a record: the line at 14
    // goes on `>r` there; at 39, `>s` starts at both.
    assert_eq!(
        prepare_counting(whole, StopLine::Header, 3),
        Some((12, pending(112, 137, 95)))
    );
    assert_eq!(
        prepare_counting(copy(100, 70, 15), StopLine::Header, 3),
        Some((9, pending(109, 112, 70)))
    );
    let past_r = copy(100, 70, 15);
    assert_eq!(
        prepare(past_r, comment, 3),
        Some((9, pending(109, 112, 70)))
    );
}

#[test]
fn a_skip_starting_out_of_the_lines_takes_the_margin() {
    // The source [13, 45) starts at a byte of no line (the line end at 13), the stop in a
    // sequence line: the skip starts at the next line, after the margin, whatever came before.
    let first = StopLine::Sequence {
        bases_before: false,
    };
    assert_eq!(
        prepare(copy(100, 87, 32), first, 3),
        Some((4, pending(104, 129, 87)))
    );
}

#[test]
fn a_skip_ends_with_the_last_source_line_in_it_less_the_margin() {
    // The source [5, 37) ends in the header `>s`: cropped to the line at 25, less 3.
    let sequence = StopLine::Sequence { bases_before: true };
    assert_eq!(
        prepare(copy(100, 95, 32), sequence, 3),
        Some((3, pending(103, 127, 95)))
    );
    // The source [5, 41) ends 2 bases into `>s`, within the margin: the skip ends with `>r`.
    assert_eq!(
        prepare(copy(100, 95, 36), sequence, 3),
        Some((3, pending(103, 130, 95)))
    );
    // With exactly the margin's bases of `>s`, too: the skip ends right after a base.
    assert_eq!(
        prepare(copy(100, 95, 37), sequence, 3),
        Some((3, pending(103, 130, 95)))
    );
}

#[test]
fn nothing_is_skipped_when_the_margins_cover_the_copy() {
    let sequence = StopLine::Sequence { bases_before: true };
    // The source [5, 15): the margins of 5 leave nothing.
    assert_eq!(prepare(copy(100, 95, 10), sequence, 5), None);
    // The source [36, 38), in the header `>s`: no source line in it.
    assert_eq!(prepare(copy(100, 64, 2), sequence, 0), None);
    // No copy at all, or a stop past the copy's end: it is passed.
    let mut tracker = CopybackTracker::new();
    feed_lines(&mut tracker, SKIP_TEXT);
    assert_eq!(tracker.prepare_skip(100, sequence), None);
    tracker.copies.push_back(copy(100, 95, 10));
    assert_eq!(tracker.prepare_skip(110, sequence), None);
    assert!(tracker.copies.is_empty());
    // A stop inside it: from the stop, the source [10, 15), over the line end at 13.
    tracker.copies.push_back(copy(100, 95, 10));
    assert_eq!(tracker.prepare_skip(105, sequence), Some(0));
    assert_eq!(tracker.pending.map(skip_bytes), Some(pending(105, 110, 95)));
}

#[test]
fn a_skip_can_come_from_the_open_line() {
    // One unwrapped line from 3, open at the stop, 40.
    let mut text = b">r\n".to_vec();
    text.extend((0..37).map(|i| b"ACGT"[i % 4]));
    let mut tracker = CopybackTracker::new();
    tracker.start_stream(4, false);
    feed_stream(&mut tracker, &text);
    tracker.copies.push_back(copy(40, 30, 20));
    let sequence = StopLine::Sequence { bases_before: true };
    // The source [10, 30), in the open line up to the stop.
    assert_eq!(tracker.prepare_skip(40, sequence), Some(4));
    assert_eq!(tracker.pending.map(skip_bytes), Some(pending(44, 56, 30)));
    // At its start, the parser 4 bases further in the line: the line goes on over the skip.
    let skip = tracker.replay_skip(44, 41, true, None);
    assert_eq!(
        skip,
        Skip {
            bytes: 12,
            bases: 12
        }
    );
    assert_eq!(tracker.pending, None);
    let open = OpenLine {
        start: 3,
        bases: 0,
        continues: false,
    };
    assert_eq!(tracker.lines.open_line, Some(open));
    assert!(tracker.lines.marks.is_empty());
}

/// The parser, byte by byte, for the skip tests: its line events, and the sequences it keeps,
/// split at each byte that is not ACGT, at each header and at each skip. As in the parser's
/// masks, every `\r` and `\n` ends a line, a `\n` right after a `\r` going with it.
struct Sim {
    at: usize,
    bases: u64,
    record_has_line: bool,
    line: SimLine,
    sequences: Vec<Vec<u8>>,
    current: Vec<u8>,
    /// The sequence lines' bytes parsed, each at its base index (in a parse with no skips, all
    /// of them), and the base index of each record's first base.
    base_text: Vec<u8>,
    record_starts: Vec<u64>,
    /// The base 0 of the counting stream being parsed, after cuts: the tracker is told bases
    /// from it, `bases` stays the decoder stream's.
    base_offset: u64,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SimLine {
    Start,
    Sequence,
    Header,
    Comment,
}

impl Sim {
    fn new() -> Self {
        Self {
            at: 0,
            bases: 0,
            record_has_line: false,
            line: SimLine::Start,
            sequences: Vec::new(),
            current: Vec::new(),
            base_text: Vec::new(),
            record_starts: Vec::new(),
            base_offset: 0,
        }
    }

    fn end_sequence(&mut self) {
        if !self.current.is_empty() {
            self.sequences.push(std::mem::take(&mut self.current));
        }
    }

    /// Parses `text` up to `to`, or one byte past it, past the `\n` of a `\r\n` it splits.
    fn feed(&mut self, tracker: &mut CopybackTracker, text: &[u8], to: usize) {
        while self.at < to {
            let byte = text[self.at];
            match self.line {
                SimLine::Start => match byte {
                    b'>' => {
                        self.end_sequence();
                        self.record_has_line = false;
                        self.line = SimLine::Header;
                        self.at += 1;
                    }
                    b';' => {
                        self.line = SimLine::Comment;
                        self.at += 1;
                    }
                    _ => {
                        let continues = self.record_has_line;
                        if !continues {
                            self.record_starts.push(self.bases);
                        }
                        let bases = self.bases - self.base_offset;
                        tracker.on_sequence_line_start(self.at as u64, bases, continues);
                        self.record_has_line = true;
                        self.line = SimLine::Sequence;
                    }
                },
                SimLine::Sequence => {
                    if byte == b'\n' || byte == b'\r' {
                        tracker.on_sequence_line_end(self.at as u64, self.bases - self.base_offset);
                        self.line = SimLine::Start;
                        self.at += Self::line_end_bytes(text, self.at);
                    } else {
                        self.base_text.push(byte);
                        self.bases += 1;
                        if b"ACGT".contains(&byte) {
                            self.current.push(byte);
                        } else {
                            self.end_sequence();
                        }
                        self.at += 1;
                    }
                }
                SimLine::Header | SimLine::Comment => {
                    if byte == b'\n' || byte == b'\r' {
                        self.line = SimLine::Start;
                        self.at += Self::line_end_bytes(text, self.at);
                    } else {
                        self.at += 1;
                    }
                }
            }
        }
    }

    /// The bytes of the line end at `at`: 2 for a `\r\n`, else 1.
    fn line_end_bytes(text: &[u8], at: usize) -> usize {
        1 + (text[at] == b'\r' && text.get(at + 1) == Some(&b'\n')) as usize
    }

    /// The line it is in, `first` the byte it is at, as the parser tells the tracker.
    fn stop_line(&self, first: u8) -> StopLine {
        let bases_before = self.record_has_line;
        match self.line {
            SimLine::Sequence => StopLine::Sequence { bases_before: true },
            SimLine::Start => match first {
                b'>' => StopLine::Header,
                b';' => StopLine::Comment { bases_before },
                _ => StopLine::Sequence { bases_before },
            },
            SimLine::Header => StopLine::Header,
            SimLine::Comment => StopLine::Comment { bases_before },
        }
    }

    fn kmers(&self, k: usize) -> HashSet<Vec<u8>> {
        (self.sequences.iter())
            .flat_map(|sequence| sequence.windows(k).map(<[u8]>::to_vec))
            .collect()
    }
}

/// `text` parsed as one file of a stream with the copies `copies`, skipping what the tracker
/// lets it with `margin`: the parser, the tracker, the bytes skipped and the skips' records.
fn parse_with_skips(
    text: &[u8],
    copies: &[Copyback],
    margin: u64,
    counting: bool,
) -> (Sim, CopybackTracker, u64, Vec<CopyDestination>) {
    let (sim, tracker, skipped, destinations, _) =
        parse_with_cuts(text, copies, margin, counting, None);
    (sim, tracker, skipped, destinations)
}

/// The cuts of [`parse_with_cuts`]: the source floor each skip record was prepared with, as a
/// base of the decoder stream (0 before the first cut); how many cuts; and the stream offset of
/// the last cut's floor.
#[derive(Default)]
struct Cuts {
    floors: Vec<u64>,
    count: usize,
    last_floor_offset: u64,
}

/// As [`parse_with_skips`], with a cut, if `cuts` is `(every, carried)`, at every `every`th stop
/// at a copy's destination: a new counting stream starts there, its base 0 `carried` bases before
/// the front (or at the decoder stream's base 0), its sources at the stop or later. The skips'
/// records come back in the decoder stream's base coordinates.
fn parse_with_cuts(
    text: &[u8],
    copies: &[Copyback],
    margin: u64,
    counting: bool,
    cuts: Option<(usize, u64)>,
) -> (Sim, CopybackTracker, u64, Vec<CopyDestination>, Cuts) {
    let mut tracker = CopybackTracker::new();
    tracker.start_stream(margin as u32, counting);
    tracker.copies.extend(copies.iter().copied());
    // The window: the farthest a source lies back, so that the line marks are pruned; with
    // no capacity to start with, at the few marks of a short text too.
    let window = copies.iter().map(|copy| copy.offset as u64).max();
    tracker.set_lz_window(window.unwrap_or(0));
    tracker.lines.marks = VecDeque::new();
    let mut sim = Sim::new();
    let (mut skipped, mut destinations) = (0, Vec::new());
    let (mut cut, mut stops, mut floor) = (Cuts::default(), 0, 0);
    loop {
        let next = tracker.next_skip_start().min(text.len() as u64) as usize;
        sim.feed(&mut tracker, text, next);
        if sim.at >= text.len() {
            break;
        }
        let position = sim.at as u64;
        if tracker.pending.is_none() {
            stops += 1;
            if let Some((every, carried)) = cuts
                && stops % every == 0
            {
                let front = sim.bases - sim.base_offset;
                let origin = front.saturating_sub(carried);
                cut.count += 1;
                tracker.restart_counting_stream(&TrackerRestart {
                    origin,
                    front,
                    floor_offset: position,
                    generation: cut.count as u64,
                });
                floor = sim.bases;
                cut.last_floor_offset = position;
                sim.base_offset += origin;
            }
            let stop = sim.stop_line(text[sim.at]);
            tracker.prepare_skip(position, stop);
        } else {
            let continues = sim.record_has_line;
            let bases = sim.bases - sim.base_offset;
            let records = destinations.len();
            let skip = tracker.replay_skip(position, bases, continues, Some(&mut destinations));
            for record in &mut destinations[records..] {
                record.start_base += sim.base_offset;
                record.source_start_base += sim.base_offset;
                cut.floors.push(floor);
            }
            sim.end_sequence();
            sim.bases += skip.bases;
            sim.record_has_line = true;
            sim.line = SimLine::Sequence;
            sim.at += skip.bytes as usize;
            skipped += skip.bytes;
        }
    }
    sim.end_sequence();
    tracker.end_file(sim.bases - sim.base_offset);
    (sim, tracker, skipped, destinations, cut)
}

/// Each sequence line of the marks: start, bases, length, continues its record.
fn lines(tracker: &CopybackTracker) -> Vec<(u64, u64, u32, bool)> {
    let mut lines = Vec::new();
    for mark in &tracker.lines.marks {
        for line in 0..mark.count as u64 {
            let start = mark.offset() + line * mark.stride();
            let continues = line > 0 || mark.continues_record();
            lines.push((
                start,
                mark.bases + line * mark.len as u64,
                mark.len,
                continues,
            ));
        }
    }
    lines
}

/// Checks the parse of `text` with skips against the parse without: the same bases counted,
/// the same lines (the last ones, those not pruned), the same k-mers of `margin + 1` bases, and
/// records true to the full parse (see [`check_destination`]). Returns the bytes skipped, and
/// whether lines were pruned.
fn check_skips(text: &[u8], copies: &[Copyback], margin: u64, counting: bool) -> (u64, bool) {
    let (skipped, pruned, _) = check_skips_with_cuts(text, copies, margin, counting, None);
    (skipped, pruned)
}

/// As [`check_skips`], with the cuts of [`parse_with_cuts`]: besides, no skip takes its full
/// source, margins included, from before the floor it was prepared with, and the lines compared
/// are those past the last cut's floor (the line a cut falls in goes on from the cut). Returns
/// the cuts taken too.
fn check_skips_with_cuts(
    text: &[u8],
    copies: &[Copyback],
    margin: u64,
    counting: bool,
    cuts: Option<(usize, u64)>,
) -> (u64, bool, usize) {
    let (full, full_tracker, ..) = parse_with_skips(text, &[], margin, counting);
    let (sim, tracker, skipped, destinations, cut) =
        parse_with_cuts(text, copies, margin, counting, cuts);
    let context = || {
        let mode = if counting { "counting" } else { "skipping" };
        format!(
            "{} {copies:?} margin {margin} {mode} cuts {cuts:?}",
            text.escape_ascii()
        )
    };
    assert_eq!(sim.bases, full.bases, "the bases counted: {}", context());
    // The lines, not the marks: a line no sequence line follows right after takes the line end
    // of the mark before it, a guess, which can differ where it is replayed.
    let mut kept = lines(&tracker);
    for line in &mut kept {
        line.1 += sim.base_offset;
    }
    if cut.count > 0 {
        kept.retain(|line| line.0 > cut.last_floor_offset);
    }
    let all = lines(&full_tracker);
    assert!(
        all.ends_with(&kept),
        "the lines: {kept:?}, {all:?}: {}",
        context()
    );
    let k = margin as usize + 1;
    assert!(sim.kmers(k) == full.kmers(k), "the k-mers: {}", context());
    for (destination, &floor) in destinations.iter().zip(&cut.floors) {
        check_destination(&full, destination, margin, counting, &context);
        assert!(
            destination.source_start_base - destination.margin_before as u64 >= floor,
            "{destination:?}: a source before the floor {floor}: {}",
            context()
        );
    }
    (skipped, kept.len() < all.len(), cut.count)
}

/// Checks the record of a skip against the parse with no skips `full`: its margins are `margin`
/// or none; its full copy, margins included, repeats its full source base for base; at both,
/// each margin is in the record of the skipped base next to it; and `counting`, a margin is none
/// only at a record's start or end shared by both.
fn check_destination(
    full: &Sim,
    destination: &CopyDestination,
    margin: u64,
    counting: bool,
    context: &impl Fn() -> String,
) {
    let at = || format!("{destination:?}: {}", context());
    let (before, after) = (
        destination.margin_before as u64,
        destination.margin_after as u64,
    );
    let bases = destination.bases as u64;
    assert!(bases > 0, "an empty skip: {}", at());
    assert!(
        [0, margin].contains(&before) && [0, margin].contains(&after),
        "the margins: {}",
        at()
    );
    let full_copy =
        |start: u64| &full.base_text[(start - before) as usize..(start + bases + after) as usize];
    assert!(
        full_copy(destination.start_base) == full_copy(destination.source_start_base),
        "the full copy: {}",
        at()
    );
    // Whether the bases `from..=to` are all of one record.
    let one_record =
        |from: u64, to: u64| !(full.record_starts.iter()).any(|&r| from < r && r <= to);
    for start in [destination.start_base, destination.source_start_base] {
        assert!(
            one_record(start - before, start),
            "the margin before: {}",
            at()
        );
        assert!(
            one_record(start + bases - 1, start + bases - 1 + after),
            "the margin after: {}",
            at()
        );
        if counting && margin > 0 {
            let record_start = |base: u64| full.record_starts.contains(&base);
            assert!(
                before > 0 || record_start(start),
                "no margin before: {}",
                at()
            );
            assert!(
                after > 0 || record_start(start + bases),
                "no margin after: {}",
                at()
            );
        }
    }
}

#[test]
fn a_skip_replays_its_lines_as_parsed() {
    // A record `>t` at 61, a copy of all of `>r` and `>s` (from 3): their lines at 64.
    let mut text = SKIP_TEXT.to_vec();
    text.extend_from_slice(b">t\n");
    text.extend_from_within(3..61);
    let copies = [copy(64, 61, 58)];
    // From the first base, the record's first: no margin there; 3 bases at the end.
    let (sim, tracker, skipped, _) = parse_with_skips(&text, &copies, 3, false);
    assert_eq!(skipped, 54);
    assert_eq!(sim.bases, 100);
    assert_eq!(
        marks(&tracker),
        [
            (3, 0, 10, 3, 1, false),
            (39, 30, 10, 2, 1, false),
            (64, 50, 10, 3, 1, false),
            (100, 80, 10, 2, 1, false),
        ]
    );
    check_skips(&text, &copies, 3, false);
    check_skips(&text, &copies, 3, true);
}

#[test]
fn marks_a_window_behind_the_newest_line_are_dropped_as_far_as_probed() {
    let mut tracker = CopybackTracker::new();
    // Ten marks of a line of 5 bases, 10 bytes apart: each ends at 10 i + 5.
    for i in 0..10 {
        let mark = LineMark::line(10 * i, 5 * i, 5, false);
        tracker.lines.marks.push_back(mark);
    }
    // No window known: none dropped.
    tracker.lines.prune(120);
    assert_eq!(tracker.lines.marks.len(), 10);
    // Up to 70: marks 0 to 6 can go; probed 0, 1, 2, 4 and 8, dropped up to 4.
    tracker.set_lz_window(50);
    tracker.lines.prune(120);
    assert_eq!(tracker.lines.marks.len(), 5);
    assert_eq!(tracker.lines.marks[0].offset(), 50);
    // The first can not go: none dropped.
    tracker.lines.prune(100);
    assert_eq!(tracker.lines.marks.len(), 5);
    // Up to 90: all can go but the last; probed 0, 1, 2 and 4 (the last), dropped up to 2, one
    // that could go left.
    tracker.lines.prune(140);
    assert_eq!(tracker.lines.marks.len(), 2);
    assert_eq!(tracker.lines.marks[0].offset(), 80);
}

#[test]
fn random_skips_keep_the_lines_and_the_kmers() {
    let mut random = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move |n: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % n as u64) as usize
    };
    let (mut skipped, mut total, mut pruned) = (0, 0, 0);
    for _ in 0..3000 {
        // Mostly `\n` texts, some `\r\n`, and some with any line end, lone `\r` too.
        let ends: &[&[u8]] = match next(4) {
            0 => &[b"\r\n"],
            1 => &[b"\n", b"\r\n", b"\r"],
            _ => &[b"\n"],
        };
        let target = 50 + next(2000);
        let (mut text, mut copies) = (Vec::new(), Vec::new());
        while text.len() < target {
            let newline = ends[next(ends.len())];
            match next(10) {
                0 => {
                    text.push(b'>');
                    text.extend((0..next(6)).map(|_| b"ACGTNr"[next(6)]));
                    text.extend_from_slice(newline);
                }
                1 if next(4) == 0 => {
                    text.push(b';');
                    text.extend((0..next(4)).map(|_| b"ACGTc"[next(5)]));
                    text.extend_from_slice(newline);
                }
                1..=5 => {
                    let width = [0, 1, 3, 10, 30][next(5)];
                    for _ in 0..next(6) {
                        text.extend((0..width).map(|_| b"ACGTACGTACGTN"[next(13)]));
                        text.extend_from_slice(newline);
                    }
                }
                _ if !text.is_empty() => {
                    let offset = 1 + next(text.len());
                    let len = 1 + next(offset.min(400));
                    let source = text.len() - offset;
                    copies.push(copy(text.len() as u64, offset as u32, len as u32));
                    text.extend_from_within(source..source + len);
                }
                _ => {}
            }
        }
        let counting = next(2) == 0;
        let (bytes, any_pruned) = check_skips(&text, &copies, next(7) as u64, counting);
        skipped += bytes;
        total += text.len() as u64;
        pruned += any_pruned as u32;
    }
    // The marks are pruned too.
    assert!(pruned > 100, "{pruned} texts with marks pruned");
    // Skips do happen.
    assert!(skipped > total / 10, "{skipped} of {total} bytes skipped");
}

/// Random texts as [`random_skips_keep_the_lines_and_the_kmers`]'s, with copies anywhere back.
fn random_text(next: &mut impl FnMut(usize) -> usize) -> (Vec<u8>, Vec<Copyback>) {
    let ends: &[&[u8]] = match next(4) {
        0 => &[b"\r\n"],
        1 => &[b"\n", b"\r\n", b"\r"],
        _ => &[b"\n"],
    };
    let target = 50 + next(2000);
    let (mut text, mut copies) = (Vec::new(), Vec::new());
    while text.len() < target {
        let newline = ends[next(ends.len())];
        match next(10) {
            0 => {
                text.push(b'>');
                text.extend((0..next(6)).map(|_| b"ACGTNr"[next(6)]));
                text.extend_from_slice(newline);
            }
            1 if next(4) == 0 => {
                text.push(b';');
                text.extend((0..next(4)).map(|_| b"ACGTc"[next(5)]));
                text.extend_from_slice(newline);
            }
            1..=5 => {
                let width = [0, 1, 3, 10, 30][next(5)];
                for _ in 0..next(6) {
                    text.extend((0..width).map(|_| b"ACGTACGTACGTN"[next(13)]));
                    text.extend_from_slice(newline);
                }
            }
            _ if !text.is_empty() => {
                let offset = 1 + next(text.len());
                let len = 1 + next(offset.min(400));
                let source = text.len() - offset;
                copies.push(copy(text.len() as u64, offset as u32, len as u32));
                text.extend_from_within(source..source + len);
            }
            _ => {}
        }
    }
    (text, copies)
}

#[test]
fn random_skips_with_cuts_keep_the_kmers_and_their_sources_after_the_floor() {
    let mut random = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |n: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % n as u64) as usize
    };
    let (mut skipped, mut total, mut cuts) = (0, 0, 0);
    for _ in 0..3000 {
        let (text, copies) = random_text(&mut next);
        let counting = next(2) == 0;
        let every = 1 + next(4);
        let carried = next(40) as u64;
        let (bytes, _, cut) = check_skips_with_cuts(
            &text,
            &copies,
            next(7) as u64,
            counting,
            Some((every, carried)),
        );
        skipped += bytes;
        total += text.len() as u64;
        cuts += cut;
    }
    assert!(cuts > 3000, "{cuts} cuts");
    // Skips still happen after cuts.
    assert!(skipped > total / 50, "{skipped} of {total} bytes skipped");
}

/// A copy whose source starts at `floor` or later is skipped as with no floor; one whose source
/// lies before it is not skipped; one across it is skipped from the floor, as the copy starting
/// there.
#[test]
fn the_source_floor_keeps_trims_or_drops_a_copy() {
    // The source [5, 45) of a copy to 100, as in `prepare`'s cases.
    let with_floor = |copy: Copyback, floor: u64, counting: bool| {
        let mut tracker = CopybackTracker::new();
        tracker.start_stream(3, counting);
        feed_lines(&mut tracker, SKIP_TEXT);
        tracker.source_floor_offset = floor;
        tracker.copies.push_back(copy);
        let sequence = StopLine::Sequence { bases_before: true };
        let padding = tracker.prepare_skip(copy.destination, sequence);
        padding.map(|padding| (copy.destination + padding, tracker.pending.unwrap()))
    };
    for counting in [false, true] {
        let whole = copy(100, 95, 40);
        assert_eq!(
            with_floor(whole, 5, counting),
            with_floor(whole, 0, counting)
        );
        assert_eq!(with_floor(whole, 45, counting), None);
        assert_eq!(with_floor(whole, 60, counting), None);
        for floor in [6, 14, 20, 25, 30] {
            let trimmed = copy(100 + (floor - 5), 95, 40 - (floor - 5) as u32);
            let (start, pending) = with_floor(whole, floor, counting).expect("a skip");
            let expected =
                with_floor(trimmed, 0, counting).map(|(start, pending)| (start, pending));
            assert_eq!(Some((start, pending)), expected, "floor {floor}");
            assert!(pending.start - pending.offset >= floor + pending.margin_before as u64);
        }
        let stats = {
            let mut tracker = CopybackTracker::new();
            tracker.start_stream(3, counting);
            feed_lines(&mut tracker, SKIP_TEXT);
            tracker.source_floor_offset = 20;
            tracker.copies.push_back(whole);
            tracker.prepare_skip(100, StopLine::Sequence { bases_before: true });
            tracker.floor_stats()
        };
        assert_eq!(
            stats,
            FloorStats {
                copies_not_skipped: 0,
                copies_trimmed: 1,
                bytes_parsed: 15
            }
        );
    }
}

/// After a cut in the middle of a line, the line goes on from the cut in the new coordinates,
/// the older lines are gone, and the window and the file's end stay.
#[test]
fn a_restart_reopens_the_line_and_keeps_the_decoder_state() {
    let mut tracker = CopybackTracker::new();
    tracker.start_stream(3, true);
    tracker.set_lz_window(1000);
    tracker.start_file(Some(500));
    // `>r` closed, then 4 bases into the first line of `>s`, at 39.
    let bases = feed_stream(&mut tracker, &SKIP_TEXT[..43]);
    assert_eq!(bases, 34);
    tracker.restart_counting_stream(&TrackerRestart {
        origin: 30,
        front: 34,
        floor_offset: 43,
        generation: 1,
    });
    assert!(tracker.lines.marks.is_empty());
    let open = tracker.lines.open_line.expect("the open line");
    assert_eq!((open.start, open.bases, open.continues), (43, 4, true));
    assert_eq!((tracker.lines.window, tracker.file_end), (1000, 500));
    assert_eq!(tracker.restart_generation(), 1);
    // The line ends 6 bases on, at 49, in the new coordinates: no panic, one mark from the cut.
    tracker.on_sequence_line_end(49, 10);
    assert_eq!(marks(&tracker), vec![(43, 4, 6, 1, 0, true)]);
}

/// A case of `skip_cases.txt`, the examples the tracker's figures draw: see the file's header.
struct SkipCase {
    id: String,
    text: Vec<u8>,
    copy: Copyback,
    margin: u64,
    /// As the file writes them: the stop line, and the skip prepared skipping only and counting.
    stop: String,
    skip: String,
    count: String,
}

/// The cases of `skip_cases.txt`.
fn skip_cases() -> Vec<SkipCase> {
    let mut cases = Vec::new();
    let mut fields: Vec<(String, String)> = Vec::new();
    for line in include_str!("skip_cases.txt").lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if line == "end" {
            let field = |name: &str| {
                (fields.iter())
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.clone())
                    .unwrap_or_else(|| panic!("a case without `{name}`"))
            };
            let numbers: Vec<u64> = (field("copy").split(' '))
                .map(|number| number.parse().expect("a number"))
                .collect();
            cases.push(SkipCase {
                id: field("case"),
                text: field("text").replace("\\n", "\n").into_bytes(),
                copy: copy(numbers[0], numbers[1] as u32, numbers[2] as u32),
                margin: field("margin").parse().expect("a margin"),
                stop: field("stop"),
                skip: field("skip"),
                count: field("count"),
            });
            fields.clear();
            continue;
        }
        let (key, value) = line.split_once(' ').unwrap_or((line, ""));
        fields.push((key.to_owned(), value.to_owned()));
    }
    cases
}

/// The stop line as `skip_cases.txt` writes it.
fn stop_name(stop: StopLine) -> String {
    let before = |bases_before: bool| {
        if bases_before {
            "bases-before"
        } else {
            "no-bases-before"
        }
    };
    match stop {
        StopLine::Sequence { bases_before } => format!("sequence {}", before(bases_before)),
        StopLine::Comment { bases_before } => format!("comment {}", before(bases_before)),
        StopLine::Header => "header".to_owned(),
    }
}

/// The case `case` parsed as the parser does up to its copy's destination, and the skip the
/// tracker prepares there, `counting` or not, as `skip_cases.txt` writes them: the stop line,
/// and the padding, the skip's bytes and its margins, or `none`.
fn prepared(case: &SkipCase, counting: bool) -> (String, String) {
    let destination = case.copy.destination as usize;
    let (source, len) = (
        destination - case.copy.offset as usize,
        case.copy.len as usize,
    );
    assert!(case.copy.len <= case.copy.offset, "{}: not a copy", case.id);
    assert!(
        case.text[destination..destination + len] == case.text[source..source + len],
        "{}: the destination does not repeat the source",
        case.id
    );
    let mut tracker = CopybackTracker::new();
    tracker.start_stream(case.margin as u32, counting);
    tracker.copies.push_back(case.copy);
    let mut sim = Sim::new();
    sim.feed(&mut tracker, &case.text, destination);
    assert_eq!(sim.at, destination, "{}: the parser past the stop", case.id);
    let stop = sim.stop_line(case.text[destination]);
    let skip = match tracker.prepare_skip(destination as u64, stop) {
        None => "none".to_owned(),
        Some(padding) => {
            let pending = tracker.pending.expect("a pending skip");
            assert_eq!(pending.start, destination as u64 + padding);
            format!(
                "{padding} {} {} {} {}",
                pending.start, pending.end, pending.margin_before, pending.margin_after
            )
        }
    };
    (stop_name(stop), skip)
}

#[test]
fn the_documented_cases_prepare_the_skips_drawn() {
    let mut differing = Vec::new();
    let cases = skip_cases();
    for case in &cases {
        let (stop, skip) = prepared(case, false);
        let (_, count) = prepared(case, true);
        if (&stop, &skip, &count) != (&case.stop, &case.skip, &case.count) {
            differing.push(format!(
                "case {}\nstop {stop}\nskip {skip}\ncount {count}",
                case.id
            ));
        }
    }
    assert!(cases.len() >= 20, "{} cases", cases.len());
    assert!(
        differing.is_empty(),
        "cases of skip_cases.txt whose skips differ, as the code prepares them:\n{}",
        differing.join("\n")
    );
}
