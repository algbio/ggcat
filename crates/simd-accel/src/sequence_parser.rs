//! Parsing FASTA or FASTQ input a block of 64 bytes at a time, from the masks of
//! [`crate::masks`].

use crate::copyback_tracker::CopybackTracker;
#[cfg(target_arch = "aarch64")]
use crate::masks::Neon;
#[cfg(target_arch = "x86_64")]
use crate::masks::{Avx2, Ssse3};
use crate::masks::{Kernel, MaskKernel, Portable};
use crate::sequence_buffer::CopyDestination;
use crate::sequence_buffer::{CutReason, LzStreamLimits, SequenceBuffer, SequenceDescription};
pub use blocks::BLOCK_SIZE;
use blocks::BlockMasks;
pub(crate) use buffer::TrackerRestart;
use buffer::{BufferWriter, PacketStamps};
use state_machine::ParserState;
use utils::dna_sequence::DnaSequencesFileType;

mod blocks;
mod buffer;
mod state_machine;

/// What [`SequenceParser::new`] gives a buffer: room for this many bytes of packed bases, 4 M bases.
pub const DEFAULT_BASES_CAPACITY: usize = 1 << 20;
/// What [`SequenceParser::new`] gives a buffer: room for this many bytes of headers.
pub const DEFAULT_IDENT_CAPACITY: usize = 256 << 10;
/// A packet holding this many skipped copies' records is handed over at the next copy's stop:
/// so that a stream skipped almost whole still comes in packets of a bounded size. As the
/// records take none of the buffer's bases, this is also what bounds the records' capacity a
/// pooled buffer keeps when cleared; except with no copyback, where a record with bases cannot
/// be split at that stop and the buffer grows instead.
pub const MAX_PACKET_DESTINATIONS: usize = 4 << 10;

/// Parses FASTA or FASTQ input into sequences, a block of [`BLOCK_SIZE`] bytes at a time, and
/// hands them over a [`SequenceBuffer`] at a time.
///
/// The buffer goes to the caller's `exchange_buffer`, by value, when it is nearly full at the
/// end of a sequence (less than 1/16 of either capacity left), when it is full in the middle of
/// one (with a `copyback_size`), or at the end of the input. The parser goes on in its next
/// buffer, and keeps the one `exchange_buffer` gives back to go on in at the hand-over after.
///
/// The format is chosen by [`Self::reset`], before each input: FASTA until the first one.
pub struct SequenceParser {
    /// Fixed for the parser's life, and supported by this CPU.
    kernel: MaskKernel,
    /// The buffers being filled, with the current record's bookkeeping (see `buffer.rs`).
    writer: BufferWriter,
    state: ParserState,
    /// Whether the last block parsed ended with a `\r`: then a `\n` that starts the next block
    /// of the input is the rest of that line end, and skipped.
    last_block_ended_with_cr: bool,
    /// Whether the last slice [`Self::parse_data`] took was not a whole number of blocks: it
    /// must have been the input's last, as the block-wise copy of FASTQ sequences relies on.
    ended_short: bool,
    /// What its stops at the LZ copies need.
    stops: StopState,
}

/// What the parser's stops at the LZ copies need: where the record and the last skip are, and
/// the stream's margin. Kept up to date only in a tracked parse (see [`CopyStops::TRACKS`]).
struct StopState {
    /// Whether the current record has had a sequence line already: the next one continues it.
    /// Cleared at a header line and at a new input.
    record_has_line: bool,
    /// How many bases each copy's skip leaves to parse at each of its ends, for the k-mers
    /// over its edges: set by [`SequenceParser::start_stream`].
    copy_margin: u64,
    /// The stream offset the last skip ends at: the parser goes on from there, in the chunk
    /// the skip starts in or a later one.
    skip_end: u64,
}

/// How the LZ copies of the inputs are used, in the whole pipeline: chosen once for a run, from
/// its configuration, and handed to the readers with the parser's settings.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum LzMode {
    /// Not used: for every configuration not named below.
    #[default]
    Off,
    /// The copies are followed so that they can be skipped, with no multiplicity kept for their
    /// k-mers: only for an uncoloured graph, without k-mer counters, and with a cutoff (the
    /// minimum multiplicity) of 1.
    SkipOnly,
    /// The copies are followed so that they can be skipped with the multiplicities of their
    /// k-mers kept: each skipped copy counts once more the superkmers its source holds whole,
    /// and the parts of those crossing its ends. For an uncoloured graph, with k-mer counters
    /// or a cutoff above 1, and minimizers of at most `k - 2` bases.
    SkipAndCount,
}

impl LzMode {
    /// The mode of an assembler run: coloured or not, with k-mer counters or not, with cutoff
    /// `min_multiplicity`, k-mers of `k` bases and minimizers of `m`. Counting needs the
    /// superkmers' stream positions, which only the SIMD finder gives, for `k - m >= 2`.
    pub fn for_assembler(
        colored: bool,
        kmer_counters: bool,
        min_multiplicity: usize,
        k: usize,
        m: usize,
    ) -> Self {
        if colored {
            Self::Off
        } else if !kmer_counters && min_multiplicity == 1 {
            Self::SkipOnly
        } else if k >= m + 2 {
            Self::SkipAndCount
        } else {
            Self::Off
        }
    }

    /// How many bases a copy loses at each end, with k-mers of `k` bases and minimizers of `m`:
    /// the bases its destination still reads. With [`Self::SkipOnly`], `k - 1`: the destination
    /// reads again exactly the k-mers that straddle the copy's edges, which lie within `k - 1`
    /// bases of an edge, and a k-mer read twice changes nothing with a cutoff of 1. With
    /// [`Self::SkipAndCount`], `2k - m`: the k-mers of the superkmers lying wholly inside the
    /// copy's source are counted from there, and the destination reparses the rest, its own
    /// superkmers cut where the first and last whole source superkmer begin and end. A superkmer
    /// holds at most `k - m + 1` k-mers, so the first whole one starts at most `k - m` bases into
    /// the copy, and the destination must read through its first k-mer: `2k - m` bases. None
    /// otherwise.
    pub fn copy_margin(self, k: usize, m: usize) -> u32 {
        match self {
            Self::Off => 0,
            Self::SkipOnly => (k - 1) as u32,
            Self::SkipAndCount => (2 * k - m) as u32,
        }
    }
}

/// Where the parser is when it stops at a copy's destination, for [`CopyStops::prepare_skip`]:
/// the kind of line it is in, a line starting at the stop counted as that line; in a sequence or
/// a comment line, whether its record has bases before the stop.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum StopLine {
    Sequence { bases_before: bool },
    Comment { bases_before: bool },
    Header,
}

/// What the parser skips at a stop, see [`CopyStops::replay_skip`]: `bytes` bytes of the
/// stream, which hold `bases` bases.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Skip {
    pub(crate) bytes: u64,
    pub(crate) bases: u64,
}

/// What the parser tells a tracker of the lines it parses, and asks it at its stops, in a stream
/// with LZ copies: [`CopybackTracker`] follows the copies, [`NoStops`] stands for none. The
/// parser's block loop and state machine are compiled for each, the checks of a tracker that
/// never stops the parser compiled out.
pub(crate) trait CopyStops {
    /// Whether the tracker can stop the parser: if not, the block loop and the state machine
    /// neither ask it where to stop nor tell it of the lines.
    const TRACKS: bool;

    /// Where the parser stops next, as a stream offset: `u64::MAX` for nowhere.
    fn next_skip_start(&self) -> u64;

    /// A FASTA sequence line starts at stream offset `offset`, its first base the stream's base
    /// `bases`, in the record of the sequence line before it if `continues`.
    fn on_sequence_line_start(&mut self, offset: u64, bases: u64, continues: bool);

    /// The FASTA sequence line the parser is in ends at stream offset `newline`, its line end,
    /// after the stream's base `bases`.
    fn on_sequence_line_end(&mut self, newline: u64, bases: u64);

    /// Whether a skip is prepared: the parser's next stop is its start, not a copy's
    /// destination.
    fn has_pending_skip(&self) -> bool;

    /// At a copy's destination, stream offset `position`, in the line `stop`: prepares the
    /// copy's skip, if any, with the stream's margins, and returns how far ahead it starts.
    fn prepare_skip(&mut self, position: u64, stop: StopLine) -> Option<u64>;

    /// Drops the skip prepared, its copy parsed whole instead: the parser's next stop is the
    /// next copy's destination. For a skip whose region does not fit a packet (see
    /// [`SequenceParser::keep_skip_in_packet`]).
    fn cancel_skip(&mut self);

    /// At the prepared skip's start, stream offset `position`, the stream's base `bases` next:
    /// replays the skipped lines, the skip's record going to `destinations`, and returns the
    /// bytes and the bases skipped.
    fn replay_skip(
        &mut self,
        position: u64,
        bases: u64,
        continues: bool,
        destinations: Option<&mut Vec<CopyDestination>>,
    ) -> Skip;

    /// A cut ended the counting stream and started the next one in the same decoder stream (see
    /// [`TrackerRestart`]): the tracker's base coordinates go to the new one's, and no skip takes
    /// its source before the floor. Given by [`SequenceParser::sync_tracker`] before the tracker
    /// is next told of a base or asked for a skip.
    fn restart_counting_stream(&mut self, restart: &TrackerRestart);

    /// The cuts of the decoder stream given so far by [`Self::restart_counting_stream`]: checked
    /// against the writer's in debug builds, so that no call telling a base misses a cut.
    fn restart_generation(&self) -> u64;
}

/// The tracker of an input with no LZ copies: it never stops the parser. Of no size, so that an
/// untracked parse makes nothing.
pub(crate) struct NoStops;

impl CopyStops for NoStops {
    const TRACKS: bool = false;

    #[inline(always)]
    fn next_skip_start(&self) -> u64 {
        u64::MAX
    }

    #[inline(always)]
    fn on_sequence_line_start(&mut self, _offset: u64, _bases: u64, _continues: bool) {}

    #[inline(always)]
    fn on_sequence_line_end(&mut self, _newline: u64, _bases: u64) {}

    fn has_pending_skip(&self) -> bool {
        false
    }

    fn prepare_skip(&mut self, _position: u64, _stop: StopLine) -> Option<u64> {
        unreachable!("a stop with no LZ copies")
    }

    fn cancel_skip(&mut self) {
        unreachable!("a stop with no LZ copies")
    }

    fn replay_skip(
        &mut self,
        _position: u64,
        _bases: u64,
        _continues: bool,
        _destinations: Option<&mut Vec<CopyDestination>>,
    ) -> Skip {
        unreachable!("a stop with no LZ copies")
    }

    fn restart_counting_stream(&mut self, _restart: &TrackerRestart) {
        unreachable!("a cut with no LZ copies")
    }

    fn restart_generation(&self) -> u64 {
        0
    }
}

/// Streams with LZ copies: their setup, and the parser's stops and skips.
impl SequenceParser {
    /// A new decoder stream with LZ copies starts: its bases are counted from 0, and each copy's
    /// skip leaves `copy_margin` bases to parse at each of its ends (see
    /// [`crate::sequence_parser::LzMode::copy_margin`]). With `counted`, the copies are counted:
    /// the buffers of its tracked inputs are the packets of the counting stream of that id,
    /// stamped (see [`SequenceBuffer::lz_packet`]), and [`Self::send_stream_end`] ends them. Past
    /// `limits`, the writer cuts the counting stream and the decoder stream goes on in a new one,
    /// with a new id and its own base coordinates.
    pub fn start_stream(&mut self, copy_margin: u32, counted: Option<u64>, limits: LzStreamLimits) {
        debug_assert!(
            self.writer.packets.is_none(),
            "a stream started before the last ended"
        );
        self.writer.front_base = 0;
        self.writer.packets =
            counted.map(|stream| PacketStamps::new(stream, copy_margin as u64, limits));
        self.writer.pending_tracker_restart = None;
        self.writer.restart_generation = 0;
        self.stops.copy_margin = copy_margin as u64;
        self.stops.skip_end = 0;
    }

    /// Gives the tracker the cut the writer took since it last told it of a base, if any (see
    /// [`CopyStops::restart_counting_stream`]). Called before every call telling the tracker a
    /// base or asking it for a skip.
    #[inline(always)]
    pub(super) fn sync_tracker<T: CopyStops>(&mut self, tracker: &mut T) {
        if T::TRACKS {
            if let Some(restart) = self.writer.pending_tracker_restart.take() {
                tracker.restart_counting_stream(&restart);
            }
            debug_assert_eq!(
                tracker.restart_generation(),
                self.writer.restart_generation,
                "the tracker missed a cut"
            );
        }
    }

    /// The tracked file being read ends: the tracker ends the line it ends in, if any, at the
    /// front (see [`CopybackTracker::end_file`]), any cut given first.
    pub fn end_tracked_file(&mut self, tracker: &mut CopybackTracker) {
        self.sync_tracker(tracker);
        tracker.end_file(self.writer.front_base);
    }

    /// The cuts taken in the decoder stream so far, soft then hard.
    pub fn lz_stream_cuts(&self) -> [u64; 2] {
        self.writer.cuts()
    }

    /// The base index of the stream's next base, see [`Self::start_stream`].
    pub fn stream_bases(&self) -> u64 {
        self.writer.front_base
    }

    /// The line the parser is in at a stop, `first` the byte there, see [`StopLine`]: at a line
    /// start, the line it starts, by that byte.
    #[inline(always)]
    fn stop_line(&self, first: u8) -> StopLine {
        let bases_before = self.stops.record_has_line;
        match self.state {
            ParserState::FastaSequence | ParserState::FastaWrapped => {
                StopLine::Sequence { bases_before: true }
            }
            ParserState::FastaLineStart { .. } => match first {
                b'>' => StopLine::Header,
                b';' => StopLine::Comment { bases_before },
                _ => StopLine::Sequence { bases_before },
            },
            ParserState::FastaComment { .. } => StopLine::Comment { bases_before },
            ParserState::FastaHeader => StopLine::Header,
            state => unreachable!("{state:?}: only FASTA is tracked"),
        }
    }

    /// Stops at stream offset `position`, the byte there `first`, and returns where to go on.
    /// At a copy's destination, the tracker prepares its skip, if any, and the parser goes on
    /// from the stop: a record copied a block at a time goes on shifted, as it cannot in the
    /// block it was cut in. At a skip's start, the tracker skips it: the record ends there, as
    /// the bases past the skip do not follow those before, and the parser goes on in a
    /// sequence line where the skip ends, its record's first, with the skipped bases counted.
    #[inline(always)]
    fn stop_at<T: CopyStops>(
        &mut self,
        position: u64,
        first: u8,
        tracker: &mut T,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) -> u64 {
        // A stop comes only in a tracked input: its packets are stamped if its copies are counted.
        let counting = self.writer.stamps_packets();
        if !tracker.has_pending_skip() {
            if counting && let Some(reason) = self.writer.stop_cut_due() {
                // Before the skip is prepared, so that it is prepared in the new counting stream,
                // from its sources only.
                self.cut_at_stop(reason, exchange_buffer);
            }
            self.sync_tracker(tracker);
            let stop = self.stop_line(first);
            let padding = tracker.prepare_skip(position, stop);
            if self.state == ParserState::FastaSequence {
                self.writer.start_shifting();
                self.state = ParserState::FastaWrapped;
            }
            if let Some(padding) = padding
                && counting
            {
                self.keep_skip_in_packet(padding, tracker, exchange_buffer);
            }
            return position;
        }
        debug_assert!(
            matches!(
                self.state,
                ParserState::FastaSequence
                    | ParserState::FastaWrapped
                    | ParserState::FastaLineStart { .. }
            ),
            "{:?}: a skip starting out of a sequence line",
            self.state
        );
        self.sync_tracker(tracker);
        let skip = tracker.replay_skip(
            position,
            self.writer.front_base,
            self.stops.record_has_line,
            counting.then_some(&mut self.writer.buffer.copy_destinations),
        );
        self.writer.end_record(exchange_buffer);
        let front = self.writer.front_base;
        self.writer.front_base += skip.bases;
        self.writer.unhanded_bases += skip.bases;
        if let Some(packets) = &mut self.writer.packets {
            let front_after = self.writer.front_base;
            (packets.source_range_builder).advance_over_skip(
                position,
                position + skip.bytes,
                front,
                front_after,
            );
        }
        if counting {
            // Its end margin, the last of its region, in the packet too.
            let after = (self.writer.buffer.copy_destinations.last())
                .map_or(0, |destination| destination.margin_after as u64);
            let front = self.writer.front_base;
            let packets = self.writer.packets.as_mut().expect("stamped packets");
            packets.no_cut_before = front + after;
        }
        self.stops.record_has_line = true;
        self.state = ParserState::FastaSequence;
        self.stops.skip_end = position + skip.bytes;
        self.stops.skip_end
    }
}

/// Streams whose LZ copies are counted: their buffers are packets, see [`Self::start_stream`].
impl SequenceParser {
    /// The stream's LZ window is at least `window` bytes: its packets carry the largest given.
    pub fn set_lz_window(&mut self, window: u64) {
        if let Some(packets) = &mut self.writer.packets {
            packets.window = packets.window.max(window);
        }
    }

    /// The stream ends, all its inputs finished: with counted copies, its end marker goes to
    /// `exchange_buffer`, an empty packet.
    pub fn send_stream_end(
        &mut self,
        mut exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        self.writer.send_stream_end(&mut exchange_buffer);
    }

    /// With stamped packets, keeps the region of a skip prepared `padding` bytes ahead, from the
    /// stop to its end margin, in one packet: the buffer is handed over at the stop if it might
    /// not take the region's bases with no hand-over (a block copied whole per 64 bases, and the
    /// blocks cut at its ends), or if it holds [`MAX_PACKET_DESTINATIONS`] skips' records; then
    /// no hand-over comes before the end margin is parsed. A region the buffer still cannot take
    /// (a copy the source floor trimmed, its front parsed, as long as the copy) is not kept: the
    /// skip is cancelled, its copy parsed.
    #[cold]
    fn keep_skip_in_packet<T: CopyStops>(
        &mut self,
        padding: u64,
        tracker: &mut T,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let bases = (padding + self.stops.copy_margin) as usize;
        let needed = (bases.div_ceil(BLOCK_SIZE) + 4) * (BLOCK_SIZE / 4);
        if self.writer.room_bytes() < needed
            || self.writer.buffer.copy_destinations.len() >= MAX_PACKET_DESTINATIONS
        {
            let shifted = self.is_shifted();
            // The skip is prepared in the counting stream being stamped: no cut here.
            self.writer.cuts_blocked = true;
            self.writer.hand_over_at_stop(shifted, exchange_buffer);
            self.writer.cuts_blocked = false;
        }
        if self.writer.room_bytes() < needed {
            tracker.cancel_skip();
            return;
        }
        let packets = self.writer.packets.as_mut().expect("stamped packets");
        packets.no_cut_before = u64::MAX;
    }

    /// Whether the record's bases so far are appended shifted, after
    /// [`BufferWriter::start_shifting`]: in a wrapped FASTA record.
    fn is_shifted(&self) -> bool {
        matches!(
            self.state,
            ParserState::FastaWrapped
                | ParserState::FastaLineStart { wrapped: true }
                | ParserState::FastaComment { wrapped: true }
        )
    }

    /// Cuts the counting stream at a stop, for `reason`, before its skip is prepared: in a
    /// record's first line, the record's bases switch to shifted first, as the stop does anyway,
    /// so that the hand-over splits it as one at a prepared skip does.
    #[cold]
    fn cut_at_stop(
        &mut self,
        reason: CutReason,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if self.state == ParserState::FastaSequence {
            self.writer.start_shifting();
            self.state = ParserState::FastaWrapped;
        }
        let shifted = self.is_shifted();
        self.writer.cut_at_stop(reason, shifted, exchange_buffer);
    }
}

/// How to set up a [`SequenceParser`], for code that makes one for each input: the arguments of
/// [`SequenceParser::with_kernel`], and whether to call [`SequenceParser::with_record_indices`];
/// and how the readers that feed it use the LZ copies of their inputs, the last three fields,
/// of which the other two are ignored with [`LzMode::Off`].
#[derive(Copy, Clone, Debug)]
pub struct ParserSettings {
    pub keep_ident: bool,
    pub copyback_size: Option<usize>,
    pub min_seqlen: usize,
    pub record_indices: bool,
    pub bases_capacity: usize,
    pub ident_capacity: usize,
    pub lz_mode: LzMode,
    /// The shortest copy followed, in bytes, newlines included: lz_copyback's soft threshold.
    pub copybacks_min_len: u32,
    /// How many bases each copy loses at each end: see [`LzMode::copy_margin`].
    pub copy_margin: u32,
    /// The lanes of the SIMD minimizer finder whose starts each packet of a counted stream
    /// places, none with 0: see [`SequenceParser::with_packet_lane_count`].
    pub packet_lane_count: usize,
    /// When a counted decoder stream is cut into counting streams: see
    /// [`SequenceParser::start_stream`].
    pub lz_stream_limits: LzStreamLimits,
}

impl ParserSettings {
    /// The most bases a packet holds: a buffer's room, [`Self::bases_capacity`] bytes and two
    /// blocks, 4 bases a byte, doubled as a margin. None with no copyback: a record too long for
    /// the buffer is not split, it grows the buffer.
    pub fn max_packet_bases(&self) -> Option<u64> {
        let room_bytes = self.bases_capacity + 2 * (BLOCK_SIZE / 4);
        self.copyback_size.map(|_| 2 * 4 * room_bytes as u64)
    }

    /// A parser of these settings on `kernel`, which this CPU has to support.
    pub fn parser(&self, kernel: MaskKernel) -> SequenceParser {
        let parser = SequenceParser::with_kernel(
            kernel,
            self.keep_ident,
            self.copyback_size,
            self.min_seqlen,
            self.bases_capacity,
            self.ident_capacity,
        );
        let parser = parser.with_packet_lane_count(self.packet_lane_count);
        if self.record_indices {
            parser.with_record_indices()
        } else {
            parser
        }
    }
}

impl SequenceParser {
    /// A parser on the fastest kernel this CPU runs, keeping the headers or not, splitting the
    /// sequences too long for its buffer with `copyback_size` bases repeated, or not at all, and
    /// dropping those shorter than `min_seqlen`; its buffer is [`DEFAULT_BASES_CAPACITY`] and
    /// [`DEFAULT_IDENT_CAPACITY`] bytes.
    pub fn new(keep_ident: bool, copyback_size: Option<usize>, min_seqlen: usize) -> Self {
        Self::with_kernel(
            MaskKernel::detect(),
            keep_ident,
            copyback_size,
            min_seqlen,
            DEFAULT_BASES_CAPACITY,
            DEFAULT_IDENT_CAPACITY,
        )
    }

    /// A parser on `kernel`, which this CPU has to support, with a buffer of `bases_capacity`
    /// bytes of packed bases and `ident_capacity` bytes of headers; otherwise as [`Self::new`].
    ///
    /// # Panics
    ///
    /// If the bases carried over at a split (the copyback, or a sequence too short to be split),
    /// and two blocks, would take more than half the buffer: it could then never empty.
    pub fn with_kernel(
        kernel: MaskKernel,
        keep_ident: bool,
        copyback_size: Option<usize>,
        min_seqlen: usize,
        bases_capacity: usize,
        ident_capacity: usize,
    ) -> Self {
        assert!(kernel.is_supported(), "{kernel:?} is not supported here");
        if let Some(copyback) = copyback_size {
            let carried = copyback.max(min_seqlen);
            assert!(
                carried.div_ceil(4) + 2 * BLOCK_SIZE / 4 <= bases_capacity / 2,
                "a copyback of {copyback} bases does not fit twice in {bases_capacity} bytes"
            );
        }
        let format = DnaSequencesFileType::FASTA;
        let min_length = min_seqlen.max(1);
        let mut parser = Self {
            kernel,
            writer: BufferWriter::new(
                keep_ident,
                copyback_size,
                min_length,
                bases_capacity,
                ident_capacity,
            ),
            state: ParserState::start(format),
            last_block_ended_with_cr: false,
            ended_short: false,
            stops: StopState {
                record_has_line: false,
                copy_margin: 0,
                skip_end: 0,
            },
        };
        parser.reset(format);
        parser
    }

    /// The parser, with the index of its record for each sequence it hands over: in the
    /// buffer's `record_indices`, which stays empty otherwise. A record's index is its place
    /// among those [`Self::records`] counts; all the sequences of one record share it, and a
    /// record that kept none leaves its index unused.
    pub fn with_record_indices(mut self) -> Self {
        self.writer.record_indices = true;
        self
    }

    /// The same parser, placing the starts of `lane_count` lanes of the SIMD minimizer finder on
    /// each packet of a stream whose copies are counted (see
    /// [`SequenceBuffer::lane_starts_in_buffer`]); none with 0.
    pub fn with_packet_lane_count(mut self, lane_count: usize) -> Self {
        self.writer.packet_lane_count = lane_count;
        self
    }

    /// How many records the parser has read since it was made, across [`Self::reset`], so that
    /// the files of an archive are counted as one input: every record whose header line ended,
    /// those with no sequence kept included, and in FASTA the lines before the first header,
    /// if they have sequence bytes. A header cut by the end of its input does not count.
    pub fn records(&self) -> u64 {
        self.writer.records
    }

    pub fn kernel(&self) -> MaskKernel {
        self.kernel
    }

    /// Forgets the input parsed so far, what the buffer holds included, to start a new one of
    /// `format`, FASTA or FASTQ. A stream with LZ copies, its base count and its packets'
    /// stamps, are left alone: they last across the files of the stream.
    pub fn reset(&mut self, format: DnaSequencesFileType) {
        self.restart(format, ParserState::start(format));
    }

    /// As [`Self::reset`], for an input of records that all come whole through
    /// [`Self::process_memory_record`]: of any format, GFA included, as `format` only marks the buffers.
    pub fn reset_for_records(&mut self, format: DnaSequencesFileType) {
        self.restart(format, ParserState::FastaLineStart { wrapped: false });
    }

    /// Takes the next bytes of the input: a whole number of [`BLOCK_SIZE`] blocks, as io's
    /// `GenericBinaryReader` with a buffer size that is a multiple of it hands them out, with
    /// only the last slice of the input shorter.
    ///
    /// `exchange_buffer` is called at each hand-over: it takes the full buffer, by value, its
    /// sequences' bases already packed two bits each, which `.into()` turns into io's
    /// `CompressedRead`, and gives back an empty buffer for the parser to fill later: one it is
    /// done with, or [`SequenceBuffer::new`]. See [`SequenceBuffer`].
    ///
    /// The kernel costs one branch per call, always taken the same way: the blocks themselves
    /// run in a loop compiled for it, which inlines it. Larger slices make that branch rarer.
    ///
    /// # Panics
    ///
    /// If the previous slice since [`Self::reset`] was not a whole number of blocks.
    pub fn parse_data(
        &mut self,
        data: &[u8],
        exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // No copy to follow: nothing stops the parser.
        self.parse_with_kernel(data, 0, &mut NoStops, exchange_buffer);
    }

    /// As [`Self::parse_data`], for the FASTA bytes of a stream with LZ copies: `data` starts
    /// at stream offset `offset`, and `tracker` follows the sources of the copies through the
    /// blocks as they are parsed, told where each sequence line starts and ends, see
    /// [`CopybackTracker`], which stops the parser at each copy and skips what it can. Each
    /// block costs a compare more and each sequence line two calls. With counted copies (see
    /// [`Self::start_stream`]), the buffers handed over are the stream's packets.
    pub fn parse_data_tracked(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut CopybackTracker,
        mut exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        self.writer.tracked_input = true;
        // The sources of the chunk's copies, known before its bytes are parsed.
        let sources = tracker.source_events_mut();
        match &mut self.writer.packets {
            Some(packets) => packets.source_range_builder.push_source_events(sources),
            None => sources.clear(),
        }
        self.parse_with_kernel(data, offset, tracker, &mut exchange_buffer);
    }

    /// Adds a record held in memory, of header `ident` and bases `bases`, which hold no line end,
    /// neither `\n` nor `\r`: as a FASTA record on one line, split at its bytes that are not ACGT
    /// and handed over as [`Self::parse_data`] does, into a buffer of the format of the last
    /// [`Self::reset_for_records`] or [`Self::reset`].
    /// For inputs that come a sequence at a time rather than as a file; not to be mixed with
    /// [`Self::parse_data`] before [`Self::finish`].
    pub fn process_memory_record(
        &mut self,
        ident: &[u8],
        bases: &[u8],
        mut exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        self.writer.append_header(ident);
        self.writer.count_record();
        self.state = ParserState::FastaSequence;
        self.last_block_ended_with_cr = false;
        self.parse_data(bases, &mut exchange_buffer);
        self.writer.end_record(&mut exchange_buffer);
        self.state = ParserState::FastaLineStart { wrapped: false };
        self.ended_short = false;
    }

    /// Ends the input: ends the record still open, if any, and hands the buffer over to
    /// `exchange_buffer`, unless it holds no sequence. The blocks alone cannot tell where the input
    /// ends: one a whole number of blocks long has no shorter last one.
    ///
    /// Only a sequence state can end with a record to add: a FASTA record's last line, or a
    /// FASTQ sequence line cut by the end of the input before its line end. Elsewhere the record
    /// either was added already or has no bases yet, and only its header is dropped.
    pub fn finish(&mut self, mut exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer) {
        self.end_input(&mut exchange_buffer);
    }
}

#[cfg(test)]
#[path = "../../../dev/simd-accel/sequence_parser/tests.rs"]
mod tests;
