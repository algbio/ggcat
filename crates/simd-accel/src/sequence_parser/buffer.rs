//! The buffer side of [`SequenceParser`]: [`BufferWriter`] owns the buffer being filled and the
//! next one, writes the records' headers and bases into them, splits each record into sequences
//! at its bytes that are not ACGT, splits a record too long for a buffer, and hands the buffers
//! over. The state machine tells it what it parsed; it knows nothing of the parser's states.
//!
//! With counted LZ copies, the buffers handed over are the packets of their stream: see
//! [`PacketStamps`].

use super::*;
use crate::copyback_tracker::sources::SourceRangeBuilder;
use crate::sequence_buffer::{
    CutReason, LzPacketInfo, LzStreamCounts, LzStreamFeedback, LzStreamLimits, StreamCut,
    next_lz_stream_id,
};
use std::sync::Arc;

/// What the writer keeps to stamp the packets of a stream with LZ copies being counted: each
/// buffer of a tracked input, handed over, gets its [`LzPacketInfo`] and the base coordinate of
/// each of its sequences; the stream ends with a marker, see [`BufferWriter::send_stream_end`].
///
/// The stream stamped is a counting stream: past its limits ([`LzStreamLimits`]) the writer cuts
/// it at a hand-over and the decoder stream goes on in a new one, see
/// [`BufferWriter::complete_cut`].
pub(super) struct PacketStamps {
    /// The counting stream, unique in the process: once a cut started a new one, the one its
    /// first packet takes, see `awaiting_id`.
    stream: u64,
    /// Whether a cut ended `stream` and the next counting stream has no id yet: its first stamp
    /// takes one, so that one with no packet before the decoder stream ends is never made.
    awaiting_id: bool,
    /// On the first packet of a counting stream a cut started, what it carries.
    next_cut: Option<StreamCut>,
    /// The current counting stream's base 0, as a base of the decoder stream.
    origin_base: u64,
    /// When to cut, and the current counting stream's packets so far: the bases of their
    /// sequences and their copies (its span is the front, see [`BufferWriter::stop_cut_due`]),
    /// and its queue as fed back, which its packets share.
    limits: LzStreamLimits,
    parsed_bases: u64,
    copies: u64,
    feedback: Arc<LzStreamFeedback>,
    /// The cuts taken in the decoder stream, soft then hard.
    pub(super) cuts: [u64; 2],
    /// The next packet's index among the stream's.
    next_packet: u64,
    /// Where the next packet's base range starts: the last hand-over's front.
    cut: u64,
    /// The stream's LZ window, the largest given so far.
    pub(super) window: u64,
    /// No hand-over before the front reaches this base: a skip's region, from the stop before
    /// it to its end margin, stays in one packet. Checked in debug builds.
    pub(super) no_cut_before: u64,
    /// The bases of a copy's margin, which no lane's edge may cut: see
    /// [`SequenceBuffer::compute_lane_starts`].
    copy_margin: u64,
    /// The copies' sources, turned into each packet's source ranges as the parser passes them:
    /// see [`SequenceBuffer::source_base_ranges`].
    pub(super) source_range_builder: SourceRangeBuilder,
}

impl PacketStamps {
    /// The stamps of the stream `stream`, from its first packet, its copies' margins `copy_margin`
    /// bases, cut past `limits`.
    pub(super) fn new(stream: u64, copy_margin: u64, limits: LzStreamLimits) -> Self {
        Self {
            stream,
            awaiting_id: false,
            next_cut: None,
            origin_base: 0,
            limits,
            parsed_bases: 0,
            copies: 0,
            feedback: Arc::default(),
            cuts: [0; 2],
            next_packet: 0,
            cut: 0,
            window: 0,
            no_cut_before: 0,
            copy_margin,
            source_range_builder: SourceRangeBuilder::new(),
        }
    }

    /// The stamp of the stream's next packet, its base range from the last cut to the base
    /// `front`, where the next one's starts: the stream's end marker if `stream_end`.
    fn stamp(&mut self, front: u64, stream_end: bool) -> LzPacketInfo {
        if self.awaiting_id {
            self.stream = next_lz_stream_id();
            self.awaiting_id = false;
        }
        let info = LzPacketInfo {
            stream: self.stream,
            packet: self.next_packet,
            base_range: self.cut..front,
            stream_end,
            window: self.window,
            cut: self.next_cut.take(),
            feedback: Some(self.feedback.clone()),
            arena_charge: 0,
        };
        self.next_packet += 1;
        self.cut = front;
        info
    }

    /// Counts the packet `buffer`, stamped, in the current counting stream, for its limits: its
    /// arena's worst case charged to the feedback, the charge on its stamp.
    fn count_packet(&mut self, buffer: &mut SequenceBuffer) {
        let bases: usize = buffer.sequences.iter().map(|seq| seq.bases_len).sum();
        self.parsed_bases += bases as u64;
        self.copies += buffer.copy_destinations.len() as u64;
        let stamp = buffer.lz.as_mut().expect("a packet counted unstamped");
        stamp.arena_charge = self.feedback.charge(bases as u64);
    }

    /// Whether the current counting stream, spanning `span` bases, is to be cut, and for which
    /// limit: a soft one only once it spans the windows [`LzStreamLimits::soft_min_windows`]
    /// asks (bases taken for bytes: the window counts the newlines and headers too).
    fn cut_due(&self, span: u64) -> Option<CutReason> {
        let limits = &self.limits;
        let (arena_bound, arena_bytes, runs) = self.feedback.load();
        let counts = LzStreamCounts {
            copies: self.copies,
            parsed_bases: self.parsed_bases,
            span_bases: span,
            arena_bound,
            arena_bytes,
            queue_elements: self.copies + runs,
        };
        if counts.reaches(&limits.hard) {
            Some(CutReason::Hard)
        } else if counts.reaches(&limits.soft)
            && span >= limits.soft_min_windows.saturating_mul(self.window)
        {
            Some(CutReason::Soft)
        } else {
            None
        }
    }

    /// The current counting stream ends, cut for `reason`, the next one's base 0 at its base
    /// `origin`: the stamps start the next one, its id taken at its first stamp.
    fn restart(&mut self, reason: CutReason, origin: u64) {
        self.origin_base += origin;
        self.next_cut = Some(StreamCut {
            previous_stream: self.stream,
            origin_base: self.origin_base,
            reason,
        });
        self.awaiting_id = true;
        self.next_packet = 0;
        self.cut = 0;
        self.parsed_bases = 0;
        self.copies = 0;
        self.feedback = Arc::default();
        self.no_cut_before = self.no_cut_before.saturating_sub(origin);
        self.cuts[reason as usize] += 1;
    }
}

/// What a cut leaves for the tracker, applied before the parser next tells it of a base or asks
/// it for a skip (see [`SequenceParser::sync_tracker`]): the old counting stream's front and the
/// new one's base 0 there, both in the old one's coordinates, and the first stream offset a copy
/// of the new one may take its source from.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct TrackerRestart {
    pub(crate) origin: u64,
    pub(crate) front: u64,
    pub(crate) floor_offset: u64,
    /// Which cut of the decoder stream it is, from 1: see [`CopyStops::restart_generation`].
    pub(crate) generation: u64,
}

/// The buffers a [`SequenceParser`] fills, with the current record's bookkeeping.
pub(super) struct BufferWriter {
    /// Whether each sequence gets its header line, or an empty one: as `copy_ident` of the
    /// line reader.
    pub(super) keep_ident: bool,
    /// How many bases a sequence split in the middle, as the buffer is full, repeats at the
    /// start of its next part: as `line_split_copyback` of the line reader. `None` splits none,
    /// growing the buffer past its capacity for a sequence that needs it.
    copyback_size: Option<usize>,
    /// The shortest sequence handed over, at least 1: shorter pieces of a record, between its
    /// bytes that are not ACGT, are left out.
    min_length: usize,
    /// When the buffer counts as full: bytes of packed bases, bytes of headers.
    bases_capacity: usize,
    ident_capacity: usize,
    /// Whether each sequence handed over comes with the index of its record, in the buffer's
    /// `record_indices`: see [`SequenceParser::with_record_indices`].
    pub(super) record_indices: bool,
    /// The lanes whose starts each stamped packet places, none with 0: see
    /// [`SequenceParser::with_packet_lane_count`].
    pub(super) packet_lane_count: usize,
    /// The sequences parsed and not handed over yet, the current record's header and bases
    /// included.
    pub(super) buffer: SequenceBuffer,
    /// The buffer the next hand-over goes on in, empty: a split copies the record's header and
    /// the bases it carries over there before handing `buffer` over. Then the buffer
    /// `exchange_buffer` gives back waits here.
    next_buffer: SequenceBuffer,
    /// Where the current record's header starts in the buffer's `ident`: it is written there
    /// as it is parsed.
    pub(super) record_ident_start: usize,
    /// Where the current record's first base is in the buffer's `bases`, in bases, once it has
    /// one.
    ///
    /// A FASTQ sequence, one contiguous line, goes in a whole block at a time, as the masks'
    /// `two_bits` hold them, from the end of the buffer: it starts as many bases into its first
    /// block as the line does, so no bits are shifted. So does a FASTA record's first line; its
    /// later lines go through [`Self::push_bases`] instead, after [`Self::start_shifting`]:
    /// whole 64-bit words only, the bases past them waiting in `sequence_word` until
    /// [`Self::flush_sequence`].
    record_bases_start: usize,
    /// How many bases the current record has so far, its bytes that are not ACGT included: they
    /// are written as the bases their two bits make, and only the sequences skip them.
    pub(super) record_bases: usize,
    /// Where the current record's open run of ACGT bases starts in the buffer's `bases`, in
    /// bases: each byte that is not ACGT ends one, which becomes a sequence if it is long enough.
    run_start: usize,
    /// How many sequences the buffer held when the current record started: if it holds no more
    /// at its end, the record kept none, and its header goes.
    record_sequences: usize,
    /// How many bytes of the buffer's `bases` to keep at the end of the current record: up to its
    /// last sequence kept, or none of it.
    kept_end: usize,
    /// The unfinished last word of the sequence: its low `sequence_word_bits` bits, the rest
    /// zero.
    sequence_word: u64,
    /// The bits of `sequence_word` in use, below 64.
    sequence_word_bits: usize,
    /// The records counted since the parser was made, across inputs: the current record, once
    /// counted, is the last of them. See [`SequenceParser::records`].
    pub(super) records: u64,
    /// `records` at the last [`Self::restart`]: while it has not grown, the current input has
    /// not counted a record yet.
    input_records: u64,
    /// The base coordinate of the stream's next base, the front: the bases of the sequence
    /// lines of its tracked inputs parsed since [`SequenceParser::start_stream`], and those
    /// skipped. An untracked input of the stream (a FASTQ member) counts none.
    pub(super) front_base: u64,
    /// The bases parsed or skipped since the last hand-over: see [`SequenceBuffer::input_bases`].
    pub(super) unhanded_bases: u64,
    /// The base coordinate of the current record's base `record_bases_start`, once it has one.
    record_stream_base: u64,
    /// With counted LZ copies, the stream's packet stamps.
    pub(super) packets: Option<PacketStamps>,
    /// Whether the input being parsed is tracked, its buffers stamped: set by
    /// [`SequenceParser::parse_data_tracked`], cleared at each [`Self::restart`].
    pub(super) tracked_input: bool,
    /// Whether the hand-overs give no cut: around the one at a stop whose skip is prepared, which
    /// belongs to the counting stream it was prepared in.
    pub(super) cuts_blocked: bool,
    /// A cut [`Self::give_buffer`] found due, for the hand-over to complete once its own
    /// bookkeeping is done (see [`Self::complete_cut`]): its reason, the new counting stream's
    /// base 0, and the source floor's stream offset.
    pending_cut: Option<(CutReason, u64, u64)>,
    /// What the last cut leaves for the tracker, until the parser gives it.
    pub(super) pending_tracker_restart: Option<TrackerRestart>,
    /// The cuts taken since [`SequenceParser::start_stream`].
    pub(super) restart_generation: u64,
}

impl BufferWriter {
    /// A writer keeping the headers or not, splitting the sequences too long for its buffer
    /// with `copyback_size` bases repeated, or not at all, and dropping those shorter than
    /// `min_length` (at least 1), its buffer `bases_capacity` bytes of packed bases and
    /// `ident_capacity` bytes of headers. Its buffers are made ready by [`Self::restart`]. The
    /// copyback is checked to fit by [`SequenceParser::with_kernel`].
    pub(super) fn new(
        keep_ident: bool,
        copyback_size: Option<usize>,
        min_length: usize,
        bases_capacity: usize,
        ident_capacity: usize,
    ) -> Self {
        debug_assert!(min_length >= 1);
        Self {
            keep_ident,
            copyback_size,
            min_length,
            bases_capacity,
            ident_capacity,
            record_indices: false,
            packet_lane_count: 0,
            buffer: SequenceBuffer::new(),
            next_buffer: SequenceBuffer::new(),
            record_ident_start: 0,
            record_bases_start: 0,
            record_bases: 0,
            run_start: 0,
            record_sequences: 0,
            kept_end: 0,
            sequence_word: 0,
            sequence_word_bits: 0,
            records: 0,
            input_records: 0,
            front_base: 0,
            unhanded_bases: 0,
            record_stream_base: 0,
            packets: None,
            tracked_input: false,
            cuts_blocked: false,
            pending_cut: None,
            pending_tracker_restart: None,
            restart_generation: 0,
        }
    }

    /// Empties the buffers, for a new input of `format`: the line the last one ended in, with
    /// no line end, ends with it.
    pub(super) fn restart(&mut self, format: DnaSequencesFileType) {
        if let Some(packets) = &mut self.packets {
            packets.source_range_builder.end_input(self.front_base);
        }
        let (bases, ident) = self.buffer_room();
        for buffer in [&mut self.buffer, &mut self.next_buffer] {
            buffer.prepare(format, bases, ident);
        }
        self.start_record();
        self.input_records = self.records;
        self.tracked_input = false;
    }

    /// The room a buffer needs for all the parser fills it with, so that it does not grow: bytes
    /// of bases and of headers. A buffer full in the middle of a sequence goes past
    /// `bases_capacity` by the bases of two blocks at most before it is handed over: a FASTA line
    /// ending a block is copied with no test of the capacity, and the next line's block follows
    /// it before one. Headers only if kept. Only a sequence too long for a buffer, with no
    /// copyback to split it, a header past `ident_capacity`, and the list of sequences, whose
    /// length depends on theirs, still grow it.
    fn buffer_room(&self) -> (usize, usize) {
        let ident = if self.keep_ident {
            self.ident_capacity
        } else {
            0
        };
        (self.bases_capacity + 2 * (BLOCK_SIZE / 4), ident)
    }

    /// Starts a record at the end of the buffer.
    pub(super) fn start_record(&mut self) {
        self.record_ident_start = self.buffer.ident.len();
        self.record_bases_start = 0;
        self.record_bases = 0;
        self.run_start = 0;
        self.record_sequences = self.buffer.sequences.len();
        self.kept_end = self.buffer.bases.len();
        self.sequence_word = 0;
        self.sequence_word_bits = 0;
    }

    /// Drops the current record, which has no bases, its header included: an input that ends
    /// in a header.
    pub(super) fn drop_record(&mut self) {
        self.buffer.ident.truncate(self.record_ident_start);
        self.start_record();
    }

    /// Appends `bytes` to the current record's header, if the headers are kept.
    #[inline(always)]
    pub(super) fn append_header(&mut self, bytes: &[u8]) {
        if self.keep_ident {
            self.buffer.ident.extend_from_slice(bytes);
        }
    }

    /// Counts a record, whose header line ended.
    #[inline(always)]
    pub(super) fn count_record(&mut self) {
        self.records += 1;
    }

    /// Counts a record if the current input has none yet: FASTA bases before any header, a
    /// record of their own.
    #[inline(always)]
    pub(super) fn count_record_if_first(&mut self) {
        if self.records == self.input_records {
            self.records += 1;
        }
    }

    /// Appends the bases of bytes `from..end` of a block of a sequence line copied a block at a
    /// time (a FASTQ sequence, a FASTA record's first line): the whole block's `two_bits` go to
    /// the end of the buffer, so that the bases need no shift, and the record is split at its
    /// bytes that are not ACGT, `non_acgt`. The record's first bases open it.
    #[inline(always)]
    pub(super) fn append_line_bases(
        &mut self,
        two_bits: u128,
        non_acgt: u64,
        from: usize,
        end: usize,
    ) {
        let first_base = 4 * self.buffer.bases.len() + from;
        if self.record_bases == 0 {
            self.record_bases_start = first_base;
            self.record_stream_base = self.front_base;
            self.run_start = first_base;
            self.count_record_if_first();
        }
        self.buffer.bases.extend_from_slice(&two_bits.to_le_bytes());
        self.record_bases += end - from;
        self.unhanded_bases += (end - from) as u64;
        self.front_base += self.tracked_input as u64 * (end - from) as u64;
        self.split_at_non_acgt(non_acgt, from, end, first_base);
    }

    /// Appends the bases of bytes `from..end` of a block of a FASTA record's later line, shifted
    /// after the record's bases so far (see [`Self::start_shifting`]), and splits the record at
    /// its bytes that are not ACGT, `non_acgt`.
    #[inline(always)]
    pub(super) fn append_wrapped_bases(
        &mut self,
        two_bits: u128,
        non_acgt: u64,
        from: usize,
        end: usize,
    ) {
        let first_base = self.record_bases_start + self.record_bases;
        self.push_bases(two_bits, from, end);
        self.unhanded_bases += (end - from) as u64;
        self.front_base += self.tracked_input as u64 * (end - from) as u64;
        self.split_at_non_acgt(non_acgt, from, end, first_base);
    }

    /// Whether the buffer is full in the middle of a record, which can then be split: with a
    /// copyback, at its bases capacity.
    #[inline(always)]
    pub(super) fn is_full(&self) -> bool {
        self.copyback_size.is_some() && self.buffer.bases.len() >= self.bases_capacity
    }

    /// Goes over from copying the record a block at a time to appending it shifted, at its
    /// second line: the rest of the last block copied, past the record's end, is dropped, and
    /// the bases of the record's last byte move into `sequence_word`, which the appends go on
    /// from.
    pub(super) fn start_shifting(&mut self) {
        let end = self.record_bases_start + self.record_bases;
        let bases = &mut self.buffer.bases;
        let partial = end % 4;
        self.sequence_word = match partial {
            0 => 0,
            _ => u64::from(bases[end / 4]) & ((1 << (2 * partial)) - 1),
        };
        self.sequence_word_bits = 2 * partial;
        bases.truncate(end / 4);
    }

    /// Ends the open run of ACGT bases at the byte that is not ACGT, or the record's end, at base
    /// `end` of the buffer: adds it as a sequence, with the record's header, if it is long
    /// enough.
    #[inline(always)]
    fn close_run(&mut self, end: usize) {
        let length = end - self.run_start;
        if length >= self.min_length {
            let buffer = &mut self.buffer;
            buffer.sequences.push(SequenceDescription {
                ident_start: self.record_ident_start,
                ident_len: buffer.ident.len() - self.record_ident_start,
                bases_start: self.run_start,
                bases_len: length,
            });
            if self.record_indices {
                buffer.record_indices.push(self.records - 1);
            }
            if self.tracked_input && self.packets.is_some() {
                let offset = (self.run_start - self.record_bases_start) as u64;
                buffer.stream_bases.push(self.record_stream_base + offset);
            }
            self.kept_end = end.div_ceil(4);
        }
    }

    /// Splits the record's sequence at the bytes `from..to` of a block that are not ACGT, now
    /// bases of the buffer from `first_base` on: each ends the open run and starts the next past
    /// it. One test when there are none, as in nearly every block.
    #[inline(always)]
    fn split_at_non_acgt(&mut self, non_acgt: u64, from: usize, to: usize, first_base: usize) {
        debug_assert!(from < to && to <= BLOCK_SIZE);
        let mut bytes = non_acgt & (u64::MAX << from) & (u64::MAX >> (BLOCK_SIZE - to));
        while bytes != 0 {
            let base = first_base + bytes.trailing_zeros() as usize - from;
            self.close_run(base);
            self.run_start = base + 1;
            bytes &= bytes - 1;
        }
    }

    /// Ends the current record, all its bases in: its last run of ACGT bases becomes a sequence
    /// if it is long enough; the buffer's bases are trimmed to the byte of its last sequence
    /// kept, or to before the record if it kept none, and then its header goes too; the buffer
    /// is handed over if less than 1/16 of either capacity is left. Then starts the next record.
    #[inline(always)]
    pub(super) fn end_record(
        &mut self,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if self.record_bases > 0 {
            self.flush_sequence();
            self.close_run(self.record_bases_start + self.record_bases);
        }
        self.buffer.bases.truncate(self.kept_end);
        if self.buffer.sequences.len() == self.record_sequences {
            self.buffer.ident.truncate(self.record_ident_start);
        }
        let (bases, ident) = (self.buffer.bases.len(), self.buffer.ident.len());
        if bases >= self.bases_capacity - self.bases_capacity / 16
            || ident >= self.ident_capacity - self.ident_capacity / 16
        {
            self.hand_over(exchange_buffer);
        }
        self.start_record();
    }

    /// Hands the buffer over by [`Self::give_buffer`], if it holds any sequence, or a skipped
    /// copy's record; else only clears it.
    #[inline(always)]
    pub(super) fn hand_over(
        &mut self,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if self.buffer.holds_nothing() {
            self.buffer.clear();
        } else {
            self.give_buffer(exchange_buffer);
            // The record handed over ended, or had no bases: none goes on past the cut.
            self.complete_cut(false, exchange_buffer);
        }
    }

    /// A FASTA sequence line of a tracked input starts at stream offset `line_start_offset`, at the
    /// front: with counted LZ copies, for the source ranges (see
    /// [`SourceRangeBuilder::start_line`]).
    #[inline(always)]
    pub(super) fn on_sequence_line_start(&mut self, line_start_offset: u64) {
        if let Some(packets) = &mut self.packets {
            packets
                .source_range_builder
                .start_line(line_start_offset, self.front_base);
        }
    }

    /// The FASTA sequence line of a tracked input the parser is in ends at stream offset
    /// `newline_offset`, at the front: see [`Self::on_sequence_line_start`].
    #[inline(always)]
    pub(super) fn on_sequence_line_end(&mut self, newline_offset: u64) {
        if let Some(packets) = &mut self.packets {
            packets
                .source_range_builder
                .end_line(newline_offset, self.front_base);
        }
    }

    /// Whether the buffers handed over are packets, stamped: of a tracked input, with counted
    /// LZ copies.
    #[inline(always)]
    pub(super) fn stamps_packets(&self) -> bool {
        self.tracked_input && self.packets.is_some()
    }

    /// The bytes of bases the buffer can still take before a hand-over at a record's end, the
    /// earliest one (see [`Self::end_record`]); 0 when it can take none.
    #[inline(always)]
    pub(super) fn room_bytes(&self) -> usize {
        (self.bases_capacity - self.bases_capacity / 16).saturating_sub(self.buffer.bases.len())
    }

    /// Hands the buffer over at a stop, before a skip's region (see [`PacketStamps`]): a
    /// record with bases so far is split, as at a full buffer, `shifted` if appended after
    /// [`Self::start_shifting`]; with no copyback to split it, it stays, the buffer growing.
    /// Else the buffer is handed over, if it holds anything, and the record starts afresh in
    /// the next one.
    #[cold]
    pub(super) fn hand_over_at_stop(
        &mut self,
        shifted: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if self.record_bases > 0 {
            if self.copyback_size.is_some() {
                self.split_record(shifted, exchange_buffer);
            }
        } else {
            self.hand_over(exchange_buffer);
            self.start_record();
        }
    }

    /// The end of the stream, all its inputs handed over: with counted LZ copies, its marker, an
    /// empty packet, its range up to the front.
    pub(super) fn send_stream_end(
        &mut self,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let Some(mut packets) = self.packets.take() else {
            return;
        };
        debug_assert!(
            self.buffer.holds_nothing(),
            "a stream ending with a packet unsent"
        );
        if packets.awaiting_id {
            // A cut ended the last counting stream, and the next one has no packet: none is made.
            return;
        }
        self.buffer.clear();
        self.buffer.lz = Some(packets.stamp(self.front_base, true));
        self.give_buffer(exchange_buffer);
    }

    /// The cuts taken in the decoder stream so far, soft then hard: none without stamps.
    pub(super) fn cuts(&self) -> [u64; 2] {
        self.packets.as_ref().map_or([0; 2], |packets| packets.cuts)
    }

    /// Whether the counting stream is to be cut at a stop, and for which limit: past a limit, and
    /// not inside a skip's region.
    pub(super) fn stop_cut_due(&self) -> Option<CutReason> {
        let packets = self.packets.as_ref()?;
        if !self.tracked_input || self.front_base < packets.no_cut_before {
            return None;
        }
        packets.cut_due(self.front_base)
    }

    /// Cuts the counting stream at a stop, for `reason`, no skip prepared: the buffer handed over
    /// as at a stop (`shifted` as there), the cut taken at that hand-over; if nothing was handed
    /// over and the buffer holds no sequence, the cut is taken with no packet (see
    /// [`Self::cut_without_packet`]); a record that could not be split (no copyback) leaves the
    /// cut to a later stop or hand-over.
    #[cold]
    pub(super) fn cut_at_stop(
        &mut self,
        reason: CutReason,
        shifted: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let generation = self.restart_generation;
        self.hand_over_at_stop(shifted, exchange_buffer);
        if self.restart_generation == generation && self.buffer.holds_nothing() {
            self.cut_without_packet(reason, exchange_buffer);
        }
    }

    /// Cuts the counting stream for `reason` with no packet handed over: the buffer holds none of
    /// its sequences, at most the current record's bases, which go to the next counting stream,
    /// its base 0 at their first (or at the front with none).
    fn cut_without_packet(
        &mut self,
        reason: CutReason,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        debug_assert!(self.buffer.holds_nothing(), "a cut with a packet unsent");
        let front = self.front_base;
        let record_continues = self.record_bases > 0;
        let origin = if record_continues {
            self.record_stream_base
        } else {
            front
        };
        let packets = self.packets.as_mut().expect("a cut with no stamps");
        // The ranges before the next counting stream's bases go; those over them stay for its
        // first packet, as for bases a split carries.
        let mut dropped = Vec::new();
        (packets.source_range_builder).emit_packet_ranges(front, origin, &mut dropped);
        let floor_offset = packets.source_range_builder.swept_offset();
        self.cut_counting_stream(
            reason,
            origin,
            floor_offset,
            record_continues,
            exchange_buffer,
        );
    }

    /// Completes the cut the last [`Self::give_buffer`] found due, if any, once the hand-over's
    /// bookkeeping is done: `record_continues` if the current record goes on in the next buffer
    /// (a split), its bases there from the cut's origin on.
    #[inline(always)]
    fn complete_cut(
        &mut self,
        record_continues: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if let Some((reason, origin, floor_offset)) = self.pending_cut.take() {
            self.cut_counting_stream(
                reason,
                origin,
                floor_offset,
                record_continues,
                exchange_buffer,
            );
        }
    }

    /// Ends the counting stream, cut for `reason`, and starts the next one in the same decoder
    /// stream, its base 0 at the base `origin`, its copies' sources at stream offset
    /// `floor_offset` or later: the old one's end marker goes to `exchange_buffer` on the spare
    /// buffer, so that the buffer being filled, which may hold a split record's carried bases,
    /// stays; the writer's bases and the source ranges' are rebased to `origin`; the stamps start
    /// the next counting stream; and what the tracker needs waits for the parser to give it (see
    /// [`TrackerRestart`]). The decoder's state (the window, stream offsets, the copies) goes on.
    #[cold]
    fn cut_counting_stream(
        &mut self,
        reason: CutReason,
        origin: u64,
        floor_offset: u64,
        record_continues: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let front = self.front_base;
        assert!(
            origin <= front,
            "a cut's origin {origin} past its front {front}"
        );
        let (room_bases, room_ident) = self.buffer_room();
        let format = self.buffer.format;
        let packets = self.packets.as_mut().expect("a cut with no stamps");

        let mut marker = std::mem::take(&mut self.next_buffer);
        debug_assert!(
            marker.holds_nothing() && marker.bases.is_empty(),
            "a cut with the spare buffer in use"
        );
        marker.clear();
        marker.lz = Some(packets.stamp(front, true));
        let mut returned = exchange_buffer(marker);
        returned.prepare(format, room_bases, room_ident);
        self.next_buffer = returned;

        self.front_base = front - origin;
        self.record_stream_base = match record_continues {
            true => (self.record_stream_base.checked_sub(origin))
                .expect("a record's carried bases before the cut's origin"),
            false => 0,
        };
        (packets.source_range_builder).rebase(origin, front);
        packets.restart(reason, origin);
        self.restart_generation += 1;
        self.pending_tracker_restart = Some(TrackerRestart {
            origin,
            front,
            floor_offset,
            generation: self.restart_generation,
        });
        if cfg!(debug_assertions) {
            let new_front = self.front_base;
            debug_assert!(
                !record_continues || self.record_stream_base <= new_front,
                "a record's carried bases past the front after a cut"
            );
            debug_assert!(packets.no_cut_before <= new_front);
            packets.source_range_builder.debug_check_rebased(new_front);
        }
    }

    /// Gives the buffer to `exchange_buffer`, the next buffer taking its place, and keeps the one
    /// `exchange_buffer` gives back as the next, cleared and with the room [`Self::buffer_room`]
    /// says. A packet is stamped first: its range from the last cut to the front.
    #[cold]
    fn give_buffer(&mut self, exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer) {
        self.buffer.input_bases = std::mem::take(&mut self.unhanded_bases);
        if self.tracked_input
            && let Some(packets) = &mut self.packets
        {
            debug_assert!(
                self.front_base >= packets.no_cut_before,
                "a hand-over at base {} inside a skip's region, up to {}",
                self.front_base,
                packets.no_cut_before
            );
            self.buffer.lz = Some(packets.stamp(self.front_base, false));
            // The next buffer repeats at most this many bases of a record split in the middle.
            let carried = self.copyback_size.unwrap_or(0).max(self.min_length) as u64;
            let carry_from = self.front_base.saturating_sub(carried);
            (packets.source_range_builder).emit_packet_ranges(
                self.front_base,
                carry_from,
                &mut self.buffer.source_base_ranges,
            );
            if self.packet_lane_count > 0 {
                let margin = packets.copy_margin;
                self.buffer
                    .compute_lane_starts(self.packet_lane_count, margin);
            }
            // Past a limit, the counting stream is cut right after this packet, its next one's
            // base 0 at the first base the next packet can repeat: completed by the hand-over
            // (see `complete_cut`). Not inside a skip's region, nor at a stop whose skip is
            // prepared already.
            packets.count_packet(&mut self.buffer);
            if !self.cuts_blocked
                && self.front_base >= packets.no_cut_before
                && let Some(reason) = packets.cut_due(self.front_base)
            {
                let floor_offset = packets.source_range_builder.swept_offset();
                self.pending_cut = Some((reason, carry_from, floor_offset));
            }
        }
        let next = std::mem::take(&mut self.next_buffer);
        let full = std::mem::replace(&mut self.buffer, next);
        let mut returned = exchange_buffer(full);
        let (bases, ident) = self.buffer_room();
        returned.prepare(self.buffer.format, bases, ident);
        self.next_buffer = returned;
    }

    /// Splits the current record, in the middle of its sequence as the buffer is full (see
    /// [`Self::is_full`]): its open run of ACGT bases so far is added and the buffer handed over,
    /// trimmed to its last sequence; the record goes on in the next buffer, from its header and
    /// that run's last `copyback` bases, copied there first. A run of `copyback` bases or fewer,
    /// or too short to be kept, is only moved, unsplit.
    ///
    /// Copied a block at a time, the record's bases run to the end of the buffer between its
    /// blocks: so do the ones carried over, from the same place in their byte, and the next
    /// block follows them with no shifting. `shifted`, appended after [`Self::start_shifting`],
    /// they are first moved out of `sequence_word`, and the carried ones' last byte back in.
    #[cold]
    pub(super) fn split_record(
        &mut self,
        shifted: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let copyback = self.copyback_size.expect("a split with no copyback");
        if shifted {
            self.flush_sequence();
        }
        let end = self.record_bases_start + self.record_bases;
        // Copied a block at a time, the input's last block, shorter, can leave bytes past it.
        debug_assert!(end.div_ceil(4) <= self.buffer.bases.len());
        self.buffer.bases.truncate(end.div_ceil(4));
        let open = end - self.run_start;
        let keep_from = if open > copyback && open >= self.min_length {
            end - copyback
        } else {
            self.run_start
        };
        if keep_from > self.run_start {
            self.close_run(end);
        }
        let (buffer, next) = (&mut self.buffer, &mut self.next_buffer);
        debug_assert!(next.ident.is_empty() && next.bases.is_empty() && next.is_empty());
        next.ident
            .extend_from_slice(&buffer.ident[self.record_ident_start..]);
        next.bases.extend_from_slice(&buffer.bases[keep_from / 4..]);
        // As at the end of a record.
        buffer.bases.truncate(self.kept_end);
        if buffer.sequences.len() == self.record_sequences {
            buffer.ident.truncate(self.record_ident_start);
        }
        if buffer.holds_nothing() {
            // Nothing to hand over: the next buffer takes its place, and it waits, emptied.
            std::mem::swap(buffer, next);
            next.clear();
        } else {
            self.give_buffer(exchange_buffer);
        }
        self.record_ident_start = 0;
        self.record_stream_base += (keep_from - self.record_bases_start) as u64;
        self.record_bases_start = keep_from % 4;
        self.record_bases = end - keep_from;
        self.run_start = keep_from % 4;
        self.record_sequences = 0;
        self.kept_end = 0;
        if shifted {
            self.start_shifting();
        }
        // The record goes on in the next buffer, its carried bases the next counting stream's
        // first ones.
        self.complete_cut(true, exchange_buffer);
    }

    /// Appends to the sequence the bases of bytes `from..to` of a block, from its masks'
    /// `two_bits`: in two halves of up to 32 bases, as one 64-bit word can take them, through
    /// `sequence_word`, which only whole words leave, so nothing is read back from the buffer.
    /// The record's bases so far are to end at the end of the buffer and `sequence_word`, as
    /// [`Self::start_shifting`] leaves them.
    #[inline(always)]
    fn push_bases(&mut self, two_bits: u128, from: usize, to: usize) {
        let count = to - from;
        if count == 0 {
            return;
        }
        let bits = (two_bits >> (2 * from)) & (u128::MAX >> (128 - 2 * count));
        self.push_sequence_bits(bits as u64, 2 * count.min(32));
        if count > 32 {
            self.push_sequence_bits((bits >> 64) as u64, 2 * (count - 32));
        }
        self.record_bases += count;
    }

    /// Appends the `count` low bits of `value`, whose other bits are zero; `count` in 1..=64.
    #[inline(always)]
    fn push_sequence_bits(&mut self, value: u64, count: usize) {
        self.sequence_word |= value << self.sequence_word_bits;
        let total = self.sequence_word_bits + count;
        if total < 64 {
            self.sequence_word_bits = total;
            return;
        }
        self.buffer
            .bases
            .extend_from_slice(&self.sequence_word.to_le_bytes());
        // The bits of `value` that did not fit: none if the word was empty.
        self.sequence_word = match self.sequence_word_bits {
            0 => 0,
            used => value >> (64 - used),
        };
        self.sequence_word_bits = total - 64;
    }

    /// Moves the unfinished last word of the sequence into the buffer: once all its bases are
    /// in. Nothing to move for a FASTQ sequence, written a block at a time.
    #[inline(always)]
    fn flush_sequence(&mut self) {
        let bytes = self.sequence_word_bits.div_ceil(8);
        self.buffer
            .bases
            .extend_from_slice(&self.sequence_word.to_le_bytes()[..bytes]);
        self.sequence_word = 0;
        self.sequence_word_bits = 0;
    }
}
