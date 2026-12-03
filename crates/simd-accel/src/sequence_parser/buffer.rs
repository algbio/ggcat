//! The buffer side of [`SequenceParser`]: [`BufferWriter`] owns the buffer being filled and the
//! next one, writes the records' headers and bases into them, splits each record into sequences
//! at its bytes that are not ACGT, splits a record too long for a buffer, and hands the buffers
//! over. The state machine tells it what it parsed; it knows nothing of the parser's states.

use super::*;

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
    /// The sequences parsed and not handed over yet, the current record's header and bases
    /// included.
    pub(super) buffer: SequenceBuffer,
    /// The buffer the next hand-over goes on in, empty: a split copies the record's header and
    /// the bases it carries over there before handing `buffer` over. Then the buffer the
    /// callback gives back waits here.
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
    /// Whether the input being parsed is tracked, its bases counted in `front_base`: set by
    /// [`SequenceParser::parse_data_tracked`], cleared at each [`Self::restart`].
    pub(super) tracked_input: bool,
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
            tracked_input: false,
        }
    }

    /// Empties the buffers, for a new input of `format`.
    pub(super) fn restart(&mut self, format: DnaSequencesFileType) {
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
            self.run_start = first_base;
            self.count_record_if_first();
        }
        self.buffer.bases.extend_from_slice(&two_bits.to_le_bytes());
        self.record_bases += end - from;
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
        callback: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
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
            self.hand_over(callback);
        }
        self.start_record();
    }

    /// Hands the buffer over by [`Self::give_buffer`], if it holds any sequence; else only
    /// clears it.
    #[inline(always)]
    pub(super) fn hand_over(
        &mut self,
        callback: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        if self.buffer.is_empty() {
            self.buffer.clear();
        } else {
            self.give_buffer(callback);
        }
    }

    /// Gives the buffer to `callback`, the next buffer taking its place, and keeps the one
    /// `callback` gives back as the next, cleared and with the room [`Self::buffer_room`] says.
    #[cold]
    fn give_buffer(&mut self, callback: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer) {
        let next = std::mem::take(&mut self.next_buffer);
        let full = std::mem::replace(&mut self.buffer, next);
        let mut returned = callback(full);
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
        callback: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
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
        if buffer.is_empty() {
            // Nothing to hand over: the next buffer takes its place, and it waits, emptied.
            std::mem::swap(buffer, next);
            next.clear();
        } else {
            self.give_buffer(callback);
        }
        self.record_ident_start = 0;
        self.record_bases_start = keep_from % 4;
        self.record_bases = end - keep_from;
        self.run_start = keep_from % 4;
        self.record_sequences = 0;
        self.kept_end = 0;
        if shifted {
            self.start_shifting();
        }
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
