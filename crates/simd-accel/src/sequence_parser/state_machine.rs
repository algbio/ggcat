//! The state machine of [`SequenceParser`]: [`SequenceParser::parse_block_range`] takes a
//! block a piece at a time, by the state the parser is in, and each state's handler parses its
//! own part of a line and picks the next state.

use super::*;

/// Where the parser is in its input: one set of states for FASTA and one for FASTQ, as
/// [`SequenceParser::reset`] picks the format.
///
/// A state that parses a line ends past its line end, and past the `\n` of a `\r\n` (see
/// [`BlockMasks`]): the next state starts on the first byte of its own line.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum ParserState {
    /// In a header line, from its `>` to its line end. Then [`Self::FastaLineStart`].
    FastaHeader,
    /// At the first byte of a line, which it leaves to the next state: a `>` ends the record,
    /// then [`Self::FastaHeader`]; a `;` starts a comment, [`Self::FastaComment`]; anything else
    /// starts a line of the record's sequence, [`Self::FastaSequence`] while the record has no
    /// bases yet, else [`Self::FastaWrapped`]. `wrapped` once the record went over to that. An
    /// input starts here too: sequence lines before any header make a record with no header,
    /// as the line reader also reads them.
    FastaLineStart { wrapped: bool },
    /// In a comment line, from its `;` to its line end: skipped whole, wherever a line can
    /// start. Then [`Self::FastaLineStart`], with the same `wrapped`.
    FastaComment { wrapped: bool },
    /// In the first sequence line of a record, to its line end: written a whole block at a time
    /// with no shifting, as a FASTQ sequence is. A record on one line, as assemblies often are,
    /// needs nothing else. Then [`Self::FastaLineStart`].
    FastaSequence,
    /// In a later sequence line of a record, to its line end: each piece of it between line
    /// ends appended shifted after the bases before. Then [`Self::FastaLineStart`].
    FastaWrapped,
    /// In a header line, from its `@` to its line end. Then [`Self::FastqSequence`].
    FastqHeader,
    /// In the sequence line of a record, to its line end: one line, as the line reader also
    /// reads FASTQ. The line end ends what is kept of the record, which is handed over there.
    /// Then [`Self::FastqPlus`].
    FastqSequence,
    /// In the separator line, to its line end: skipped whole, unchecked, so its `+` and the
    /// header it can repeat are not read. Then [`Self::FastqQuality`].
    FastqPlus,
    /// In the quality line, to its line end: one line, as long as the sequence line, skipped
    /// whole. Then [`Self::FastqHeader`].
    FastqQuality,
}

impl ParserState {
    /// The state an input of `format` starts in.
    pub(super) fn start(format: DnaSequencesFileType) -> Self {
        match format {
            DnaSequencesFileType::FASTA => Self::FastaLineStart { wrapped: false },
            DnaSequencesFileType::FASTQ => Self::FastqHeader,
            DnaSequencesFileType::GFA => panic!("the SIMD parser reads FASTA and FASTQ only"),
        }
    }
}

impl SequenceParser {
    /// Parses `block`, at stream offset `block_offset`, from `processed_index` to its end, a
    /// piece at a time: by the state the parser is in, up to where its own part ends, which
    /// sets the next state. A block can hold several pieces, such as the end of a header, the
    /// pick of the next line's state at its first byte, a piece of no bytes, and the start of
    /// its sequence. Each state returns where it stopped: past its line end, or the end of the
    /// block. Tracked ([`CopyStops::TRACKS`]), `tracker` is told where each FASTA sequence line
    /// starts and ends; and with a `stop` inside the block, a byte where a skip starts, it
    /// parses up to it only, on the block cut there and `masks` cut in place (`stop` is ignored
    /// untracked). Returns where it stopped: the cut, the end of the block, or past them, after
    /// the `\n` of a `\r\n` they split.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn parse_block_range<T: CopyStops>(
        &mut self,
        block: &[u8],
        masks: &mut BlockMasks,
        mut processed_index: usize,
        stop: usize,
        block_offset: u64,
        tracker: &mut T,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) -> usize {
        // Tracked, a stop inside the block cuts the block and its masks there: the pieces before
        // it end at their own line ends, the line holding it runs on past the cut, which its
        // state parses up to, and the pieces from the stop on are left for after the skip.
        let block = if T::TRACKS && stop < block.len() {
            *masks = masks.cut_at(stop);
            &block[..stop]
        } else {
            block
        };

        while processed_index < block.len() {
            match self.state {
                ParserState::FastaHeader => {
                    processed_index = match self.parse_header(block, masks, processed_index) {
                        Some(line_end) => {
                            self.state = ParserState::FastaLineStart { wrapped: false };
                            masks.next_line_start(line_end)
                        }
                        None => block.len(),
                    };
                }
                ParserState::FastaLineStart { wrapped } => {
                    self.parse_fasta_line_start(block, processed_index, wrapped, exchange_buffer);
                    if T::TRACKS {
                        let line_start = block_offset + processed_index as u64;
                        match self.state {
                            ParserState::FastaSequence | ParserState::FastaWrapped => {
                                let continues = self.stops.record_has_line;
                                self.stops.record_has_line = true;
                                self.sync_tracker(tracker);
                                (tracker).on_sequence_line_start(
                                    line_start,
                                    self.writer.front_base,
                                    continues,
                                );
                                self.writer.on_sequence_line_start(line_start);
                            }
                            ParserState::FastaHeader => self.stops.record_has_line = false,
                            _ => {}
                        }
                    }
                }
                ParserState::FastaComment { wrapped } => {
                    processed_index = match masks.line_end_from(processed_index) {
                        Some(line_end) => {
                            self.state = ParserState::FastaLineStart { wrapped };
                            masks.next_line_start(line_end)
                        }
                        None => block.len(),
                    };
                }
                ParserState::FastaSequence => {
                    processed_index =
                        match self.copy_line_blocks(block, masks, processed_index, exchange_buffer)
                        {
                            Some(line_end) => {
                                if T::TRACKS {
                                    let newline = block_offset + line_end as u64;
                                    self.sync_tracker(tracker);
                                    tracker.on_sequence_line_end(newline, self.writer.front_base);
                                    self.writer.on_sequence_line_end(newline);
                                }
                                self.state = ParserState::FastaLineStart { wrapped: false };
                                masks.next_line_start(line_end)
                            }
                            None => block.len(),
                        };
                }
                ParserState::FastaWrapped => {
                    processed_index = match self.parse_fasta_wrapped(
                        block,
                        masks,
                        processed_index,
                        exchange_buffer,
                    ) {
                        Some(line_end) => {
                            if T::TRACKS {
                                let newline = block_offset + line_end as u64;
                                self.sync_tracker(tracker);
                                tracker.on_sequence_line_end(newline, self.writer.front_base);
                                self.writer.on_sequence_line_end(newline);
                            }
                            self.state = ParserState::FastaLineStart { wrapped: true };
                            masks.next_line_start(line_end)
                        }
                        None => block.len(),
                    };
                }
                ParserState::FastqHeader => {
                    processed_index = match self.parse_header(block, masks, processed_index) {
                        Some(line_end) => {
                            self.state = ParserState::FastqSequence;
                            masks.next_line_start(line_end)
                        }
                        None => block.len(),
                    };
                }
                ParserState::FastqSequence => {
                    processed_index =
                        match self.copy_line_blocks(block, masks, processed_index, exchange_buffer)
                        {
                            // The line end ends what is kept of the record.
                            Some(line_end) => {
                                self.writer.end_record(exchange_buffer);
                                self.state = ParserState::FastqPlus;
                                masks.next_line_start(line_end)
                            }
                            None => block.len(),
                        };
                }
                ParserState::FastqPlus => {
                    processed_index = match masks.line_end_from(processed_index) {
                        Some(line_end) => {
                            self.state = ParserState::FastqQuality;
                            masks.next_line_start(line_end)
                        }
                        None => block.len(),
                    };
                }
                ParserState::FastqQuality => {
                    processed_index = self.parse_fastq_quality(block, masks, processed_index);
                }
            }
        }
        processed_index
    }

    /// Parses the header line the parser is in, from `processed_index` to its line end or, if
    /// the block has none past it, to the end of the block; writes that part to the buffer's
    /// `ident` if asked. Returns the line end, if the block has it.
    ///
    /// At the line end the header is done, with no `\r` in it, as a `\r` ends it, and the
    /// record is counted: the parser moves past the line end to the state of its format that
    /// follows.
    #[inline(always)]
    pub(super) fn parse_header(
        &mut self,
        block: &[u8],
        masks: &BlockMasks,
        processed_index: usize,
    ) -> Option<usize> {
        debug_assert!(processed_index < block.len());
        let line_end = masks.line_end_from(processed_index);
        let end = line_end.unwrap_or(block.len());
        self.writer.append_header(&block[processed_index..end]);
        if line_end.is_some() {
            self.writer.count_record();
        }
        line_end
    }

    /// Copies the sequence line the parser is in, from `processed_index` to its line end or, if
    /// the block has none past it, to the end of the block: the block's `two_bits` go into the
    /// buffer whole, with no shifting, as the line is contiguous and its blocks are consecutive.
    /// Returns the line end, if the block has it. Copying whole blocks spares the shifts and
    /// masks of appending only the line's bases, for a few unused bits before the record.
    ///
    /// With no line end the line goes on in the next block: a buffer full then, with a
    /// `copyback_size`, splits the record.
    #[inline(always)]
    pub(super) fn copy_line_blocks(
        &mut self,
        block: &[u8],
        masks: &BlockMasks,
        processed_index: usize,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) -> Option<usize> {
        debug_assert!(processed_index < block.len());
        let line_end = masks.line_end_from(processed_index);
        let end = line_end.unwrap_or(block.len());
        if end > processed_index {
            self.writer
                .append_line_bases(masks.two_bits, masks.non_acgt, processed_index, end);
        }
        if line_end.is_none() && self.writer.is_full() {
            self.writer.split_record(false, exchange_buffer);
        }
        line_end
    }

    /// Picks the state of the FASTA line starting at `processed_index`, inside a record, from its
    /// first byte, which it leaves to that state: see [`ParserState::FastaLineStart`].
    #[inline(always)]
    pub(super) fn parse_fasta_line_start(
        &mut self,
        block: &[u8],
        processed_index: usize,
        wrapped: bool,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let first = block[processed_index];
        self.state = if first == b'>' {
            self.writer.end_record(exchange_buffer);
            ParserState::FastaHeader
        } else if first == b';' {
            ParserState::FastaComment { wrapped }
        } else if self.writer.record_bases == 0 {
            ParserState::FastaSequence
        } else {
            if !wrapped {
                self.writer.start_shifting();
            }
            ParserState::FastaWrapped
        };
    }

    /// Appends the piece of the later FASTA sequence line the parser is in, from
    /// `processed_index` to its line end or, if the block has none past it, to the end of the
    /// block, shifted after the bases before. Returns the line end, if the block has it; past
    /// it, the parser moves to the start of the next line. A buffer full, with a
    /// `copyback_size`, splits the record.
    #[inline(always)]
    pub(super) fn parse_fasta_wrapped(
        &mut self,
        block: &[u8],
        masks: &BlockMasks,
        processed_index: usize,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) -> Option<usize> {
        debug_assert!(processed_index < block.len());
        let line_end = masks.line_end_from(processed_index);
        let end = line_end.unwrap_or(block.len());
        if end > processed_index {
            self.writer
                .append_wrapped_bases(masks.two_bits, masks.non_acgt, processed_index, end);
        }
        if self.writer.is_full() {
            self.writer.split_record(true, exchange_buffer);
        }
        line_end
    }

    /// Skips the FASTQ quality line the parser is in, from `processed_index` to its line end
    /// or, if the block has none past it, to the end of the block. Returns where it stopped;
    /// past the line end, the parser moves to the next header.
    #[inline(always)]
    pub(super) fn parse_fastq_quality(
        &mut self,
        block: &[u8],
        masks: &BlockMasks,
        processed_index: usize,
    ) -> usize {
        debug_assert!(processed_index < block.len());
        match masks.line_end_from(processed_index) {
            Some(line_end) => {
                self.state = ParserState::FastqHeader;
                masks.next_line_start(line_end)
            }
            None => block.len(),
        }
    }

    /// The end of an input, for [`Self::finish`].
    pub(super) fn end_input(
        &mut self,
        exchange_buffer: &mut impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        match self.state {
            ParserState::FastaLineStart { .. }
            | ParserState::FastaComment { .. }
            | ParserState::FastaSequence
            | ParserState::FastaWrapped
            | ParserState::FastqSequence => self.writer.end_record(exchange_buffer),
            ParserState::FastaHeader
            | ParserState::FastqHeader
            | ParserState::FastqPlus
            | ParserState::FastqQuality => self.writer.drop_record(),
        }
        self.writer.hand_over(exchange_buffer);
        self.writer.start_record();
    }

    /// Empties the buffers, for an input of `format`, and starts it in `state`.
    pub(super) fn restart(&mut self, format: DnaSequencesFileType, state: ParserState) {
        self.writer.restart(format);
        self.stops.record_has_line = false;
        self.state = state;
        self.last_block_ended_with_cr = false;
        self.ended_short = false;
    }
}
