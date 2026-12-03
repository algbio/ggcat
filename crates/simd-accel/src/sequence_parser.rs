//! Parsing FASTA or FASTQ input a block of 64 bytes at a time, from the masks of
//! [`crate::masks`].

#[cfg(target_arch = "aarch64")]
use crate::masks::Neon;
#[cfg(target_arch = "x86_64")]
use crate::masks::{Avx2, Ssse3};
use crate::masks::{Kernel, MaskKernel, Portable};
use crate::sequence_buffer::{SequenceBuffer, SequenceDescription};
pub use blocks::BLOCK_SIZE;
use blocks::BlockMasks;
use buffer::BufferWriter;
use state_machine::ParserState;
use utils::dna_sequence::DnaSequencesFileType;

mod blocks;
mod buffer;
mod state_machine;

/// What [`SequenceParser::new`] gives a buffer: room for this many bytes of packed bases, 4 M bases.
pub const DEFAULT_BASES_CAPACITY: usize = 1 << 20;
/// What [`SequenceParser::new`] gives a buffer: room for this many bytes of headers.
pub const DEFAULT_IDENT_CAPACITY: usize = 256 << 10;

/// Parses FASTA or FASTQ input into sequences, a block of [`BLOCK_SIZE`] bytes at a time, and
/// hands them over a [`SequenceBuffer`] at a time.
///
/// The buffer goes to the callback, by value, when it is nearly full at the end of a sequence
/// (less than 1/16 of either capacity left), when it is full in the middle of one (with a
/// `copyback_size`), or at the end of the input. The parser goes on in its next buffer, and
/// keeps the one the callback gives back to go on in at the hand-over after.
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
}

impl ParserSettings {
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
    /// `format`, FASTA or FASTQ.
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
    /// only the last slice of the input shorter. `callback` gets the buffer whenever it is
    /// handed over, its sequences' bases already packed two bits each, which `.into()` turns
    /// into io's `CompressedRead`, and gives back a buffer for later: see [`SequenceBuffer`].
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
        callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        self.parse_with_kernel(data, callback);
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
        mut callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        self.writer.append_header(ident);
        self.writer.count_record();
        self.state = ParserState::FastaSequence;
        self.last_block_ended_with_cr = false;
        self.parse_data(bases, &mut callback);
        self.writer.end_record(&mut callback);
        self.state = ParserState::FastaLineStart { wrapped: false };
        self.ended_short = false;
    }

    /// Ends the input: ends the record still open, if any, and hands the buffer over to
    /// `callback`, unless it holds no sequence. The blocks alone cannot tell where the input
    /// ends: one a whole number of blocks long has no shorter last one.
    ///
    /// Only a sequence state can end with a record to add: a FASTA record's last line, or a
    /// FASTQ sequence line cut by the end of the input before its line end. Elsewhere the record
    /// either was added already or has no bases yet, and only its header is dropped.
    pub fn finish(&mut self, mut callback: impl FnMut(SequenceBuffer) -> SequenceBuffer) {
        self.end_input(&mut callback);
    }
}

#[cfg(test)]
#[path = "../../../dev/simd-accel/sequence_parser/tests.rs"]
mod tests;
