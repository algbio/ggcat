//! The sequences the parser hands over, many at a time: their headers and packed bases in two
//! vectors, and where each sequence is in them.

use crate::compressed_read::SimdCompressedRead;
use std::ops::Range;
use utils::dna_sequence::{DnaSequence, DnaSequencesFileType};

/// What a packet of a stream with LZ copies is: see [`SequenceBuffer::lz_packet`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LzPacketInfo {
    /// The stream, unique in the process.
    pub stream: u64,
    /// The packet's index among the stream's, from 0, in stream order.
    pub packet: u64,
    /// The bases of the stream the packet is in charge of, in base coordinates: from the end of
    /// the packet before it to its cut. The ranges of a stream's packets tile its bases.
    pub base_range: Range<u64>,
    /// Whether it is the stream's end marker: its last packet, with no sequence or record.
    pub stream_end: bool,
    /// The stream's LZ window when the packet was handed over, in bytes, at least the farthest
    /// a copy's source lies before its destination in bases: the largest its decoder declared
    /// so far.
    pub window: u64,
}

/// A copy the parser skipped: see [`SequenceBuffer::copy_destinations`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CopyDestination {
    /// The bases skipped, `[start_base, start_base + bases)`, repeat
    /// `[source_start_base, source_start_base + bases)`, in base coordinates.
    pub start_base: u64,
    pub source_start_base: u64,
    pub bases: u32,
    /// The bases of the copy the parser read just before and just after the skipped ones, in
    /// the same record: the destination's full copy
    /// `[start_base - margin_before, start_base + bases + margin_after)` repeats the source's
    /// `[source_start_base - margin_before, source_start_base + bases + margin_after)`, base for
    /// base, with no record start inside. The copy margin (`2k - m` when counting), or none when
    /// the skip starts at a record's first base or ends at a record's last.
    pub margin_before: u32,
    pub margin_after: u32,
}

/// Where one sequence of a [`SequenceBuffer`] is.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SequenceDescription {
    /// Its header: `ident_len` bytes of [`SequenceBuffer::ident`] from `ident_start`, with its
    /// `>` or `@` but without its line ending; none when the headers are not kept.
    pub ident_start: usize,
    pub ident_len: usize,
    /// Its first base in [`SequenceBuffer::bases`], counted in bases from its start.
    pub bases_start: usize,
    /// How many bases it has.
    pub bases_len: usize,
}

/// A batch of sequences of one input, as the parser hands them over.
///
/// The bases are packed four per byte, base `i` in bits `2 * (i % 4)` of byte `i / 4`, A=0, C=1,
/// T=2, G=3, as io's `CompressedRead` holds them. Each sequence starts in a byte of its own, not
/// at the next free base: the bits before its first base in that byte, and up to 15 bytes before
/// it, may be unused, which is what keeps writing FASTQ sequences free of shifts. A sequence too
/// long for the buffer is handed over in parts, each starting with the last bases of the one
/// before (the parser's `copyback_size`), all with the same header.
///
/// Sequences hold only ACGT bases: a record is split at its other bytes, such as `N`, into
/// several sequences with its header, those shorter than the parser's `min_seqlen` left out. The
/// bytes split at stay in [`Self::bases`], between the sequences, as the bases their bits make.
///
/// The parser hands each buffer by value to the caller's `exchange_buffer`, to keep or send
/// away, and goes on in another one, which `exchange_buffer` gives back: a new one from
/// [`Self::new`], which holds no memory, or one it is done with. The parser clears it and makes
/// the room it needs in it. A buffer handed over ends at its last sequence, its bases and its
/// headers alike.
pub struct SequenceBuffer {
    pub(crate) ident: Vec<u8>,
    pub(crate) bases: Vec<u8>,
    pub(crate) sequences: Vec<SequenceDescription>,
    /// The index of each sequence's record, from a parser `with_record_indices`; else empty.
    pub(crate) record_indices: Vec<u64>,
    pub(crate) format: DnaSequencesFileType,
    /// Set on the packets of a stream with counted LZ copies.
    pub(crate) lz: Option<LzPacketInfo>,
    /// On a packet, the base coordinate of each sequence's first base.
    pub(crate) stream_bases: Vec<u64>,
    /// On a packet, the copies skipped inside the buffer's base range, in stream order.
    pub(crate) copy_destinations: Vec<CopyDestination>,
}

impl SequenceBuffer {
    /// An empty buffer holding no memory, for an `exchange_buffer` to give the parser: the parser
    /// makes the room it needs in it, and sets its format.
    pub fn new() -> Self {
        Self {
            ident: Vec::new(),
            bases: Vec::new(),
            sequences: Vec::new(),
            record_indices: Vec::new(),
            format: DnaSequencesFileType::FASTA,
            lz: None,
            stream_bases: Vec::new(),
            copy_destinations: Vec::new(),
        }
    }

    /// How many sequences it holds.
    pub fn len(&self) -> usize {
        self.sequences.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sequences.is_empty()
    }

    /// Whether it has neither a sequence nor a skipped copy: then there is nothing to hand over.
    pub fn holds_nothing(&self) -> bool {
        self.sequences.is_empty() && self.copy_destinations.is_empty()
    }

    /// The format of the input the sequences come from.
    pub fn format(&self) -> DnaSequencesFileType {
        self.format
    }

    /// Where each sequence is, in the order of the input.
    pub fn descriptions(&self) -> &[SequenceDescription] {
        &self.sequences
    }

    /// The headers of all the sequences, one after the other.
    pub fn ident(&self) -> &[u8] {
        &self.ident
    }

    /// The bases of all the sequences, packed.
    pub fn bases(&self) -> &[u8] {
        &self.bases
    }

    /// The index of each sequence's record, in the order of [`Self::descriptions`], from a parser
    /// made `with_record_indices`; empty from any other.
    pub fn record_indices(&self) -> &[u64] {
        &self.record_indices
    }

    /// What packet of a stream with LZ copies it is, if it is one: from a parser with tracked
    /// output, which reads a FASTA file whose copies it follows. A packet holds bases: those of
    /// its sequences, and virtually those of the copies it skipped.
    pub fn lz_packet(&self) -> Option<&LzPacketInfo> {
        self.lz.as_ref()
    }

    /// On a packet, the base coordinate of each sequence's first base, in the order of
    /// [`Self::descriptions`]: how many bases the stream has before it, every byte of its FASTA
    /// sequence lines counted, those that are not ACGT and those skipped included. Else empty.
    pub fn stream_bases(&self) -> &[u64] {
        &self.stream_bases
    }

    /// On a packet, the copies skipped inside the buffer's base range, in stream order. Else
    /// empty.
    pub fn copy_destinations(&self) -> &[CopyDestination] {
        &self.copy_destinations
    }

    /// The sequence `description` describes, which has to be one of this buffer's.
    pub fn sequence(
        &self,
        description: &SequenceDescription,
    ) -> DnaSequence<'_, SimdCompressedRead<'_>> {
        let start = description.bases_start;
        DnaSequence {
            ident_data: &self.ident
                [description.ident_start..description.ident_start + description.ident_len],
            seq: SimdCompressedRead::new(
                &self.bases[start / 4..],
                (start % 4) as u8,
                description.bases_len,
            ),
            format: self.format,
        }
    }

    /// Every sequence, in the order of the input.
    pub fn sequences(&self) -> impl Iterator<Item = DnaSequence<'_, SimdCompressedRead<'_>>> {
        self.sequences
            .iter()
            .map(|description| self.sequence(description))
    }

    /// Empties it, keeping its memory.
    pub fn clear(&mut self) {
        self.ident.clear();
        self.bases.clear();
        self.sequences.clear();
        self.record_indices.clear();
        self.lz = None;
        self.stream_bases.clear();
        self.copy_destinations.clear();
    }

    /// Empties it for an input of `format`, with room for `bases` bytes of bases and `ident` of
    /// headers: exactly that much if it has less, nothing allocated if it has as much already.
    pub(crate) fn prepare(&mut self, format: DnaSequencesFileType, bases: usize, ident: usize) {
        self.clear();
        self.format = format;
        self.bases.reserve_exact(bases);
        self.ident.reserve_exact(ident);
    }
}

impl Default for SequenceBuffer {
    fn default() -> Self {
        Self::new()
    }
}
