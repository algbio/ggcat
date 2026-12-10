//! The sequences the parser hands over, many at a time: their headers and packed bases in two
//! vectors, and where each sequence is in them.

use crate::compressed_read::SimdCompressedRead;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use utils::dna_sequence::{DnaSequence, DnaSequencesFileType};

/// The bases a counting stream may span, its skipped bases and the bytes that are not ACGT
/// included: its queue stores a position in 40 bits, and prunes in half-k-mer units, twice the
/// positions.
pub const LZ_STREAM_MAX_BASES: u64 = 1 << 39;

/// The span at which the parser cuts a counting stream whatever its soft limits (see
/// [`LzStreamLimits`]). Checked at every hand-over and every stop, so a stream goes past it by
/// at most one skip, under 2^32 bases, and one buffer: the slack below keeps that well inside
/// [`LZ_STREAM_MAX_BASES`].
pub const LZ_STREAM_HARD_SPAN_BASES: u64 = 1 << 38;
const _: () = assert!(LZ_STREAM_HARD_SPAN_BASES + (1 << 32) + (1 << 36) < LZ_STREAM_MAX_BASES);

/// The next counting stream id, unique in the process.
static NEXT_LZ_STREAM: AtomicU64 = AtomicU64::new(0);

/// A new counting stream id, unique in the process: for a new decoder stream, or for a counting
/// stream a cut starts.
pub fn next_lz_stream_id() -> u64 {
    NEXT_LZ_STREAM.fetch_add(1, Ordering::Relaxed)
}

/// When the parser cuts a counting stream, starting a new one in the same decoder stream: at the
/// first hand-over or stop where its span reaches `hard_span_bases`, or the bases of its packets'
/// sequences reach `soft_parsed_bases`, or their copies `soft_copies`, once it spans
/// `soft_min_windows` times the stream's LZ window. `u64::MAX` is no limit.
///
/// A cut costs the copies after it whose sources lie before it, which reach back one window at
/// most: about half a window's copies were lost at each cut measured. Spanning `soft_min_windows`
/// windows, a counting stream loses about `1 / (2 soft_min_windows)` of its copies, however
/// dense they are, which the soft limits alone do not bound.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct LzStreamLimits {
    pub hard_span_bases: u64,
    pub soft_parsed_bases: u64,
    pub soft_copies: u64,
    pub soft_min_windows: u64,
}

impl LzStreamLimits {
    /// The soft limits given, the hard one at [`LZ_STREAM_HARD_SPAN_BASES`].
    pub const fn production(
        soft_parsed_bases: u64,
        soft_copies: u64,
        soft_min_windows: u64,
    ) -> Self {
        Self {
            hard_span_bases: LZ_STREAM_HARD_SPAN_BASES,
            soft_parsed_bases,
            soft_copies,
            soft_min_windows,
        }
    }

    /// No soft limit, the hard one at [`LZ_STREAM_HARD_SPAN_BASES`]: a soft limit set on it
    /// applies at any span.
    pub const fn hard_only() -> Self {
        Self::production(u64::MAX, u64::MAX, 0)
    }
}

/// Which limit a cut was taken for, see [`LzStreamLimits`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CutReason {
    Soft,
    Hard,
}

/// How a counting stream started by a cut follows the one before it, in the same decoder stream:
/// see [`LzPacketInfo::cut`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct StreamCut {
    /// The counting stream it continues.
    pub previous_stream: u64,
    /// Its base 0, as a base of the decoder stream (the first counting stream's coordinates).
    pub origin_base: u64,
    pub reason: CutReason,
}

/// What a packet of a stream with LZ copies is: see [`SequenceBuffer::lz_packet`].
///
/// The stream is a counting stream: a decoder stream (one compressed stream, which can span
/// many archive members) has one, or more when the parser cuts it to keep each within its limits
/// (see [`LzStreamLimits`]). Each counting stream has its own base coordinates, from 0, its
/// packets numbered from 0, and is counted on its own: a copy is skipped in it only if its
/// source lies in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LzPacketInfo {
    /// The counting stream, unique in the process.
    pub stream: u64,
    /// The packet's index among the stream's, from 0, in stream order.
    pub packet: u64,
    /// The bases of the stream the packet is in charge of, in base coordinates: from the end of
    /// the packet before it to its cut. The ranges of a stream's packets tile its bases, from 0.
    pub base_range: Range<u64>,
    /// Whether it is the stream's end marker: its last packet, with no sequence or record.
    pub stream_end: bool,
    /// The stream's LZ window when the packet was handed over, in bytes, at least the farthest
    /// a copy's source lies before its destination in bases: the largest its decoder declared
    /// so far.
    pub window: u64,
    /// On the first packet of a counting stream a cut started: the one it continues, and where;
    /// `None` on any other packet.
    pub cut: Option<StreamCut>,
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
    /// On a packet, the bases covered by a copy's source: see [`Self::source_base_ranges`].
    pub(crate) source_base_ranges: Vec<Range<u64>>,
    /// On a packet, where each of the finder's lanes starts, if placed: see
    /// [`Self::lane_starts_in_buffer`].
    pub(crate) lane_starts_in_buffer: Vec<usize>,
    /// See [`Self::input_bases`].
    pub(crate) input_bases: u64,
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
            source_base_ranges: Vec::new(),
            lane_starts_in_buffer: Vec::new(),
            input_bases: 0,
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

    /// How many bases of the input the buffer is in charge of: the bytes of the sequence lines
    /// the parser read since it handed the buffer before it over, those that are not ACGT and
    /// those of the sequences left out included, and the bases of the LZ copies it skipped. The
    /// buffers count each base of the input once, the bases a split record repeats included.
    pub fn input_bases(&self) -> u64 {
        self.input_bases
    }

    /// On a packet, the copies skipped inside the buffer's base range, in stream order. Else
    /// empty.
    pub fn copy_destinations(&self) -> &[CopyDestination] {
        &self.copy_destinations
    }

    /// On a packet, the bases covered by at least one copy's source, in base coordinates: every
    /// copy the stream's decoder found, skipped or not, whose source overlaps the bases of the
    /// packet's sequences. In stream order, not overlapping; a range never ends where the next
    /// starts. A skipped copy counts only through the superkmers between its edges at the source,
    /// which lie inside its source: a superkmer not inside one of these ranges is counted
    /// through by no copy. Else empty.
    pub fn source_base_ranges(&self) -> &[Range<u64>] {
        &self.source_base_ranges
    }

    /// Sets the source ranges by hand (see [`Self::source_base_ranges`]): for tests.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn test_set_source_base_ranges(&mut self, ranges: &[Range<u64>]) {
        self.source_base_ranges.clear();
        self.source_base_ranges.extend_from_slice(ranges);
    }

    /// On a packet from a parser that places lanes (see
    /// [`crate::sequence_parser::SequenceParser::with_packet_lane_count`]), where each lane of the
    /// SIMD minimizer finder starts, in bases of [`Self::bases`], never decreasing: each lane holds
    /// the bases from its start to `k - 1` bases past the next one's. Else empty: the finder splits
    /// the bases evenly.
    ///
    /// No lane's edge falls where it would change a superkmer that a skipped copy's margins look at
    /// (see [`Self::compute_lane_starts`]): the margins of a copy, like its full copy, are never
    /// split, here between lanes, as no full copy is between packets.
    pub fn lane_starts_in_buffer(&self) -> &[usize] {
        &self.lane_starts_in_buffer
    }

    /// Places the lanes at `starts` by hand, never decreasing, from the first sequence's first
    /// base (see [`Self::lane_starts_in_buffer`]): for the finder's tests.
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn test_set_lane_starts_in_buffer(&mut self, starts: &[usize]) {
        self.lane_starts_in_buffer.clear();
        self.lane_starts_in_buffer.extend_from_slice(starts);
    }

    /// Places the starts of `lanes` lanes (see [`Self::lane_starts_in_buffer`]): the even split of
    /// its bases, each cut moved off the copies' margins, `margin` bases each.
    ///
    /// A lane's edge at base `p`, the lane before it ending at `p + k - 1`, changes only the
    /// superkmers starting from `p - margin` to `p`: the run of windows of one minimizer holding
    /// the window at `p` spans at most `k - m` of them, and a superkmer `2k - m = margin` bases. At
    /// or before a sequence's first base, or at or after its last, it changes none: it cuts the
    /// sequence in no part, as a piece shorter than a k-mer gives none. A start margin, the last
    /// `copy_margin` bases of a sequence, looks at the superkmers starting in its bases and in the
    /// `copy_margin` before them (the one kept before its edge); an end margin, the first
    /// `copy_margin` bases of a sequence, at those starting in its bases. So no cut is placed in
    /// the last `2 * copy_margin` bases of a sequence ending at a skip with a margin before it, nor
    /// in the first `2 * copy_margin` of one starting at a skip with a margin after it: such a cut
    /// goes to that edge of the sequence, where the parser cut it anyway. A cut between two
    /// sequences stays. A lane's start thus moves at most `2 * copy_margin` bases.
    pub(crate) fn compute_lane_starts(&mut self, lane_count: usize, copy_margin: u64) {
        self.lane_starts_in_buffer.clear();
        let (Some(first), Some(last)) = (self.sequences.first(), self.sequences.last()) else {
            return;
        };
        let (start, end) = (first.bases_start, last.bases_start + last.bases_len);
        let stride = (end - start).div_ceil(lane_count);
        self.lane_starts_in_buffer.push(start);
        for lane in 1..lane_count {
            let cut =
                self.compute_lane_start_skip_margins(start + lane * stride, end, 2 * copy_margin);
            let previous = *self.lane_starts_in_buffer.last().unwrap();
            self.lane_starts_in_buffer.push(cut.max(previous));
        }
    }

    /// Where a lane's edge goes instead of base `cut`, of the bases ending at `buffer_end`: see
    /// [`Self::compute_lane_starts`], with `guard_len` bases kept clear on the side of each margin.
    fn compute_lane_start_skip_margins(
        &self,
        cut: usize,
        buffer_end: usize,
        guard_len: u64,
    ) -> usize {
        if cut >= buffer_end {
            return buffer_end;
        }
        // The sequence holding the cut, or the first after it.
        let index = (self.sequences).partition_point(|sequence| {
            sequence.bases_start + sequence.bases_len <= cut
        });
        let sequence = &self.sequences[index];
        if cut <= sequence.bases_start {
            return cut;
        }
        let first_base = self.stream_bases[index];
        let offset = (cut - sequence.bases_start) as u64;
        let bases = sequence.bases_len as u64;
        let destinations = &self.copy_destinations;
        // Near its end, as it ends at a skip with a margin before it.
        let at = destinations.partition_point(|copy| copy.start_base < first_base + bases);
        if let Some(copy) = destinations.get(at)
            && copy.start_base == first_base + bases
            && copy.margin_before > 0
            && bases - offset <= guard_len
        {
            return sequence.bases_start + sequence.bases_len;
        }
        // Near its start, as it starts at a skip's end with a margin after it.
        let at = destinations.partition_point(|copy| copy.start_base + (copy.bases as u64) < first_base);
        if let Some(copy) = destinations.get(at)
            && copy.start_base + copy.bases as u64 == first_base
            && copy.margin_after > 0
            && offset < guard_len
        {
            return sequence.bases_start;
        }
        cut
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
        self.source_base_ranges.clear();
        self.lane_starts_in_buffer.clear();
        self.input_bases = 0;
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
