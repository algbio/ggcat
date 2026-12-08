//! A stream's queue elements, as a counting packet's queue input holds them (see [`block`]):
//! every held superkmer, and every skipped copy as a range over its source, in stream order. The
//! queue that takes them and gives each superkmer its multiplicity comes later; for now the
//! stream's commits only check the inputs' order (see `buffer.rs`).
//!
//! Coordinates are k-mer coordinates, taken as each superkmer and range is pushed: a piece of
//! stream bases `[start, end)` is `[start, end - (k - 1))`, the starts of the k-mers it holds (one
//! k-mer, `k` bases: `[start, start + 1)`); starts are stream bases still. Two pieces overlap by
//! one position at most, only neighbours: the split k-mer two superkmers (or a superkmer and a
//! range's edge) hold one half each.
//!
//! Half-k-mer coordinates: a split k-mer at `p` is two halves, `2p` (owned by the piece ending on
//! it) and `2p + 1` (by the piece starting on it), so a piece `[s, e)` is `[2s + a, 2e - b)`, `a`
//! (`b`) 1 when its first (last) end is a split, that is when the piece before overlaps it (the
//! next one starts before its end). In half units no two pieces overlap (see
//! [`QueueElement::half_bounds`]). For the elements, `a` and `b` are two flags that come with each
//! push, never computed here: a superkmer's from its include flags (a run's from its first and
//! last superkmers), a range's from the margins that found its edges (see `margins.rs`). An
//! element's half bounds never change, and its neighbour may never come at all: a superkmer kept
//! outside every source range goes to its bucket, its half with it, as no copy counts through it.
//!
//! A range is one element, its copy's edges (its margins were parsed: their superkmers are
//! elements already, or come next), so that the elements come in order of start. Superkmers
//! pushed one right after another (no range between, one packet) form a run, one element: its
//! start the first's, its length up to the last's end, its superkmers encoded in the run arena
//! (`arena.rs`: one code per superkmer, in half units, its half length and, when not implied,
//! its gap from the one before, so that each superkmer's split flags are in its bounds, a gap
//! left by superkmers gone to their buckets included); up to [`RUN_MAX_SUPERKMERS`] superkmers
//! and a span of at most [`RUN_MAX_SPAN_KMERS`] k-mers, beyond which a superkmer starts a new run.

pub mod arena;
pub mod block;

/// A held superkmer as its packet cut it: its bucket, and its local index, among the superkmers
/// its packet held, in the order they were cut, which is its place in the packet's block of its
/// stream's superkmer file. The packet is not kept in the queue: the stream maps the queue's
/// stream positions to packets.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeldSuperkmerRef {
    pub bucket: u16,
    pub local_index: u32,
}

/// A superkmer pushed: `[start_base, start_base + base_len)` in stream bases, its local index among
/// its packet's held superkmers (`0, 1, 2, ...` in stream order), and whether its first and last
/// k-mers, in stream order, are included (not split points).
#[derive(Clone, Copy, Debug)]
pub struct PushedSuperkmer {
    pub start_base: u64,
    pub base_len: u32,
    pub local_index: u32,
    pub end_kmers_included: (bool, bool),
}

/// A skipped copy pushed: its edges `[start, end)` at the destination, in stream bases (the part
/// counted through its source, see `margins.rs`), whether its first k-mer's first half and its last
/// k-mer's second half are the neighbouring superkmers' (`end_kmers_split`, as the margins found
/// them), its source `source_delta` bases back.
#[derive(Clone, Copy, Debug)]
pub struct SkippedCopy {
    pub edge_bases: (u64, u64),
    pub end_kmers_split: (bool, bool),
    pub source_delta: u64,
}

/// The most superkmers in one run.
pub const RUN_MAX_SUPERKMERS: u32 = 64;
/// A run's span (first start to last end) is at most this many k-mers (12 bits).
pub const RUN_MAX_SPAN_KMERS: u64 = 4095;

/// A pushed element, 16 bytes: `[position, position + length)` in k-mer coordinates (see the
/// module's documentation), a range or a run of superkmers.
///
/// ```text
/// head:     u64   bits 0-39  position: a range's skip start / a run's first superkmer's start
///                            (40 bits: the stream's limit, design/LIMITS.md)
///                 bit 40     its first k-mer split with the element before it (it owns the
///                            k-mer's second half only), given when pushed
///                 bit 41     its last k-mer split with the element after it (it owns the
///                            k-mer's first half only), given when pushed (a run's when it
///                            closes)
///                 bits 42-63 left for the queue's own use, 0 in a queue input
/// len_kind: u32   bit 31: 1 run, 0 range
///                 bit 30: left for the queue's own use, 0 in a queue input
///                 range: bits 0-29 the skip's length (capped by the window's length)
///                 run:   bits 0-11 span (last end - first start), bits 12-17 superkmers - 1,
///                        bits 18-27 slice bytes in the arena, bit 28 the first superkmer is one
///                        k-mer split at its last end, bit 29 the last is one k-mer split at its
///                        first end
/// word:     u32   range: its copy's delta (its source is that many positions before it)
///                 run:   its slice's byte offset in the arena
/// ```
#[derive(Copy, Clone, Debug)]
pub struct QueueElement {
    start_split_post_delta: u64,
    kind_and_lengths: u32,
    source_delta_or_slice_start: u32,
}

const _: () = assert!(std::mem::size_of::<QueueElement>() == 16);

/// The position's bits in `head`, then the split flags'.
const HEAD_START_KMER_BITS: u32 = 40;
const HEAD_START_KMER_MASK: u64 = (1 << HEAD_START_KMER_BITS) - 1;
const HEAD_FIRST_KMER_SPLIT_BIT: u64 = 1 << 40;
const HEAD_LAST_KMER_SPLIT_BIT: u64 = 1 << 41;

const KIND_IS_RUN_BIT: u32 = 1 << 31;
const KIND_RESERVED_BIT: u32 = 1 << 30;
const RANGE_KMER_LEN_MASK: u32 = KIND_RESERVED_BIT - 1;
const RUN_SPAN_KMER_MASK: u32 = 0xfff;
const RUN_SUPERKMER_COUNT_SHIFT: u32 = 12;
const RUN_SUPERKMER_COUNT_MASK: u32 = 0x3f;
const RUN_SLICE_BYTE_LEN_SHIFT: u32 = 18;
const RUN_SLICE_BYTE_LEN_MASK: u32 = 0x3ff;
const RUN_FIRST_SPLIT_AT_LAST_BIT: u32 = 1 << 28;
const RUN_LAST_SPLIT_AT_FIRST_BIT: u32 = 1 << 29;
const _: () = assert!(
    RUN_MAX_SPAN_KMERS <= RUN_SPAN_KMER_MASK as u64
        && RUN_MAX_SUPERKMERS <= RUN_SUPERKMER_COUNT_MASK + 1
);

impl QueueElement {
    /// A range: `[start_kmer, start_kmer + kmer_len)` (k-mers between its copy's edges), its source
    /// `source_delta` positions before.
    pub fn new_range(start_kmer: u64, kmer_len: u64, source_delta: u64) -> Self {
        Self {
            start_split_post_delta: start_kmer,
            kind_and_lengths: u32::try_from(kmer_len)
                .ok()
                .filter(|&length| length <= RANGE_KMER_LEN_MASK)
                .expect("a range of 2^30 k-mers or more"),
            source_delta_or_slice_start: u32::try_from(source_delta)
                .expect("a copy's delta beyond 32 bits"),
        }
    }

    /// With its split flags `(first, last)`: its first k-mer's first half, its last k-mer's second
    /// half, the neighbouring elements' (see [`Self::half_bounds`]).
    fn with_split_flags(mut self, (first, last): (bool, bool)) -> Self {
        self.start_split_post_delta = self.start_split_post_delta
            & !(HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT)
            | if first { HEAD_FIRST_KMER_SPLIT_BIT } else { 0 }
            | if last { HEAD_LAST_KMER_SPLIT_BIT } else { 0 };
        self
    }

    /// A run of one superkmer `[start_kmer, start_kmer + span_kmer_len)`, its slice at
    /// `slice_start_byte` in the arena, `slice_byte_len` bytes long, `edge_flags` its first's
    /// split-last and last's split-first.
    fn new_run(
        start_kmer: u64,
        span_kmer_len: u64,
        slice_start_byte: usize,
        slice_byte_len: usize,
        edge_flags: (bool, bool),
    ) -> Self {
        let mut run = Self {
            start_split_post_delta: start_kmer,
            kind_and_lengths: KIND_IS_RUN_BIT | span_kmer_len as u32,
            source_delta_or_slice_start: u32::try_from(slice_start_byte)
                .expect("a run arena past 4 GiB"),
        };
        run.set_arena_slice_byte_len(slice_byte_len);
        run.set_run_edge_split_flags(edge_flags);
        run
    }

    /// Its start (k-mers): the low 40 bits of `start_split_post_delta`, a position below the
    /// stream's limit (design/LIMITS.md; not checked).
    #[inline(always)]
    pub fn start_kmer(&self) -> u64 {
        self.start_split_post_delta & HEAD_START_KMER_MASK
    }

    /// Its half-unit bounds `[2s + a, 2e - b)`: `a`, `b` its first and last k-mer split with
    /// the elements pushed before and after it, given when it was pushed (a superkmer's include
    /// flags, a copy's margins) and never changed.
    #[inline(always)]
    pub fn half_bounds(&self) -> (u64, u64) {
        (
            2 * self.start_kmer()
                + (self.start_split_post_delta & HEAD_FIRST_KMER_SPLIT_BIT != 0) as u64,
            2 * self.end_kmer()
                - (self.start_split_post_delta & HEAD_LAST_KMER_SPLIT_BIT != 0) as u64,
        )
    }

    /// Whether it is a range (else a run of superkmers).
    #[inline(always)]
    pub fn is_range(&self) -> bool {
        self.kind_and_lengths & KIND_IS_RUN_BIT == 0
    }

    /// Its length in k-mers: a range's, a run's span.
    #[inline(always)]
    pub fn kmer_len(&self) -> u64 {
        let mask = if self.is_range() {
            RANGE_KMER_LEN_MASK
        } else {
            RUN_SPAN_KMER_MASK
        };
        (self.kind_and_lengths & mask) as u64
    }

    /// The base after its last.
    #[inline(always)]
    pub fn end_kmer(&self) -> u64 {
        self.start_kmer() + self.kmer_len()
    }

    /// A run's superkmers.
    #[inline(always)]
    pub fn superkmer_count(&self) -> u32 {
        debug_assert!(!self.is_range());
        (self.kind_and_lengths >> RUN_SUPERKMER_COUNT_SHIFT & RUN_SUPERKMER_COUNT_MASK) + 1
    }

    /// A run's slice: its offset in the arena, and its bytes.
    #[inline(always)]
    pub fn arena_slice(&self) -> (u32, usize) {
        debug_assert!(!self.is_range());
        (
            self.source_delta_or_slice_start,
            (self.kind_and_lengths >> RUN_SLICE_BYTE_LEN_SHIFT & RUN_SLICE_BYTE_LEN_MASK) as usize,
        )
    }

    /// A run's edge flags: its first superkmer is one k-mer split at its last end, its last is
    /// one split at its first end.
    pub fn run_edge_split_flags(&self) -> (bool, bool) {
        (
            self.kind_and_lengths & RUN_FIRST_SPLIT_AT_LAST_BIT != 0,
            self.kind_and_lengths & RUN_LAST_SPLIT_AT_FIRST_BIT != 0,
        )
    }

    /// A run's closing write: its span, superkmers, slice bytes, and its last superkmer's edge
    /// flag (the first's is kept).
    #[inline(always)]
    fn write_closed_run(
        &mut self,
        span_kmer_len: u64,
        superkmer_count: u32,
        slice_byte_len: usize,
        last_split_first: bool,
    ) {
        debug_assert!(
            span_kmer_len <= RUN_MAX_SPAN_KMERS
                && (1..=RUN_MAX_SUPERKMERS).contains(&superkmer_count)
        );
        debug_assert!(
            slice_byte_len <= RUN_SLICE_BYTE_LEN_MASK as usize,
            "a run's slice of {slice_byte_len} bytes"
        );
        self.kind_and_lengths = KIND_IS_RUN_BIT
            | self.kind_and_lengths & RUN_FIRST_SPLIT_AT_LAST_BIT
            | if last_split_first {
                RUN_LAST_SPLIT_AT_FIRST_BIT
            } else {
                0
            }
            | (slice_byte_len as u32) << RUN_SLICE_BYTE_LEN_SHIFT
            | (superkmer_count - 1) << RUN_SUPERKMER_COUNT_SHIFT
            | span_kmer_len as u32;
    }

    #[inline(always)]
    fn set_arena_slice_byte_len(&mut self, slice_byte_len: usize) {
        assert!(
            slice_byte_len <= RUN_SLICE_BYTE_LEN_MASK as usize,
            "a run's slice of {slice_byte_len} bytes"
        );
        self.kind_and_lengths = self.kind_and_lengths
            & !(RUN_SLICE_BYTE_LEN_MASK << RUN_SLICE_BYTE_LEN_SHIFT)
            | (slice_byte_len as u32) << RUN_SLICE_BYTE_LEN_SHIFT;
    }

    #[inline(always)]
    fn set_run_edge_split_flags(&mut self, (first, last): (bool, bool)) {
        self.kind_and_lengths = self.kind_and_lengths
            & !(RUN_FIRST_SPLIT_AT_LAST_BIT | RUN_LAST_SPLIT_AT_FIRST_BIT)
            | if first {
                RUN_FIRST_SPLIT_AT_LAST_BIT
            } else {
                0
            }
            | if last { RUN_LAST_SPLIT_AT_FIRST_BIT } else { 0 };
    }
}
