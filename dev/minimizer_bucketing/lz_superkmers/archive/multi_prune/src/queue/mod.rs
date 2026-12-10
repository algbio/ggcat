//! A stream's queue: every held superkmer, and every skipped copy as a range over its source, in
//! stream order, from which the prunes ([`prune`]) give each superkmer its multiplicity.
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
//! [`Queue::element_half_bounds`], [`Queue::element_at_half`]). For the elements, `a` and `b` are
//! two flags that come with each push, never computed here: a superkmer's from its include flags (a
//! run's from its first and last superkmers), a range's from the margins that found its edges (see
//! `margins.rs`). An element's half bounds never change, even when a prune removes its neighbour
//! (the neighbour's half becomes a gap), and the neighbour may never come at all: a superkmer kept
//! outside every source range goes to its bucket, its half with it, as no copy counts through it.
//! Debug builds check them against the neighbours' overlap: an element overlapping the one before
//! it is split there, both of them.
//!
//! A range is one element, its copy's edges (its margins were parsed: their superkmers are
//! elements already, or come next), so that the elements come in order of start. Superkmers
//! pushed one right after another (no range between, one packet) form a run, one element: its
//! start the first's, its length up to the last's end, its superkmers encoded in the run arena
//! (`arena.rs`: one code per superkmer, in half units, its half length and, when not implied,
//! its gap from the one before, so that each superkmer's split flags are in its bounds, a gap
//! left by superkmers gone to their buckets included); up to [`RUN_MAX_SUPERKMERS`] superkmers
//! and a span of at most [`RUN_MAX_SPAN_KMERS`] k-mers, beyond which a superkmer starts a new run.
//!
//! Beside it, an index: one [`BinIndexEntry`] per bin of [`INDEX_BIN_KMER_LEN`] bases holding at
//! least one element start, in bin order, pointing to the slice of the queue that covers every
//! element starting in that bin. Empty bins have no entry: a rank bitset over the bins (`rank.rs`,
//! one bit per bin, set when occupied) maps a bin to its entry, `index[rank(bin)]`. Elements come
//! in order of start, so a bin's elements are consecutive in the queue: a push either extends the
//! last entry or appends one. Every push is O(1).
//!
//! The stream's commits reach it as packets of superkmers and ranges (the skipped copies), each
//! item once, in stream order (see `stream.rs`), each prune after a packet, and the last one at
//! the stream's end.

pub mod arena;
pub mod block;
pub mod prune;
pub mod rank;

#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/stats.rs"]
mod stats;
pub use stats::QueueStats;

use arena::{RunArena, RunMembers};
use block::{PacketQueueBlock, PacketQueueBlockBuilder};
use rank::RankBitset;
use std::collections::{HashMap, VecDeque};


/// How many bits of a held superkmer's reference name its bucket, and how many its local index
/// (among the superkmers its packet held).
pub const SUPERKMER_REF_BUCKET_BITS: u32 = 14;
pub const SUPERKMER_REF_LOCAL_INDEX_BITS: u32 = 30;
/// The most buckets a counting stream's superkmers can be written to.
pub const MAX_SUPERKMER_BUCKETS: usize = 1 << SUPERKMER_REF_BUCKET_BITS;
/// The most normal buckets a run counting LZ copies can have: with the duplicates bucket, they
/// fit [`SUPERKMER_REF_BUCKET_BITS`].
pub const MAX_LZ_COUNTING_BUCKETS: usize = 8192;
const _: () = assert!(MAX_LZ_COUNTING_BUCKETS < MAX_SUPERKMER_BUCKETS);
/// The most superkmers a packet can hold.
pub const MAX_SUPERKMER_LOCAL_INDEX: u32 = (1 << SUPERKMER_REF_LOCAL_INDEX_BITS) - 1;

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
/// The bases of one index bin.
pub const INDEX_BIN_KMER_LEN: u64 = 256;
/// The most steps a range's collapse takes (see [`Queue::collapse_range_source`]).
pub const RANGE_COLLAPSE_MAX_STEPS: usize = 32;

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
///                 bits 42-63 its persistent multiplicity post-delta, signed (22 bits; past
///                            them, `POST_DELTA_STORED_WIDE` and the value in
///                            `Queue::wide_post_deltas`)
/// len_kind: u32   bit 31: 1 run, 0 range
///                 bit 30: marked (the prune's: touched, then active; see `Queue::mark_element`)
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

/// The position's bits in `head`, then the split flags', then the multiplicity post-delta's.
const HEAD_START_KMER_BITS: u32 = 40;
const HEAD_START_KMER_MASK: u64 = (1 << HEAD_START_KMER_BITS) - 1;
// The prune works in half-k-mer units, twice the positions: those of a counting stream's bases
// fit the position's bits too.
const _: () = assert!(2 * io::simd::LZ_STREAM_MAX_BASES <= 1 << HEAD_START_KMER_BITS);
const HEAD_FIRST_KMER_SPLIT_BIT: u64 = 1 << 40;
const HEAD_LAST_KMER_SPLIT_BIT: u64 = 1 << 41;
const HEAD_POST_DELTA_SHIFT: u32 = 42;
const HEAD_POST_DELTA_BITS: u32 = 64 - HEAD_POST_DELTA_SHIFT;
/// The post-delta field's mark of a value kept wide, apart (its minimum).
pub const POST_DELTA_STORED_WIDE: i32 = -(1 << (HEAD_POST_DELTA_BITS - 1));

const KIND_IS_RUN_BIT: u32 = 1 << 31;
const KIND_MARKED_BIT: u32 = 1 << 30;
const RANGE_KMER_LEN_MASK: u32 = KIND_MARKED_BIT - 1;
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

    /// Its persistent multiplicity post-delta field (22 bits, signed): [`POST_DELTA_STORED_WIDE`]
    /// if the value is kept apart (see [`Queue::post_delta`]).
    #[inline(always)]
    pub fn post_delta_field(&self) -> i32 {
        (self.start_split_post_delta as i64 >> HEAD_POST_DELTA_SHIFT) as i32
    }

    /// Sets its persistent multiplicity post-delta field (22 bits, signed: within -2^21..2^21).
    #[inline(always)]
    pub fn set_post_delta_field(&mut self, post_delta: i32) {
        debug_assert!(
            (POST_DELTA_STORED_WIDE..-POST_DELTA_STORED_WIDE).contains(&post_delta),
            "a post-delta past {HEAD_POST_DELTA_BITS} bits"
        );
        self.start_split_post_delta = self.start_split_post_delta
            & (HEAD_START_KMER_MASK | HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT)
            | (post_delta as i64 as u64) << HEAD_POST_DELTA_SHIFT;
    }

    /// Whether a post-delta fits the field (not its mark).
    #[inline(always)]
    fn post_delta_fits_field(post_delta: i64) -> bool {
        (POST_DELTA_STORED_WIDE as i64 + 1..-(POST_DELTA_STORED_WIDE as i64)).contains(&post_delta)
    }

    /// Its half-unit bounds `[2s + a, 2e - b)`: `a`, `b` its first and last k-mer split with
    /// the elements pushed before and after it, given when it was pushed (a superkmer's include
    /// flags, a copy's margins) and never changed (see [`Queue::element_half_bounds`]).
    #[inline(always)]
    pub fn half_bounds(&self) -> (u64, u64) {
        (
            2 * self.start_kmer()
                + (self.start_split_post_delta & HEAD_FIRST_KMER_SPLIT_BIT != 0) as u64,
            2 * self.end_kmer()
                - (self.start_split_post_delta & HEAD_LAST_KMER_SPLIT_BIT != 0) as u64,
        )
    }

    /// Whether it is marked (see [`Queue::mark_element`]).
    #[inline(always)]
    pub fn is_marked(&self) -> bool {
        self.kind_and_lengths & KIND_MARKED_BIT != 0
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

    /// The index bin its start lies in.
    #[inline(always)]
    pub fn index_bin(&self) -> u64 {
        self.start_kmer() / INDEX_BIN_KMER_LEN
    }

    /// A range's delta: its source is that many positions before it.
    #[inline(always)]
    pub fn source_delta(&self) -> u64 {
        debug_assert!(self.is_range());
        self.source_delta_or_slice_start as u64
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
            | self.kind_and_lengths & (RUN_FIRST_SPLIT_AT_LAST_BIT | KIND_MARKED_BIT)
            | if last_split_first {
                RUN_LAST_SPLIT_AT_FIRST_BIT
            } else {
                0
            }
            | (slice_byte_len as u32) << RUN_SLICE_BYTE_LEN_SHIFT
            | (superkmer_count - 1) << RUN_SUPERKMER_COUNT_SHIFT
            | span_kmer_len as u32;
    }

    /// Moves a run's slice to `slice_start_byte` in the arena.
    #[inline(always)]
    fn set_arena_slice_start(&mut self, slice_start_byte: u32) {
        debug_assert!(!self.is_range());
        self.source_delta_or_slice_start = slice_start_byte;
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

/// An index entry: the queue slice `[first_element, first_element + element_count)` covering every
/// element starting in one bin, packed in a `u64`: the start (an absolute queue index) in the low
/// 48 bits, the length in the high 16.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct BinIndexEntry(u64);

impl BinIndexEntry {
    const FIRST_ELEMENT_BITS: u32 = 48;
    const FIRST_ELEMENT_MASK: u64 = (1 << Self::FIRST_ELEMENT_BITS) - 1;
    pub const MAX_ELEMENT_COUNT: u64 = u16::MAX as u64;

    #[inline(always)]
    pub fn new(first_element: u64, element_count: u64) -> Self {
        debug_assert!(
            first_element <= Self::FIRST_ELEMENT_MASK && element_count <= Self::MAX_ELEMENT_COUNT
        );
        Self(first_element | element_count << Self::FIRST_ELEMENT_BITS)
    }

    /// The absolute queue index of the slice's first element.
    #[inline(always)]
    pub fn first_element(self) -> u64 {
        self.0 & Self::FIRST_ELEMENT_MASK
    }

    /// The elements in the slice.
    #[inline(always)]
    pub fn element_count(self) -> u64 {
        self.0 >> Self::FIRST_ELEMENT_BITS
    }

    #[inline(always)]
    pub fn set_element_count(&mut self, element_count: u64) {
        debug_assert!(element_count <= Self::MAX_ELEMENT_COUNT);
        self.0 = (self.0 & Self::FIRST_ELEMENT_MASK) | element_count << Self::FIRST_ELEMENT_BITS;
    }

    /// Stretches the slice to cover the element at absolute queue index `element_index` (past its
    /// end).
    #[inline(always)]
    pub fn extend_to_element(&mut self, element_index: u64) {
        self.set_element_count(element_index - self.first_element() + 1);
    }
}

#[derive(Clone)]
pub struct Queue {
    /// The pushed elements, in push order. Element `i` of the deque has absolute index
    /// `first_element_index + i` (a compaction renumbers the elements kept from there).
    elements: VecDeque<QueueElement>,
    first_element_index: u64,
    /// A retain from the back in progress (see [`Self::begin_retain_back`]): the place of the
    /// last element kept, and the last place a lookup may reach (`usize::MAX` when none is in
    /// progress).
    retain_kept_place: usize,
    lookup_place_limit: usize,
    /// The ranges held.
    range_count: u64,
    /// Whether the last element is the last one pushed, no prune since: its split flag at its end
    /// is then checked against the next push's overlap (debug builds).
    is_back_just_pushed: bool,
    /// The elements present at the last prune (its kept ones): the places below it.
    old_element_count: usize,
    /// The persistent post-deltas past their field (marked [`POST_DELTA_STORED_WIDE`]), by place;
    /// during a retain from the back, those of the elements kept, by the place written.
    wide_post_deltas: HashMap<usize, i64>,
    retained_wide_post_deltas: HashMap<usize, i64>,
    /// What [`Self::push_superkmer`] and [`Self::push_range`] pushed and the queue has not taken
    /// yet: the open run (taken at a range, a packet's edge or a prune).
    pending: PacketQueueBlockBuilder,
    /// The runs' superkmers.
    run_arena: RunArena,
    /// One entry per occupied bin, in bin order.
    bin_index: VecDeque<BinIndexEntry>,
    /// One bit per bin up to the last occupied one, set when occupied: a bin's entry is
    /// `bin_index[occupied_bins.rank(bin)]`.
    occupied_bins: RankBitset,
}

impl Queue {
    /// An empty queue of superkmers of `k`-mers and `m`-mers.
    pub fn new(k: usize, m: usize) -> Self {
        Self {
            elements: VecDeque::new(),
            first_element_index: 0,
            retain_kept_place: 0,
            lookup_place_limit: usize::MAX,
            range_count: 0,
            is_back_just_pushed: false,
            old_element_count: 0,
            wide_post_deltas: HashMap::new(),
            retained_wide_post_deltas: HashMap::new(),
            pending: PacketQueueBlockBuilder::new(k, m),
            run_arena: RunArena::new(k, m),
            bin_index: VecDeque::new(),
            occupied_bins: RankBitset::new(),
        }
    }

    /// A packet starts: its superkmers and ranges follow.
    #[inline(always)]
    pub fn begin_packet(&mut self) {
        // A run holds superkmers of one packet (their local indices are the packet's).
        self.take_pending();
    }

    /// A superkmer, in stream order: appended to the open run if it has room left, else the first
    /// of a new run (see [`PacketQueueBlockBuilder::push_superkmer`]). The queue takes it when the
    /// run closes: at the next range, the packet's edge or a prune.
    #[inline(always)]
    pub fn push_superkmer(&mut self, superkmer: &PushedSuperkmer) {
        self.pending.push_superkmer(superkmer);
    }

    /// Closes the open run, if any, and takes it: the next superkmer opens a new one. For a
    /// prune.
    pub fn close_run_for_prune(&mut self) {
        self.take_pending();
        self.is_back_just_pushed = false;
    }

    /// Takes what [`Self::push_superkmer`] and [`Self::push_range`] left pending, if anything.
    #[inline(always)]
    fn take_pending(&mut self) {
        if !self.pending.is_empty() {
            let block = self.pending.take_block();
            self.push_block(&block);
        }
    }

    /// A packet's queue input, or part of it, in stream order after everything pushed (see
    /// [`block`]): its arena bytes appended to the arena, its runs' slices moved by as much, its
    /// ranges collapsed ([`Self::collapse_range_source`]) and pushed one by one, each after the
    /// block's elements before it.
    pub fn push_block(&mut self, block: &PacketQueueBlock) {
        debug_assert!(
            self.pending.is_empty(),
            "a block pushed with superkmers pending"
        );
        let base = u32::try_from(self.run_arena.append_bytes(&block.arena_bytes))
            .expect("a run arena past 4 GiB");
        for &element in &block.elements {
            if element.is_range() {
                self.push_collapsed_range(element);
            } else {
                let mut run = element;
                run.set_arena_slice_start(run.arena_slice().0 + base);
                self.push_element(run);
            }
        }
    }

    /// The superkmers of `run` (a run element), decoded from the arena.
    pub fn run_members(&self, run: &QueueElement) -> RunMembers<'_> {
        let (offset, _) = run.arena_slice();
        self.run_arena
            .run_members(offset, run.superkmer_count() as usize, run.half_bounds().0)
    }

    /// Whether the next superkmer pushed could reallocate the run arena.
    #[inline(always)]
    pub fn arena_next_push_may_grow(&self) -> bool {
        self.run_arena.next_push_may_grow()
    }

    /// The arena's bytes used and reserved.
    pub fn arena_byte_len_and_capacity(&self) -> (usize, usize) {
        (self.run_arena.byte_len(), self.run_arena.byte_capacity())
    }

    /// A range: the copy's destination repeats its source, `copy.delta` bases back. Pushed before
    /// the first superkmer starting at or after its skip: every superkmer of its source was pushed
    /// already. Its element is the part counted through the source, between the copy's edges
    /// (`copy.edges`, in its margins, see `margins.rs`): the margins' superkmers there were left
    /// out at staging, and the destination's own superkmers before (after) the edges come as
    /// pushes, the one ending on the split k-mer at the first
    /// edge overlapping the range by one position at most (the mirror at the last). Taken in
    /// k-mer coordinates: its end is the last edge minus `k - 1`.
    ///
    /// Its half bounds come with it, as the margins found them (`copy.split`).
    ///
    /// Collapsed first (see [`Self::collapse_range_source`]): while its source lies inside one
    /// range, in half units, it points that range's source instead, the same bases.
    #[inline(always)]
    pub fn push_range(&mut self, copy: &SkippedCopy) {
        self.pending.push_range(copy);
        self.take_pending();
    }

    /// Pushes `range`, raw (its copy's delta), collapsed first.
    #[inline(always)]
    fn push_collapsed_range(&mut self, mut range: QueueElement) {
        let delta = self.collapse_range_source(
            range.half_bounds(),
            range.source_delta(),
            RANGE_COLLAPSE_MAX_STEPS,
        );
        range.source_delta_or_slice_start = delta as u32;
        self.push_element(range);
        self.range_count += 1;
    }

    /// The ranges held.
    pub fn range_count(&self) -> u64 {
        self.range_count
    }

    /// The collapse of a range of half bounds `[start, end)` (see [`QueueElement::half_bounds`])
    /// whose source is `delta` bases back: the element holding the source's first k-mer is looked
    /// up (as [`Self::last_place_starting_at_or_before`] takes it, the last one starting at or
    /// before it); if it is a range holding the whole source, in half units, the source's bases are
    /// those of that range's source, its delta further back, and the range points there instead;
    /// and again, at most `max_steps` times. The range repeats the same bases, only from further
    /// back. Returns the delta found. Only elements before the range's start are read: those of its
    /// source, their half bounds final.
    ///
    /// In half units, as the prune passes requests on: a range owning both halves of a k-mer
    /// cannot step into one owning only one of them, whose other half another element holds
    /// (whole superkmers around it would be counted).
    pub fn collapse_range_source(
        &self,
        half_bounds: (u64, u64),
        mut source_delta: u64,
        max_steps: usize,
    ) -> u64 {
        let (start, end) = half_bounds;
        for _ in 0..max_steps {
            let (from, to) = (start - 2 * source_delta, end - 2 * source_delta);
            let kmer = from / 2;
            // The element holding the source's first k-mer: none (a gap) or a run ends it.
            let at = match self.last_place_starting_at_or_before(kmer) {
                Some(at) if kmer < self.elements[at].end_kmer() => at,
                _ => break,
            };
            let element = &self.elements[at];
            if !element.is_range() {
                break;
            }
            // The range must hold the whole source, and in half units: its first (last) k-mer
            // may be split with the element before (after) it, whose half the source cannot take.
            let (half_start, half_end) = element.half_bounds();
            if to > 2 * element.end_kmer() || from < half_start || to > half_end {
                break;
            }
            // Elements keep 32-bit deltas.
            let next = source_delta + element.source_delta();
            if next > u32::MAX as u64 {
                break;
            }
            source_delta = next;
        }
        source_delta
    }

    /// A packet ends.
    #[inline(always)]
    pub fn end_packet(&mut self) {
        self.take_pending();
    }

    /// Appends a new element and indexes it under its start's bin: elements come in order of
    /// start, so its bin is the last occupied one (its entry extended to it) or a later one (a
    /// new entry, and the bins up to it appended: zeros, then its one).
    #[inline(always)]
    fn push_element(&mut self, element: QueueElement) {
        let at = self.first_element_index + self.elements.len() as u64;
        // Its split flags came with it: sharing a k-mer with the element before it (whose end is
        // final: an open run closes first) only if it is split at its first end, and that one at
        // its last, the last pushed (a prune may have removed the one pushed before). Not the
        // converse: the superkmer holding the other half may have gone to its bucket.
        if cfg!(debug_assertions)
            && let Some(previous) = self.elements.back()
            && previous.end_kmer() > element.start_kmer()
        {
            debug_assert!(
                element.start_split_post_delta & HEAD_FIRST_KMER_SPLIT_BIT != 0,
                "{element:?} after {previous:?}: split flag at its first end"
            );
            debug_assert!(
                !self.is_back_just_pushed
                    || previous.start_split_post_delta & HEAD_LAST_KMER_SPLIT_BIT != 0,
                "{previous:?} before {element:?}: split flag at its last end"
            );
        }
        self.is_back_just_pushed = true;
        self.elements.push_back(element);
        self.index_element(at, element);
    }

    /// Indexes `element`, of absolute index `element_index`, past the elements indexed (see
    /// [`Self::push_element`]).
    #[inline(always)]
    fn index_element(&mut self, element_index: u64, element: QueueElement) {
        let bin = element.index_bin();
        if bin + 1 == self.occupied_bins.len() {
            self.bin_index
                .back_mut()
                .expect("the last bin's entry")
                .extend_to_element(element_index);
        } else {
            debug_assert!(
                bin >= self.occupied_bins.len(),
                "an element starting before the last one"
            );
            self.bin_index
                .push_back(BinIndexEntry::new(element_index, 1));
            self.occupied_bins
                .push_zeros(bin - self.occupied_bins.len());
            self.occupied_bins.push_one();
        }
    }

    /// The bucket of stream position `kmer`: the entry of the last occupied bin at or before
    /// its bin (its elements are the first that may hold the position), if any.
    #[inline(always)]
    pub fn last_bin_entry_at_or_before(&self, kmer: u64) -> Option<BinIndexEntry> {
        let bin = kmer / INDEX_BIN_KMER_LEN;
        let occupied = self
            .occupied_bins
            .rank((bin + 1).min(self.occupied_bins.len()));
        occupied
            .checked_sub(1)
            .map(|at| self.bin_index[at as usize])
    }

    /// The place (in `elements`) of the last element starting at or before stream position
    /// `kmer`, if any. The bucket of `kmer` is the last occupied bin at or before its
    /// bin; from its slice's last element, the search steps back to the last element starting at
    /// or before `kmer`: only the bucket of `kmer`'s own bin can hold elements starting
    /// after it, so at most the slice and one element before it. Elements after the slice start
    /// in later bins: no forward search.
    #[inline(always)]
    pub fn last_place_starting_at_or_before(&self, kmer: u64) -> Option<usize> {
        let entry = self.last_bin_entry_at_or_before(kmer)?;
        // Not past the element a retain from the back is at: the places after it hold elements
        // moved (see `begin_retain_back`).
        let mut at =
            ((entry.first_element() + entry.element_count() - 1 - self.first_element_index)
                as usize)
                .min(self.lookup_place_limit);
        while self.elements[at].start_kmer() > kmer {
            at = at.checked_sub(1)?;
        }
        Some(at)
    }

    /// The element containing stream position `kmer`, with its absolute index; `None` if no
    /// element holds it (the elements leave gaps). Where two elements overlap (adjacent superkmer
    /// elements share up to a k-mer), the later one is returned: the last element starting at or
    /// before `kmer` holds it if `kmer` is below its end; if not, no element does (an
    /// element never ends before the one before it: an overlap is partial).
    #[inline(always)]
    pub fn element_at_kmer(&self, kmer: u64) -> Option<(u64, &QueueElement)> {
        let at = self.last_place_starting_at_or_before(kmer)?;
        let element = &self.elements[at];
        (kmer < element.end_kmer()).then_some((self.first_element_index + at as u64, element))
    }

    /// The half-unit bounds `[2s + a, 2e - b)` of the element at `place` (place in `elements`): `a`
    /// is 1 when the element pushed before overlapped it (its first end a split k-mer, whose first
    /// half is that element's), `b` when the one pushed after started before its end (its second
    /// half the next's); given when pushed (see [`QueueElement::half_bounds`]).
    #[inline(always)]
    pub fn element_half_bounds(&self, place: usize) -> (u64, u64) {
        self.elements[place].half_bounds()
    }

    /// The element holding half-unit position `half` (see [`Self::element_half_bounds`]), with its
    /// absolute index; in a gap, `Err` with the place of the first element after `half`, every
    /// element before it ending at or before `half` (the place past the last element if none).
    /// The last element starting at or before its k-mer holds it if within its half bounds; past
    /// its half end, none holds it (none ends past the element after it), the next one is the
    /// first after. The first half of a split k-mer that element starts on is the one before's,
    /// if still there: else a gap, the element starting on the second half the first after (the
    /// holder of the first half, a superkmer, may have gone to its bucket, or been pruned).
    #[inline(always)]
    pub fn element_at_half(&self, half: u64) -> Result<(u64, &QueueElement), usize> {
        let kmer = half >> 1;
        let Some(mut at) = self.last_place_starting_at_or_before(kmer) else {
            return Err(0);
        };
        let (start, end) = self.elements[at].half_bounds();
        if half >= end {
            return Err(at + 1);
        }
        if half < start {
            let Some(before) = at.checked_sub(1) else {
                return Err(at);
            };
            let (start, end) = self.elements[before].half_bounds();
            if !(start <= half && half < end) {
                return Err(at);
            }
            at = before;
        }
        Ok((self.first_element_index + at as u64, &self.elements[at]))
    }

    /// Checks the answer of [`Self::element_at_half`] for `half` against the neighbours it names:
    /// an element found holds `half`; in a gap, the one before the place given ends at or before
    /// `half`, and the one at it (if a lookup may read it, see `lookup_place_limit`) starts after.
    #[cfg(debug_assertions)]
    pub fn check_element_at_half(&self, half: u64, found: Result<u64, usize>) {
        match found {
            Ok(index) => {
                let (start, end) = self.element_half_bounds((index - self.first_element_index) as usize);
                assert!(
                    start <= half && half < end,
                    "half {half}: element {index} found, of half bounds [{start}, {end})"
                );
            }
            Err(next) => {
                if let Some(before) = next.checked_sub(1) {
                    let end = self.element_half_bounds(before).1;
                    assert!(
                        end <= half,
                        "half {half} in a gap before place {next}: place {before} ends at {end}"
                    );
                }
                if next < self.elements.len() && next <= self.lookup_place_limit {
                    let start = self.element_half_bounds(next).0;
                    assert!(
                        start > half,
                        "half {half} in a gap before place {next}: it starts at {start}"
                    );
                }
            }
        }
    }

    /// The index entry of `bin`: the queue slice of the elements starting in it, if any.
    #[inline(always)]
    pub fn bin_index_entry(&self, bin: u64) -> Option<BinIndexEntry> {
        (bin < self.occupied_bins.len() && self.occupied_bins.get(bin))
            .then(|| self.bin_index[self.occupied_bins.rank(bin) as usize])
    }

    /// The bitset of the occupied bins.
    pub fn occupied_bins(&self) -> &RankBitset {
        &self.occupied_bins
    }

    /// The elements held, and the absolute index of the first.
    pub fn elements(&self) -> &VecDeque<QueueElement> {
        &self.elements
    }

    pub fn first_element_index(&self) -> u64 {
        self.first_element_index
    }

    /// Marks the element of absolute index `element_index`: the prune's bit, set when a request
    /// carrying a refcount lands strictly inside it (touched), then when the prune reaches it if it
    /// is active (touched, or reached by a refcount). Cleared on the elements a retain from the
    /// back keeps (see [`Self::retain_back_element`]).
    #[inline(always)]
    pub fn mark_element(&mut self, element_index: u64) {
        self.elements[(element_index - self.first_element_index) as usize].kind_and_lengths |=
            KIND_MARKED_BIT;
    }

    /// Starts a retain from the back: [`Self::retain_back_element`] is then called for every
    /// element, from the last to the first, each one moved to the back if kept, then
    /// [`Self::finish_retain_back`]. Meanwhile the places from the element at hand to the last kept
    /// one hold their own elements (a kept element moves only to a later place): an element below
    /// still sees its neighbours, and lookups reach up to the element at hand only (they never need
    /// more: whatever is looked up meanwhile lies before it). The arena is compacted with them: a
    /// kept run's slice moves up too (see `RunArena::begin_compaction`), lookups reading only
    /// slices at or below the element at hand. No run may be open (its element's slice is not
    /// whole).
    pub fn begin_retain_back(&mut self) {
        assert!(!self.has_open_run(), "a retain with a run open");
        self.run_arena.begin_compaction();
        self.retain_kept_place = self.elements.len();
        self.lookup_place_limit = self.elements.len().saturating_sub(1);
    }

    /// The element at place `place` (the next one from the back) is kept, unmarked, its persistent
    /// post-delta now `post_delta`; or removed, `post_delta` (what it gives the elements below it)
    /// going to the nearest element kept above it, the one written last (none: out of bounds, a
    /// panic; the last element is live, always kept). The lookups reach up to the one before it
    /// from now on.
    #[inline(always)]
    pub fn retain_back_element(&mut self, place: usize, keep: bool, post_delta: i64) {
        debug_assert!(
            place < self.retain_kept_place && place <= self.lookup_place_limit,
            "retained out of order"
        );
        if keep {
            self.retain_kept_place -= 1;
            let mut element = self.elements[place];
            element.kind_and_lengths &= !KIND_MARKED_BIT;
            if !element.is_range() {
                let (offset, size) = element.arena_slice();
                element.set_arena_slice_start(self.run_arena.move_kept_slice(offset, size));
            }
            if QueueElement::post_delta_fits_field(post_delta) {
                element.set_post_delta_field(post_delta as i32);
            } else {
                self.retained_wide_post_deltas
                    .insert(self.retain_kept_place, post_delta);
                element.set_post_delta_field(POST_DELTA_STORED_WIDE);
            }
            self.elements[self.retain_kept_place] = element;
        } else if post_delta != 0 {
            self.add_post_delta_to_last_retained(post_delta);
        }
        self.lookup_place_limit = place.saturating_sub(1);
    }

    /// The place of the element written last by the retain (the one kept last).
    #[inline(always)]
    pub fn last_retained_place(&self) -> usize {
        self.retain_kept_place
    }

    /// Adds `post_delta` to the persistent post-delta of the element written last by the retain
    /// (the nearest kept one above the element at hand; none: out of bounds, a panic).
    #[inline(always)]
    pub fn add_post_delta_to_last_retained(&mut self, post_delta: i64) {
        let slot = self.retain_kept_place;
        let field = self.elements[slot].post_delta_field();
        if field != POST_DELTA_STORED_WIDE
            && QueueElement::post_delta_fits_field(field as i64 + post_delta)
        {
            self.elements[slot].set_post_delta_field(field + post_delta as i32);
        } else {
            self.add_wide_post_delta(slot, field, post_delta);
        }
    }

    #[cold]
    #[inline(never)]
    fn add_wide_post_delta(&mut self, place: usize, field: i32, post_delta: i64) {
        let value = if field == POST_DELTA_STORED_WIDE {
            self.retained_wide_post_deltas[&place]
        } else {
            field as i64
        } + post_delta;
        if QueueElement::post_delta_fits_field(value) {
            self.retained_wide_post_deltas.remove(&place);
            self.elements[place].set_post_delta_field(value as i32);
        } else {
            self.retained_wide_post_deltas.insert(place, value);
            self.elements[place].set_post_delta_field(POST_DELTA_STORED_WIDE);
        }
    }

    /// The persistent post-delta of the element at place `place`.
    #[inline(always)]
    pub fn post_delta(&self, place: usize) -> i64 {
        let field = self.elements[place].post_delta_field();
        if field != POST_DELTA_STORED_WIDE {
            field as i64
        } else {
            self.wide_post_delta(place)
        }
    }

    #[cold]
    #[inline(never)]
    fn wide_post_delta(&self, place: usize) -> i64 {
        self.wide_post_deltas[&place]
    }

    /// Whether the element at place `place` was there at the last prune (kept by it).
    #[inline(always)]
    pub fn was_kept_by_last_prune(&self, place: usize) -> bool {
        place < self.old_element_count
    }

    /// The persistent post-deltas kept apart (past their field).
    pub fn wide_post_delta_count(&self) -> usize {
        self.wide_post_deltas.len()
    }

    /// Whether superkmers or ranges are pending (pushed, not taken yet).
    pub fn has_open_run(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Ends a retain from the back: the elements not kept dropped, the index made again for those
    /// kept (renumbered from `first_element_index`). Returns how many were removed.
    pub fn finish_retain_back(&mut self) -> usize {
        let removed = self.retain_kept_place;
        self.elements.drain(..removed);
        self.lookup_place_limit = usize::MAX;
        // The wide post-deltas, by their new places (both maps keep their capacity); every element
        // kept is old from now on.
        self.wide_post_deltas.clear();
        (self.wide_post_deltas).extend(
            (self.retained_wide_post_deltas.drain()).map(|(slot, value)| (slot - removed, value)),
        );
        self.old_element_count = self.elements.len();
        self.bin_index.clear();
        self.occupied_bins.clear();
        self.range_count = 0;
        // The arena's kept slices, moved to its front: every kept run's offset down by as much.
        let shift = self.run_arena.finish_compaction();
        for at in 0..self.elements.len() {
            let mut element = self.elements[at];
            if !element.is_range() {
                element.set_arena_slice_start(element.arena_slice().0 - shift);
                self.elements[at] = element;
            }
            self.index_element(self.first_element_index + at as u64, element);
            self.range_count += element.is_range() as u64;
        }
        removed
    }



    /// The index: one entry per occupied bin, in bin order.
    pub fn bin_index(&self) -> &VecDeque<BinIndexEntry> {
        &self.bin_index
    }

    /// How many superkmers the last element joins (0 if it is a range, or there is none).
    pub fn open_run_superkmer_count(&self) -> u32 {
        self.pending.open_run_superkmer_count()
    }
}

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/tests.rs"]
mod tests;
