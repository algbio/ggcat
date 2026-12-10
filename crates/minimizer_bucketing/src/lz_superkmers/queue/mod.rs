//! A stream's queue: every held superkmer, and every skipped copy as a range over its source, in
//! stream order, from which the flush ([`flush`]) at the stream's end gives each superkmer its
//! multiplicity.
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
//! [`QueueElement::half_bounds`]). For the elements, `a` and `b` are
//! two flags that come with each push, never computed here: a superkmer's from its include flags (a
//! run's from its first and last superkmers), a range's from the margins that found its edges (see
//! `margins.rs`). An element's half bounds never change, and its neighbour may never come at all:
//! a superkmer kept outside every source range goes to its bucket, its half with it, as no copy
//! counts through it (its half is a gap).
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
//! Beside it, an index: one `u32` per bin of [`INDEX_BIN_KMER_LEN`] k-mers holding at least one
//! element start, in bin order: the place in the queue of the last element starting in it (a
//! lookup starts there and steps back). Empty bins have no entry: a rank bitset over the bins
//! (`rank.rs`, one bit per bin, set when occupied) maps a bin to its entry,
//! `bin_last_elements[rank(bin)]`. Elements come in order of start: a push either moves the last
//! entry to it or appends one. Every push is O(1). At most `2^32` elements.
//!
//! The stream's commits reach it as packets of superkmers and ranges (the skipped copies), each
//! item once, in stream order (see `stream.rs`), and the flush at the stream's end.

pub mod arena;
pub mod block;
pub mod flush;
pub mod rank;

#[cfg(any(test, feature = "detailed-stats"))]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/stats.rs"]
mod stats;
#[cfg(any(test, feature = "detailed-stats"))]
pub use stats::QueueStats;

use arena::{RunArena, RunMembers};
use block::PacketQueueBlock;
use flush::FlushBuffers;
use rank::RankBitset;
use parking_lot::Mutex;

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
/// Asks for the cache line at `at`: never faults, whatever the address.
#[inline(always)]
fn prefetch<T>(at: *const T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch reads nothing and never faults.
    unsafe {
        std::arch::x86_64::_mm_prefetch(at as *const i8, std::arch::x86_64::_MM_HINT_T0)
    };
    #[cfg(not(target_arch = "x86_64"))]
    let _ = at;
}


/// The fewest elements a queue holds for a block's ranges to be collapsed in a batch (see
/// [`Queue::push_block`]): below, its elements and index sit in the caches, and the batch's extra
/// passes cost more than the misses they overlap (measured: ungated, a push took up to 10%
/// longer; gated here, up to 14% less).
#[cfg(not(test))]
const RANGE_COLLAPSE_BATCH_MIN_ELEMENTS: usize = 1 << 18;
/// In tests, every queue: their queues are small, and the batch must be exercised.
#[cfg(test)]
const RANGE_COLLAPSE_BATCH_MIN_ELEMENTS: usize = 0;

/// One range of a block's batched collapse (see [`Queue::push_block`]): its half bounds and
/// source delta (collapsed so far), its place in the block, and the lookup of its current step:
/// its source's first k-mer, then the place of the element it found (none: stop).
#[derive(Clone, Copy)]
struct BatchedCollapse {
    half_bounds: (u64, u64),
    source_delta: u64,
    block_index: u32,
    kmer: u64,
    place: Option<usize>,
}

/// The most ranges a stream's queue may hold, so that every multiplicity is below `2^31`: a
/// k-mer's is 1 plus at most 1 per range (one occurrence per copy reaching it, through the copies
/// between), at most `2^31 - 1`. The flush's requests rely on it: their deltas are 32 bits,
/// checked in debug builds only (see `flush/request.rs`); the stream's cuts must keep below it.
pub const MAX_STREAM_RANGES: u64 = (1 << 31) - 2;

/// Checks that a counting stream within the hard thresholds `hard`, and the packets a cut may come
/// late (see `io::simd::LzStreamLimits`), of at most `max_packet_bases` bases each, stays within
/// the bounds of its queue:
/// - its ranges, one per copy, [`MAX_STREAM_RANGES`];
/// - its run arena, 4 GiB: the bound fed back on its bytes (see `io::simd::LzStreamFeedback`),
///   a packet charged [`io::simd::LZ_ARENA_BYTES_PER_PARSED_BASE`] a parsed base until encoded,
///   at least [`arena::MAX_BYTES_PER_SUPERKMER`] (a superkmer a parsed base at most, holding a
///   k-mer at least);
/// - its elements, `2^32`: its ranges, and its runs, each taking an arena byte at least;
/// - its positions, [`io::simd::LZ_STREAM_MAX_BASES`]: its span, and one skip more, under
///   `2^32` bases.
///
/// # Panics
///
/// If a bound does not hold.
pub fn check_stream_limits(hard: &io::simd::LzStreamCounts, max_packet_bases: u64) {
    let late = io::simd::LZ_STREAM_CUT_SLACK_PACKETS;
    let per_base = io::simd::LZ_ARENA_BYTES_PER_PARSED_BASE;
    let copies = hard.copies.saturating_add(late * io::simd::MAX_PACKET_DESTINATIONS as u64);
    let arena_bytes = (hard.arena_bound).saturating_add(late * max_packet_bases * per_base);
    let span_bases = (hard.span_bases)
        .saturating_add(late * max_packet_bases)
        .saturating_add(1 << 32);
    assert!(
        arena::MAX_BYTES_PER_SUPERKMER <= per_base,
        "a parsed base charged {per_base} arena bytes, below a superkmer's {}",
        arena::MAX_BYTES_PER_SUPERKMER
    );
    assert!(
        copies <= MAX_STREAM_RANGES,
        "{hard:?}: up to {copies} copies, past the {MAX_STREAM_RANGES} ranges of a queue"
    );
    assert!(
        arena_bytes < 1 << 32,
        "{hard:?}: a run arena of up to {arena_bytes} bytes, past 4 GiB"
    );
    assert!(
        copies.saturating_add(arena_bytes) < 1 << 32,
        "{hard:?}: up to {copies} copies and {arena_bytes} arena bytes, 2^32 queue elements"
    );
    assert!(
        span_bases < io::simd::LZ_STREAM_MAX_BASES,
        "{hard:?}: spans up to {span_bases} bases, past {}",
        io::simd::LZ_STREAM_MAX_BASES
    );
}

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
///                 bits 42-63 free
/// len_kind: u32   bit 31: 1 run, 0 range
///                 bit 30: free
///                 range: bits 0-29 the skip's length (capped by the window's length)
///                 run:   bits 0-11 span (last end - first start), bits 12-17 superkmers - 1,
///                        bits 18-29 free (blocks captured before 2026-12-09 hold a slice length
///                        and two edge flags there, never read)
/// word:     u32   range: its copy's delta (its source is that many positions before it)
///                 run:   its slice's byte offset in the arena
/// ```
#[derive(Copy, Clone, Debug)]
pub struct QueueElement {
    start_and_split_flags: u64,
    kind_and_lengths: u32,
    source_delta_or_slice_start: u32,
}

const _: () = assert!(std::mem::size_of::<QueueElement>() == 16);

/// The position's bits in `head`, then the split flags'.
const HEAD_START_KMER_BITS: u32 = 40;
const HEAD_START_KMER_MASK: u64 = (1 << HEAD_START_KMER_BITS) - 1;
// The flush works in half-k-mer units, twice the positions: those of a counting stream's bases
// fit the position's bits too.
const _: () = assert!(2 * io::simd::LZ_STREAM_MAX_BASES <= 1 << HEAD_START_KMER_BITS);
const HEAD_FIRST_KMER_SPLIT_BIT: u64 = 1 << 40;
const HEAD_LAST_KMER_SPLIT_BIT: u64 = 1 << 41;

const KIND_IS_RUN_BIT: u32 = 1 << 31;
const RANGE_KMER_LEN_MASK: u32 = (1 << 30) - 1;
const RUN_SPAN_KMER_MASK: u32 = 0xfff;
const RUN_SUPERKMER_COUNT_SHIFT: u32 = 12;
const RUN_SUPERKMER_COUNT_MASK: u32 = 0x3f;
const _: () = assert!(
    RUN_MAX_SPAN_KMERS <= RUN_SPAN_KMER_MASK as u64
        && RUN_MAX_SUPERKMERS <= RUN_SUPERKMER_COUNT_MASK + 1
);

impl QueueElement {
    /// A range: `[start_kmer, start_kmer + kmer_len)` (k-mers between its copy's edges), its source
    /// `source_delta` positions before.
    pub fn new_range(start_kmer: u64, kmer_len: u64, source_delta: u64) -> Self {
        Self {
            start_and_split_flags: start_kmer,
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
        self.start_and_split_flags = self.start_and_split_flags
            & !(HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT)
            | if first { HEAD_FIRST_KMER_SPLIT_BIT } else { 0 }
            | if last { HEAD_LAST_KMER_SPLIT_BIT } else { 0 };
        self
    }

    /// A run of one superkmer `[start_kmer, start_kmer + span_kmer_len)`, its slice at
    /// `slice_start_byte` in the arena.
    fn new_run(start_kmer: u64, span_kmer_len: u64, slice_start_byte: usize) -> Self {
        Self {
            start_and_split_flags: start_kmer,
            kind_and_lengths: KIND_IS_RUN_BIT | span_kmer_len as u32,
            source_delta_or_slice_start: u32::try_from(slice_start_byte)
                .expect("a run arena past 4 GiB"),
        }
    }

    /// Its start (k-mers): the low 40 bits of `start_and_split_flags`, a position below the
    /// stream's limit (design/LIMITS.md; not checked).
    #[inline(always)]
    pub fn start_kmer(&self) -> u64 {
        self.start_and_split_flags & HEAD_START_KMER_MASK
    }

    /// Its half-unit bounds `[2s + a, 2e - b)`: `a`, `b` its first and last k-mer split with
    /// the elements pushed before and after it, given when it was pushed (a superkmer's include
    /// flags, a copy's margins) and never changed (see the module's documentation).
    #[inline(always)]
    pub fn half_bounds(&self) -> (u64, u64) {
        (
            2 * self.start_kmer()
                + (self.start_and_split_flags & HEAD_FIRST_KMER_SPLIT_BIT != 0) as u64,
            2 * self.end_kmer()
                - (self.start_and_split_flags & HEAD_LAST_KMER_SPLIT_BIT != 0) as u64,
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

    /// A run's slice's offset in the arena (its superkmer count says how many codes it holds).
    #[inline(always)]
    pub fn arena_slice_start(&self) -> u32 {
        debug_assert!(!self.is_range());
        self.source_delta_or_slice_start
    }

    /// A run's closing write: its span and superkmers.
    #[inline(always)]
    fn write_closed_run(&mut self, span_kmer_len: u64, superkmer_count: u32) {
        debug_assert!(
            span_kmer_len <= RUN_MAX_SPAN_KMERS
                && (1..=RUN_MAX_SUPERKMERS).contains(&superkmer_count)
        );
        self.kind_and_lengths = KIND_IS_RUN_BIT
            | (superkmer_count - 1) << RUN_SUPERKMER_COUNT_SHIFT
            | span_kmer_len as u32;
    }

    /// Moves a run's slice to `slice_start_byte` in the arena.
    #[inline(always)]
    fn set_arena_slice_start(&mut self, slice_start_byte: u32) {
        debug_assert!(!self.is_range());
        self.source_delta_or_slice_start = slice_start_byte;
    }
}

pub struct Queue {
    /// The pushed elements, in push order: an element's index is its place.
    elements: Vec<QueueElement>,
    /// The ranges held.
    range_count: u64,
    /// The runs' superkmers.
    run_arena: RunArena,
    /// Per occupied bin, in bin order, the place of the last element starting in it.
    bin_last_elements: Vec<u32>,
    /// One bit per bin up to the last occupied one, set when occupied: a bin's entry is
    /// `bin_last_elements[occupied_bins.rank(bin)]`.
    occupied_bins: RankBitset,
    /// A block's batched collapses and the ones still going (capacity kept).
    collapse_batch: Vec<BatchedCollapse>,
    collapse_active: Vec<u32>,
    /// The flush's buffers, kept from flush to flush (none before the first).
    flush_buffers: Option<FlushBuffers>,
}

/// The flushed queues of a run, kept for its next streams, their buffers' capacities kept (no
/// growth copies, no page faults), shared by the compute threads. A new stream takes the largest
/// (the fewest growths); the pool holds at most as many queues as were live at once, and is freed
/// with its owner (the run's stream registry). One pool per thread held 16 queues of the largest
/// streams' size, 0.4 GiB more peak RSS than this one.
#[derive(Default)]
pub struct QueuePool {
    queues: Mutex<Vec<Queue>>,
}

impl QueuePool {
    /// An empty queue of superkmers of `k`-mers and `m`-mers: the largest pooled one, cleared, or
    /// a new one.
    pub fn take(&self, k: usize, m: usize) -> Queue {
        let taken = {
            let mut queues = self.queues.lock();
            let largest = (0..queues.len()).max_by_key(|&at| queues[at].capacity_bytes());
            largest.map(|at| queues.swap_remove(at))
        };
        match taken {
            Some(mut queue) => {
                queue.clear(k, m);
                queue
            }
            None => Queue::new(k, m),
        }
    }

    /// Keeps `queue`, flushed, for a next stream: its capacities stay reserved until then.
    pub fn give(&self, queue: Queue) {
        self.queues.lock().push(queue);
    }

    /// The bytes its queues reserve.
    pub fn capacity_bytes(&self) -> usize {
        self.queues.lock().iter().map(Queue::capacity_bytes).sum()
    }
}

impl Queue {
    /// An empty queue of superkmers of `k`-mers and `m`-mers.
    pub fn new(k: usize, m: usize) -> Self {
        Self {
            elements: Vec::new(),
            range_count: 0,
            run_arena: RunArena::new(k, m),
            bin_last_elements: Vec::new(),
            occupied_bins: RankBitset::new(),
            collapse_batch: Vec::new(),
            collapse_active: Vec::new(),
            flush_buffers: None,
        }
    }

    /// Empty, as [`Self::new`] of `k` and `m`, its buffers' capacities kept.
    fn clear(&mut self, k: usize, m: usize) {
        self.elements.clear();
        self.range_count = 0;
        self.run_arena.clear_for(k, m);
        self.bin_last_elements.clear();
        self.occupied_bins.clear();
        self.collapse_batch.clear();
        self.collapse_active.clear();
    }

    /// The bytes its buffers reserve.
    pub fn capacity_bytes(&self) -> usize {
        self.elements.capacity() * size_of::<QueueElement>()
            + self.run_arena.capacity_bytes()
            + self.bin_last_elements.capacity() * size_of::<u32>()
            + self.occupied_bins.capacity_bytes()
            + self.collapse_batch.capacity() * size_of::<BatchedCollapse>()
            + self.collapse_active.capacity() * size_of::<u32>()
            + self.flush_buffers.as_ref().map_or(0, FlushBuffers::capacity_bytes)
    }

    /// The flush's buffers, kept from the last flush, or new; given back by
    /// [`Self::put_flush_buffers`].
    pub fn take_flush_buffers(&mut self) -> FlushBuffers {
        self.flush_buffers.take().unwrap_or_else(FlushBuffers::new)
    }

    pub fn put_flush_buffers(&mut self, buffers: FlushBuffers) {
        self.flush_buffers = Some(buffers);
    }

    /// A packet's queue input, or part of it, in stream order after everything pushed (see
    /// [`block`]): its arena bytes appended to the arena, its runs' slices moved by as much, its
    /// ranges collapsed ([`Self::collapse_range_source`]) and pushed, each after the block's
    /// elements before it. A range whose source starts before the block's first element (almost
    /// all) reads no element of the block (its steps only go further back): in a queue of at least
    /// [`RANGE_COLLAPSE_BATCH_MIN_ELEMENTS`], those are collapsed first, all together
    /// ([`Self::collapse_batch`]); the others one by one, when pushed.
    pub fn push_block(&mut self, block: &PacketQueueBlock) {
        let base = u32::try_from(self.run_arena.append_bytes(&block.arena_bytes))
            .expect("a run arena past 4 GiB");
        let mut batch = std::mem::take(&mut self.collapse_batch);
        batch.clear();
        let batched = self.elements.len() >= RANGE_COLLAPSE_BATCH_MIN_ELEMENTS;
        if let Some(first) = block.elements.first().filter(|_| batched) {
            let first_start = first.start_kmer();
            for (at, element) in block.elements.iter().enumerate() {
                if !element.is_range() {
                    continue;
                }
                let (half_bounds, source_delta) = (element.half_bounds(), element.source_delta());
                if (half_bounds.0 - 2 * source_delta) / 2 < first_start {
                    batch.push(BatchedCollapse {
                        half_bounds,
                        source_delta,
                        block_index: at as u32,
                        kmer: 0,
                        place: None,
                    });
                }
            }
        }
        let mut active = std::mem::take(&mut self.collapse_active);
        self.collapse_batch(&mut batch, &mut active);
        self.collapse_active = active;
        let mut batched = batch.iter().peekable();
        for (at, &element) in block.elements.iter().enumerate() {
            if element.is_range() {
                let delta = match batched.next_if(|c| c.block_index as usize == at) {
                    Some(collapsed) => collapsed.source_delta,
                    None => self.collapse_range_source(
                        element.half_bounds(),
                        element.source_delta(),
                        RANGE_COLLAPSE_MAX_STEPS,
                    ),
                };
                self.push_range_of_delta(element, delta);
            } else {
                let mut run = element;
                run.set_arena_slice_start(run.arena_slice_start() + base);
                self.push_element(run);
            }
        }
        self.collapse_batch = batch;
    }

    /// The collapse of every range of `batch` (see [`Self::collapse_range_source`]), whose sources
    /// all start before every element not pushed yet: their steps read only elements pushed, so
    /// they are independent. They go in rounds, one step of every range still collapsing per
    /// round, stage by stage: each stage asks for the next stage's loads of all of them (the rank's
    /// group and window, the bin's entry, the element) before any is used, so that their cache
    /// misses overlap instead of following each other.
    fn collapse_batch(&self, batch: &mut [BatchedCollapse], active: &mut Vec<u32>) {
        active.clear();
        active.extend(0..batch.len() as u32);
        for _ in 0..RANGE_COLLAPSE_MAX_STEPS {
            if active.is_empty() {
                break;
            }
            for &i in active.iter() {
                let collapse = &mut batch[i as usize];
                collapse.kmer = (collapse.half_bounds.0 - 2 * collapse.source_delta) / 2;
                self.occupied_bins
                    .prefetch_rank(self.bin_rank_position(collapse.kmer));
            }
            for &i in active.iter() {
                let collapse = &mut batch[i as usize];
                // Its rank's group and window prefetched above.
                let occupied = (self.occupied_bins)
                    .rank_prefetched(self.bin_rank_position(collapse.kmer));
                collapse.place = occupied.checked_sub(1).map(|bucket| bucket as usize);
                if let Some(bucket) = collapse.place {
                    prefetch(&self.bin_last_elements[bucket]);
                }
            }
            for &i in active.iter() {
                let collapse = &mut batch[i as usize];
                if let Some(bucket) = collapse.place {
                    let at = self.bin_last_elements[bucket] as usize;
                    prefetch(&self.elements[at]);
                    prefetch(&self.elements[at.saturating_sub(3)]);
                    collapse.place = Some(at);
                }
            }
            active.retain(|&i| {
                let collapse = &mut batch[i as usize];
                let at = collapse
                    .place
                    .and_then(|at| self.step_back_by_count(at, collapse.kmer));
                match self.collapse_step(collapse.half_bounds, collapse.source_delta, at) {
                    Some(next) => {
                        collapse.source_delta = next;
                        true
                    }
                    None => false,
                }
            });
        }
    }

    /// The local index of `run`'s first superkmer (a run element): its superkmers' are that one
    /// and the next ones, consecutive (see [`block::PacketQueueBlockBuilder::push_superkmer`]).
    #[inline(always)]
    pub fn run_first_local_index(&self, run: &QueueElement) -> u32 {
        self.run_arena.first_local_index(run.arena_slice_start()).0
    }

    /// The superkmers of `run` (a run element), decoded from the arena.
    pub fn run_members(&self, run: &QueueElement) -> RunMembers<'_> {
        self.run_arena.run_members(
            run.arena_slice_start(),
            run.superkmer_count() as usize,
            run.half_bounds().0,
        )
    }

    /// The arena's bytes used and reserved.
    pub fn arena_byte_len_and_capacity(&self) -> (usize, usize) {
        (self.run_arena.byte_len(), self.run_arena.byte_capacity())
    }

    /// Pushes `range` with the source delta its collapse found.
    #[inline(always)]
    fn push_range_of_delta(&mut self, mut range: QueueElement, delta: u64) {
        range.source_delta_or_slice_start = delta as u32;
        assert!(
            self.range_count < MAX_STREAM_RANGES,
            "a stream of more than {MAX_STREAM_RANGES} ranges: multiplicities past 31 bits"
        );
        self.push_element(range);
        self.range_count += 1;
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
    /// In half units, as the flush passes requests on: a range owning both halves of a k-mer
    /// cannot step into one owning only one of them, whose other half another element holds
    /// (whole superkmers around it would be counted).
    pub fn collapse_range_source(
        &self,
        half_bounds: (u64, u64),
        mut source_delta: u64,
        max_steps: usize,
    ) -> u64 {
        for _ in 0..max_steps {
            let kmer = (half_bounds.0 - 2 * source_delta) / 2;
            let at = self.last_place_starting_at_or_before(kmer);
            match self.collapse_step(half_bounds, source_delta, at) {
                Some(next) => source_delta = next,
                None => break,
            }
        }
        source_delta
    }

    /// One step of [`Self::collapse_range_source`]: `at`, the last element starting at or before
    /// the source's first k-mer (if any), holding the whole source and a range, the source is that
    /// range's source: the delta that step gives; `None` if it stops there.
    #[inline(always)]
    fn collapse_step(
        &self,
        half_bounds: (u64, u64),
        source_delta: u64,
        at: Option<usize>,
    ) -> Option<u64> {
        let (from, to) = (half_bounds.0 - 2 * source_delta, half_bounds.1 - 2 * source_delta);
        let kmer = from / 2;
        // The element holding the source's first k-mer: none (a gap) or a run ends it.
        let element = &self.elements[at?];
        if kmer >= element.end_kmer() || !element.is_range() {
            return None;
        }
        // The range must hold the whole source, and in half units: its first (last) k-mer may be
        // split with the element before (after) it, whose half the source cannot take.
        let (half_start, half_end) = element.half_bounds();
        if to > 2 * element.end_kmer() || from < half_start || to > half_end {
            return None;
        }
        // Elements keep 32-bit deltas.
        let next = source_delta + element.source_delta();
        (next <= u32::MAX as u64).then_some(next)
    }

    /// Appends a new element and indexes it under its start's bin: elements come in order of
    /// start, so its bin is the last occupied one (its entry moved past it) or a later one (a new
    /// entry, and the bins up to it appended: zeros, then its one).
    #[inline(always)]
    fn push_element(&mut self, element: QueueElement) {
        let at = u32::try_from(self.elements.len()).expect("a queue of 2^32 elements");
        // Its split flags came with it: sharing a k-mer with the element before it (whose end is
        // final: an open run closes first) only if it is split at its first end, and that one at
        // its last. Not the converse: the superkmer holding the other half may have gone to its
        // bucket.
        if cfg!(debug_assertions)
            && let Some(previous) = self.elements.last()
            && previous.end_kmer() > element.start_kmer()
        {
            debug_assert!(
                element.start_and_split_flags & HEAD_FIRST_KMER_SPLIT_BIT != 0,
                "{element:?} after {previous:?}: split flag at its first end"
            );
            debug_assert!(
                previous.start_and_split_flags & HEAD_LAST_KMER_SPLIT_BIT != 0,
                "{previous:?} before {element:?}: split flag at its last end"
            );
        }
        self.elements.push(element);
        let bin = element.index_bin();
        if bin + 1 == self.occupied_bins.len() {
            *self.bin_last_elements.last_mut().expect("the last bin's entry") = at;
        } else {
            debug_assert!(
                bin >= self.occupied_bins.len(),
                "an element starting before the last one"
            );
            self.bin_last_elements.push(at);
            self.occupied_bins
                .push_zeros(bin - self.occupied_bins.len());
            self.occupied_bins.push_one();
        }
    }

    /// The place (in `elements`) of the last element starting at or before stream position
    /// `kmer`, if any. The bucket of `kmer` is the last occupied bin at or before its bin; from
    /// the last element starting in it, the search steps back to the last element starting at or
    /// before `kmer`: only the bucket of `kmer`'s own bin can hold elements starting after it, so
    /// at most its elements and one before them. Elements after them start in later bins: no
    /// forward search.
    #[inline(always)]
    pub fn last_place_starting_at_or_before(&self, kmer: u64) -> Option<usize> {
        let bucket = self.last_bin_bucket_at_or_before(kmer)?;
        self.step_back_to_start_at_or_before(self.bin_last_elements[bucket] as usize, kmer)
    }

    /// Where the rank bitset looks for `kmer`'s bucket: the bins up to its own.
    #[inline(always)]
    fn bin_rank_position(&self, kmer: u64) -> u64 {
        (kmer / INDEX_BIN_KMER_LEN + 1).min(self.occupied_bins.len())
    }

    /// The bucket of `kmer`: the index entry of the last occupied bin at or before its bin.
    #[inline(always)]
    fn last_bin_bucket_at_or_before(&self, kmer: u64) -> Option<usize> {
        let occupied = self.occupied_bins.rank(self.bin_rank_position(kmer));
        occupied.checked_sub(1).map(|bucket| bucket as usize)
    }

    /// [`Self::step_back_to_start_at_or_before`] counting, without branches, how many of the last
    /// four elements start after `kmer` (they come by start); only past them one at a time.
    #[inline(always)]
    fn step_back_by_count(&self, mut at: usize, kmer: u64) -> Option<usize> {
        if let Some(last_four) = at.checked_sub(3).map(|first| &self.elements[first..=at]) {
            let after = last_four.iter().map(|e| (e.start_kmer() > kmer) as usize).sum::<usize>();
            if after < 4 {
                return Some(at - after);
            }
            at = at.checked_sub(4)?;
        }
        self.step_back_to_start_at_or_before(at, kmer)
    }

    /// From the element at `at`, back to the last one starting at or before `kmer`, if any.
    #[inline(always)]
    fn step_back_to_start_at_or_before(&self, mut at: usize, kmer: u64) -> Option<usize> {
        while self.elements[at].start_kmer() > kmer {
            at = at.checked_sub(1)?;
        }
        Some(at)
    }

    /// The elements held.
    pub fn elements(&self) -> &[QueueElement] {
        &self.elements
    }
}

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/tests.rs"]
mod tests;
