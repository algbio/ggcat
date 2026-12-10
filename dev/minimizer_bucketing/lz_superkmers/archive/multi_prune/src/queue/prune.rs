//! The prune: gives the superkmers no later copy can reach their multiplicities, and removes
//! them, walking the queue backwards with a request buffer and one lookup per request, in
//! half-k-mer coordinates (see the queue's module: pieces never overlap there), with
//! post-increment deltas: an element's delta reaches
//! the elements below it, not itself (the walk adds it to the running sum after reading it). A
//! range's source `[S, E)` (half units) adds its multiplicity `v` to what it covers: `+v` below
//! `E`, `-v` below `S`, each a request at its boundary `q` whose target is the element holding
//! `q`: one lookup for both kinds, and requests at one position merge whatever their kind. A range
//! holding `q` strictly inside passes the request on to its source and keeps `-δ` for its own
//! start request (see `Lookups`).
//!
//! Per window of `2^W` half units ([`WINDOW_HALF_BITS`]: `2^24` k-mers), one
//! bucket of requests, filed by the window of their position. The current window's bucket is
//! held apart; the others in a ring of `2^(33 - W)` slots (256 at 2^25; window `& (slots - 1)`):
//! a range's delta is below 2^32 k-mers, 2^33 half units, so its requests land at most
//! `2^33 >> W` windows behind it.
//!
//! The queue is walked backwards: each range sends its end and start requests. One landing in a
//! window below the one being walked is pushed into the ring; one landing in the window being
//! walked is looked up at once, never pushed. Entering a window swaps the current bucket (empty)
//! with that window's slot, which takes it back for the window `slots` below; its requests are
//! sorted by position (a radix sort on the position in the window), those of one position merged
//! (summed; dropped at 0), then drained, one lookup of the element holding each one's position. A
//! lookup landing on a range (delta `d`) sends the request on, the same delta at `position - 2d`
//! (the same place in the range's source): pushed into the ring, or looked up at once if it lands
//! in the current window. Leaving a window clears whatever its bucket still holds (nothing,
//! drained on entering).
//!
//! Beside them, the window's element counters (`prune/counters.rs`): per element starting in the
//! current window and the one before them, its multiplicity and refcount deltas, and those it
//! passes to its source's start, narrow with a wide fallback. A request carries a multiplicity
//! delta and a refcount delta, with its position's offset in its window, in one `u64` (see
//! [`Request`]); merging sums both deltas, unless a sum would not fit (a duplicate kept). Every
//! lookup adds the request's pair to the element found (a post-delta), and on a hit strictly inside
//! a range the pair negated to the range's source start, the pair passed on. The walk keeps a
//! running multiplicity, 1 plus the post-deltas of the elements walked, and a running refcount, 0
//! plus the refcount post-deltas; a range sends both like the multiplicity (`+` below its source's
//! end, `-` below its start): its running multiplicity, and its running refcount plus 1 if it is
//! live (ending in the last `live` k-mers of the queue: the stream's LZ window and a margin, see
//! [`prune_queue`]), so that the refcount counts the live ranges reaching an element, through the
//! ranges between (an older range adds nothing of its own, it carries what reaches it). A request
//! carrying a refcount marks the element it lands strictly inside (a range it passes through, a
//! run): touched; when the walk reaches an element, it is active if touched or reached by a
//! refcount (running refcount above 0): everything a live range still reaches, directly or through
//! others; and every element ending in the live k-mers (a later copy may have its source there). An
//! element not active is removed there, once its own requests are sent (no request reaches it any
//! more): the walk retains from the back (`Queue::retain_back_element`). A removed run's superkmers
//! are decoded and each given its multiplicity: the run's, plus the requests that landed strictly
//! inside it at or above its half end (`prune/inside.rs`).

mod counters;
mod inside;
mod pair;
mod request;

use super::Queue;
use counters::WindowElementCounters;
use inside::{KeptRunInsideRequests, RunInsideRequests};
use pair::PackedDeltaPair;
use request::Request;

/// The buckets of requests: the current window's (what its slot held when entered, nothing
/// pushed since), and a ring of slots for the windows below it.
pub struct RequestBuckets {
    window_half_bits: u32,
    /// The window the walk is in, and its bucket.
    current_window: usize,
    current_bucket: Vec<Request>,
    /// The ring's slots, `2^(33 - window_half_bits)`: the windows below the current one, at
    /// `window & (ring_slot_count - 1)`.
    ring_slot_count: usize,
    /// The radix sort's scratch.
    sort_scratch: Vec<Request>,
    ring_buckets: Vec<Vec<Request>>,
}

impl RequestBuckets {
    /// Buckets for windows of `2^window_half_bits` half units, with a ring of
    /// `2^(33 - window_half_bits)` slots (requests reach at most that many windows back);
    /// `window_half_bits` at most a request's offset bits.
    pub fn new(window_half_bits: u32) -> Self {
        assert!(
            (17..=request::HALF_IN_WINDOW_BITS).contains(&window_half_bits),
            "windows of 2^{window_half_bits} half units: 2^17 to 2^{} only",
            request::HALF_IN_WINDOW_BITS
        );
        let ring_slot_count = 1usize << (33 - window_half_bits);
        Self {
            window_half_bits,
            current_window: usize::MAX,
            current_bucket: Vec::new(),
            ring_slot_count,
            ring_buckets: vec![Vec::new(); ring_slot_count],
            sort_scratch: Vec::new(),
        }
    }

    /// Clears every request left (none can reach an element any more); returns how many.
    pub fn clear_ring_requests(&mut self) -> usize {
        let mut cleared = 0;
        for bucket in &mut self.ring_buckets {
            cleared += bucket.len();
            bucket.clear();
        }
        cleared
    }

    pub fn ring_slot_count(&self) -> usize {
        self.ring_slot_count
    }

    /// The k-mers `[start, end)` of `window`.
    #[inline(always)]
    pub fn window_kmer_bounds(&self, window: usize) -> (u64, u64) {
        (
            (window as u64) << (self.window_half_bits - 1),
            (window as u64 + 1) << (self.window_half_bits - 1),
        )
    }

    /// The first half unit of `window`.
    #[inline(always)]
    pub fn window_first_half(&self, window: usize) -> u64 {
        (window as u64) << self.window_half_bits
    }

    /// The window of half-unit `half`.
    #[inline(always)]
    pub fn window_of_half(&self, half: u64) -> usize {
        (half >> self.window_half_bits) as usize
    }

    /// The window of k-mer `kmer` (its first half).
    #[inline(always)]
    pub fn window_of_kmer(&self, kmer: u64) -> usize {
        (kmer >> (self.window_half_bits - 1)) as usize
    }

    /// `request` at half-unit `half`, in a window below the current one, into its slot (its
    /// offset set, its pair as it is).
    #[inline(always)]
    pub fn push_below_current(&mut self, half: u64, request: Request) {
        let window = self.window_of_half(half);
        debug_assert!(
            window < self.current_window && self.current_window - window <= self.ring_slot_count,
            "a request for window {window} from window {}",
            self.current_window
        );
        let offset = half & ((1 << self.window_half_bits) - 1);
        self.ring_buckets[window & (self.ring_slot_count - 1)]
            .push(request.with_half_in_window(offset));
    }

    /// The current window's requests, taken out to be drained while pushing (give the bucket
    /// back with [`Self::return_current_bucket`], to keep its capacity).
    pub fn take_current_bucket(&mut self) -> Vec<Request> {
        std::mem::take(&mut self.current_bucket)
    }

    /// The current window's bucket, drained, given back.
    pub fn return_current_bucket(&mut self, mut bucket: Vec<Request>) {
        debug_assert!(
            self.current_bucket.is_empty(),
            "requests pushed into the current window"
        );
        bucket.clear();
        self.current_bucket = bucket;
    }

    /// The walk leaves the current window: its requests left are cleared (keeping the bucket's
    /// capacity); returns how many there were.
    pub fn leave_current_window(&mut self) -> usize {
        let count = self.current_bucket.len();
        self.current_bucket.clear();
        count
    }

    /// The walk enters `window`, below the current one, which it left: the window's slot becomes
    /// the current bucket, and takes the (empty) current one. Its requests are sorted by position,
    /// and those of one position merged (their pairs summed), dropped if they sum to 0; returns
    /// how many were merged away, how many of what was left summed to 0, and how many were left
    /// unmerged (see [`merge_requests_at_same_half`]).
    pub fn enter_window(&mut self, window: usize) -> (usize, usize, usize) {
        debug_assert!(window < self.current_window, "windows entered out of order");
        debug_assert!(
            self.current_bucket.is_empty(),
            "a window entered before leaving the current one"
        );
        self.current_window = window;
        let slot = window & (self.ring_slot_count - 1);
        std::mem::swap(&mut self.current_bucket, &mut self.ring_buckets[slot]);
        radix_sort_by_half_in_window(
            &mut self.current_bucket,
            &mut self.sort_scratch,
            self.window_half_bits,
        );
        merge_requests_at_same_half(&mut self.current_bucket)
    }

    /// The requests held.
    pub fn held_request_count(&self) -> usize {
        self.current_bucket.len() + self.ring_buckets.iter().map(Vec::len).sum::<usize>()
    }
}

/// Merges `requests`, sorted by offset, in one pass, in place: each run of one offset becomes one
/// request of their pairs summed, kept only if not both 0. A request whose addition would take a
/// sum past a pair ([`PackedDeltaPair::can_pack`]) is not merged: it starts another request at the
/// same offset, a duplicate looked up on its own. A merged request touches if any of its requests
/// did. Returns how many were merged away (requests past each run's first), how many runs summed to
/// 0, and how many requests were left unmerged so. A request alone at its offset (most of them) is
/// kept as it is, never decoded.
fn merge_requests_at_same_half(requests: &mut Vec<Request>) -> (usize, usize, usize) {
    let len = requests.len();
    let (mut write, mut read, mut zero, mut split) = (0, 0, 0, 0);
    while read < len {
        let first = requests[read];
        read += 1;
        if read == len || !requests[read].has_same_half_in_window(first) {
            // Alone at its offset: kept as it is (never 0: no request of nothing is built).
            requests[write] = first;
            write += 1;
            continue;
        }
        let (mut delta, mut refcount) = (
            first.delta_pair().multiplicity_delta(),
            first.delta_pair().refcount_delta(),
        );
        // Touching if any of them is (their refcounts may cancel).
        let mut touch = first.marks_touched();
        while read < len && requests[read].has_same_half_in_window(first) {
            let pair = requests[read].delta_pair();
            let sum = (
                delta + pair.multiplicity_delta(),
                refcount + pair.refcount_delta(),
            );
            if !PackedDeltaPair::can_pack(sum.0, sum.1) {
                split += 1;
                break;
            }
            (delta, refcount) = sum;
            touch |= requests[read].marks_touched();
            read += 1;
        }
        if delta != 0 || refcount != 0 {
            let merged = Request::try_from_deltas(delta, refcount).expect("a sum checked to fit");
            requests[write] = merged
                .or_marks_touched(touch)
                .with_half_in_window(first.half_in_window());
            write += 1;
        } else {
            zero += 1;
        }
    }
    let runs = write + zero;
    requests.truncate(write);
    (len - runs, zero, split)
}

/// The radix digit's bits: 512 counters, in L1.
const RADIX_DIGIT_BITS: u32 = 9;

/// Sorts `requests`, all in one window of `2^window_half_bits` half units, by position: an LSD
/// radix sort on their offset (`window_half_bits` bits), `RADIX_DIGIT_BITS` per pass, through
/// `scratch`; a pass whose digit is the same for all is skipped.
fn radix_sort_by_half_in_window(
    requests: &mut Vec<Request>,
    scratch: &mut Vec<Request>,
    window_half_bits: u32,
) {
    let len = requests.len();
    if len < 2 {
        return;
    }
    let key = |r: &Request| r.half_in_window();
    scratch.clear();
    scratch.resize(len, Request::default());
    let mask = (1u64 << RADIX_DIGIT_BITS) - 1;
    let mut shift = 0;
    while shift < window_half_bits {
        let mut counts = [0u32; 1 << RADIX_DIGIT_BITS];
        for r in requests.iter() {
            counts[(key(r) >> shift & mask) as usize] += 1;
        }
        if counts.iter().any(|&c| c as usize == len) {
            shift += RADIX_DIGIT_BITS;
            continue;
        }
        let mut at = 0u32;
        for c in counts.iter_mut() {
            let n = *c;
            *c = at;
            at += n;
        }
        for r in requests.iter() {
            let digit = (key(r) >> shift & mask) as usize;
            scratch[counts[digit] as usize] = *r;
            counts[digit] += 1;
        }
        std::mem::swap(requests, scratch);
        shift += RADIX_DIGIT_BITS;
    }
    debug_assert!(
        requests.windows(2).all(|p| key(&p[0]) <= key(&p[1])),
        "not sorted"
    );
}

/// The lookups' counts (`STATS_ENABLED` walks only).
#[derive(Default)]
struct LookupStats {
    element_hits: u64,
    gap_hits: u64,
    /// Gaps whose next element the walk has passed already (outside the window's counters):
    /// their pairs go to the running sums.
    passed_gap_hits: u64,
    /// Lookups landing on a range: at its start (no part inside), strictly inside; of the
    /// requests gone on, those looked up at once (in the current window) and those pushed.
    range_start_hits: u64,
    range_inside_hits: u64,
    passed_on_in_window: u64,
    passed_on_to_ring: u64,
    /// Touching requests landing strictly inside a range or a run: marks set (some on elements
    /// already marked).
    touch_marks: u64,
}

/// The walk's counts (`STATS_ENABLED` walks only, but for the rare paths').
#[derive(Default)]
struct WalkStats {
    range_count: u64,
    /// The ranges' sent multiplicities, summed, and how many were clamped to 1.
    sent_multiplicity_sum: u64,
    clamped_multiplicities: u64,
    /// The running refcount read at the elements: lowest and highest.
    running_refcount_min: i64,
    running_refcount_max: i64,
    /// Live ranges, ranges sending a refcount (live, or reached by one), the refcounts sent
    /// summed, and start requests of nothing (not sent).
    live_range_count: u64,
    refcount_sending_ranges: u64,
    refcount_sent_sum: i64,
    cancelled_start_requests: u64,
    /// Active elements by kind (run, range): all, and those only touched (running refcount 0).
    active_by_kind: [u64; 2],
    touched_only_by_kind: [u64; 2],
    /// Active elements by kind kept only for being live (neither touched nor reached).
    live_only_by_kind: [u64; 2],
    /// Old ranges (there at the last prune), those sending nothing (no change, no refcount, no
    /// compensation), those whose change was negative; requests of nothing not sent.
    old_ranges: u64,
    silent_old_ranges: u64,
    negative_change_old_ranges: u64,
    skipped_sends: u64,
    /// Runs with requests inside them (this prune's or kept), their collapsed entries, and the
    /// kept runs' entries after the prune.
    runs_with_inside_requests: u64,
    inside_entry_count: u64,
    kept_table_entry_count: usize,
    sends_in_current_window: u64,
    /// Pairs sent as several requests (past a pair's bits), and the requests added so (always
    /// counted: the rare path).
    split_send_count: u64,
    extra_split_requests: u64,
    merged_requests: usize,
    zero_sum_positions: usize,
    overflow_unmerged_requests: usize,
    drained_requests: usize,
    cleared_on_leave: usize,
    /// Windows entered after the first, and requests left below the first element (cleared,
    /// reaching nothing).
    windows_entered: usize,
    cleared_below_first_element: usize,
}

/// A walk's state: the buckets, the window's counters, the window being walked; with
/// `STATS_ENABLED`, its counts. The checksum (the lookups' indices xor-ed, so that they are not
/// optimized away, and walks compared) is kept by every walk.
struct PruneWalk<'a, const STATS: bool> {
    queue: &'a mut Queue,
    buckets: &'a mut RequestBuckets,
    window_counters: &'a mut WindowElementCounters,
    /// This prune's requests landing strictly inside runs.
    inside_requests: &'a mut RunInsideRequests,
    current_window: usize,
    lookup_checksum: u64,
    /// Pairs of requests landing in a gap after which the walk has passed every element, for
    /// the running sums (see `apply_request_at_half`).
    passed_gap_pair: (i64, i64),
    lookup_stats: LookupStats,
    walk_stats: WalkStats,
}

impl<const STATS: bool> PruneWalk<'_, STATS> {
    /// The lookup of `request` at half-unit `position`, post-increment: a request `δ` at boundary
    /// `q` means "every element below `q` gets `δ`", so its target is the element holding `q` (the
    /// first at or after it, in a gap), whose post-deltas take its pair: the walk adds an
    /// element's post-deltas to the running sums after reading it, for the elements below. A
    /// range holding `q` strictly inside (past its first half) also has the part of its content
    /// below `q`, which is its source below `q - 2d`: the request goes on there, as it is, and the
    /// range's source-start pair takes its negation (the request gone on also reaches what lies
    /// before the range's source), sent with the range's own start request: no other request. A
    /// touching request (carrying a refcount) marks the element it lands strictly inside, range
    /// (passing it on) or run: touched (see [`Queue::mark_element`]).
    #[inline(always)]
    fn apply_request_at_half(
        &mut self,
        mut half: u64,
        request: Request,
        mut is_out_of_drain_order: bool,
    ) {
        loop {
            let found = self.queue.element_at_half(half);
            #[cfg(debug_assertions)]
            self.queue
                .check_element_at_half(half, found.map(|(index, _)| index));
            let (index, element) = match found {
                Ok((index, element)) => (index, *element),
                // In a gap: the first element after it, as the lookup found it (everything below
                // `q` is below it). If the walk has passed it already (in a window above), no
                // element lies between `q` and the walk: the pair goes to everything left to walk,
                // the running sums.
                Err(next) => {
                    let passed = !self.window_counters.contains_element(next);
                    if STATS {
                        self.lookup_stats.gap_hits += 1;
                        self.lookup_stats.passed_gap_hits += passed as u64;
                    }
                    if passed {
                        let pair = request.delta_pair();
                        self.passed_gap_pair.0 += pair.multiplicity_delta();
                        self.passed_gap_pair.1 += pair.refcount_delta();
                    } else {
                        self.window_counters.add_request(next, request, false);
                    }
                    return;
                }
            };
            self.lookup_checksum ^= index;
            let at = index as usize;
            // Strictly inside: past the element's first half (its start `2s + a`, `a` read only
            // when `q` is `2s + 1`).
            let first = 2 * element.start_kmer();
            let strictly_inside = |queue: &Queue| {
                half > first + 1 || (half == first + 1 && queue.element_half_bounds(at).0 == first)
            };
            let inside = element.is_range() && strictly_inside(self.queue);
            self.window_counters.add_request(at, request, inside);
            // Strictly inside a run (past its first half): its superkmers below `q` take the
            // multiplicity too, recorded by position.
            if !element.is_range() && half > element.half_bounds().0 {
                let delta = request.delta_pair().multiplicity_delta();
                if delta != 0 {
                    let q = (half - 2 * element.start_kmer()) as u16;
                    self.inside_requests
                        .push_entry(at, q, delta as i32, is_out_of_drain_order);
                }
            }
            if request.marks_touched()
                && (inside || !element.is_range() && strictly_inside(self.queue))
            {
                self.queue.mark_element(index);
                if STATS {
                    self.lookup_stats.touch_marks += 1;
                }
            }
            if STATS {
                self.lookup_stats.element_hits += 1;
                self.lookup_stats.range_start_hits += (element.is_range() && !inside) as u64;
                self.lookup_stats.range_inside_hits += inside as u64;
            }
            if !inside {
                return;
            }
            half -= 2 * element.source_delta();
            if self.buckets.window_of_half(half) == self.current_window {
                if STATS {
                    self.lookup_stats.passed_on_in_window += 1;
                }
                is_out_of_drain_order = true;
                continue;
            }
            if STATS {
                self.lookup_stats.passed_on_to_ring += 1;
            }
            self.buckets.push_below_current(half, request);
            return;
        }
    }

    /// Sends `(multiplicity_delta, refcount_delta)` (not both 0) at half-unit `half`: looked up at
    /// once if in the window being walked, else pushed; as several requests if it does not fit one.
    #[inline(always)]
    fn send_pair(&mut self, half: u64, multiplicity_delta: i64, refcount_delta: i64) {
        match Request::try_from_deltas(multiplicity_delta, refcount_delta) {
            Some(request) => self.send_request(half, request),
            None => self.send_pair_in_parts(half, multiplicity_delta, refcount_delta),
        }
    }

    #[inline(always)]
    fn send_request(&mut self, half: u64, request: Request) {
        if self.buckets.window_of_half(half) == self.current_window {
            if STATS {
                self.walk_stats.sends_in_current_window += 1;
            }
            self.apply_request_at_half(half, request, true);
        } else {
            self.buckets.push_below_current(half, request);
        }
    }

    /// [`Self::send_pair`] of a pair past a request's: requests of the largest parts.
    #[cold]
    #[inline(never)]
    fn send_pair_in_parts(&mut self, half: u64, multiplicity_delta: i64, refcount_delta: i64) {
        self.walk_stats.split_send_count += 1;
        for (i, part) in
            pair::split_into_packed_pairs(multiplicity_delta, refcount_delta).enumerate()
        {
            self.walk_stats.extra_split_requests += (i > 0) as u64;
            let small = PackedDeltaPair::is_small(part.multiplicity_delta(), part.refcount_delta());
            self.send_request(
                half,
                Request::from_pair(part, small, part.refcount_delta() != 0),
            );
        }
    }

    /// The walk steps down from the current window to the one below: leaves it, enters the next,
    /// reinitializes the counters for its elements, and drains its requests, a lookup each.
    /// Down to `target_window`, window by window, through any window holding no element of its own.
    #[inline(always)]
    fn descend_to_window(&mut self, target_window: usize) {
        while self.current_window > target_window {
            self.enter_window_and_drain(self.current_window - 1);
        }
    }

    /// The walk leaves the current window and enters `window`, below it: reinitializes the
    /// counters for its elements, and drains its requests, a lookup each.
    fn enter_window_and_drain(&mut self, window: usize) {
        let cleared = self.buckets.leave_current_window();
        self.current_window = window;
        let (merged, zero, split) = self.buckets.enter_window(self.current_window);
        let (start, end) = self.buckets.window_kmer_bounds(self.current_window);
        self.window_counters
            .reset_for_kmer_window(self.queue, start, end);
        let (first, past) = self.window_counters.element_bounds();
        self.inside_requests.reset_for_elements(first, past);
        let base = self.buckets.window_first_half(self.current_window);
        let mut requests = self.buckets.take_current_bucket();
        for &request in &requests {
            self.apply_request_at_half(base + request.half_in_window(), request, false);
        }
        if STATS {
            self.walk_stats.cleared_on_leave += cleared;
            self.walk_stats.merged_requests += merged;
            self.walk_stats.zero_sum_positions += zero;
            self.walk_stats.overflow_unmerged_requests += split;
            self.walk_stats.drained_requests += requests.len();
            self.walk_stats.windows_entered += 1;
        }
        requests.clear();
        self.buckets.return_current_bucket(requests);
    }
}

/// How many bits a window of the prune's request buckets spans, in half units: `2^24` k-mers.
pub const WINDOW_HALF_BITS: u32 = 25;

/// What a prune did: the elements it removed and kept, and the superkmers it gave their
/// multiplicities, those summed, and the largest.
#[derive(Copy, Clone, Debug, Default)]
pub struct PruneSummary {
    pub removed_elements: usize,
    pub kept_elements: usize,
    pub superkmers_given: u64,
    pub multiplicity_sum: u64,
    pub multiplicity_max: u64,
}

/// What the prunes keep from one to the next: the window counters (cleared, capacity kept), and
/// the buffers below. The buckets are made anew by each prune (kept, their capacity would hold
/// the largest prune's requests for the whole stream).
#[derive(Default)]
pub struct PruneWorkspace {
    window_counters: WindowElementCounters,
    /// A removed run's superkmers, decoded from the arena as (start from the run's start in
    /// k-mers, half end from twice the run's start, local index), cleared before each run; kept
    /// between prunes (its capacity).
    removed_run_superkmers: Vec<(u32, u32, u32)>,
    /// Their multiplicities, beside it.
    removed_run_multiplicities: Vec<i64>,
    /// Requests landing strictly inside runs: this prune's, and the kept runs' (persistent); a
    /// run's collected (by `q` descending) and the flagged ones apart.
    inside_requests: RunInsideRequests,
    kept_inside_requests: KeptRunInsideRequests,
    run_inside_entries: Vec<(u16, i64)>,
    flagged_entry_scratch: Vec<(u16, i64)>,
}

/// One prune of `queue` (see the module's documentation) in `workspace`: the elements ending in its
/// last `live_kmer_len` k-mers (a later copy may have its source there) and everything they reach
/// are kept; every superkmer of a removed run is given its multiplicity,
/// `sink(start, local, multiplicity)`, its start in the stream and its local index in its packet,
/// from the queue's end back (starts never increase). At the stream's end (`is_stream_end`), every
/// run's superkmers are given theirs, kept or not (the queue is dropped after). Closes the open run
/// first.
pub fn prune_queue<const STATS: bool>(
    queue: &mut Queue,
    workspace: &mut PruneWorkspace,
    live_kmer_len: u64,
    is_stream_end: bool,
    give_superkmer_multiplicity: &mut impl FnMut(u64, u32, u64),
) -> PruneSummary {
    queue.close_run_for_prune();
    let elements = queue.elements().len();
    if elements == 0 {
        return PruneSummary::default();
    }
    let mut pruned = PruneSummary::default();
    // Elements come by start and none ends before the one before it: the last ends furthest.
    let span_end = queue.elements().back().map_or(0, |e| e.end_kmer());
    let mut buckets = RequestBuckets::new(WINDOW_HALF_BITS);
    let buckets = &mut buckets;
    let counters = &mut workspace.window_counters;
    let removed_run = &mut workspace.removed_run_superkmers;
    let removed_multiplicities = &mut workspace.removed_run_multiplicities;
    let lists = &mut workspace.inside_requests;
    let table = &mut workspace.kept_inside_requests;
    let inside = &mut workspace.run_inside_entries;
    let extra = &mut workspace.flagged_entry_scratch;
    lists.clear();
    table.begin_prune();
    (
        counters.peak_elements,
        counters.spill_count,
        counters.peak_spilled,
        counters.slow_update_count,
    ) = (0, 0, 0, 0);

    let windows = buckets.window_of_kmer(span_end) + 1;
    let current = windows - 1;
    buckets.enter_window(current); // nothing pushed yet
    let mut walk = PruneWalk::<STATS> {
        queue,
        buckets,
        window_counters: counters,
        inside_requests: lists,
        current_window: current,
        lookup_checksum: 0,
        passed_gap_pair: (0, 0),
        lookup_stats: LookupStats::default(),
        walk_stats: WalkStats::default(),
    };
    let (start, end) = walk.buckets.window_kmer_bounds(current);
    walk.window_counters
        .reset_for_kmer_window(walk.queue, start, end);
    let (first, past) = walk.window_counters.element_bounds();
    walk.inside_requests.reset_for_elements(first, past);
    walk.queue.begin_retain_back();
    // The running multiplicity: 1, plus the post-deltas of the elements walked so far, the
    // persistent ones (what earlier prunes gave) and this prune's (an element's own added after
    // it is read); and its change since the last prune: this prune's post-deltas alone.
    let mut multiplicity: i64 = 1;
    let mut change: i64 = 0;
    // The running refcount: 0, plus the refcount post-deltas of the elements walked so far.
    let mut refcount: i64 = 0;
    // Live: the elements ending in the last `LZQ_PRUNE_LIVE` k-mers (a later copy may have its
    // source there); a live range adds 1 to the refcount it sends.
    let live_from = span_end.saturating_sub(live_kmer_len);
    for index in (0..elements).rev() {
        // Into the element's window, through any window holding no element of its own.
        let window = walk
            .buckets
            .window_of_kmer(walk.queue.elements()[index].start_kmer());
        walk.descend_to_window(window);
        // What landed in gaps the walk had passed: for everything left to walk; kept for the next
        // prunes as the nearest kept element's post-delta above (what reaches everything below).
        multiplicity += walk.passed_gap_pair.0;
        change += walk.passed_gap_pair.0;
        refcount += walk.passed_gap_pair.1;
        if walk.passed_gap_pair.0 != 0 {
            walk.queue
                .add_post_delta_to_last_retained(walk.passed_gap_pair.0);
        }
        walk.passed_gap_pair = (0, 0);
        // Every request reaching it is in: it is active if live, touched (marked), or reached by
        // a refcount; kept if so, else removed, after its own requests.
        let element = walk.queue.elements()[index];
        let touched = element.is_marked();
        let live = element.end_kmer() > live_from;
        let active = live || touched || refcount > 0;
        if STATS {
            walk.walk_stats.running_refcount_min =
                walk.walk_stats.running_refcount_min.min(refcount);
            walk.walk_stats.running_refcount_max =
                walk.walk_stats.running_refcount_max.max(refcount);
            let kind = element.is_range() as usize;
            walk.walk_stats.active_by_kind[kind] += active as u64;
            walk.walk_stats.touched_only_by_kind[kind] += (touched && refcount <= 0) as u64;
            walk.walk_stats.live_only_by_kind[kind] += (live && !touched && refcount <= 0) as u64;
        }
        // Its persistent post-delta: what earlier prunes gave the elements below it.
        let persistent = walk.queue.post_delta(index);
        if !element.is_range() {
            // The requests that landed strictly inside it, this prune's and earlier ones' (kept
            // with it), by `q` descending.
            let has_new = walk.inside_requests.has_entries(index);
            let has_old = table.has_previous_entries(index);
            inside.clear();
            if has_new {
                walk.inside_requests
                    .collect_run_entries_descending(index, inside, extra);
            }
            if has_old {
                table.drain_previous_entries_into(index, inside);
            }
            if STATS {
                walk.walk_stats.runs_with_inside_requests += (has_new || has_old) as u64;
                walk.walk_stats.inside_entry_count += inside.len() as u64;
            }
            // Removed (or given at the stream's end, removed or not): decoded (before the retain:
            // its slice is still in place), each superkmer's multiplicity from the top's, plus the
            // entries at or above its half end, from the back.
            if !active || is_stream_end {
                removed_run.clear();
                let start = element.start_kmer();
                for member in walk.queue.run_members(&element) {
                    // Its half end from the run's start: its split flag is in the arena.
                    let half_end = member.half_bounds().1 - 2 * start;
                    removed_run.push((
                        (member.start_kmer - start) as u32,
                        half_end as u32,
                        member.local_index,
                    ));
                }
                removed_multiplicities.clear();
                removed_multiplicities.resize(removed_run.len(), multiplicity);
                if !inside.is_empty() {
                    let mut running = multiplicity;
                    let mut next = 0;
                    for j in (0..removed_run.len()).rev() {
                        let (_, half_end, _) = removed_run[j];
                        while next < inside.len() && inside[next].0 as u32 >= half_end {
                            running += inside[next].1;
                            next += 1;
                        }
                        removed_multiplicities[j] = running;
                    }
                }
                // Given from the back: starts never increase along a walk.
                for j in (0..removed_run.len()).rev() {
                    let (offset, _, local) = removed_run[j];
                    let m = removed_multiplicities[j];
                    debug_assert!(m >= 1, "superkmer at {} given multiplicity {m}", start + offset as u64);
                    let m = m.max(1) as u64;
                    give_superkmer_multiplicity(start + offset as u64, local, m);
                    pruned.superkmers_given += 1;
                    pruned.multiplicity_sum += m;
                    pruned.multiplicity_max = pruned.multiplicity_max.max(m);
                }
            }
            let (m, r) = walk.window_counters.own_pair(index);
            multiplicity += persistent + m;
            change += m;
            refcount += r;
            walk.queue
                .retain_back_element(index, active, persistent + m);
            if active && !inside.is_empty() {
                table.keep_entries(walk.queue.last_retained_place(), inside);
            }
            continue;
        }
        // The source's boundaries in half units: the range's own, `2d` back (its ends are the
        // same kinds of boundary there).
        let d2 = 2 * element.source_delta();
        let (half_start, half_end) = walk.queue.element_half_bounds(index);
        let (start, end) = (half_start - d2, half_end - d2);
        // A range never overlaps its source: its own requests never land inside it.
        debug_assert!(end <= half_start, "range {index} overlapping its source");
        // What it gives its source: if new since the last prune, its multiplicity (1 with
        // `LZQ_PRUNE_UNIT`, at least 1: not exact while runs take requests landing inside them
        // whole); if old, only its change since then (what it gave before is in its targets'
        // persistent post-deltas). Its refcount: what reaches it, plus 1 if live (not if only
        // touched: what touched it is passed on to its source already), every prune anew.
        let old = walk.queue.was_kept_by_last_prune(index);
        let v = if old {
            change
        } else {
            multiplicity.max(1)
        };
        let r = refcount + live as i64;
        if STATS {
            walk.walk_stats.range_count += 1;
            walk.walk_stats.old_ranges += old as u64;
            walk.walk_stats.negative_change_old_ranges += (old && change < 0) as u64;
            walk.walk_stats.clamped_multiplicities += (!old && multiplicity < 1) as u64;
            walk.walk_stats.sent_multiplicity_sum += v as u64;
            walk.walk_stats.live_range_count += live as u64;
            walk.walk_stats.refcount_sending_ranges += (r != 0) as u64;
            walk.walk_stats.refcount_sent_sum += r;
        }
        // `(+v, +r)` below its source's end, first: it may land on the range itself (its source
        // ending right before it), never inside it.
        if v != 0 || r != 0 {
            walk.send_pair(end, v, r);
        } else if STATS {
            walk.walk_stats.skipped_sends += 1;
        }
        // Then its slot: its own post-deltas (the end request's included) and what the requests
        // landing inside it left for its source's start, with which it sends `(-v, -r)` below its
        // source's start (none if that is nothing). That one lands on the range itself when no
        // element lies between its source's start and it (a copy of bytes that are not ACGT
        // only: its source holds no k-mer), as its end request did, cancelling it: its own
        // post-deltas are read again after it.
        let ((mut own_multiplicity, mut own_refcount), (start_multiplicity, start_refcount)) =
            walk.window_counters.own_and_source_start_pairs(index);
        let start_pair = (start_multiplicity - v, start_refcount - r);
        if start_pair != (0, 0) {
            walk.send_pair(start, start_pair.0, start_pair.1);
            (own_multiplicity, own_refcount) = walk.window_counters.own_pair(index);
        } else if STATS {
            walk.walk_stats.cancelled_start_requests += 1;
            walk.walk_stats.skipped_sends += 1;
            walk.walk_stats.silent_old_ranges += (old && v == 0 && r == 0) as u64;
        }
        multiplicity += persistent + own_multiplicity;
        change += own_multiplicity;
        refcount += own_refcount;
        walk.queue
            .retain_back_element(index, active, persistent + own_multiplicity);
    }
    // The requests left lie below the first element: they reach nothing.
    let cleared_below = walk.buckets.clear_ring_requests();
    if STATS {
        walk.walk_stats.cleared_below_first_element = cleared_below;
    }
    let cleared = walk.buckets.leave_current_window();
    if STATS {
        walk.walk_stats.cleared_on_leave += cleared;
    }
    let removed = walk.queue.finish_retain_back();
    table.finish_prune(removed);
    if STATS {
        walk.walk_stats.kept_table_entry_count = table.entry_count();
    }
    pruned.removed_elements = removed;
    pruned.kept_elements = walk.queue.elements().len();
    pruned
}
