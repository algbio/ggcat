//! The flush, once at the stream's end: gives every superkmer its multiplicity, walking the queue
//! backwards in half-k-mer coordinates (see the queue's module: pieces never overlap there). A
//! request `delta` at boundary `q` means "every position below `q` gets `delta`". A range's source
//! `[S, E)` (half units) takes the range's multiplicity `v` at its top: `+v` at `E`, `-v` at
//! `S`. A request strictly inside a range reaches its part below `q`, which repeats its source
//! below `q - 2d`: the range passes it on there, and its start request takes `-delta` (what it passed
//! on reaches no further down than the source's start either).
//!
//! The walk takes each request as it reaches its position, the highest first: for each element,
//! every request past its first half. One at or past the element's end lies above it, in a gap
//! or at the next element's first half: it reaches everything left to walk, the running
//! multiplicity. One strictly inside it reaches its part below the request: a run's superkmers
//! ending at or below it (each given the running multiplicity plus the requests inside the run
//! at or past its half end), a range's source (passed on). Every request that can lie there is
//! in by then: the walk sends only below itself (a source lies before its range). No element is
//! ever looked up, nothing is kept per element.
//!
//! Per window of `2^W` half units ([`WINDOW_HALF_BITS`]: `2^22` k-mers), one bucket of requests,
//! filed by the window of their position, in a ring of `2^(33 - W)` slots (1024 at 2^23; window
//! `& (slots - 1)`): a range's delta is below 2^32 k-mers, 2^33 half units, so its requests land
//! at most `2^33 >> W` windows behind it. The walk enters a window when it reaches an element
//! starting in it: its bucket is sorted by position (a radix sort on the position in the window)
//! and taken from its end, after what is left of the windows above. A request sent into an
//! entered window (below the walk) goes into a heap by position instead, taken alongside the
//! buckets'. Requests of one position are merged when taken (summed, before being passed on). A
//! request carries a multiplicity delta, with its position's offset in its window, 32 bits each
//! (see [`Request`]).

mod request;

use super::Queue;
use request::Request;
use std::collections::{BinaryHeap, VecDeque};

/// The buckets of requests: the entered windows' not taken yet, and a ring of slots for the
/// windows below them.
pub struct RequestBuckets {
    /// The lowest window entered.
    current_window: usize,
    /// The entered windows' requests not taken yet, each window's sorted by position: those of
    /// the highest window with any, being taken (from the end, see
    /// [`Self::take_requests_above`]), and its first half unit; the lower windows' after it, the
    /// highest first, none empty.
    taking: Vec<Request>,
    taking_base: u64,
    entered: VecDeque<(u64, Vec<Request>)>,
    /// The radix sort's scratch, and its digit counters.
    sort_scratch: Vec<Request>,
    sort_counts: Vec<u32>,
    /// The ring's slots' buckets ([`RING_SLOT_COUNT`]: the windows below the current one, at
    /// `window & (RING_SLOT_COUNT - 1)`); a slot never filled since its last drain holds none (no
    /// capacity).
    ring_buckets: Vec<Vec<Request>>,
    /// Drained buckets, empty, their capacities kept: a slot's first push in the flush takes one,
    /// so that the buckets' capacities follow the buckets filled at once, not the slots used.
    spare_buckets: Vec<Vec<Request>>,
}

impl RequestBuckets {
    /// Buckets for windows of `2^WINDOW_HALF_BITS` half units.
    pub fn new() -> Self {
        Self {
            current_window: usize::MAX,
            taking: Vec::new(),
            taking_base: 0,
            entered: VecDeque::new(),
            ring_buckets: vec![Vec::new(); RING_SLOT_COUNT],
            sort_scratch: Vec::new(),
            sort_counts: Vec::new(),
            spare_buckets: Vec::new(),
        }
    }

    /// Empty, as [`Self::new`]: its buffers freed, but the sort scratch, which keeps its capacity.
    pub fn clear(&mut self) {
        self.current_window = usize::MAX;
        self.taking = Vec::new();
        self.entered = VecDeque::new();
        self.sort_scratch.clear();
        // The ring's buckets are freed, not kept: kept from flush to flush, each would grow to
        // the largest fill it ever took (queue replays, 2026-12-09).
        self.ring_buckets.iter_mut().for_each(|bucket| *bucket = Vec::new());
        self.spare_buckets = Vec::new();
    }

    /// `bucket`, empty, among the spares if it has a capacity.
    fn spare_bucket(&mut self, bucket: Vec<Request>) {
        debug_assert!(bucket.is_empty(), "a bucket spared with requests");
        if bucket.capacity() > 0 {
            self.spare_buckets.push(bucket);
        }
    }

    /// The bytes its buffers reserve.
    pub fn capacity_bytes(&self) -> usize {
        let requests = self.taking.capacity()
            + (self.entered.iter().map(|(_, bucket)| bucket.capacity())).sum::<usize>()
            + self.sort_scratch.capacity()
            + self.ring_buckets.iter().map(Vec::capacity).sum::<usize>()
            + self.spare_buckets.iter().map(Vec::capacity).sum::<usize>();
        let vectors = self.ring_buckets.capacity()
            + self.spare_buckets.capacity()
            + self.entered.capacity();
        requests * size_of::<Request>()
            + vectors * size_of::<Vec<Request>>()
            + self.sort_counts.capacity() * size_of::<u32>()
    }

    /// Clears every request left (none can reach an element any more).
    pub fn clear_requests(&mut self) {
        self.ring_buckets.iter_mut().for_each(Vec::clear);
        self.taking.clear();
        while let Some((_, mut bucket)) = self.entered.pop_front() {
            bucket.clear();
            self.spare_bucket(bucket);
        }
    }

    /// The first half unit of `window`.
    #[inline(always)]
    pub fn window_first_half(&self, window: usize) -> u64 {
        (window as u64) << WINDOW_HALF_BITS
    }

    /// Whether `half` lies in an entered window.
    #[inline(always)]
    pub fn is_entered(&self, half: u64) -> bool {
        self.window_of_half(half) >= self.current_window
    }

    /// The window of half-unit `half`.
    #[inline(always)]
    pub fn window_of_half(&self, half: u64) -> usize {
        (half >> WINDOW_HALF_BITS) as usize
    }

    /// The window of k-mer `kmer` (its first half).
    #[inline(always)]
    pub fn window_of_kmer(&self, kmer: u64) -> usize {
        (kmer >> (WINDOW_HALF_BITS - 1)) as usize
    }

    /// `request` at half-unit `half`, in a window below the current one, into its slot (its
    /// offset set, its delta as it is).
    #[inline(always)]
    pub fn push_below_current(&mut self, half: u64, request: Request) {
        let window = self.window_of_half(half);
        debug_assert!(
            window < self.current_window && self.current_window - window <= RING_SLOT_COUNT,
            "a request for window {window} from window {}",
            self.current_window
        );
        let offset = half & ((1 << WINDOW_HALF_BITS) - 1);
        let slot = window & (RING_SLOT_COUNT - 1);
        if self.ring_buckets[slot].capacity() == 0 {
            self.give_slot_a_spare(slot);
        }
        self.ring_buckets[slot].push(request.with_half_in_window(offset));
    }

    /// The first push into `slot` since its drain: a spare bucket, if any, takes it.
    #[cold]
    #[inline(never)]
    fn give_slot_a_spare(&mut self, slot: usize) {
        if let Some(spare) = self.spare_buckets.pop() {
            self.ring_buckets[slot] = spare;
        }
    }

    /// Takes the entered requests past half-unit `above`, from the highest down: those at or past
    /// `end` add their deltas to `multiplicity`, the others go to `inside` (by position
    /// descending, those of one position merged), their deltas summed into the result.
    #[inline(always)]
    pub fn take_requests_above(
        &mut self,
        above: u64,
        end: u64,
        multiplicity: &mut i64,
        inside: &mut Vec<(u64, i64)>,
    ) -> i64 {
        let mut inside_sum = 0;
        loop {
            while let Some(&request) = self.taking.last() {
                let half = self.taking_base + request.half_in_window as u64;
                if half <= above {
                    return inside_sum;
                }
                self.taking.pop();
                let delta = request.delta as i64;
                if half >= end {
                    *multiplicity += delta;
                    continue;
                }
                inside_sum += delta;
                push_merged(inside, half, delta);
            }
            if self.entered.is_empty() {
                return inside_sum;
            }
            self.take_next_window();
        }
    }

    /// The bucket being taken, emptied, goes among the spares; the next entered one is taken.
    #[cold]
    #[inline(never)]
    fn take_next_window(&mut self) {
        let (base, bucket) = self.entered.pop_front().expect("no entered window");
        let taken = std::mem::replace(&mut self.taking, bucket);
        self.taking_base = base;
        self.spare_bucket(taken);
    }

    /// The walk enters `window`, below the lowest entered: the window's slot's bucket, sorted by
    /// position, goes below the entered ones (the slot left with none).
    pub fn enter_window(&mut self, window: usize) {
        debug_assert!(window < self.current_window, "windows entered out of order");
        self.current_window = window;
        let slot = window & (RING_SLOT_COUNT - 1);
        let mut bucket = std::mem::take(&mut self.ring_buckets[slot]);
        if bucket.is_empty() {
            self.spare_bucket(bucket);
            return;
        }
        radix_sort_by_half_in_window(&mut bucket, &mut self.sort_scratch, &mut self.sort_counts);
        // Taken next, if nothing above it is left: else after them.
        let base = self.window_first_half(window);
        if self.taking.is_empty() && self.entered.is_empty() {
            let taken = std::mem::replace(&mut self.taking, bucket);
            self.taking_base = base;
            self.spare_bucket(taken);
        } else {
            self.entered.push_back((base, bucket));
        }
    }
}

/// `(half, delta)` onto `list`, by position descending: merged into its last entry if of the
/// same position.
#[inline(always)]
fn push_merged(list: &mut Vec<(u64, i64)>, half: u64, delta: i64) {
    match list.last_mut() {
        Some(last) if last.0 == half => last.1 += delta,
        _ => list.push((half, delta)),
    }
}

/// `from` (by position descending) merged into `into` (likewise), through `scratch`; those of
/// one position merged.
#[cold]
#[inline(never)]
fn merge_descending(
    into: &mut Vec<(u64, i64)>,
    from: &[(u64, i64)],
    scratch: &mut Vec<(u64, i64)>,
) {
    scratch.clear();
    let (mut a, mut b) = (into.iter().peekable(), from.iter().peekable());
    loop {
        let next = match (a.peek(), b.peek()) {
            (Some(&&x), Some(&&y)) => {
                if x.0 >= y.0 {
                    a.next();
                    x
                } else {
                    b.next();
                    y
                }
            }
            (Some(&&x), None) => {
                a.next();
                x
            }
            (None, Some(&&y)) => {
                b.next();
                y
            }
            (None, None) => break,
        };
        push_merged(scratch, next.0, next.1);
    }
    std::mem::swap(into, scratch);
}

/// The radix digit's bits: 8192 counters (32 KiB), in L1; two digits cover a window's offset
/// (up to [`RADIX_MAX_WINDOW_HALF_BITS`]).
const RADIX_DIGIT_BITS: u32 = 13;
const RADIX_MAX_WINDOW_HALF_BITS: u32 = 2 * RADIX_DIGIT_BITS;

/// Sorts `requests`, all in one window of at most `2^RADIX_MAX_WINDOW_HALF_BITS` half units, by
/// position: an LSD radix sort on their offset, two digits of `RADIX_DIGIT_BITS`, through
/// `scratch`. One read counts both digits (into `counts`, a histogram each), then a pass per digit
/// scatters; a pass whose digit is the same for all is skipped. (Written for two digits: a loop
/// over a pass count cost the sort its gain in the queue replays, 2026-12-09.)
fn radix_sort_by_half_in_window(
    requests: &mut Vec<Request>,
    scratch: &mut Vec<Request>,
    counts: &mut Vec<u32>,
) {
    let len = requests.len();
    if len < 2 {
        return;
    }
    const RADIX: usize = 1 << RADIX_DIGIT_BITS;
    let mask = (RADIX - 1) as u32;
    let key = |r: &Request| r.half_in_window;
    counts.clear();
    counts.resize(2 * RADIX, 0);
    {
        let (low, high) = counts.split_at_mut(RADIX);
        // Of known length: the masked digits index them unchecked.
        let (low, high) = (&mut low[..RADIX], &mut high[..RADIX]);
        for r in requests.iter() {
            let key = key(r);
            low[(key & mask) as usize] += 1;
            high[(key >> RADIX_DIGIT_BITS & mask) as usize] += 1;
        }
    }
    scratch.clear();
    scratch.resize(len, Request::default());
    // (A loop over `[(0, low), (RADIX_DIGIT_BITS, high)]` scattered ~1% slower.)
    for (pass, histogram) in counts.chunks_exact_mut(RADIX).enumerate() {
        let shift = pass as u32 * RADIX_DIGIT_BITS;
        if histogram[(key(&requests[0]) >> shift & mask) as usize] as usize == len {
            continue;
        }
        let mut at = 0u32;
        for c in histogram.iter_mut() {
            let n = *c;
            *c = at;
            at += n;
        }
        for r in requests.iter() {
            let digit = (key(r) >> shift & mask) as usize;
            scratch[histogram[digit] as usize] = *r;
            histogram[digit] += 1;
        }
        std::mem::swap(requests, scratch);
    }
    debug_assert!(
        requests.windows(2).all(|p| key(&p[0]) <= key(&p[1])),
        "not sorted"
    );
}

/// A walk's state: the buckets, and the requests sent into entered windows.
struct FlushWalk<'a> {
    buckets: &'a mut RequestBuckets,
    /// The requests sent (a range's end and start, those passed on) into entered windows: below
    /// the walk, by position (a max-heap), taken with the entered buckets' as the walk reaches
    /// them.
    sent: &'a mut BinaryHeap<(u64, i64)>,
}

impl FlushWalk<'_> {
    /// Sends `delta` (not 0) at half-unit `half`, below the walk: into the heap if in an entered
    /// window, else into its window's bucket.
    #[inline(always)]
    fn send(&mut self, half: u64, delta: i64) {
        if self.buckets.is_entered(half) {
            self.sent.push((half, delta));
        } else {
            self.buckets.push_below_current(half, Request::from_delta(delta));
        }
    }

    /// Takes the requests past half-unit `above`, as [`RequestBuckets::take_requests_above`]: the
    /// buckets', then the heap's (few: those inside the element merged into `inside`, through
    /// `scratch`).
    #[inline(always)]
    fn take_requests_above(
        &mut self,
        above: u64,
        end: u64,
        multiplicity: &mut i64,
        inside: &mut Vec<(u64, i64)>,
        scratch: &mut Vec<(u64, i64)>,
    ) -> i64 {
        let mut inside_sum = self.buckets.take_requests_above(above, end, multiplicity, inside);
        if self.sent.peek().is_some_and(|&(half, _)| half > above) {
            inside_sum += self.take_sent_above(above, end, multiplicity, inside, scratch);
        }
        inside_sum
    }

    /// The heap's part of [`Self::take_requests_above`].
    #[cold]
    #[inline(never)]
    fn take_sent_above(
        &mut self,
        above: u64,
        end: u64,
        multiplicity: &mut i64,
        inside: &mut Vec<(u64, i64)>,
        scratch: &mut Vec<(u64, i64)>,
    ) -> i64 {
        let mut inside_sum = 0;
        let mut from_sent = std::mem::take(scratch);
        from_sent.clear();
        while let Some(&(half, delta)) = self.sent.peek().filter(|&&(half, _)| half > above) {
            self.sent.pop();
            if half >= end {
                *multiplicity += delta;
            } else {
                inside_sum += delta;
                push_merged(&mut from_sent, half, delta);
            }
        }
        if !from_sent.is_empty() {
            if inside.is_empty() {
                std::mem::swap(inside, &mut from_sent);
            } else {
                merge_descending(inside, &from_sent, scratch);
                // `scratch` holds the old list now: `from_sent` is spare.
            }
        }
        if scratch.capacity() < from_sent.capacity() {
            *scratch = from_sent;
        }
        inside_sum
    }

    /// Down to `target_window`, window by window, through any window holding no element of its own.
    #[inline(always)]
    fn descend_to_window(&mut self, target_window: usize) {
        while self.buckets.current_window > target_window {
            self.buckets.enter_window(self.buckets.current_window - 1);
        }
    }
}

/// How many bits a window of the flush's request buckets spans, in half units: `2^22` k-mers. At
/// most a request's offset bits and the sort's two digits. Smaller windows send fewer of the
/// walk's requests to the heap (those landing in an entered window), larger ones sort fewer
/// buckets: 2^22 and 2^23 half units were the fastest (queue replays, 2026-12-09).
pub const WINDOW_HALF_BITS: u32 = 23;
const _: () = assert!(
    WINDOW_HALF_BITS >= 17
        && WINDOW_HALF_BITS <= request::HALF_IN_WINDOW_BITS
        && WINDOW_HALF_BITS <= RADIX_MAX_WINDOW_HALF_BITS
);
/// The ring's slots: requests reach at most that many windows back (a source at most `2^33` half
/// units before its range).
const RING_SLOT_COUNT: usize = 1 << (33 - WINDOW_HALF_BITS);

/// What the flush did: the superkmers it gave their multiplicities, those summed, and the largest
/// (counted in `STATS` flushes only, else 0).
#[derive(Copy, Clone, Debug, Default)]
pub struct FlushSummary {
    pub superkmers_given: u64,
    pub multiplicity_sum: u64,
    pub multiplicity_max: u64,
}

/// The flush's buffers, kept by the queue from flush to flush (see [`super::QueuePool`]): cleared
/// when a flush starts, their capacities kept.
pub struct FlushBuffers {
    buckets: RequestBuckets,
    /// See [`FlushWalk::sent`].
    sent: BinaryHeap<(u64, i64)>,
    /// The requests strictly inside the element walked, by position descending, and a scratch.
    inside: Vec<(u64, i64)>,
    scratch: Vec<(u64, i64)>,
}

impl FlushBuffers {
    pub fn new() -> Self {
        Self {
            buckets: RequestBuckets::new(),
            sent: BinaryHeap::new(),
            inside: Vec::new(),
            scratch: Vec::new(),
        }
    }

    /// Empty: nothing of an earlier flush left, capacities kept.
    fn clear(&mut self) {
        self.buckets.clear();
        self.sent.clear();
        self.inside.clear();
        self.scratch.clear();
    }

    /// The bytes its buffers reserve.
    pub fn capacity_bytes(&self) -> usize {
        self.buckets.capacity_bytes()
            + (self.sent.capacity() + self.inside.capacity() + self.scratch.capacity())
                * size_of::<(u64, i64)>()
    }
}

/// Where the flush's counts go: run by run, from the queue's end back (the runs' starts never
/// increase). A run's superkmers are all of one packet, their local indices consecutive: each run
/// gives them all one multiplicity ([`Self::give_all`]), or each its own, by local index in
/// increasing order ([`Self::give`]).
pub trait CountTarget {
    /// The next run, whose first superkmer starts at stream position `start` (k-mers), its
    /// `superkmer_count` superkmers of local indices from `first_local_index` (in their packet):
    /// their counts follow.
    fn begin_run(&mut self, start: u64, first_local_index: u32, superkmer_count: u32);
    /// Every superkmer of the run begun last occurs `multiplicity` times.
    fn give_all(&mut self, multiplicity: u64);
    /// The next superkmer of the run begun last, of local index `local_index`, occurs
    /// `multiplicity` times.
    fn give(&mut self, local_index: u32, multiplicity: u64);
}

/// The flush of `queue` at its stream's end (see the module's documentation): every superkmer of
/// every run is given its multiplicity, to `target` (see [`CountTarget`]).
pub fn flush_queue<const STATS: bool>(
    queue: &mut Queue,
    target: &mut impl CountTarget,
) -> FlushSummary {
    let elements = queue.elements().len();
    if elements == 0 {
        return FlushSummary::default();
    }
    let mut flushed = FlushSummary::default();
    // Elements come by start and none ends before the one before it: the last ends furthest.
    let span_end = queue.elements().last().map_or(0, |e| e.end_kmer());
    let mut buffers = queue.take_flush_buffers();
    buffers.clear();
    let FlushBuffers {
        buckets,
        sent,
        inside,
        scratch,
    } = &mut buffers;
    buckets.enter_window(buckets.window_of_kmer(span_end)); // nothing pushed yet
    let mut walk = FlushWalk { buckets, sent };
    // The running multiplicity: 1, plus every request taken so far that lies above what is left
    // to walk.
    let mut multiplicity: i64 = 1;
    for index in (0..elements).rev() {
        let element = queue.elements()[index];
        // Into the element's window, through any window holding no element of its own.
        walk.descend_to_window(walk.buckets.window_of_kmer(element.start_kmer()));
        // Every request past its first half: above its end (in the gap above it, or at the next
        // element's first half) for everything below it, the walk's multiplicity; strictly inside
        // it for its own part below them. Every request that can lie there is in: the walk sends
        // only below itself.
        let (half_start, half_end) = element.half_bounds();
        // Those of one position are merged: one pass-on each.
        inside.clear();
        let inside_sum =
            walk.take_requests_above(half_start, half_end, &mut multiplicity, inside, scratch);
        if !element.is_range() {
            let count = element.superkmer_count();
            target.begin_run(element.start_kmer(), queue.run_first_local_index(&element), count);
            if inside.is_empty() {
                // No request inside it: all its superkmers take the multiplicity at its top (no
                // decoding).
                debug_assert!(multiplicity >= 1, "run {index} given multiplicity {multiplicity}");
                let m = multiplicity as u64;
                target.give_all(m);
                if STATS {
                    flushed.superkmers_given += count as u64;
                    flushed.multiplicity_sum += m * count as u64;
                    flushed.multiplicity_max = flushed.multiplicity_max.max(m);
                }
            } else {
                // A superkmer takes the multiplicity at the top plus the requests at or above its
                // half end: forward, all of them, less those below its half end, dropped as the
                // half ends grow (from the list's end: it is by position descending).
                let mut running = multiplicity + inside_sum;
                let mut below = inside.len();
                for member in queue.run_members(&element) {
                    let member_half_end = member.half_bounds().1;
                    while below > 0 && inside[below - 1].0 < member_half_end {
                        below -= 1;
                        running -= inside[below].1;
                    }
                    debug_assert!(
                        running >= 1,
                        "superkmer at {} given multiplicity {running}",
                        member.start_kmer
                    );
                    let m = running as u64;
                    target.give(member.local_index, m);
                    if STATS {
                        flushed.superkmers_given += 1;
                        flushed.multiplicity_sum += m;
                        flushed.multiplicity_max = flushed.multiplicity_max.max(m);
                    }
                }
            }
        } else {
            // A range repeats its source `[start, end)`, `2d` half units back, as its own: what
            // reaches its part below a request inside it reaches its source's part below the
            // request, passed on; and the whole source takes the range's multiplicity at its top
            // (at least 1): `+v` below its source's end, and below its start `-v` less the
            // requests passed on (they reach no further down than the source's start either).
            let d2 = 2 * element.source_delta();
            // A range never overlaps its source: its requests all land below it.
            debug_assert!(half_end - d2 <= half_start, "range {index} overlapping its source");
            for &(half, delta) in inside.iter() {
                if delta != 0 {
                    walk.send(half - d2, delta);
                }
            }
            debug_assert!(multiplicity >= 1, "range {index} given multiplicity {multiplicity}");
            let v = multiplicity;
            walk.send(half_end - d2, v);
            let start_send = -inside_sum - v;
            if start_send != 0 {
                walk.send(half_start - d2, start_send);
            }
        }
        // The requests inside it reach everything below it.
        multiplicity += inside_sum;
    }
    // The requests left lie below the first element: they reach nothing.
    walk.buckets.clear_requests();
    walk.sent.clear();
    queue.put_flush_buffers(buffers);
    flushed
}

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/flush/tests.rs"]
mod tests;
