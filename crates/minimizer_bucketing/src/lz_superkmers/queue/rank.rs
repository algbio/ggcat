//! An append-only bitset with rank, after Poppy (Zhou, Andersen, Kaminsky, "Space-Efficient,
//! High-Performance Rank & Select Structures on Uncompressed Bit Sequences", 2013), for at most
//! [`MAX_BITS`] bits.
//!
//! # Layout
//!
//! - **Windows** of 256 bits ([`Window`], 32-byte aligned), all stored: bit `pos` is in window
//!   `pos / 256`, an address computed from `pos` alone.
//! - **Groups** of 4 windows (1024 bits), one [`GroupEntry`] each, 12 bytes: the ones before the
//!   group (a `u32`: at most `2^32` bits), and the four windows' counts (0..=256), 16 bits each.
//!
//! # Rank
//!
//! `rank(pos)`, the ones before `pos`: `pos`'s window is prefetched first, then its group's entry
//! gives the ones before the group and before the window (its counts summed), and the window's
//! count: 0 adds nothing, 256 the bits before `pos` in it, any other count the bits before `pos`
//! counted in the window (masked popcount): the window is read only then.
//!
//! # Appends
//!
//! Bits are appended at the end, as runs of 0s ([`RankBitset::push_zeros`]) and single 1s
//! ([`RankBitset::push_one`]). The window and the group holding bit `len` always exist, updated in
//! place by each append: rank reads every window and group the same way, up to `len`.

use super::prefetch;

/// The bits of a window.
pub const WINDOW_BITS: u64 = 256;
/// The bits of a group: 4 windows.
pub const GROUP_BITS: u64 = 4 * WINDOW_BITS;
/// The most bits: the ones before a group fit a `u32`. The queue's bins, 256 k-mers each, reach
/// it only at `2^40` k-mers, far past any stream.
pub const MAX_BITS: u64 = 1 << 32;

/// A window's bits, in 4 words, bit `i` of the window at bit `i % 64` of word `i / 64`.
#[derive(Copy, Clone, Default, Debug, PartialEq, Eq)]
#[repr(C, align(32))]
pub struct Window(pub [u64; 4]);

/// A group's entry: the ones before the group, and its windows' counts, window `w`'s in bits
/// `16 w..16 w + 16` of `window_counts`.
#[derive(Copy, Clone, Debug, Default)]
#[repr(C, packed(4))]
pub struct GroupEntry {
    ones_before: u32,
    window_counts: u64,
}

impl GroupEntry {
    /// Window `window`'s count.
    #[inline(always)]
    fn window_count(self, window: u64) -> u64 {
        (self.window_counts >> (16 * window)) & 0xffff
    }

    /// The ones before window `window` (0..=3): the counts below it summed, all at once (a
    /// multiplication adds every 16-bit field into the top one; at most 768, no carry).
    #[inline(always)]
    fn ones_before_window(self, window: u64) -> u64 {
        let below = self.window_counts & ((1 << (16 * window)) - 1);
        self.ones_before as u64 + (below.wrapping_mul(0x0001_0001_0001_0001) >> 48)
    }
}

#[derive(Clone)]
pub struct RankBitset {
    /// One per group up to the one holding bit `len`.
    groups: Vec<GroupEntry>,
    /// One per window up to the one holding bit `len`.
    windows: Vec<Window>,
    /// The bits appended.
    len: u64,
    /// The ones appended.
    one_count: u64,
}

impl Default for RankBitset {
    fn default() -> Self {
        Self::new()
    }
}

impl RankBitset {
    pub fn new() -> Self {
        Self {
            groups: vec![GroupEntry::default()],
            windows: vec![Window::default()],
            len: 0,
            one_count: 0,
        }
    }

    /// Empty, as [`Self::new`], capacities kept.
    pub fn clear(&mut self) {
        self.groups.clear();
        self.groups.push(GroupEntry::default());
        self.windows.clear();
        self.windows.push(Window::default());
        self.len = 0;
        self.one_count = 0;
    }

    /// The bytes its buffers reserve.
    pub fn capacity_bytes(&self) -> usize {
        self.groups.capacity() * size_of::<GroupEntry>()
            + self.windows.capacity() * size_of::<Window>()
    }

    /// The bits appended.
    #[inline(always)]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// The ones appended.
    #[cfg(test)]
    pub fn count_ones(&self) -> u64 {
        self.one_count
    }

    /// Appends a 1.
    #[inline(always)]
    pub fn push_one(&mut self) {
        let (window, bit) = (self.len / WINDOW_BITS, self.len % WINDOW_BITS);
        self.windows[window as usize].0[(bit / 64) as usize] |= 1 << (bit % 64);
        let group = self.groups.last_mut().expect("the group of len");
        group.window_counts += 1 << (16 * (window % 4));
        self.one_count += 1;
        self.len += 1;
        if self.len % WINDOW_BITS == 0 {
            self.open_window();
        }
    }

    /// Appends `zeros` 0s.
    #[inline(always)]
    pub fn push_zeros(&mut self, zeros: u64) {
        // Inside the window of `len`: just the length.
        if zeros < WINDOW_BITS - self.len % WINDOW_BITS {
            self.len += zeros;
        } else {
            self.push_zeros_past_window(zeros);
        }
    }

    /// [`Self::push_zeros`] reaching past the window of `len`: the windows and groups up to the new
    /// end's, empty.
    #[cold]
    fn push_zeros_past_window(&mut self, zeros: u64) {
        let len = self.len + zeros;
        assert!(len < MAX_BITS, "a rank bitset of {len} bits");
        let ones_before = self.one_count as u32;
        self.groups.resize(
            (len / GROUP_BITS + 1) as usize,
            GroupEntry { ones_before, window_counts: 0 },
        );
        self.windows.resize((len / WINDOW_BITS + 1) as usize, Window::default());
        self.len = len;
    }

    /// `len` just reached a window's start: the window, and its group if it starts one.
    fn open_window(&mut self) {
        self.windows.push(Window::default());
        if self.len % GROUP_BITS == 0 {
            assert!(self.len < MAX_BITS, "a rank bitset of {} bits", self.len);
            self.groups.push(GroupEntry {
                ones_before: self.one_count as u32,
                window_counts: 0,
            });
        }
    }

    /// The ones before `pos`, which is at most `len`.
    #[inline(always)]
    pub fn rank(&self, pos: u64) -> u64 {
        debug_assert!(pos <= self.len, "rank past the end");
        let (window, bit) = (pos / WINDOW_BITS, pos % WINDOW_BITS);
        prefetch(self.windows.as_ptr().wrapping_add(window as usize));
        let group = self.groups[(pos / GROUP_BITS) as usize];
        let ones = group.ones_before_window(window % 4);
        match group.window_count(window % 4) {
            0 => ones,
            256 => ones + bit,
            _ => ones + popcount_below(&self.windows[window as usize], bit),
        }
    }

    /// [`Self::rank`] of a `pos` whose group and window [`Self::prefetch_rank`] asked for: counted
    /// in a mixed window by [`popcount_below_by_prefix`], whose fewer instructions pay where the
    /// window is in cache (the push's batched collapse: push -4% / -9% on atb146 /
    /// salmonella038), while in the flush's lookups (since replaced by its ordered walk) it cost
    /// +7-10% of the flush (queue replays, 2026-12-09), through the code LLVM made around it.
    #[inline(always)]
    pub fn rank_prefetched(&self, pos: u64) -> u64 {
        debug_assert!(pos <= self.len, "rank past the end");
        let (window, bit) = (pos / WINDOW_BITS, pos % WINDOW_BITS);
        let group = self.groups[(pos / GROUP_BITS) as usize];
        let ones = group.ones_before_window(window % 4);
        match group.window_count(window % 4) {
            0 => ones,
            256 => ones + bit,
            _ => ones + popcount_below_by_prefix(&self.windows[window as usize], bit),
        }
    }

    /// Asks for what [`Self::rank`] of `pos` reads: its group's entry and its window.
    #[inline(always)]
    pub fn prefetch_rank(&self, pos: u64) {
        prefetch(self.groups.as_ptr().wrapping_add((pos / GROUP_BITS) as usize));
        prefetch(self.windows.as_ptr().wrapping_add((pos / WINDOW_BITS) as usize));
    }

    /// Bit `pos`, which is below `len`.
    #[cfg(test)]
    pub fn get(&self, pos: u64) -> bool {
        debug_assert!(pos < self.len, "get past the end");
        let bit = pos % WINDOW_BITS;
        self.windows[(pos / WINDOW_BITS) as usize].0[(bit / 64) as usize] >> (bit % 64) & 1 == 1
    }
}

/// The ones in the first `bit_len` (0..=255) bits of `window`: four `u64` popcounts under masks
/// computed without branches. The fastest of the variants `bench_masked_popcount` measures in the
/// tests, with hardware popcount (x86-64-v2); with AVX-512 the compiler vectorizes it.
#[inline(always)]
pub fn popcount_below(window: &Window, bit_len: u64) -> u64 {
    let mut ones = 0;
    for (i, &word) in window.0.iter().enumerate() {
        let below = bit_len.saturating_sub(64 * i as u64).min(64);
        let mask = if below == 64 { !0 } else { (1u64 << below) - 1 };
        ones += (word & mask).count_ones() as u64;
    }
    ones
}

/// [`popcount_below`] otherwise: the three low words counted whole, their prefix sums packed in
/// 16-bit fields of one word, the one before `bit_len`'s word shifted out of it, plus that word
/// masked; without branches, 1.6x as fast as four masked popcounts (`bench_masked_popcount`).
#[inline(always)]
pub fn popcount_below_by_prefix(window: &Window, bit_len: u64) -> u64 {
    let [c0, c1, c2] = [0, 1, 2].map(|i| window.0[i].count_ones() as u64);
    let prefixes = (c0 << 16) | ((c0 + c1) << 32) | ((c0 + c1 + c2) << 48);
    // The `& 3` (`bit_len` is below 256 anyway) indexes the window unchecked.
    let (word, rest) = ((bit_len / 64) as usize & 3, bit_len % 64);
    ((prefixes >> (16 * word)) & 0xffff) + (window.0[word] & ((1u64 << rest) - 1)).count_ones() as u64
}

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/rank/tests.rs"]
mod tests;
