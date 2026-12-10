//! An append-only bitset with rank, after Poppy (Zhou, Andersen, Kaminsky, "Space-Efficient,
//! High-Performance Rank & Select Structures on Uncompressed Bit Sequences", 2013), with windows
//! that hold only 0s or only 1s left out.
//!
//! # Layout
//!
//! - **Windows** of 256 bits ([`Window`], 32-byte aligned): the bits, stored only when *mixed*.
//!   A window whose bits are all 0 or all 1 is *collapsed*: its count (0 or 256) says it all, and
//!   it takes no storage.
//! - **L0**, one per 2^32 bits ([`L0Block`]): the ones before it, as a `u64`; it owns its groups
//!   and its stored windows, so the indices inside it are relative to it.
//! - **Groups** of 4 windows (1024 bits), one [`GroupEntry`] each, 12 bytes as three `u32`
//!   (unaligned for the `u64`):
//!   - word 0: the ones in the L0 before the group (the L1 count);
//!   - words 1-2, a `u64`: bits 0-35 the four windows' counts, 9 bits each (0..=256: the L2
//!     counts); bits 36-59 the index, in the L0's stored windows, of the group's first stored
//!     window (24 bits: an L0 has 2^24 windows); bits 60-63 unused.
//!
//! # Rank
//!
//! `rank(pos)`, the ones before `pos`: the L0 of `pos` gives its base; the group of `pos` its L1
//! count and the counts of the windows before `pos`'s window (summed); then inside the window: a
//! count of 0 adds nothing, 256 adds the bits before `pos` in it, a mixed one is looked up: the
//! group's first stored window plus the mixed windows before it in the group, and the bits before
//! `pos` counted there (masked popcount). A window is mixed exactly when its count's low 8 bits
//! are not 0 (0 and 256 are the only counts in 0..=256 whose low byte is 0): both the sums and the
//! mixed windows before are computed on the packed counts without branches.
//!
//! # Appends
//!
//! Bits are appended at the end, as runs of 0s ([`RankBitset::push_zeros`]) and single 1s
//! ([`RankBitset::push_one`]). The window holding the end and its group are pending: the window's
//! bits are in `tail`, the group's counts in the struct; a window is stored (or collapsed) when it
//! completes, a group entry written when its group completes. A run of zeros spanning whole
//! groups writes their entries in bulk (all counts 0, nothing stored): appends cost O(1) per
//! group of 0s skipped, the entries the layout needs anyway.

/// The bits of a window.
pub const WINDOW_BITS: u64 = 256;
/// The bits of a group: 4 windows.
pub const GROUP_BITS: u64 = 4 * WINDOW_BITS;
/// The bits of an L0.
pub const L0_BITS: u64 = 1 << 32;

/// A window's bits, in 4 words, bit `i` of the window at bit `i % 64` of word `i / 64`.
#[derive(Copy, Clone, Default, Debug, PartialEq, Eq)]
#[repr(C, align(32))]
pub struct Window(pub [u64; 4]);

/// A group's entry: the L1 count, and the packed L2 counts and first stored window (see the
/// module's documentation).
#[derive(Copy, Clone, Debug)]
pub struct GroupEntry([u32; 3]);

/// The packed `u64` of a group entry: four 9-bit counts, then the 24-bit first stored window.
mod group_packing {
    pub const WINDOW_COUNT_BITS: u32 = 9;
    pub const FIRST_STORED_WINDOW_SHIFT: u32 = 36;
    pub const FIRST_STORED_WINDOW_MASK: u64 = (1 << 24) - 1;
    /// The low 8 bits of each count field, and adding 255 to each: a field's bit 8 is then set
    /// exactly when its low 8 bits were not 0 (no carry leaves a field: 255 + 255 < 512).
    const COUNT_LOW_BYTES_MASK: u64 = 0xff | 0xff << 9 | 0xff << 18 | 0xff << 27;
    const COUNT_BIT_8_MASK: u64 = 1 << 8 | 1 << 17 | 1 << 26 | 1 << 35;

    #[inline(always)]
    pub fn pack(window_counts: [u16; 4], first_stored_window: u32) -> u64 {
        debug_assert!(
            window_counts.iter().all(|&count| count <= 256)
                && (first_stored_window as u64) <= FIRST_STORED_WINDOW_MASK
        );
        window_counts[0] as u64
            | (window_counts[1] as u64) << 9
            | (window_counts[2] as u64) << 18
            | (window_counts[3] as u64) << 27
            | (first_stored_window as u64) << FIRST_STORED_WINDOW_SHIFT
    }

    /// Window `window`'s count.
    #[inline(always)]
    pub fn window_count(packed: u64, window: u32) -> u64 {
        (packed >> (WINDOW_COUNT_BITS * window)) & 511
    }

    /// The fields of the windows before window `window` (0..=3), the others cleared.
    #[inline(always)]
    fn counts_before_window(packed: u64, window: u32) -> u64 {
        packed & ((1 << (WINDOW_COUNT_BITS * window)) - 1)
    }

    /// The ones in the windows before window `window`.
    #[inline(always)]
    pub fn ones_before_window(packed: u64, window: u32) -> u64 {
        let fields = counts_before_window(packed, window);
        (fields & 511) + ((fields >> 9) & 511) + ((fields >> 18) & 511)
    }

    /// The mixed (stored) windows before window `window`.
    #[inline(always)]
    pub fn stored_windows_before(packed: u64, window: u32) -> u64 {
        // LOW_BYTES is also 255 in each field: the addend.
        let mixed = ((counts_before_window(packed, window) & COUNT_LOW_BYTES_MASK)
            + COUNT_LOW_BYTES_MASK)
            & COUNT_BIT_8_MASK;
        mixed.count_ones() as u64
    }

    /// The group's first stored window.
    #[inline(always)]
    pub fn first_stored_window(packed: u64) -> u64 {
        (packed >> FIRST_STORED_WINDOW_SHIFT) & FIRST_STORED_WINDOW_MASK
    }
}

impl GroupEntry {
    #[inline(always)]
    fn new(ones_before_group: u32, packed: u64) -> Self {
        Self([ones_before_group, packed as u32, (packed >> 32) as u32])
    }

    /// The ones in the L0 before the group.
    #[inline(always)]
    fn ones_before_group(self) -> u64 {
        self.0[0] as u64
    }

    #[inline(always)]
    fn packed_counts(self) -> u64 {
        self.0[1] as u64 | (self.0[2] as u64) << 32
    }
}

/// 2^32 bits: the ones before them, their groups and their stored windows.
#[derive(Default, Clone)]
pub struct L0Block {
    ones_before: u64,
    group_entries: Vec<GroupEntry>,
    stored_windows: Vec<Window>,
}

#[derive(Clone)]
pub struct RankBitset {
    l0_blocks: Vec<L0Block>,
    /// The bits appended.
    len: u64,
    /// The ones appended.
    one_count: u64,
    /// The pending group (the one holding bit `len`): the ones in its L0 before it, its windows'
    /// counts so far, and its first stored window (the L0's stored windows when it started).
    pending_group_ones_before: u64,
    pending_window_counts: [u16; 4],
    pending_group_first_stored_window: u32,
    /// The pending window's bits.
    pending_window: Window,
}

impl Default for RankBitset {
    fn default() -> Self {
        Self::new()
    }
}

impl RankBitset {
    pub fn new() -> Self {
        Self {
            l0_blocks: vec![L0Block::default()],
            len: 0,
            one_count: 0,
            pending_group_ones_before: 0,
            pending_window_counts: [0; 4],
            pending_group_first_stored_window: 0,
            pending_window: Window::default(),
        }
    }

    /// The bits appended.
    #[inline(always)]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// The ones appended.
    #[inline(always)]
    pub fn count_ones(&self) -> u64 {
        self.one_count
    }

    /// Appends a 1.
    #[inline(always)]
    pub fn push_one(&mut self) {
        let bit = self.len % WINDOW_BITS;
        self.pending_window.0[(bit / 64) as usize] |= 1 << (bit % 64);
        self.pending_window_counts[((self.len / WINDOW_BITS) % 4) as usize] += 1;
        self.one_count += 1;
        self.len += 1;
        if self.len % WINDOW_BITS == 0 {
            self.close_pending_window();
        }
    }

    /// Appends `zeros` 0s.
    #[inline(always)]
    pub fn push_zeros(&mut self, zeros: u64) {
        // Inside the pending window: just the length.
        let room = WINDOW_BITS - self.len % WINDOW_BITS;
        if zeros < room {
            self.len += zeros;
        } else {
            self.push_zeros_past_window(zeros);
        }
    }

    /// [`Self::push_zeros`] reaching past the pending window.
    #[cold]
    fn push_zeros_past_window(&mut self, mut zeros: u64) {
        while zeros > 0 {
            if self.len % GROUP_BITS == 0 && zeros >= GROUP_BITS {
                // Whole groups of 0s, up to the L0's end: written in bulk, nothing stored.
                let to_l0_end = (L0_BITS - self.len % L0_BITS) / GROUP_BITS;
                let groups = (zeros / GROUP_BITS).min(to_l0_end);
                let entry = GroupEntry::new(
                    self.pending_group_ones_before as u32,
                    group_packing::pack([0; 4], self.pending_group_first_stored_window),
                );
                let l0 = self.l0_blocks.last_mut().expect("the last L0");
                l0.group_entries
                    .extend(std::iter::repeat_n(entry, groups as usize));
                self.len += groups * GROUP_BITS;
                zeros -= groups * GROUP_BITS;
                if self.len % L0_BITS == 0 {
                    self.open_l0();
                }
            } else {
                // To the pending window's end (or less).
                let step = zeros.min(WINDOW_BITS - self.len % WINDOW_BITS);
                self.len += step;
                zeros -= step;
                if self.len % WINDOW_BITS == 0 {
                    self.close_pending_window();
                }
            }
        }
    }

    /// The pending window just completed: stored if mixed, and its group closed if complete.
    fn close_pending_window(&mut self) {
        let w = ((self.len - 1) / WINDOW_BITS % 4) as usize;
        if self.pending_window_counts[w] % 256 != 0 {
            self.l0_blocks
                .last_mut()
                .expect("the last L0")
                .stored_windows
                .push(self.pending_window);
        }
        self.pending_window = Window::default();
        if w == 3 {
            self.close_pending_group();
        }
    }

    /// The pending group just completed: its entry written, the next one opened.
    fn close_pending_group(&mut self) {
        let l0 = self.l0_blocks.last_mut().expect("the last L0");
        let packed = group_packing::pack(
            self.pending_window_counts,
            self.pending_group_first_stored_window,
        );
        l0.group_entries.push(GroupEntry::new(
            self.pending_group_ones_before as u32,
            packed,
        ));
        self.pending_group_ones_before += self
            .pending_window_counts
            .iter()
            .map(|&count| count as u64)
            .sum::<u64>();
        self.pending_window_counts = [0; 4];
        self.pending_group_first_stored_window = l0.stored_windows.len() as u32;
        if self.len % L0_BITS == 0 {
            self.open_l0();
        }
    }

    /// Empties it, as [`Self::new`], keeping the first L0's group and window capacity (the others
    /// dropped).
    pub fn clear(&mut self) {
        self.l0_blocks.truncate(1);
        let l0 = &mut self.l0_blocks[0];
        l0.ones_before = 0;
        l0.group_entries.clear();
        l0.stored_windows.clear();
        self.len = 0;
        self.one_count = 0;
        self.pending_group_ones_before = 0;
        self.pending_window_counts = [0; 4];
        self.pending_group_first_stored_window = 0;
        self.pending_window = Window::default();
    }

    /// A new L0, at its first bit.
    fn open_l0(&mut self) {
        self.l0_blocks.push(L0Block {
            ones_before: self.one_count,
            ..L0Block::default()
        });
        (
            self.pending_group_ones_before,
            self.pending_group_first_stored_window,
        ) = (0, 0);
    }

    /// Where `pos` (at most `len`) is: its L0, the ones in the L0 before its group, its group's
    /// packed counts, its window in the group and its bit in the window.
    #[inline(always)]
    fn locate_bit(&self, pos: u64) -> (&L0Block, u64, u64, u32, u64) {
        let l0 = &self.l0_blocks[(pos / L0_BITS) as usize];
        let in_l0 = pos % L0_BITS;
        let group = (in_l0 / GROUP_BITS) as usize;
        let (group_ones, packed) = match l0.group_entries.get(group) {
            Some(entry) => (entry.ones_before_group(), entry.packed_counts()),
            None => (
                self.pending_group_ones_before,
                group_packing::pack(
                    self.pending_window_counts,
                    self.pending_group_first_stored_window,
                ),
            ),
        };
        let w = ((in_l0 / WINDOW_BITS) % 4) as u32;
        (l0, group_ones, packed, w, in_l0 % WINDOW_BITS)
    }

    /// The ones before `pos`, which is at most `len`.
    #[inline(always)]
    pub fn rank(&self, pos: u64) -> u64 {
        debug_assert!(pos <= self.len, "rank past the end");
        let (l0, group_ones, packed, w, bit) = self.locate_bit(pos);
        l0.ones_before + group_ones + self.ones_in_group_before(l0, packed, pos, w, bit)
    }

    /// The ones before `pos` inside its group: in the windows before its window `window`, and in
    /// its window before its bit `bit` (by the window's count when collapsed, else a masked
    /// popcount of the stored window, or of `pending_window` for the pending one).
    #[inline(always)]
    fn ones_in_group_before(
        &self,
        l0: &L0Block,
        packed: u64,
        pos: u64,
        window: u32,
        bit: u64,
    ) -> u64 {
        let ones = group_packing::ones_before_window(packed, window);
        if bit == 0 {
            return ones;
        }
        if pos / WINDOW_BITS == self.len / WINDOW_BITS {
            return ones + popcount_below(&self.pending_window, bit);
        }
        match group_packing::window_count(packed, window) {
            0 => ones,
            256 => ones + bit,
            _ => {
                let at = group_packing::first_stored_window(packed)
                    + group_packing::stored_windows_before(packed, window);
                ones + popcount_below(&l0.stored_windows[at as usize], bit)
            }
        }
    }

    /// Bit `pos`, which is below `len`.
    #[inline(always)]
    pub fn get(&self, pos: u64) -> bool {
        debug_assert!(pos < self.len, "get past the end");
        let (l0, _, packed, w, bit) = self.locate_bit(pos);
        let window = if pos / WINDOW_BITS == self.len / WINDOW_BITS {
            &self.pending_window
        } else {
            match group_packing::window_count(packed, w) {
                0 => return false,
                256 => return true,
                _ => {
                    &l0.stored_windows[(group_packing::first_stored_window(packed)
                        + group_packing::stored_windows_before(packed, w))
                        as usize]
                }
            }
        };
        window.0[(bit / 64) as usize] >> (bit % 64) & 1 == 1
    }

    /// The sizes: windows in all (complete ones), stored windows, group entries, and the bytes
    /// used (entries x 12, stored windows x 32, the L0s).
    pub fn memory_sizes(&self) -> RankBitsetSizes {
        let windows_stored: u64 = self
            .l0_blocks
            .iter()
            .map(|l0| l0.stored_windows.len() as u64)
            .sum();
        let groups: u64 = self
            .l0_blocks
            .iter()
            .map(|l0| l0.group_entries.len() as u64)
            .sum();
        let reserved: usize = (self.l0_blocks.iter())
            .map(|l0| {
                l0.group_entries.capacity() * size_of::<GroupEntry>()
                    + l0.stored_windows.capacity() * size_of::<Window>()
            })
            .sum();
        RankBitsetSizes {
            complete_windows: self.len / WINDOW_BITS,
            stored_windows: windows_stored,
            group_entries: groups,
            l0_blocks: self.l0_blocks.len() as u64,
            bytes_used: groups * size_of::<GroupEntry>() as u64
                + windows_stored * size_of::<Window>() as u64
                + (self.l0_blocks.len() * size_of::<L0Block>()) as u64,
            bytes_reserved: reserved as u64
                + (self.l0_blocks.capacity() * size_of::<L0Block>()) as u64,
        }
    }
}

#[derive(Debug)]
pub struct RankBitsetSizes {
    pub complete_windows: u64,
    pub stored_windows: u64,
    pub group_entries: u64,
    pub l0_blocks: u64,
    pub bytes_used: u64,
    pub bytes_reserved: u64,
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

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/rank/tests.rs"]
mod tests;
