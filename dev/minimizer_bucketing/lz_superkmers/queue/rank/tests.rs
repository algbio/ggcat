use super::*;

/// A xorshift generator: reproducible, no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Appends random runs (short and long zeros, single ones and runs of ones, so that windows
/// collapse both ways) to a bitset and a plain reference, then checks rank and get everywhere.
fn check_against_reference(seed: u64, appends: usize) {
    let mut rng = Rng(seed);
    let mut bitset = RankBitset::new();
    let mut reference: Vec<bool> = Vec::new();
    for _ in 0..appends {
        match rng.below(10) {
            0..=3 => {
                let zeros = rng.below(8);
                bitset.push_zeros(zeros);
                reference.extend(std::iter::repeat_n(false, zeros as usize));
            }
            4 => {
                // Long runs: whole windows and groups of 0s.
                let zeros = rng.below(5000);
                bitset.push_zeros(zeros);
                reference.extend(std::iter::repeat_n(false, zeros as usize));
            }
            5 => {
                // Runs of 1s: whole windows of 1s.
                for _ in 0..rng.below(600) {
                    bitset.push_one();
                    reference.push(true);
                }
            }
            _ => {
                bitset.push_one();
                reference.push(true);
            }
        }
        assert_eq!(bitset.len(), reference.len() as u64);
    }
    let mut ones = 0;
    for (pos, &bit) in reference.iter().enumerate() {
        assert_eq!(bitset.rank(pos as u64), ones, "rank({pos}), seed {seed}");
        assert_eq!(
            rank_variants::rank_branchless(&bitset, pos as u64),
            ones,
            "rank_sentinel({pos}), seed {seed}"
        );
        assert_eq!(
            rank_variants::rank_half_window_popcount(&bitset, pos as u64),
            ones,
            "rank_half({pos}), seed {seed}"
        );
        assert_eq!(bitset.get(pos as u64), bit, "get({pos}), seed {seed}");
        ones += bit as u64;
    }
    assert_eq!(bitset.rank(reference.len() as u64), ones);
    assert_eq!(bitset.count_ones(), ones);
    let sizes = bitset.memory_sizes();
    // Both kinds of collapse happened, and mixed windows were stored.
    assert!(sizes.stored_windows > 0 && sizes.stored_windows < sizes.complete_windows);
}

#[test]
fn rank_and_get_match_a_plain_bitset() {
    for seed in 1..=20 {
        check_against_reference(seed, 20_000);
    }
}

/// A cleared bitset filled again answers as a new one filled the same way, also after
/// crossing an L0.
#[test]
fn cleared_as_new() {
    let fill = |bitset: &mut RankBitset, seed: u64| {
        let mut state = seed;
        for _ in 0..3000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            bitset.push_zeros(state >> 50);
            bitset.push_one();
        }
    };
    let mut used = RankBitset::new();
    fill(&mut used, 1);
    used.push_zeros(L0_BITS);
    used.push_one();
    used.clear();
    fill(&mut used, 2);
    let mut fresh = RankBitset::new();
    fill(&mut fresh, 2);
    assert_eq!(
        (used.len(), used.memory_sizes().group_entries),
        (fresh.len(), fresh.memory_sizes().group_entries)
    );
    for pos in (0..=fresh.len()).step_by(97) {
        assert_eq!(used.rank(pos), fresh.rank(pos), "rank at {pos}");
    }
}

#[test]
fn collapsed_windows_take_no_storage() {
    let mut bitset = RankBitset::new();
    for _ in 0..256 {
        bitset.push_one(); // a full window
    }
    bitset.push_zeros(256); // an empty one
    bitset.push_one();
    bitset.push_zeros(255); // a mixed one
    bitset.push_zeros(256); // the group completes
    let sizes = bitset.memory_sizes();
    assert_eq!(
        (
            sizes.complete_windows,
            sizes.stored_windows,
            sizes.group_entries
        ),
        (4, 1, 1)
    );
    assert_eq!(bitset.rank(256), 256);
    assert_eq!(bitset.rank(512), 256);
    assert_eq!(bitset.rank(513), 257);
    assert_eq!(bitset.rank(1024), 257);
    assert!(bitset.get(255) && !bitset.get(256) && bitset.get(512) && !bitset.get(513));
}

#[test]
fn crosses_an_l0() {
    let mut bitset = RankBitset::new();
    for _ in 0..300 {
        bitset.push_one();
    }
    bitset.push_zeros(L0_BITS); // past the first L0's end, in bulk
    bitset.push_one();
    bitset.push_zeros(3);
    bitset.push_one();
    let first = L0_BITS + 300;
    assert_eq!(bitset.memory_sizes().l0_blocks, 2);
    assert_eq!(bitset.rank(L0_BITS), 300);
    assert_eq!(bitset.rank(first), 300);
    assert_eq!(bitset.rank(first + 1), 301);
    assert_eq!(bitset.rank(first + 5), 302);
    assert!(bitset.get(first) && !bitset.get(first + 1) && bitset.get(first + 4));
}

/// The alternatives to [`RankBitset::rank`] measured in the new-queue harness (#19 in
/// experiments-logs/2026-11-26_lz-queue-new-design/results.md: plain `rank` is as fast or faster
/// once BMI2 is available), kept to compare against it.
mod rank_variants {
    use super::*;

    /// For benchmarks only, not a correct rank: [`RankBitset::rank`] stopped at the window's count
    /// (the ones before `pos`'s window), never loading the window: the cost of the group entry
    /// alone.
    #[inline(always)]
    #[allow(dead_code)]
    pub fn bench_rank_before_window(bitset: &RankBitset, pos: u64) -> u64 {
        let (l0, group_ones, packed, w, _) = bitset.locate_bit(pos);
        l0.ones_before + group_ones + group_packing::ones_before_window(packed, w)
    }

    /// [`RankBitset::rank`] without data-dependent branches: the window counted is selected by
    /// conditional moves, a collapsed one standing for a static window of all 0s or all 1s and
    /// the pending one for `pending_window`, and the masked popcount always runs (0 bits: nothing).
    #[inline(always)]
    pub fn rank_branchless(bitset: &RankBitset, pos: u64) -> u64 {
        use std::hint::select_unpredictable;
        static ALL_ZEROS_WINDOW: Window = Window([0; 4]);
        static ALL_ONES_WINDOW: Window = Window([!0; 4]);
        let (l0, group_ones, packed, w, bit) = bitset.locate_bit(pos);
        let count = group_packing::window_count(packed, w);
        let at = group_packing::first_stored_window(packed)
            + group_packing::stored_windows_before(packed, w);
        // A collapsed window's `at` may be one past the stored windows: only its address is
        // computed, never read.
        let stored = l0.stored_windows.as_ptr().wrapping_add(at as usize);
        let collapsed: *const Window =
            select_unpredictable(count == 256, &ALL_ONES_WINDOW, &ALL_ZEROS_WINDOW);
        let window = select_unpredictable(count % 256 != 0, stored, collapsed);
        let window = select_unpredictable(
            pos / WINDOW_BITS == bitset.len / WINDOW_BITS,
            &bitset.pending_window as *const Window,
            window,
        );
        // SAFETY: a stored window's index is below the L0's stored windows; the others point to
        // statics or `pending_window`.
        let window = unsafe { &*window };
        l0.ones_before
            + group_ones
            + group_packing::ones_before_window(packed, w)
            + popcount_below(window, bit)
    }

    /// [`RankBitset::rank`] counting at most half a window: for a bit in the upper half, the
    /// window's count (from the group entry) minus the ones at and after it (see
    /// [`popcount_below_by_half`]).
    #[inline(always)]
    pub fn rank_half_window_popcount(bitset: &RankBitset, pos: u64) -> u64 {
        debug_assert!(pos <= bitset.len, "rank past the end");
        let (l0, group_ones, packed, w, bit) = bitset.locate_bit(pos);
        let ones = l0.ones_before + group_ones + group_packing::ones_before_window(packed, w);
        if pos / WINDOW_BITS == bitset.len / WINDOW_BITS {
            // The pending window: its count so far is in `pending_window_counts` too.
            return ones
                + popcount_below_by_half(
                    &bitset.pending_window,
                    bit,
                    group_packing::window_count(packed, w),
                );
        }
        match group_packing::window_count(packed, w) {
            0 => ones,
            256 => ones + bit,
            count => {
                let at = group_packing::first_stored_window(packed)
                    + group_packing::stored_windows_before(packed, w);
                ones + popcount_below_by_half(&l0.stored_windows[at as usize], bit, count)
            }
        }
    }

    /// The ones in the first `bit_len` (0..=255) bits of `window`, whose ones are `window_ones`,
    /// popcounting at most 128 bits: below the middle, the lower half under a mask; from the middle
    /// on, `window_ones` minus the upper half's ones at and after the bit. The halves and the
    /// result are selected without branches.
    #[inline(always)]
    pub fn popcount_below_by_half(window: &Window, bit_len: u64, window_ones: u64) -> u64 {
        use std::hint::select_unpredictable;
        let upper = bit_len >= 128;
        let low = window.0[0] as u128 | (window.0[1] as u128) << 64;
        let high = window.0[2] as u128 | (window.0[3] as u128) << 64;
        let half = select_unpredictable(upper, high, low);
        // The bits of the half below the position (`bit_len % 128` of them; 0: none).
        let below = (1u128 << (bit_len % 128)) - 1;
        let counted = select_unpredictable(upper, half & !below, half & below).count_ones() as u64;
        select_unpredictable(upper, window_ones - counted, counted)
    }
}

/// The alternatives to [`popcount_below`] that `bench_masked_popcount` measures it against.
mod popcount_variants {
    use super::Window;

    /// The whole words below `bit_len` counted in a loop, then the partial word.
    #[inline(always)]
    pub fn loop_u64(window: &Window, bit_len: u64) -> u64 {
        let (whole, rest) = ((bit_len / 64) as usize, bit_len % 64);
        let mut ones: u64 = window.0[..whole]
            .iter()
            .map(|word| word.count_ones() as u64)
            .sum();
        if rest > 0 {
            ones += (window.0[whole] & ((1u64 << rest) - 1)).count_ones() as u64;
        }
        ones
    }

    /// Two `u128` halves, each masked.
    #[inline(always)]
    pub fn masks_u128(window: &Window, bit_len: u64) -> u64 {
        let low = window.0[0] as u128 | (window.0[1] as u128) << 64;
        let high = window.0[2] as u128 | (window.0[3] as u128) << 64;
        let mask = |below: u64| {
            if below >= 128 {
                !0u128
            } else {
                (1u128 << below) - 1
            }
        };
        ((low & mask(bit_len)).count_ones()
            + (high & mask(bit_len.saturating_sub(128))).count_ones()) as u64
    }

    /// AVX-512 (`VPOPCNTQ` on 256-bit vectors): the four words masked by a per-lane compare,
    /// counted at once, summed. The caller checks the CPU has `avx512vpopcntdq` and `avx512vl`.
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx512f,avx512vl,avx512vpopcntdq")]
    pub fn masks_avx512(window: &Window, bit_len: u64) -> u64 {
        use std::arch::x86_64::*;
        // SAFETY: `Window` is 32 bytes, 32-byte aligned.
        let words = unsafe { _mm256_load_si256(window.0.as_ptr() as *const __m256i) };
        // Each lane's bits below `bit_len`: below = clamp(bits - 64 * lane, 0, 64).
        let lane_starts = _mm256_set_epi64x(192, 128, 64, 0);
        let below = _mm256_min_epi64(
            _mm256_max_epi64(
                _mm256_sub_epi64(_mm256_set1_epi64x(bit_len as i64), lane_starts),
                _mm256_setzero_si256(),
            ),
            _mm256_set1_epi64x(64),
        );
        // (1 << below) - 1: a shift of 64 gives 0 (sllv), and 0 - 1 all ones.
        let one = _mm256_set1_epi64x(1);
        let mask = _mm256_sub_epi64(_mm256_sllv_epi64(one, below), one);
        let counts = _mm256_popcnt_epi64(_mm256_and_si256(words, mask));
        let mut lanes = [0u64; 4];
        // SAFETY: four u64 lanes.
        unsafe { _mm256_storeu_si256(lanes.as_mut_ptr() as *mut __m256i, counts) };
        lanes.iter().sum()
    }
}

#[test]
fn popcount_variants_agree() {
    let mut rng = Rng(7);
    for _ in 0..100_000 {
        let window = Window([rng.next(), rng.next(), rng.next(), rng.next()]);
        let bits = 1 + rng.below(255);
        let expected = popcount_variants::loop_u64(&window, bits);
        assert_eq!(popcount_below(&window, bits), expected);
        assert_eq!(popcount_variants::masks_u128(&window, bits), expected);
        if avx512() {
            // SAFETY: the CPU has the features.
            assert_eq!(
                unsafe { popcount_variants::masks_avx512(&window, bits) },
                expected
            );
        }
    }
}

fn avx512() -> bool {
    is_x86_feature_detected!("avx512vpopcntdq") && is_x86_feature_detected!("avx512vl")
}

/// The masked popcount variants on random windows and lengths: run with
/// `cargo test --release -- --ignored --nocapture bench_masked_popcount`.
#[test]
#[ignore]
fn bench_masked_popcount() {
    use std::hint::black_box;
    use std::time::Instant;
    let mut rng = Rng(11);
    let windows: Vec<Window> = (0..1 << 16)
        .map(|_| Window([rng.next(), rng.next(), rng.next(), rng.next()]))
        .collect();
    let bits: Vec<u64> = (0..1 << 16).map(|_| 1 + rng.below(255)).collect();
    let rounds = 400;
    let run = |name: &str, f: &dyn Fn(&Window, u64) -> u64| {
        let started = Instant::now();
        let mut total = 0u64;
        for _ in 0..rounds {
            for (window, &bits) in windows.iter().zip(&bits) {
                total = total.wrapping_add(f(black_box(window), black_box(bits)));
            }
        }
        let ns = started.elapsed().as_nanos() as f64 / (rounds * windows.len()) as f64;
        println!("{name:<12} {ns:.3} ns/count (checksum {total})");
    };
    run("masks_u64", &|w, b| popcount_below(w, b));
    run("loop_u64", &|w, b| popcount_variants::loop_u64(w, b));
    run("masks_u128", &|w, b| popcount_variants::masks_u128(w, b));
    if avx512() {
        // SAFETY: the CPU has the features.
        run("masks_avx512", &|w, b| unsafe {
            popcount_variants::masks_avx512(w, b)
        });
    }
}
