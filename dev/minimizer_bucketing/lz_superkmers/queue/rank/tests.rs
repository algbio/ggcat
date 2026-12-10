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
        bitset.prefetch_rank(pos as u64);
        assert_eq!(bitset.rank_prefetched(pos as u64), ones, "rank_prefetched({pos}), seed {seed}");
        assert_eq!(bitset.get(pos as u64), bit, "get({pos}), seed {seed}");
        ones += bit as u64;
    }
    assert_eq!(bitset.rank(reference.len() as u64), ones);
    assert_eq!(bitset.rank_prefetched(reference.len() as u64), ones);
    assert_eq!(bitset.count_ones(), ones);
    // Windows of every kind: all 0s, all 1s, mixed.
    let counts: Vec<usize> = reference
        .chunks_exact(WINDOW_BITS as usize)
        .map(|window| window.iter().filter(|&&bit| bit).count())
        .collect();
    assert!(counts.contains(&0) && counts.contains(&256) && counts.iter().any(|&c| c % 256 != 0));
}

#[test]
fn rank_and_get_match_a_plain_bitset() {
    for seed in 1..=20 {
        check_against_reference(seed, 20_000);
    }
}

/// Windows of all 1s, all 0s and mixed, each answered (rank from the counts alone for the first
/// two), at and around their bounds, the end's window and group included.
#[test]
fn window_kinds_and_bounds() {
    let mut bitset = RankBitset::new();
    assert_eq!(bitset.rank(0), 0);
    for _ in 0..256 {
        bitset.push_one(); // a full window
    }
    assert_eq!(bitset.rank(256), 256);
    bitset.push_zeros(256); // an empty one
    bitset.push_one();
    bitset.push_zeros(255); // a mixed one
    assert_eq!(bitset.rank(768), 257);
    bitset.push_zeros(256); // the group completes
    assert_eq!(bitset.rank(256), 256);
    assert_eq!(bitset.rank(512), 256);
    assert_eq!(bitset.rank(513), 257);
    assert_eq!(bitset.rank(1024), 257);
    assert!(bitset.get(255) && !bitset.get(256) && bitset.get(512) && !bitset.get(513));
    bitset.push_zeros(5 * GROUP_BITS + 3); // groups of 0s in bulk
    bitset.push_one();
    let last = 6 * GROUP_BITS + 3;
    assert_eq!((bitset.rank(last), bitset.rank(last + 1), bitset.len()), (257, 258, last + 1));
    assert!(bitset.get(last) && !bitset.get(last - 1));
}

/// Past [`MAX_BITS`]: refused before any storage.
#[test]
#[should_panic(expected = "a rank bitset of")]
fn refuses_past_the_bound() {
    let mut bitset = RankBitset::new();
    bitset.push_one();
    bitset.push_zeros(MAX_BITS);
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

    /// The three low words counted whole, their prefix sums in an array, the one below `bit_len`'s
    /// word taken from it, plus that word masked.
    #[inline(always)]
    pub fn prefix_select(window: &Window, bit_len: u64) -> u64 {
        let [c0, c1, c2] = [0, 1, 2].map(|i| window.0[i].count_ones() as u64);
        let prefix = [0, c0, c0 + c1, c0 + c1 + c2];
        let (word, rest) = ((bit_len / 64) as usize & 3, bit_len % 64);
        prefix[word] + (window.0[word] & ((1u64 << rest) - 1)).count_ones() as u64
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
        let bits = rng.below(256); // 0..=255, as rank asks
        let expected = popcount_variants::loop_u64(&window, bits);
        assert_eq!(popcount_below(&window, bits), expected);
        assert_eq!(popcount_below_by_prefix(&window, bits), expected);
        assert_eq!(popcount_variants::masks_u128(&window, bits), expected);
        assert_eq!(popcount_variants::prefix_select(&window, bits), expected);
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
    run("by_prefix", &|w, b| popcount_below_by_prefix(w, b));
    run("loop_u64", &|w, b| popcount_variants::loop_u64(w, b));
    run("masks_u128", &|w, b| popcount_variants::masks_u128(w, b));
    run("prefix_select", &|w, b| popcount_variants::prefix_select(w, b));
    if avx512() {
        // SAFETY: the CPU has the features.
        run("masks_avx512", &|w, b| unsafe {
            popcount_variants::masks_avx512(w, b)
        });
    }
}
