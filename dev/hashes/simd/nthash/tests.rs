use super::*;
use crate::simd::{PackedLanes, SequenceLane};

/// `count` random base codes, from `seed`.
fn codes(count: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    (0..count)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % 4) as u8
        })
        .collect()
}

/// `codes` packed four to a byte, from base `first` of the first byte.
fn packed(codes: &[u8], first: usize) -> Vec<u8> {
    let mut bytes = vec![0u8; (first + codes.len()).div_ceil(4).max(1)];
    for (index, &code) in codes.iter().enumerate() {
        let base = first + index;
        bytes[base / 4] |= code << (2 * (base % 4));
    }
    bytes
}

/// The hashes of the m-mer of `codes` at `start`, from their definition: every base's hash
/// rotated by its distance from the m-mer's end, and its complement's by its distance from
/// the start.
fn from_scratch(codes: &[u8], start: usize, m: usize) -> (u32, u32) {
    let (mut forward, mut reverse) = (0u32, 0u32);
    for (offset, &code) in codes[start..start + m].iter().enumerate() {
        let code = code as u32;
        let base = (2 * code + 1).wrapping_mul(MULTIPLIER);
        let complement = ((2 * code ^ 4) + 1).wrapping_mul(MULTIPLIER);
        forward ^= base.rotate_left((m - 1 - offset) as u32);
        reverse ^= complement.rotate_left(offset as u32);
    }
    (forward, reverse)
}

#[test]
fn one_lane_rolls_the_hash_of_every_m_mer() {
    for m in [1, 2, 11, 31, 32, 33, 63] {
        let codes = codes(500, m as u64);
        let bytes = packed(&codes, 0);
        let lanes = PackedLanes::<1>::new(&bytes, 0, codes.len(), 0);
        let hashes: Vec<_> = CanonicalNtHashLanes::new(lanes, m).unwrap().collect();
        assert_eq!(hashes.len(), codes.len() - m + 1, "m {m}");
        for (start, hash) in hashes.iter().enumerate() {
            let (forward, reverse) = from_scratch(&codes, start, m);
            assert_eq!(
                (hash.forward[0], hash.reverse[0]),
                (forward, reverse),
                "m {m}, start {start}"
            );
        }
    }
}

#[test]
fn eight_lanes_hash_what_one_lane_hashes_at_their_offsets() {
    for m in [1, 11, 31] {
        for count in [m, m + 1, 100, 1000, 4099] {
            for first in [0, 1, 3] {
                for overlap in [0, m - 1, 30] {
                    let codes = codes(count, (m * count + first) as u64);
                    let bytes = packed(&codes, first);
                    let one: Vec<_> = CanonicalNtHashLanes::new(
                        PackedLanes::<1>::new(&bytes, first, count, 0),
                        m,
                    )
                    .unwrap()
                    .collect();
                    let lanes = PackedLanes::<SIMD_LANES>::new(&bytes, first, count, overlap);
                    if lanes.lane_bases() < m {
                        continue;
                    }
                    // Every m-mer of the input in some lane, once lanes overlap by m - 1.
                    let mut covered = vec![false; one.len()];
                    for kernel in HashKernel::supported() {
                        let mut seen = 0;
                        CanonicalNtHashLanes::new(lanes, m)
                            .unwrap()
                            .for_each(kernel, |index, hash| {
                                seen += 1;
                                for lane in 0..SIMD_LANES {
                                    let start = lanes.offsets()[lane] - first + index;
                                    // Past the input's end: left out.
                                    if let Some(expected) = one.get(start) {
                                        let found = (hash.canonical[lane], hash.forward >> lane & 1 == 1);
                                        assert_eq!(
                                            found,
                                            (expected.canonical()[0], expected.is_forward()[0]),
                                            "{kernel:?}, m {m}, count {count}, first {first}, overlap {overlap}, lane {lane}"
                                        );
                                        covered[start] = true;
                                    }
                                }
                            });
                        assert_eq!(seen, lanes.lane_bases() - m + 1, "{kernel:?}");
                    }
                    if overlap >= m - 1 {
                        assert!(
                            covered.iter().all(|&covered| covered),
                            "m {m}, count {count}, first {first}, overlap {overlap}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn a_sequence_hashes_as_its_packed_bases() {
    let codes = codes(300, 7);
    let ascii: Vec<u8> = codes.iter().map(|&code| b"ACTG"[code as usize]).collect();
    let bytes = packed(&codes, 0);
    for m in [1, 11, 31] {
        let from_ascii: Vec<_> = CanonicalNtHashLanes::new(SequenceLane(&ascii[..]), m)
            .unwrap()
            .collect();
        let from_packed: Vec<_> =
            CanonicalNtHashLanes::new(PackedLanes::<1>::new(&bytes, 0, codes.len(), 0), m)
                .unwrap()
                .collect();
        assert_eq!(from_ascii, from_packed, "m {m}");
    }
}

#[test]
fn the_canonical_hash_is_the_smaller_strand_with_the_unique_flag() {
    // ACGT and GTAC are their own reverse complements: half the 4-mers of every lane.
    let codes: Vec<u8> = b"ACGT"
        .repeat(300)
        .iter()
        .map(|&base| (base >> 1) & 3)
        .collect();
    let bytes = packed(&codes, 0);
    let one: Vec<_> =
        CanonicalNtHashLanes::new(PackedLanes::<1>::new(&bytes, 0, codes.len(), 0), 4)
            .unwrap()
            .collect();
    let lanes = PackedLanes::<SIMD_LANES>::new(&bytes, 0, codes.len(), 3);
    for kernel in HashKernel::supported() {
        let mut symmetric = 0;
        CanonicalNtHashLanes::new(lanes, 4)
            .unwrap()
            .for_each(kernel, |index, hash| {
                for lane in 0..SIMD_LANES {
                    let Some(pair) = one.get(lanes.offsets()[lane] + index) else {
                        continue;
                    };
                    let (forward, reverse) = (pair.forward[0], pair.reverse[0]);
                    let expected = (forward.min(reverse) << 1) | (forward != reverse) as u32;
                    assert_eq!(hash.canonical[lane], expected, "{kernel:?}, lane {lane}");
                    assert_eq!(hash.forward >> lane & 1 == 1, forward < reverse);
                    symmetric += (hash.canonical[lane] & 1 == 0) as usize;
                }
            });
        assert!(symmetric > 500, "{kernel:?}: {symmetric} symmetric 4-mers");
    }
}
