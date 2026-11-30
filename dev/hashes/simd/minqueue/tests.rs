use super::*;
use crate::rolling::batch_minqueue::BatchMinQueue;
use crate::rolling::splits_reference::minimizer_splits;
use crate::simd::PackedLanes;

/// `count` base codes, from `seed`: random stretches and periodic ones, of periods 1 to 4,
/// so that windows hold the same m-mer more than once.
fn codes(count: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut codes = Vec::with_capacity(count);
    while codes.len() < count {
        let stretch = (next() % 40 + 1) as usize;
        if next() % 2 == 0 {
            codes.extend((0..stretch).map(|_| (next() % 4) as u8));
        } else {
            let period: Vec<u8> = (0..next() % 4 + 1).map(|_| (next() % 4) as u8).collect();
            codes.extend((0..stretch).map(|index| period[index % period.len()]));
        }
    }
    codes.truncate(count);
    codes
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

/// Each lane's m-mers as the scalar queue is to take them: their canonical hashes and
/// extras, as the plain-arrays hash hands them out.
fn lane_items(lanes: PackedLanes<SIMD_LANES>, m: usize) -> Vec<Vec<(u64, u32)>> {
    let mut items = vec![Vec::new(); SIMD_LANES];
    CanonicalNtHashLanes::new(lanes, m)
        .unwrap()
        .for_each(HashKernel::Portable, |index, hash| {
            for lane in 0..SIMD_LANES {
                let extra = (index as u32) << 1 | (hash.forward >> lane & 1);
                items[lane].push((hash.canonical[lane] as u64, extra));
            }
        });
    items
}

/// Every case: the lanes of inputs of `count` bases from base `first`, overlapping by
/// `overlap`, with m-mers of `m` bases, in windows of `size`.
fn for_every_case(mut check: impl FnMut(PackedLanes<SIMD_LANES>, usize, usize, String)) {
    for m in [1, 2, 5, 12] {
        for size in [2, 3, 4, 19, 33] {
            for count in [m, m + 5, 100, 700, 3001] {
                for first in [0, 3] {
                    for overlap in [0, m - 1 + size] {
                        let codes = codes(count, (m * 7919 + size * 31 + count + first) as u64);
                        let bytes = packed(&codes, first);
                        let lanes = PackedLanes::<SIMD_LANES>::new(&bytes, first, count, overlap);
                        if lanes.lane_bases() < m {
                            continue;
                        }
                        let case = format!(
                            "m {m}, size {size}, count {count}, first {first}, {overlap} over"
                        );
                        check(lanes, m, size, case);
                    }
                }
            }
        }
    }
}

fn minimizers_match<const DUP: bool>(
    lanes: PackedLanes<SIMD_LANES>,
    m: usize,
    size: usize,
    case: &str,
) {
    let items = lane_items(lanes, m);
    for skip_end in [0, 1, 7] {
        if items[0].len() < skip_end {
            continue;
        }
        let mut expected = vec![Vec::new(); SIMD_LANES];
        let mut expected_flushes = Vec::new();
        for lane in 0..SIMD_LANES {
            let mut flushes = Vec::new();
            BatchMinQueue::<u32>::new(size).get_minimizers::<_, DUP>(
                items[lane].iter().copied(),
                skip_end,
                |(value, extra), index| expected[lane].push((index, value as u32, extra)),
                |is_last| flushes.push(is_last),
            );
            expected_flushes = flushes;
        }
        for kernel in HashKernel::supported() {
            let (mut found, mut flushes) = (vec![Vec::new(); SIMD_LANES], Vec::new());
            BatchMinQueueLanes::new(size).get_minimizers::<_, DUP>(
                CanonicalNtHashLanes::new(lanes, m).unwrap(),
                kernel,
                skip_end,
                |index, minimum| {
                    for lane in 0..SIMD_LANES {
                        found[lane].push((index, minimum.value[lane], minimum.extra[lane]));
                    }
                },
                |is_last| flushes.push(is_last),
            );
            for lane in 0..SIMD_LANES {
                assert_eq!(
                    found[lane], expected[lane],
                    "{kernel:?}, duplicates {DUP}, {case}, skip {skip_end}, lane {lane}"
                );
            }
            assert_eq!(
                flushes, expected_flushes,
                "{kernel:?}, {case}, skip {skip_end}"
            );
        }
    }
}

#[test]
fn every_lane_gets_the_minimizers_of_the_scalar_queue() {
    for_every_case(|lanes, m, size, case| {
        minimizers_match::<false>(lanes, m, size, &case);
        minimizers_match::<true>(lanes, m, size, &case);
    });
}

fn splits_match<const DUP: bool>(
    lanes: PackedLanes<SIMD_LANES>,
    m: usize,
    size: usize,
    case: &str,
) {
    splits_match_with::<DUP, false>(lanes, m, size, case);
}

/// Each lane's splits against the brute-force ones of its m-mers: with `POSITIONS`, as
/// `get_minimizer_splits_with` makes them, with the rightmost copies.
fn splits_match_with<const DUP: bool, const POSITIONS: bool>(
    lanes: PackedLanes<SIMD_LANES>,
    m: usize,
    size: usize,
    case: &str,
) {
    let items = lane_items(lanes, m);
    for (skip_begin, skip_end) in [(0, 0), (1, 0), (0, 1), (1, 1), (3, 2)] {
        let expected: Vec<Vec<_>> = items
            .iter()
            .map(|lane| {
                minimizer_splits::<_, DUP, POSITIONS>(lane, size, skip_begin, skip_end)
                    .into_iter()
                    .map(|(index, (value, extra), is_last, continues)| {
                        (index, (value as u32, extra), is_last, continues)
                    })
                    .collect()
            })
            .collect();
        for kernel in HashKernel::supported() {
            let mut found = vec![Vec::new(); SIMD_LANES];
            BatchMinQueueLanes::new(size).get_minimizer_splits_with::<_, DUP, POSITIONS>(
                CanonicalNtHashLanes::new(lanes, m).unwrap(),
                kernel,
                skip_begin,
                skip_end,
                |lane, index, minimizer, is_last, continues| {
                    found[lane].push((index, minimizer, is_last, continues))
                },
            );
            for lane in 0..SIMD_LANES {
                assert_eq!(
                    found[lane], expected[lane],
                    "{kernel:?}, dup {DUP}, positions {POSITIONS}, {case}, skips {skip_begin} {skip_end}, lane {lane}"
                );
            }
        }
    }
}

#[test]
fn every_lane_is_split_where_its_windows_minimizer_changes() {
    for_every_case(|lanes, m, size, case| {
        splits_match::<false>(lanes, m, size, &case);
        splits_match::<true>(lanes, m, size, &case);
    });
}

#[test]
fn every_lane_is_split_where_its_rightmost_copies_change_with_duplicate_positions() {
    for_every_case(|lanes, m, size, case| {
        splits_match_with::<true, true>(lanes, m, size, &case);
    });
}

#[test]
fn a_queue_is_reused_from_one_set_of_lanes_to_the_next() {
    let mut queue = BatchMinQueueLanes::new(19);
    for seed in 1..6 {
        let codes = codes(2000 + 37 * seed as usize, seed);
        let bytes = packed(&codes, 0);
        let lanes = PackedLanes::<SIMD_LANES>::new(&bytes, 0, codes.len(), 30);
        let mut reused = Vec::new();
        queue.get_minimizer_splits::<_, true>(
            CanonicalNtHashLanes::new(lanes, 12).unwrap(),
            HashKernel::detect(),
            1,
            1,
            |lane, index, minimizer, is_last| reused.push((lane, index, minimizer, is_last)),
        );
        let mut fresh = Vec::new();
        BatchMinQueueLanes::new(19).get_minimizer_splits::<_, true>(
            CanonicalNtHashLanes::new(lanes, 12).unwrap(),
            HashKernel::detect(),
            1,
            1,
            |lane, index, minimizer, is_last| fresh.push((lane, index, minimizer, is_last)),
        );
        assert_eq!(reused, fresh, "seed {seed}");
    }
}
