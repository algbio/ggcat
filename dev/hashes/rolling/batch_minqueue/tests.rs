use super::BatchMinQueue;

/// `count` items of only a few values, so that a window's minimum often appears more than
/// once, most with the unique flag set, as with duplicate checking they come.
fn items(count: usize, seed: u64) -> Vec<u64> {
    let mut state = seed | 1;
    (0..count)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state % 6) << 1) | (state % 8 != 0) as u64
        })
        .collect()
}

/// Each window's minimum, with its item's position as its `X`, from `get_minimizers`.
fn windows<const DUP: bool>(items: &[u64], size: usize, skip_end: usize) -> Vec<(u64, usize)> {
    let mut found = Vec::new();
    BatchMinQueue::<usize>::new(size).get_minimizers::<_, DUP>(
        items
            .iter()
            .enumerate()
            .map(|(position, &item)| (item, position)),
        skip_end,
        |minimum, index| {
            assert_eq!(index, found.len());
            found.push(minimum);
        },
        |_| {},
    );
    found
}

/// A window's minimum by its definition, with its position: the leftmost copy of its smallest
/// value, with duplicate checking the unique flag aside, the flag cleared if the window holds
/// the value more than once.
fn expected_minimum<const DUP: bool>(items: &[u64], start: usize, size: usize) -> (u64, usize) {
    let flag = DUP as u64;
    let window = &items[start..start + size];
    let key = window.iter().map(|value| value | flag).min().unwrap();
    let copies: Vec<usize> = (0..size).filter(|&i| window[i] | flag == key).collect();
    let position = start + copies[0];
    let value = if DUP && copies.len() > 1 {
        key & !flag
    } else {
        items[position]
    };
    (value, position)
}

#[test]
fn every_window_reports_the_leftmost_copy_of_its_minimum() {
    for size in [2, 3, 5, 13, 31] {
        for seed in 1..20 {
            let items = items(400, seed);
            for (index, found) in windows::<true>(&items, size, 0).into_iter().enumerate() {
                let expected = expected_minimum::<true>(&items, index, size);
                assert_eq!(found, expected, "duplicates, size {size}, window {index}");
            }
            for (index, found) in windows::<false>(&items, size, 0).into_iter().enumerate() {
                let expected = expected_minimum::<false>(&items, index, size);
                assert_eq!(found, expected, "size {size}, window {index}");
            }
        }
    }
}

#[test]
fn a_windows_minimum_is_the_same_wherever_the_batches_start() {
    // Items before the input, larger than any of it, move the batches against it.
    for size in [2, 3, 5, 19, 31] {
        for seed in 1..10 {
            let items = items(300, seed);
            let reference = windows::<true>(&items, size, 0);
            for shift in 1..size {
                let shifted: Vec<u64> = (0..shift)
                    .map(|i| u64::MAX - 2 * i as u64)
                    .chain(items.iter().copied())
                    .collect();
                let found: Vec<_> = windows::<true>(&shifted, size, 0)[shift..]
                    .iter()
                    .map(|&(value, position)| (value, position - shift))
                    .collect();
                assert_eq!(found, reference, "size {size}, seed {seed}, shift {shift}");
            }
        }
    }
}

#[test]
fn every_window_reports_its_minimum_with_its_items_extra() {
    let mask = BatchMinQueue::<usize>::hash_mask::<true>();
    for size in [2, 3, 5, 13, 31] {
        for seed in 1..20 {
            let items = items(400, seed);
            for (index, (value, position)) in
                windows::<true>(&items, size, 0).into_iter().enumerate()
            {
                let window = &items[index..index + size];
                assert!(
                    (index..index + size).contains(&position),
                    "size {size}, window {index}"
                );
                assert_eq!(
                    items[position] & mask,
                    value & mask,
                    "size {size}, window {index}"
                );
                assert_eq!(value & mask, window.iter().min().unwrap() & mask);
            }
            for (index, (value, position)) in
                windows::<false>(&items, size, 0).into_iter().enumerate()
            {
                assert!(
                    (index..index + size).contains(&position),
                    "size {size}, window {index}"
                );
                assert_eq!(items[position], value);
                assert_eq!(value, *items[index..index + size].iter().min().unwrap());
            }
        }
    }
}

/// The splits `get_minimizer_splits` makes of `items`, their positions as their `X`,
/// against those their windows' minima call for: a part ends where its minimizer's value
/// changes, or the position of one held once, and then spans `size` windows at most.
fn splits_follow_the_minimizer_position<const DUP: bool>(
    items: &[u64],
    size: usize,
    skip_begin: usize,
    skip_end: usize,
) {
    let mut found = Vec::new();
    BatchMinQueue::<usize>::new(size).get_minimizer_splits::<_, DUP>(
        items
            .iter()
            .enumerate()
            .map(|(position, &item)| (item, position)),
        skip_begin,
        skip_end,
        |index, minimum, last| found.push((index, minimum, last)),
    );
    // The positions `get_minimizers` sees start after the items skipped.
    let windows: Vec<_> = windows::<DUP>(&items[skip_begin..], size, skip_end)
        .into_iter()
        .map(|(value, position)| (value, position + skip_begin))
        .collect();
    let mut expected = Vec::new();
    for pair in 1..windows.len() {
        let ((value, position), (last_value, last_position)) = (windows[pair], windows[pair - 1]);
        let unique = !DUP || value & 1 == 1;
        if value != last_value || (position != last_position && unique) {
            expected.push((pair + skip_begin, windows[pair - 1], false));
        }
    }
    if let Some(&minimum) = windows.last() {
        expected.push((items.len() - size, minimum, true));
    }
    assert_eq!(
        found, expected,
        "size {size}, skips {skip_begin} {skip_end}"
    );
    let mut start = skip_begin;
    for &(end, (value, _), last) in &found[..found.len().saturating_sub(1)] {
        // The parts of a duplicated minimizer only may be longer.
        assert!(
            end - start <= size || (DUP && value & 1 == 0),
            "a part of {} windows, size {size}",
            end - start
        );
        assert!(!last);
        start = end;
    }
}

#[test]
fn super_kmers_split_where_the_value_or_a_unique_minimizers_position_changes() {
    for size in [2, 3, 5, 13, 31] {
        for seed in 1..20 {
            let items = items(400, seed);
            for (skip_begin, skip_end) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
                splits_follow_the_minimizer_position::<true>(&items, size, skip_begin, skip_end);
                splits_follow_the_minimizer_position::<false>(&items, size, skip_begin, skip_end);
            }
        }
    }
}

#[test]
fn a_repeated_minimizer_still_splits_where_its_window_leaves_it() {
    // A homopolymer: every window's minimum is the same value, at a position that moves.
    let items = vec![7u64; 200];
    for size in [2, 5, 31] {
        let mut ends = Vec::new();
        BatchMinQueue::<usize>::new(size).get_minimizer_splits::<_, false>(
            items
                .iter()
                .enumerate()
                .map(|(position, &item)| (item, position)),
            0,
            0,
            |index, _, _| ends.push(index),
        );
        let mut start = 0;
        for &end in &ends {
            assert!(end - start <= size, "size {size}: {ends:?}");
            start = end;
        }
        assert!(
            ends.len() >= (items.len() - size + 1) / size,
            "size {size}: {ends:?}"
        );
    }
}
