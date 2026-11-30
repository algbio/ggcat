//! Brute-force references for the minimizer queues: each window's minimum and the splits, from
//! their definitions, window by window. The SIMD queue's tests and the buffer minimizers' tests
//! compare against them (the latter load this file with a `#[path]` of their own).

/// The minimum of `window`'s items by its definition: the leftmost copy of its smallest value,
/// the rightmost with `RIGHTMOST`. With `DUP` the unique flag, bit 0, takes no part in the
/// comparison, and it is cleared if the window holds that value more than once.
pub fn window_minimum<X: Copy, const DUP: bool, const RIGHTMOST: bool>(
    window: &[(u64, X)],
) -> (u64, X) {
    let flag = DUP as u64;
    let key = window.iter().map(|&(value, _)| value | flag).min().unwrap();
    let mut copies = window.iter().filter(|&&(value, _)| value | flag == key);
    let first = *copies.next().unwrap();
    let others = copies.count();
    let chosen = if RIGHTMOST {
        *window.iter().rev().find(|&&(value, _)| value | flag == key).unwrap()
    } else {
        first
    };
    if DUP && others > 0 {
        (key & !flag, chosen.1)
    } else {
        chosen
    }
}

/// The splits of `items`, but for their first `skip_begin` and last `skip_end`, into windows of
/// `size`, as `(end, minimizer, is_last, continues)`, in order: a part ends where its windows'
/// minimizer changes value, or item for a minimizer held once. With `POSITIONS` the minima are
/// the rightmost copies, and a duplicated minimizer's part also ends where its copy changes,
/// with `continues` set (the next part has the same duplicated value).
///
/// `end` is the index in `items` of the window after the part, of `items.len() - size` for the
/// last. No windows, no splits.
pub fn minimizer_splits<X: Copy + PartialEq, const DUP: bool, const POSITIONS: bool>(
    items: &[(u64, X)],
    size: usize,
    skip_begin: usize,
    skip_end: usize,
) -> Vec<(usize, (u64, X), bool, bool)> {
    if items.len() < skip_begin + skip_end + size {
        return Vec::new();
    }
    let kept = &items[skip_begin..items.len() - skip_end];
    let windows: Vec<(u64, X)> = kept
        .windows(size)
        .map(window_minimum::<X, DUP, POSITIONS>)
        .collect();
    let mut splits = Vec::new();
    for pair in 1..windows.len() {
        let ((last_value, last_extra), (value, extra)) = (windows[pair - 1], windows[pair]);
        let unique = !DUP || POSITIONS || value & 1 == 1;
        if last_value != value || (last_extra != extra && unique) {
            let continues = DUP && POSITIONS && last_value == value && value & 1 == 0;
            splits.push((skip_begin + pair, windows[pair - 1], false, continues));
        }
    }
    splits.push((items.len() - size, *windows.last().unwrap(), true, false));
    splits
}
