use std::{cell::Cell, fmt::Debug};

#[derive(Copy, Clone, Debug, Default)]
struct ExtraInfo {
    position: usize,
}

pub struct BatchMinQueue<X> {
    size: usize,
    backward: Vec<(u64, X)>,
    splits: Vec<((u64, X), ExtraInfo)>,
}

#[inline]
#[cold]
fn cold() {}

impl<X: Clone + Copy + Default + Debug + PartialEq> BatchMinQueue<X> {
    pub fn new(size: usize) -> Self {
        Self {
            size,
            backward: vec![Default::default(); size - 1],
            splits: vec![Default::default(); size + 2],
        }
    }

    #[inline(always)]
    pub const fn unique_flag<const ENABLE_DUPLICATE_CHECKING: bool>() -> u64 {
        if ENABLE_DUPLICATE_CHECKING { 1 } else { 0 }
    }

    #[inline(always)]
    pub const fn hash_mask<const ENABLE_DUPLICATE_CHECKING: bool>() -> u64 {
        !Self::unique_flag::<ENABLE_DUPLICATE_CHECKING>()
    }

    /// The minimum of an item and a later one: the later only if smaller, so that a window's
    /// minimum is the leftmost copy of its smallest value, however its items are grouped, and
    /// the same wherever the batches start. With duplicate checking the unique flag, bit 0,
    /// takes no part in the comparison, and two items that compare equal clear it: it stays set
    /// only on a minimum the window holds once.
    #[inline(always)]
    fn leftmost_minimum<const ENABLE_DUPLICATE_CHECKING: bool>(
        earlier: (u64, X),
        later: (u64, X),
    ) -> (u64, X) {
        let flag = Self::unique_flag::<ENABLE_DUPLICATE_CHECKING>();
        let (earlier_key, later_key) = (earlier.0 | flag, later.0 | flag);
        if later_key < earlier_key {
            later
        } else if ENABLE_DUPLICATE_CHECKING && later_key == earlier_key {
            cold();
            (earlier.0 & !flag, earlier.1)
        } else {
            earlier
        }
    }

    /// Calls `minimizers_callback` with the minimum of every window of `size` items of `iter`,
    /// but for its last `skip_ending_count`, and the window's index, and `minimizers_flush` after
    /// each batch of `size - 1` windows, with whether it is the last. A window's minimum is the
    /// leftmost copy of its smallest value, with duplicate checking its unique flag aside, and
    /// with the flag cleared if the window holds that value more than once.
    pub fn get_minimizers<
        I: ExactSizeIterator<Item = (u64, X)>,
        const ENABLE_DUPLICATE_CHECKING: bool,
    >(
        &mut self,
        mut iter: I,
        skip_ending_count: usize,
        mut minimizers_callback: impl FnMut((u64, X), usize),
        mut minimizers_flush: impl FnMut(bool),
    ) {
        // Windows of one item have no batch before them: backward.len() - 1 below would wrap and
        // index far out of bounds.
        assert!(
            self.size >= 2,
            "BatchMinQueue needs windows of at least 2 items"
        );
        // Fewer items than skipped: no window (the subtraction would wrap).
        let Some(mut size) = iter.len().checked_sub(skip_ending_count) else {
            return;
        };
        if size < self.backward.len() {
            return;
        }

        unsafe {
            self.backward.fill_with(|| iter.next().unwrap_unchecked());
            let mut offset = 0;
            size -= self.backward.len();

            while offset < size {
                let remaining = (size - offset).min(self.backward.len());

                // The minima of the batch before, from each of its items to its end.
                for i in (0..(self.backward.len() - 1)).rev() {
                    let current = *self.backward.get_unchecked(i);
                    let next = *self.backward.get_unchecked(i + 1);
                    *self.backward.get_unchecked_mut(i) =
                        Self::leftmost_minimum::<ENABLE_DUPLICATE_CHECKING>(current, next);
                }

                // A window's minimum: of the batch before, from the window's first item, which
                // come before those of the batch coming in, up to its last.
                let new_item = iter.next().unwrap_unchecked();
                let first_minimum = Self::leftmost_minimum::<ENABLE_DUPLICATE_CHECKING>(
                    *self.backward.get_unchecked(0),
                    new_item,
                );
                minimizers_callback((first_minimum.0, first_minimum.1), offset);

                let mut last_forward = new_item;
                *self.backward.get_unchecked_mut(0) = new_item;

                for i in 1..remaining {
                    let new_item = iter.next().unwrap_unchecked();
                    let current_backward = self.backward.get_unchecked_mut(i);

                    last_forward =
                        Self::leftmost_minimum::<ENABLE_DUPLICATE_CHECKING>(last_forward, new_item);
                    let current_minimum = Self::leftmost_minimum::<ENABLE_DUPLICATE_CHECKING>(
                        *current_backward,
                        last_forward,
                    );
                    minimizers_callback((current_minimum.0, current_minimum.1), offset + i);

                    *current_backward = new_item;
                }
                offset += remaining;
                minimizers_flush(offset == size);
            }
        }
    }

    /// Splits `iter`, but for its first `skip_beginning_count` and last `skip_ending_count` items,
    /// where the minimizer of its windows changes: to another value, the unique flag included,
    /// or, for a minimizer its windows hold once, to another item, as its `X` tells, which holds
    /// the item's position. A part of such a minimizer has a single minimizer item, and spans at
    /// most `size` windows: with windows of the k - m + 1 m-mers of a k-mer, at most 2k - m bases.
    ///
    /// With duplicate checking, a minimizer its windows hold more than once splits only where
    /// its value changes, as which copy is its item depends on the strand the sequence is read
    /// on: a k-mer between two of its copies would be a split point on one strand only, and the
    /// k-mers merge counts one twice where it splits. Its parts may span more than `size`
    /// windows.
    ///
    /// `splits_callback` gets each part's end, the index of the window after it (of its last
    /// window for the input's last part), with its minimizer, and whether it is the last.
    #[inline(always)]
    pub fn get_minimizer_splits<
        I: ExactSizeIterator<Item = (u64, X)>,
        const ENABLE_DUPLICATE_CHECKING: bool,
    >(
        &mut self,
        mut iter: I,
        skip_beginning_count: usize,
        skip_ending_count: usize,
        mut splits_callback: impl FnMut(usize, (u64, X), bool),
    ) {
        let last_value: Cell<(u64, X)> = Cell::new(Default::default());
        let mut is_first = true;

        let last_index = iter.len() - self.size;

        // Skip if needed
        for _ in 0..skip_beginning_count {
            iter.next();
        }

        let splits_ptr = Cell::new(self.splits.as_mut_ptr());
        let splits_start = self.splits.as_mut_ptr();

        self.get_minimizers::<_, { ENABLE_DUPLICATE_CHECKING }>(
            iter,
            skip_ending_count,
            #[inline(always)]
            |m, index| {
                let unique = !ENABLE_DUPLICATE_CHECKING
                    || m.0 & Self::unique_flag::<ENABLE_DUPLICATE_CHECKING>() != 0;
                let has_different_value = !is_first
                    && (last_value.get().0 != m.0 || (last_value.get().1 != m.1 && unique));

                unsafe {
                    let splits_pos = &mut *splits_ptr.get();
                    splits_pos.0 = last_value.get();
                    splits_pos.1.position = index + skip_beginning_count;
                    splits_ptr.set(splits_ptr.get().add(has_different_value as usize));
                }
                is_first = false;
                last_value.set(m);
            },
            |is_last| unsafe {
                if is_last {
                    let splits_pos = &mut *splits_ptr.get();
                    splits_pos.0 = last_value.get();
                    splits_pos.1.position = last_index;
                    splits_ptr.set(splits_ptr.get().add(1));
                }

                let mut cursor = splits_start;
                while cursor != splits_ptr.get() {
                    let last = cursor.add(1) == splits_ptr.get();
                    splits_callback((*cursor).1.position, (*cursor).0, last && is_last);
                    cursor = cursor.add(1);
                }

                splits_ptr.set(splits_start);
            },
        );
    }
}

#[cfg(test)]
#[path = "../../../../dev/hashes/rolling/batch_minqueue/tests.rs"]
mod tests;
