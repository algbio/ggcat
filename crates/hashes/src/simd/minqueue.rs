//! A SIMD [`BatchMinQueue`]: the minimizer of every window of every lane's m-mers, all lanes at
//! once, in the vectors of a [`HashKernel`], from the hashes of [`CanonicalNtHashLanes`] in the
//! loop that rolls them. Each lane is one sequence: its minimizers and its splits are those of a
//! [`BatchMinQueue`] over that lane's m-mers, with their canonical hashes as the values, as
//! [`NtHashLanes::canonical`](super::nthash::NtHashLanes::canonical) gives them, and
//! [`MinimizerLanes::extra`] as their `X`.
//!
//! [`BatchMinQueue`]: crate::rolling::batch_minqueue::BatchMinQueue

use super::nthash::{CanonicalNtHashLanes, roll};
use super::tasks::{LanesConsumer, LanesTask};
use super::{BaseLanes, HashKernel, HashVector, SIMD_LANES};

/// The minimum of one window of every lane.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MinimizerLanes {
    /// The canonical hash of the m-mer, its unique flag in bit 0. With duplicate checking, the
    /// flag is also cleared where the window holds that hash more than once.
    pub value: [u32; SIMD_LANES],
    /// The m-mer's index in its lane, shifted left by one, with bit 0 set where its forward
    /// strand is the canonical one: the index is kept modulo 2^31.
    pub extra: [u32; SIMD_LANES],
}

/// The lanes' bits in a mask.
const LANES_MASK: u32 = (1 << SIMD_LANES) - 1;

/// The minimizers of windows of `size` m-mers, in every lane: what
/// [`BatchMinQueue`](crate::rolling::batch_minqueue::BatchMinQueue) gives for each lane, by its
/// algorithm, in vectors, a batch of `size - 1` m-mers at a time. It keeps its buffers from one
/// set of lanes to the next.
pub struct BatchMinQueueLanes {
    size: usize,
    /// The canonical hashes and the extras of two batches: the one before, and the one coming in.
    values: [Batches; 2],
    extras: [Batches; 2],
    /// The splits of a batch's windows, handed out after it.
    splits: SplitsBuffers,
}

/// The windows of a batch, as [`Splits`] keeps them to hand out its splits after it: the lanes
/// each window ends a part of, a byte each, bit `lane` for each lane, read eight windows to a
/// `u64`; and the minimum of the window before, value and extra, those parts' minimizer.
struct SplitsBuffers {
    changed: Vec<u8>,
    /// With duplicate positions, the lanes of `changed` whose next part has the same
    /// duplicated minimizer, laid out as `changed`.
    continued: Vec<u8>,
    values: Batches,
    extras: Batches,
}

const _: () = assert!(
    SIMD_LANES <= 8,
    "a window's changed lanes are kept in a byte"
);

/// A batch's values or extras, a vector per position.
type Batches = Vec<[u32; SIMD_LANES]>;

impl BatchMinQueueLanes {
    /// For windows of `size` m-mers, two at least.
    pub fn new(size: usize) -> Self {
        assert!(size >= 2, "windows of {size} m-mers");
        // A batch, and a slot for the positions after it that the hashing loop hands out.
        let batch = || vec![[0; SIMD_LANES]; size];
        Self {
            size,
            values: [batch(), batch()],
            extras: [batch(), batch()],
            splits: SplitsBuffers {
                changed: vec![0; size.next_multiple_of(8)],
                continued: vec![0; size.next_multiple_of(8)],
                values: batch(),
                extras: batch(),
            },
        }
    }

    /// Calls `minimizers_callback` with the minimum of every window of every lane, but for the
    /// last `skip_ending_count` m-mers, with the window's index, and `minimizers_flush` after
    /// each batch of windows, with whether it is the last: as [`BatchMinQueue`]'s
    /// `get_minimizers` does for each lane. On the vectors of `kernel`, which this CPU has to
    /// support.
    ///
    /// [`BatchMinQueue`]: crate::rolling::batch_minqueue::BatchMinQueue
    pub fn get_minimizers<
        S: BaseLanes<SIMD_LANES> + Copy,
        const ENABLE_DUPLICATE_CHECKING: bool,
    >(
        &mut self,
        hashes: CanonicalNtHashLanes<S, SIMD_LANES>,
        kernel: HashKernel,
        skip_ending_count: usize,
        minimizers_callback: impl FnMut(usize, &MinimizerLanes),
        minimizers_flush: impl FnMut(bool),
    ) {
        let Self {
            size,
            values,
            extras,
            ..
        } = self;
        let mut output = Minimizers {
            callback: minimizers_callback,
            flush: minimizers_flush,
        };
        let task = Queue::<_, ENABLE_DUPLICATE_CHECKING, false>::new(
            (*size, values, extras),
            hashes.len(),
            0,
            skip_ending_count,
            &mut output,
        );
        hashes.run(kernel, task);
    }

    /// Splits every lane, but for its first `skip_beginning_count` and last `skip_ending_count`
    /// m-mers, where the minimizer of its windows changes: `splits_callback` gets each part's
    /// lane, its end, its minimizer's value and extra, and whether it is the lane's last, as
    /// [`BatchMinQueue`]'s `get_minimizer_splits` gives them for each lane. On the vectors of
    /// `kernel`, which this CPU has to support.
    ///
    /// [`BatchMinQueue`]: crate::rolling::batch_minqueue::BatchMinQueue
    pub fn get_minimizer_splits<
        S: BaseLanes<SIMD_LANES> + Copy,
        const ENABLE_DUPLICATE_CHECKING: bool,
    >(
        &mut self,
        hashes: CanonicalNtHashLanes<S, SIMD_LANES>,
        kernel: HashKernel,
        skip_beginning_count: usize,
        skip_ending_count: usize,
        splits_callback: impl FnMut(usize, usize, (u32, u32), bool),
    ) {
        let mut splits_callback = splits_callback;
        self.get_minimizer_splits_with::<_, ENABLE_DUPLICATE_CHECKING, false>(
            hashes,
            kernel,
            skip_beginning_count,
            skip_ending_count,
            #[inline(always)]
            |lane, index, minimizer, is_last, _| splits_callback(lane, index, minimizer, is_last),
        );
    }

    /// [`Self::get_minimizer_splits`], but with `DUPLICATE_POSITIONS` a window's minimum is the
    /// rightmost copy of its smallest value, and a duplicated minimizer splits where that copy
    /// changes too: where a new copy enters a window (where the rightmost leaves, the value
    /// changes). Every window of a part then holds its minimizer item, as for a unique
    /// minimizer, so a part spans at most `size` windows. The split rule is not the same on the
    /// two strands, which the k-mers merge's halving at split points needs: only for the LZ
    /// copies' superkmers, which need parts as short. The scalar queue has no such mode.
    ///
    /// `splits_callback` also gets whether the next part of the lane has the same duplicated
    /// minimizer, the part ending where its rightmost copy changes (always false without
    /// `DUPLICATE_POSITIONS`): a split its caller cuts so that no k-mer is in both parts.
    pub fn get_minimizer_splits_with<
        S: BaseLanes<SIMD_LANES> + Copy,
        const ENABLE_DUPLICATE_CHECKING: bool,
        const DUPLICATE_POSITIONS: bool,
    >(
        &mut self,
        hashes: CanonicalNtHashLanes<S, SIMD_LANES>,
        kernel: HashKernel,
        skip_beginning_count: usize,
        skip_ending_count: usize,
        splits_callback: impl FnMut(usize, usize, (u32, u32), bool, bool),
    ) {
        let Self {
            size,
            values,
            extras,
            splits,
        } = self;
        let mut output = Splits::<_, ENABLE_DUPLICATE_CHECKING, DUPLICATE_POSITIONS> {
            callback: splits_callback,
            skip_beginning_count,
            // As the scalar queue's: a lane's m-mers, the skipped ones too, less a window.
            last_index: hashes.len().wrapping_sub(*size),
            splitting: 0,
            buffers: splits,
            first: 0,
            kept: 0,
        };
        let task = Queue::<_, ENABLE_DUPLICATE_CHECKING, DUPLICATE_POSITIONS>::new(
            (*size, values, extras),
            hashes.len(),
            skip_beginning_count,
            skip_ending_count,
            &mut output,
        );
        hashes.run(kernel, task);
    }
}

/// What the queue hands its windows to, in the vectors `V` of its kernel.
trait WindowsOutput {
    /// The minimum of window `index` of every lane, value and extra, and that of the window
    /// before it, any before the first window.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s.
    unsafe fn window<V: HashVector<SIMD_LANES>>(
        &mut self,
        index: usize,
        minimum: (V, V),
        before: (V, V),
    );

    /// After each batch of windows, with whether it was the last, and its last window's minimum.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s.
    unsafe fn flush<V: HashVector<SIMD_LANES>>(&mut self, is_last: bool, last: (V, V));
}

/// Every window's minimum, to callbacks: what `get_minimizers` hands out.
struct Minimizers<F, G> {
    callback: F,
    flush: G,
}

impl<F: FnMut(usize, &MinimizerLanes), G: FnMut(bool)> WindowsOutput for Minimizers<F, G> {
    #[inline(always)]
    unsafe fn window<V: HashVector<SIMD_LANES>>(
        &mut self,
        index: usize,
        (value, extra): (V, V),
        _before: (V, V),
    ) {
        let minimum = unsafe {
            MinimizerLanes {
                value: value.to_array(),
                extra: extra.to_array(),
            }
        };
        (self.callback)(index, &minimum);
    }

    #[inline(always)]
    unsafe fn flush<V: HashVector<SIMD_LANES>>(&mut self, is_last: bool, _last: (V, V)) {
        (self.flush)(is_last);
    }
}

/// The parts of each lane, a part ending where its windows' minimum changes: what
/// `get_minimizer_splits` hands out. Each window's changed lanes, and the minimum of the window
/// before, are kept as the windows come; the parts are handed out after each batch.
struct Splits<'a, F, const DUPLICATES: bool, const POSITIONS: bool> {
    callback: F,
    skip_beginning_count: usize,
    /// Where the last part of a lane ends.
    last_index: usize,
    /// The lanes whose part a change of minimum ends: none at the first window, before which
    /// no part ends.
    splitting: u32,
    /// The windows of the batch, `kept` so far, the first of them window `first`.
    buffers: &'a mut SplitsBuffers,
    first: usize,
    kept: usize,
}

impl<
    F: FnMut(usize, usize, (u32, u32), bool, bool),
    const DUPLICATES: bool,
    const POSITIONS: bool,
> WindowsOutput for Splits<'_, F, DUPLICATES, POSITIONS>
{
    /// Keeps the lanes the window ends a part of, and the window before's minimum, with no
    /// branch: some lane's minimum changes at most windows, too irregularly for a branch on it
    /// to be predicted, and a branch or a call in the loop over the windows can make it keep
    /// its vectors on the stack.
    #[inline(always)]
    unsafe fn window<V: HashVector<SIMD_LANES>>(
        &mut self,
        _index: usize,
        (value, extra): (V, V),
        (before_value, before_extra): (V, V),
    ) {
        // As the scalar queue's splits: a duplicated minimizer only where its value changes, or,
        // here only, with `POSITIONS` where its (rightmost) copy changes too.
        let (changed, continued) = unsafe {
            let same_value = V::mask_bits(value.equal(before_value));
            let same_extra = V::mask_bits(extra.equal(before_extra));
            let unique = if DUPLICATES && !POSITIONS {
                !V::mask_bits(value.equal(value.without_flag()))
            } else {
                LANES_MASK
            };
            let changed = (!same_value | (!same_extra & unique)) & self.splitting;
            // The same duplicated value (its flag clear) with another copy.
            let continued = if DUPLICATES && POSITIONS {
                same_value & !same_extra & V::mask_bits(value.equal(value.without_flag()))
            } else {
                0
            };
            (changed, continued & changed)
        };
        self.splitting = LANES_MASK;
        let slot = self.kept;
        debug_assert!(
            slot < self.buffers.values.len(),
            "more windows than a batch"
        );
        // SAFETY: a batch has fewer windows than the buffers' slots, and `kept` restarts at
        // each batch.
        unsafe {
            *self.buffers.changed.get_unchecked_mut(slot) = changed as u8;
            if POSITIONS {
                *self.buffers.continued.get_unchecked_mut(slot) = continued as u8;
            }
            *self.buffers.values.get_unchecked_mut(slot) = before_value.to_array();
            *self.buffers.extras.get_unchecked_mut(slot) = before_extra.to_array();
        }
        self.kept += 1;
    }

    /// Hands out the splits of the batch's windows, window by window and lane by lane in each,
    /// as they came: the parts of the lanes whose minimum changes end before the window, with
    /// the window before's minimizer.
    #[inline(always)]
    unsafe fn flush<V: HashVector<SIMD_LANES>>(&mut self, is_last: bool, (value, extra): (V, V)) {
        let SplitsBuffers {
            changed,
            continued,
            values,
            extras,
        } = &*self.buffers;
        let groups = changed.as_chunks::<8>().0;
        let continued_groups = continued.as_chunks::<8>().0;
        for (word, &group) in groups.iter().take(self.kept.div_ceil(8)).enumerate() {
            // The windows past the batch's in the last group are left out.
            let windows = (self.kept - 8 * word).min(8);
            let mut bits = u64::from_le_bytes(group) & (u64::MAX >> (64 - 8 * windows));
            let continued_bits = if POSITIONS {
                u64::from_le_bytes(continued_groups[word])
            } else {
                0
            };
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                let (slot, lane) = (8 * word + bit / 8, bit % 8);
                let minimizer = (values[slot][lane], extras[slot][lane]);
                let end = self.first + slot + self.skip_beginning_count;
                let continues = POSITIONS && continued_bits >> bit & 1 != 0;
                (self.callback)(lane, end, minimizer, false, continues);
                bits &= bits - 1;
            }
        }
        self.first += self.kept;
        self.kept = 0;
        if is_last {
            let (values, extras) = unsafe { (value.to_array(), extra.to_array()) };
            for lane in 0..SIMD_LANES {
                let minimizer = (values[lane], extras[lane]);
                (self.callback)(lane, self.last_index, minimizer, true, false);
            }
        }
    }
}

/// The queue to run on the hashes, the positions from `begin` to `end` in, for `output`.
struct Queue<'a, O, const DUPLICATES: bool, const RIGHTMOST: bool> {
    size: usize,
    values: &'a mut [Batches; 2],
    extras: &'a mut [Batches; 2],
    begin: usize,
    end: usize,
    output: &'a mut O,
}

impl<'a, O: WindowsOutput, const DUPLICATES: bool, const RIGHTMOST: bool>
    Queue<'a, O, DUPLICATES, RIGHTMOST>
{
    /// With a queue's size and batches, for `count` positions, but the first
    /// `skip_beginning_count` and the last `skip_ending_count`.
    fn new(
        (size, values, extras): (usize, &'a mut [Batches; 2], &'a mut [Batches; 2]),
        count: usize,
        skip_beginning_count: usize,
        skip_ending_count: usize,
        output: &'a mut O,
    ) -> Self {
        let end = count.saturating_sub(skip_ending_count);
        Self {
            size,
            values,
            extras,
            begin: skip_beginning_count.min(end),
            end,
            output,
        }
    }
}

impl<O: WindowsOutput, const DUPLICATES: bool, const RIGHTMOST: bool> LanesTask<SIMD_LANES>
    for Queue<'_, O, DUPLICATES, RIGHTMOST>
{
    #[inline(always)]
    unsafe fn run<S: BaseLanes<SIMD_LANES>, V: HashVector<SIMD_LANES>>(self, seq: S, m: usize) {
        let [previous_values, current_values] = self.values;
        let [previous_extras, current_extras] = self.extras;
        let mut consumer = QueueConsumer::<V, O, DUPLICATES, RIGHTMOST> {
            previous: (
                previous_values.as_mut_slice(),
                previous_extras.as_mut_slice(),
            ),
            current: (current_values.as_mut_slice(), current_extras.as_mut_slice()),
            batch: self.size - 1,
            filled: 0,
            step: 0,
            begin: self.begin,
            end: self.end,
            started: false,
            windows: 0,
            // SAFETY: the caller's.
            last: unsafe { (V::splat(0), V::splat(0)) },
            index_extra: unsafe { V::splat(0) },
            output: self.output,
        };
        unsafe { roll::<S, V, _, SIMD_LANES>(seq, m, &mut consumer) }
    }
}

/// The values and extras of a batch.
type Batch<'a> = (&'a mut [[u32; SIMD_LANES]], &'a mut [[u32; SIMD_LANES]]);

/// The queue as the hashing loop feeds it, on the vectors `V`. Each position's canonical hash
/// and extra go to the batch coming in; once full, with the batch before, it gives the minima of
/// the windows its m-mers end, as the scalar queue computes them, and becomes the batch before.
struct QueueConsumer<'a, V, O, const DUPLICATES: bool, const RIGHTMOST: bool> {
    /// The batch before: its m-mers as they came, then the minima from each to its end.
    previous: Batch<'a>,
    /// The batch coming in, `filled` m-mers so far.
    current: Batch<'a>,
    /// The m-mers of a batch: a window's, less one.
    batch: usize,
    filled: usize,
    /// One while the positions handed out are queued, zero while they are skipped: their
    /// hashes then go to the same slot, the next to fill.
    step: usize,
    /// The positions queued, from `begin` to `end`.
    begin: usize,
    end: usize,
    /// Whether the first batch is in. It only fills the queue: no window ends in it.
    started: bool,
    /// The windows handed out so far.
    windows: usize,
    /// The last window's minimum, value and extra.
    last: (V, V),
    /// The extra of the position coming next, its strand bit aside: its index shifted left by
    /// one, in every lane. Each position adds two, instead of the index being broadcast.
    index_extra: V,
    output: &'a mut O,
}

impl<V: HashVector<SIMD_LANES>, O: WindowsOutput, const DUPLICATES: bool, const RIGHTMOST: bool>
    QueueConsumer<'_, V, O, DUPLICATES, RIGHTMOST>
{
    /// # Safety
    ///
    /// As [`HashVector`]'s; `index` is below the batches' length.
    #[inline(always)]
    unsafe fn previous_at(&self, index: usize) -> (V, V) {
        unsafe {
            (
                V::from_array(*self.previous.0.get_unchecked(index)),
                V::from_array(*self.previous.1.get_unchecked(index)),
            )
        }
    }

    /// # Safety
    ///
    /// As [`Self::previous_at`].
    #[inline(always)]
    unsafe fn current_at(&self, index: usize) -> (V, V) {
        unsafe {
            (
                V::from_array(*self.current.0.get_unchecked(index)),
                V::from_array(*self.current.1.get_unchecked(index)),
            )
        }
    }

    /// What the queue compares of `value`: with duplicate checking, all but its unique flag.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s.
    #[inline(always)]
    unsafe fn key(value: V) -> V {
        if DUPLICATES {
            unsafe { value.without_flag() }
        } else {
            value
        }
    }

    /// A window's minimum, of the minimum of its m-mers of the batch coming in and that of its
    /// m-mers of the batch before, which come first: as the scalar queue's minimum.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s.
    #[inline(always)]
    unsafe fn combine(
        (coming_value, coming_extra): (V, V),
        (before_value, before_extra): (V, V),
    ) -> (V, V) {
        unsafe {
            let (coming_key, before_key) = (Self::key(coming_value), Self::key(before_value));
            let (mut minimum, extra) = if RIGHTMOST {
                let before = before_key.less(coming_key);
                (
                    V::select(before, before_value, coming_value),
                    V::select(before, before_extra, coming_extra),
                )
            } else {
                let coming = coming_key.less(before_key);
                (
                    V::select(coming, coming_value, before_value),
                    V::select(coming, coming_extra, before_extra),
                )
            };
            if DUPLICATES {
                minimum = minimum.clear_flag(coming_key.equal(before_key));
            }
            (minimum, extra)
        }
    }

    /// The windows the m-mers of the current batch end, `filled` of them, with their minima:
    /// the scalar queue's loop over a batch, its branches on duplicates turned to masks.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s; the batch before is in.
    #[inline(always)]
    unsafe fn windows_of(&mut self, is_last: bool) {
        unsafe {
            // The scalar queue's minimum, in every lane: of an m-mer and a later one, the later
            // only if smaller (leftmost), or, here only, with `RIGHTMOST` the earlier only if
            // smaller; the flag takes no part in the comparison, and two that compare equal clear
            // it, on the one kept. Each choice is a strict `less` with its operands and select arms in the
            // order the tie-break needs, so both cost the same.
            let key = Self::key;
            // The minima of the batch before, from each of its m-mers to its end. Each comes from
            // the one after, kept in registers: stored, for the windows, and not read back.
            let (mut next_value, mut next_extra) = self.previous_at(self.batch - 1);
            for index in (0..self.batch - 1).rev() {
                let (mut value, extra) = self.previous_at(index);
                let (value_key, next_key) = (key(value), key(next_value));
                if RIGHTMOST {
                    if DUPLICATES {
                        next_value = next_value.clear_flag(value_key.equal(next_key));
                    }
                    let earlier = value_key.less(next_key);
                    next_value = V::select(earlier, value, next_value);
                    next_extra = V::select(earlier, extra, next_extra);
                } else {
                    if DUPLICATES {
                        value = value.clear_flag(value_key.equal(next_key));
                    }
                    let next = next_key.less(value_key);
                    next_value = V::select(next, next_value, value);
                    next_extra = V::select(next, next_extra, extra);
                }
                *self.previous.0.get_unchecked_mut(index) = next_value.to_array();
                *self.previous.1.get_unchecked_mut(index) = next_extra.to_array();
            }
            // A window's minimum: of the batch before, from the window's first m-mer, which come
            // before those of the batch coming in, up to its last.
            let (value, extra) = self.current_at(0);
            let (minimum, minimum_extra) = Self::combine((value, extra), self.previous_at(0));
            self.window(minimum, minimum_extra);
            let (mut coming_value, mut coming_extra) = (value, extra);
            for index in 1..self.filled {
                let (mut value, extra) = self.current_at(index);
                let (value_key, coming_key) = (key(value), key(coming_value));
                if RIGHTMOST {
                    if DUPLICATES {
                        value = value.clear_flag(value_key.equal(coming_key));
                    }
                    let keep = coming_key.less(value_key);
                    coming_value = V::select(keep, coming_value, value);
                    coming_extra = V::select(keep, coming_extra, extra);
                } else {
                    if DUPLICATES {
                        coming_value = coming_value.clear_flag(value_key.equal(coming_key));
                    }
                    let new = value_key.less(coming_key);
                    coming_value = V::select(new, value, coming_value);
                    coming_extra = V::select(new, extra, coming_extra);
                }
                let (minimum, minimum_extra) =
                    Self::combine((coming_value, coming_extra), self.previous_at(index));
                self.window(minimum, minimum_extra);
            }
            self.output.flush(is_last, self.last);
        }
    }

    /// Hands out the next window's minimum.
    ///
    /// # Safety
    ///
    /// As [`HashVector`]'s.
    #[inline(always)]
    unsafe fn window(&mut self, value: V, extra: V) {
        let before = std::mem::replace(&mut self.last, (value, extra));
        unsafe { self.output.window(self.windows, (value, extra), before) };
        self.windows += 1;
    }
}

impl<V: HashVector<SIMD_LANES>, O: WindowsOutput, const DUPLICATES: bool, const RIGHTMOST: bool>
    LanesConsumer<V, SIMD_LANES> for QueueConsumer<'_, V, O, DUPLICATES, RIGHTMOST>
{
    #[inline(always)]
    unsafe fn prepare(&mut self, index: usize, available: usize) -> usize {
        if index < self.begin {
            self.step = 0;
            return available.min(self.begin - index);
        }
        if index >= self.end {
            self.step = 0;
            return available;
        }
        self.step = 1;
        if self.filled == self.batch {
            // More m-mers are to come, so not the last batch.
            if self.started {
                // SAFETY: the caller's; the batch before is in.
                unsafe { self.windows_of(false) };
            }
            self.started = true;
            std::mem::swap(&mut self.previous, &mut self.current);
            self.filled = 0;
        }
        available
            .min(self.batch - self.filled)
            .min(self.end - index)
    }

    #[inline(always)]
    unsafe fn consume(&mut self, index: usize, forward: V, reverse: V) {
        unsafe {
            debug_assert_eq!(
                self.index_extra.to_array(),
                [(index as u32) << 1; SIMD_LANES]
            );
            let value = V::canonical(forward, reverse);
            let base = self.index_extra;
            let extra = V::select(forward.less(reverse), base.xor(V::splat(1)), base);
            self.index_extra = base.add(V::splat(2));
            // SAFETY: `filled` is at most a batch, and the buffers have a slot more.
            *self.current.0.get_unchecked_mut(self.filled) = value.to_array();
            *self.current.1.get_unchecked_mut(self.filled) = extra.to_array();
        }
        self.filled += self.step;
    }

    #[inline(always)]
    unsafe fn finish(&mut self) {
        // With no batch before, the queue never filled: no windows, as for the scalar queue.
        if self.started && self.filled > 0 {
            // SAFETY: the caller's.
            unsafe { self.windows_of(true) };
        }
    }
}

#[cfg(test)]
#[path = "../../../../dev/hashes/simd/minqueue/tests.rs"]
mod tests;
