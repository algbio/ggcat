//! The prune's per-window element counters.
//!
//! One `u64` per element starting in the current window, and per the element just before them (an
//! element holding a position of the window may start before it: at most that one), four signed
//! deltas laid out 3/1/3/1 bytes, so that each pair is one `u32`:
//!
//! ```text
//! bits  0-23  multiplicity delta                 \ low u32: the element's own
//! bits 24-31  refcount delta                     /
//! bits 32-55  multiplicity delta at its source's start   \ high u32: what a range passes to its
//! bits 56-63  refcount delta at its source's start       / source's start
//! ```
//!
//! Each field is stored biased, `value + 2^(w - 1)` for a field of `w` bits, so the zero `u64` is
//! [`ZERO_SLOT`]: then the four fields add as one integer, a field's carry or borrow leaving it
//! only when its value overflows. [`WindowElementCounters::add_request`], the one update, adds a
//! request's pair (`pair.rs`: the own pair's widths) to the element's own pair, and the negated
//! pair to its source start's if asked, in one `u64` addition of the request's word, never decoded,
//! when a check on the fields' top bits and the request's small flag proves nothing overflows (see
//! there), else field by field (the rare path).
//!
//! Getters per field and per pair (one read of the slot for both pairs), setters per pair (a pair
//! is always set whole). An element one of whose values does not fit (a multiplicity delta outside
//! `-(2^23 - 1)..2^23`, a refcount delta outside `-128..128`) moves whole to a fallback map, wide
//! (`i64`, `i64`, `i32`, `i32`): its own multiplicity field then holds
//! [`SPILLED_MULTIPLICITY_MARK`], biased 0, which fails the fast check. The array is reinitialized
//! ([`ZERO_SLOT`]s, capacity kept) on entering each window, and the map cleared, but for the
//! element shared with the window above (the new window's last, the old one's first), which keeps
//! its value, narrow or wide.

use super::super::Queue;
use super::pair::{self, PackedDeltaPair};
use super::request::Request;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

/// A spilled element's four counters, in the map.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
struct WideCounters {
    pub multiplicity: i64,
    pub source_start_multiplicity: i64,
    pub refcount: i32,
    pub source_start_refcount: i32,
}

/// The biases: a multiplicity field holds `value + MULTIPLICITY_BIAS`, a refcount one `value +
/// REFCOUNT_BIAS`.
const MULTIPLICITY_BIAS: i64 = 1 << 23;
const REFCOUNT_BIAS: i32 = 1 << 7;
/// A slot with every field 0.
const ZERO_SLOT: u64 = 0x80_800000_80_800000;
/// The multiplicity value marking an element moved to the map: biased 0, the 24-bit minimum.
const SPILLED_MULTIPLICITY_MARK: i64 = -MULTIPLICITY_BIAS;
const NARROW_MULTIPLICITY_MAX: i64 = (1 << 23) - 1;
const NARROW_MULTIPLICITY_MIN: i64 = -(1 << 23) + 1;
const MULTIPLICITY_FIELD_MASK: u64 = 0xff_ffff;
// A pair (`pair.rs`) has the own pair's widths, and its values fit the fields.
const _: () = assert!(pair::MULTIPLICITY_DELTA_BITS == 24 && pair::REFCOUNT_DELTA_BITS == 8);
const _: () = assert!(
    pair::MULTIPLICITY_DELTA_MAX == NARROW_MULTIPLICITY_MAX
        && pair::REFCOUNT_DELTA_MAX == i8::MAX as i64
);

/// The top bits of the own pair's fields and of the source start's (see
/// [`WindowElementCounters::add_request`]).
const OWN_PAIR_TOP_BITS: u64 = 1 << 23 | 1 << 31;
const SOURCE_START_PAIR_TOP_BITS: u64 = 1 << 55 | 1 << 63;

/// Hashes an element index: a multiplication (the indices of one window are dense).
#[derive(Default)]
pub struct ElementIndexHasher(u64);

impl Hasher for ElementIndexHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("only element indices are hashed")
    }

    fn write_usize(&mut self, index: usize) {
        self.0 = (index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

type SpilledCounterMap = HashMap<usize, WideCounters, BuildHasherDefault<ElementIndexHasher>>;

/// See the module's documentation.
#[derive(Default)]
pub struct WindowElementCounters {
    /// The absolute index of the array's first element: the one before the window's first, if
    /// any.
    first_element: usize,
    slots: Vec<u64>,
    spilled: SpilledCounterMap,
    /// The most elements one window held, elements moved to the map, and the map's most entries.
    pub peak_elements: usize,
    pub spill_count: u64,
    pub peak_spilled: usize,
    /// Updates that took the field-by-field path.
    pub slow_update_count: u64,
}

impl WindowElementCounters {
    /// Reinitializes it for the elements starting in `[start_kmer, end_kmer)` (k-mers) and the one
    /// before them, see [`Self::reset_for_elements`].
    pub fn reset_for_kmer_window(&mut self, queue: &Queue, start_kmer: u64, end_kmer: u64) {
        // The first element starting at or after `start_kmer`, and the first at or after
        // `end_kmer`.
        let first_at = |position: u64| match position {
            0 => 0,
            p => queue
                .last_place_starting_at_or_before(p - 1)
                .map_or(0, |at| at + 1),
        };
        self.reset_for_elements(first_at(start_kmer).saturating_sub(1), first_at(end_kmer));
    }

    /// Reinitializes it for the elements `[first_element, past_element)`: zeros, the map cleared;
    /// the element it held first, if one of them (the last), keeps its value, narrow or wide.
    pub fn reset_for_elements(&mut self, first_element: usize, past_element: usize) {
        let carried = (self.slots.first().copied()).map(|value| {
            let wide = (Self::is_spilled_slot(value)).then(|| self.spilled[&self.first_element]);
            (self.first_element, value, wide)
        });
        self.first_element = first_element;
        self.slots.clear();
        self.slots.resize(past_element - first_element, ZERO_SLOT);
        self.spilled.clear();
        if let Some((element, value, wide)) = carried
            && (first_element..past_element).contains(&element)
        {
            self.slots[element - first_element] = value;
            if let Some(wide) = wide {
                self.spilled.insert(element, wide);
            }
        }
        self.peak_elements = self.peak_elements.max(past_element - first_element);
    }

    /// The elements of the array: `[first_element, past)`.
    pub fn element_bounds(&self) -> (usize, usize) {
        (self.first_element, self.first_element + self.slots.len())
    }

    /// The bytes of the array, by capacity, and the map's entries (tests).
    #[cfg(test)]
    pub fn capacity_bytes_and_spilled_count(&self) -> (usize, usize) {
        (self.slots.capacity() * 8, self.spilled.len())
    }

    /// Whether the element is one of the array's.
    #[inline(always)]
    pub fn contains_element(&self, element: usize) -> bool {
        (self.first_element..self.first_element + self.slots.len()).contains(&element)
    }

    #[inline(always)]
    fn slot_index(&self, element: usize) -> usize {
        debug_assert!(
            (self.first_element..self.first_element + self.slots.len()).contains(&element),
            "element {element} outside the window's {}..{}",
            self.first_element,
            self.first_element + self.slots.len()
        );
        element - self.first_element
    }

    #[inline(always)]
    fn is_spilled_slot(slot_value: u64) -> bool {
        slot_value & MULTIPLICITY_FIELD_MASK == 0
    }

    /// The `u32` holding a pair: the element's own (`is_source_start` false), or its source
    /// start's.
    #[inline(always)]
    fn pair_word(slot_value: u64, is_source_start: bool) -> u32 {
        (slot_value >> if is_source_start { 32 } else { 0 }) as u32
    }

    /// The element's slot value, spilled or not.
    #[inline(always)]
    fn slot_value(&self, element: usize) -> u64 {
        self.slots[self.slot_index(element)]
    }

    /// The multiplicity field of a pair (`is_source_start`: its source start's).
    #[inline(always)]
    fn multiplicity_field(&self, element: usize, is_source_start: bool) -> i64 {
        let value = self.slot_value(element);
        if Self::is_spilled_slot(value) {
            let wide = &self.spilled[&element];
            return if is_source_start {
                wide.source_start_multiplicity
            } else {
                wide.multiplicity
            };
        }
        (Self::pair_word(value, is_source_start) as u64 & MULTIPLICITY_FIELD_MASK) as i64
            - MULTIPLICITY_BIAS
    }

    /// The refcount field of a pair (`is_source_start`: its source start's).
    #[inline(always)]
    fn refcount_field(&self, element: usize, is_source_start: bool) -> i32 {
        let value = self.slot_value(element);
        if Self::is_spilled_slot(value) {
            let wide = &self.spilled[&element];
            return if is_source_start {
                wide.source_start_refcount
            } else {
                wide.refcount
            };
        }
        (Self::pair_word(value, is_source_start) >> 24) as i32 - REFCOUNT_BIAS
    }

    /// Sets a pair (`is_source_start`: its source start's), narrow if both fit, else in the map.
    #[inline(always)]
    fn store_pair(
        &mut self,
        element: usize,
        is_source_start: bool,
        multiplicity: i64,
        refcount: i32,
    ) {
        let slot = self.slot_index(element);
        let value = self.slots[slot];
        if !Self::is_spilled_slot(value) {
            if (NARROW_MULTIPLICITY_MIN..=NARROW_MULTIPLICITY_MAX).contains(&multiplicity)
                && (i8::MIN as i32..=i8::MAX as i32).contains(&refcount)
            {
                let shift = if is_source_start { 32 } else { 0 };
                let word = (multiplicity + MULTIPLICITY_BIAS) as u64
                    | ((refcount + REFCOUNT_BIAS) as u64) << 24;
                self.slots[slot] = value & !(0xffff_ffff << shift) | word << shift;
                return;
            }
            self.spill_to_wide_map(element);
        }
        let wide = self
            .spilled
            .get_mut(&element)
            .expect("a spilled element's entry");
        if is_source_start {
            (wide.source_start_multiplicity, wide.source_start_refcount) = (multiplicity, refcount);
        } else {
            (wide.multiplicity, wide.refcount) = (multiplicity, refcount);
        }
    }

    /// Moves the element's four fields to the map (the rare path: a value past its narrow field),
    /// leaving [`SPILLED_MULTIPLICITY_MARK`] in its multiplicity field.
    #[cold]
    #[inline(never)]
    fn spill_to_wide_map(&mut self, element: usize) {
        let entry = WideCounters {
            multiplicity: self.multiplicity_field(element, false),
            source_start_multiplicity: self.multiplicity_field(element, true),
            refcount: self.refcount_field(element, false),
            source_start_refcount: self.refcount_field(element, true),
        };
        self.spilled.insert(element, entry);
        let slot = self.slot_index(element);
        self.slots[slot] = self.slots[slot] & !MULTIPLICITY_FIELD_MASK
            | (SPILLED_MULTIPLICITY_MARK + MULTIPLICITY_BIAS) as u64;
        self.spill_count += 1;
        self.peak_spilled = self.peak_spilled.max(self.spilled.len());
    }

    /// Adds a request's pair to the element's own pair, and if `start` subtracts it from its
    /// source start's.
    ///
    /// The request's word `D` (`δ + ρ·2^24`, sign-extended), and `D - D·2^32` with `start`: one
    /// wrapping addition to the slot is the fields' additions as long as none leaves its range. The
    /// fast check proves it: each field touched has its top two bits different (biased, it is in
    /// the middle half of its range: a multiplicity delta in `-2^22..2^22`, a refcount delta in
    /// `-64..64`), and the request is small (`|δ| < 2^22`, `|ρ| <= 64`); then no field leaves its
    /// range, and the own multiplicity cannot reach [`SPILLED_MULTIPLICITY_MARK`]. A spilled
    /// element fails it (its own multiplicity's top bits are 00). Otherwise the pairs are set
    /// through their setters.
    #[inline(always)]
    pub fn add_request(
        &mut self,
        element: usize,
        request: Request,
        subtract_at_source_start: bool,
    ) {
        let slot = self.slot_index(element);
        let value = self.slots[slot];
        let start_mask = (subtract_at_source_start as u64).wrapping_neg();
        let mask = OWN_PAIR_TOP_BITS | SOURCE_START_PAIR_TOP_BITS & start_mask;
        if (value ^ value << 1) & mask == mask && request.is_small() {
            let own = request.counter_slot_addend();
            #[cfg(debug_assertions)]
            let expected = {
                let (pair, sign) = (request.delta_pair(), subtract_at_source_start as i64);
                let ((m, r), (sm, sr)) = self.own_and_source_start_pairs(element);
                (
                    (m + pair.multiplicity_delta(), r + pair.refcount_delta()),
                    (
                        sm - sign * pair.multiplicity_delta(),
                        sr - sign * pair.refcount_delta(),
                    ),
                )
            };
            self.slots[slot] = value.wrapping_add(own.wrapping_sub(own << 32 & start_mask));
            #[cfg(debug_assertions)]
            assert_eq!(
                self.own_and_source_start_pairs(element),
                expected,
                "the fast addition to element {element}"
            );
        } else {
            self.add_pair_field_by_field(element, request.delta_pair(), subtract_at_source_start);
        }
    }

    /// [`Self::add_request`] field by field.
    #[cold]
    #[inline(never)]
    fn add_pair_field_by_field(
        &mut self,
        element: usize,
        pair: PackedDeltaPair,
        subtract_at_source_start: bool,
    ) {
        self.slow_update_count += 1;
        let (delta, refcount) = (pair.multiplicity_delta(), pair.refcount_delta() as i32);
        let (own_multiplicity, own_refcount) =
            (self.own_multiplicity(element), self.own_refcount(element));
        self.set_own_pair(element, own_multiplicity + delta, own_refcount + refcount);
        if subtract_at_source_start {
            let (start_multiplicity, start_refcount) = (
                self.source_start_multiplicity(element),
                self.source_start_refcount(element),
            );
            self.set_source_start_pair(
                element,
                start_multiplicity - delta,
                start_refcount - refcount,
            );
        }
    }

    /// The element's own pair, `(own_multiplicity, own_refcount)`: one read of its slot.
    #[inline(always)]
    pub fn own_pair(&self, element: usize) -> (i64, i64) {
        let value = self.slot_value(element);
        if Self::is_spilled_slot(value) {
            return self.spilled_pairs(element).0;
        }
        Self::decode_narrow_pair(value as u32)
    }

    /// The element's own pair and its source start's: one read of its slot.
    #[inline(always)]
    pub fn own_and_source_start_pairs(&self, element: usize) -> ((i64, i64), (i64, i64)) {
        let value = self.slot_value(element);
        if Self::is_spilled_slot(value) {
            return self.spilled_pairs(element);
        }
        (
            Self::decode_narrow_pair(value as u32),
            Self::decode_narrow_pair((value >> 32) as u32),
        )
    }

    /// A narrow pair's word, unbiased.
    #[inline(always)]
    fn decode_narrow_pair(word: u32) -> (i64, i64) {
        (
            (word as u64 & MULTIPLICITY_FIELD_MASK) as i64 - MULTIPLICITY_BIAS,
            (word >> 24) as i64 - REFCOUNT_BIAS as i64,
        )
    }

    #[cold]
    #[inline(never)]
    fn spilled_pairs(&self, element: usize) -> ((i64, i64), (i64, i64)) {
        let wide = &self.spilled[&element];
        (
            (wide.multiplicity, wide.refcount as i64),
            (
                wide.source_start_multiplicity,
                wide.source_start_refcount as i64,
            ),
        )
    }

    /// The element's multiplicity delta.
    #[inline(always)]
    pub fn own_multiplicity(&self, element: usize) -> i64 {
        self.multiplicity_field(element, false)
    }

    /// The element's refcount delta.
    #[inline(always)]
    pub fn own_refcount(&self, element: usize) -> i32 {
        self.refcount_field(element, false)
    }

    /// Sets the element's multiplicity and refcount deltas.
    #[inline(always)]
    pub fn set_own_pair(&mut self, element: usize, multiplicity: i64, refcount: i32) {
        self.store_pair(element, false, multiplicity, refcount)
    }

    /// The multiplicity delta the element (a range) passes to its source's start.
    #[inline(always)]
    pub fn source_start_multiplicity(&self, element: usize) -> i64 {
        self.multiplicity_field(element, true)
    }

    /// The refcount delta the element (a range) passes to its source's start.
    #[inline(always)]
    pub fn source_start_refcount(&self, element: usize) -> i32 {
        self.refcount_field(element, true)
    }

    /// Sets the multiplicity and refcount deltas the element (a range) passes to its source's
    /// start.
    #[inline(always)]
    pub fn set_source_start_pair(&mut self, element: usize, multiplicity: i64, refcount: i32) {
        self.store_pair(element, true, multiplicity, refcount)
    }
}

#[cfg(test)]
#[path = "../../../../../../dev/minimizer_bucketing/lz_superkmers/queue/prune/counters/tests.rs"]
mod tests;
