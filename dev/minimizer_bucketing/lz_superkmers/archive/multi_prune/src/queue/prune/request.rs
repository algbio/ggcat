//! A request, one `u64`: a pair (`pair.rs`) for the element holding a half-unit boundary `q`,
//! with `q`'s offset in its window (the window is its bucket's):
//!
//! ```text
//! bits 39-63 offset 25 bits: q in its window (windows of at most 2^25 half units) bits 34-38 free
//! bit 33 touch it carries a refcount (`ρ != 0` when built; merged requests: any of theirs) bit 32
//! small the pair is small (`PackedDeltaPair::is_small`), set when the request is built bits 0-31
//! pair the pair's word: what a counter slot adds, sign-extended
//! ```
//!
//! So a counter takes a request as it is (`counter_delta`, one sign extension; `is_small`, one
//! bit), and passing a request on changes its offset only: its pair is never decoded on the fast
//! path. The only place where this layout is built or read.

use super::pair::PackedDeltaPair;

pub const HALF_IN_WINDOW_BITS: u32 = 25;
const HALF_IN_WINDOW_SHIFT: u32 = 39;
const SMALL_PAIR_BIT: u64 = 1 << 32;
const MARKS_TOUCHED_BIT: u64 = 1 << 33;
const BELOW_HALF_IN_WINDOW_MASK: u64 = (1 << HALF_IN_WINDOW_SHIFT) - 1;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Request(u64);

impl Request {
    /// A request of `pair` (not of nothing), at offset 0 (see [`Self::with_half_in_window`]):
    /// `is_small` as the pair's, `marks_touched` if it carries a refcount (or stands for requests
    /// of which one did).
    #[inline(always)]
    pub fn from_pair(pair: PackedDeltaPair, is_small: bool, marks_touched: bool) -> Self {
        debug_assert!(!pair.is_zero(), "a request of nothing");
        debug_assert_eq!(
            is_small,
            PackedDeltaPair::is_small(pair.multiplicity_delta(), pair.refcount_delta())
        );
        debug_assert!(
            marks_touched || pair.refcount_delta() == 0,
            "a refcount not touching"
        );
        Self((marks_touched as u64) << 33 | (is_small as u64) << 32 | pair.to_bits() as u64)
    }

    /// A request of `(multiplicity_delta, refcount_delta)`, if it fits a pair; touching if
    /// `refcount_delta` is not 0.
    #[inline(always)]
    pub fn try_from_deltas(multiplicity_delta: i64, refcount_delta: i64) -> Option<Self> {
        let pair = PackedDeltaPair::try_pack(multiplicity_delta, refcount_delta)?;
        Some(Self::from_pair(
            pair,
            PackedDeltaPair::is_small(multiplicity_delta, refcount_delta),
            refcount_delta != 0,
        ))
    }

    /// The same request, touching also if `marks_touched`.
    #[inline(always)]
    pub fn or_marks_touched(self, marks_touched: bool) -> Self {
        Self(self.0 | (marks_touched as u64) << 33)
    }

    /// The same request at `half_in_window` in its window.
    #[inline(always)]
    pub fn with_half_in_window(self, half_in_window: u64) -> Self {
        debug_assert!(
            half_in_window < 1 << HALF_IN_WINDOW_BITS,
            "offset {half_in_window} past its bits"
        );
        Self(self.0 & BELOW_HALF_IN_WINDOW_MASK | half_in_window << HALF_IN_WINDOW_SHIFT)
    }

    /// The position in its window (half units).
    #[inline(always)]
    pub fn half_in_window(self) -> u64 {
        self.0 >> HALF_IN_WINDOW_SHIFT
    }

    #[inline(always)]
    pub fn has_same_half_in_window(self, other: Self) -> bool {
        (self.0 ^ other.0) >> HALF_IN_WINDOW_SHIFT == 0
    }

    #[inline(always)]
    pub fn delta_pair(self) -> PackedDeltaPair {
        PackedDeltaPair::from_bits(self.0 as u32)
    }

    #[inline(always)]
    pub fn is_small(self) -> bool {
        self.0 & SMALL_PAIR_BIT != 0
    }

    /// Whether it carries a refcount (see the module's documentation): it marks what it lands
    /// strictly inside.
    #[inline(always)]
    pub fn marks_touched(self) -> bool {
        self.0 & MARKS_TOUCHED_BIT != 0
    }

    /// What a counter slot adds for it on its own pair (see `pair.rs`).
    #[inline(always)]
    pub fn counter_slot_addend(self) -> u64 {
        self.delta_pair().counter_slot_addend()
    }
}

#[cfg(test)]
#[path = "../../../../../../dev/minimizer_bucketing/lz_superkmers/queue/prune/request/tests.rs"]
mod tests;
