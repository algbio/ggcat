//! The pair format shared by the requests and the counters: a multiplicity delta `δ` and a
//! refcount delta `ρ` in one 32-bit word, `δ + ρ·2^24` in two's complement (`δ` in the low 24
//! bits, sign-extended; `ρ` above, carrying `δ`'s borrow). A counter slot holds its pairs in the
//! same widths, each field biased (`counters.rs`): a pair delta, sign-extended to 64 bits, added to
//! the slot adds `δ` and `ρ` to its own pair's fields, as long as none leaves its range. The only
//! place where this format is built or read.

/// The fields' widths, as the counters' (`counters.rs` asserts them).
pub const MULTIPLICITY_DELTA_BITS: u32 = 24;
pub const REFCOUNT_DELTA_BITS: u32 = 8;
/// The largest `|δ|` and `|ρ|` of a pair (one less than the fields' minimums: the counters keep
/// the multiplicity's minimum as a mark).
pub const MULTIPLICITY_DELTA_MAX: i64 = (1 << (MULTIPLICITY_DELTA_BITS - 1)) - 1;
pub const REFCOUNT_DELTA_MAX: i64 = (1 << (REFCOUNT_DELTA_BITS - 1)) - 1;
/// A small pair: `|δ| < 2^22`, `|ρ| <= 64`, at most a quarter of its fields' ranges; added to
/// fields in the middle half of theirs, it cannot take one out (the counters' fast check).
const SMALL_MULTIPLICITY_DELTA_LIMIT: u64 = 1 << (MULTIPLICITY_DELTA_BITS - 2);
const SMALL_REFCOUNT_DELTA_MAX: u64 = 1 << (REFCOUNT_DELTA_BITS - 2);

/// `δ + ρ·2^24`, see the module's documentation.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct PackedDeltaPair(i32);

impl PackedDeltaPair {
    /// Whether `(multiplicity_delta, refcount_delta)` fits a pair.
    #[inline(always)]
    pub fn can_pack(multiplicity_delta: i64, refcount_delta: i64) -> bool {
        multiplicity_delta.unsigned_abs() <= MULTIPLICITY_DELTA_MAX as u64
            && refcount_delta.unsigned_abs() <= REFCOUNT_DELTA_MAX as u64
    }

    /// The pair `(multiplicity_delta, refcount_delta)`, if it fits.
    #[inline(always)]
    pub fn try_pack(multiplicity_delta: i64, refcount_delta: i64) -> Option<Self> {
        Self::can_pack(multiplicity_delta, refcount_delta).then(|| {
            Self((multiplicity_delta + (refcount_delta << MULTIPLICITY_DELTA_BITS)) as i32)
        })
    }

    /// Whether the pair is small (see [`SMALL_MULTIPLICITY_DELTA_LIMIT`]): from its fields, when it
    /// is built.
    #[inline(always)]
    pub fn is_small(multiplicity_delta: i64, refcount_delta: i64) -> bool {
        multiplicity_delta.unsigned_abs() < SMALL_MULTIPLICITY_DELTA_LIMIT
            && refcount_delta.unsigned_abs() <= SMALL_REFCOUNT_DELTA_MAX
    }

    #[inline(always)]
    pub fn multiplicity_delta(self) -> i64 {
        ((self.0 << (32 - MULTIPLICITY_DELTA_BITS)) >> (32 - MULTIPLICITY_DELTA_BITS)) as i64
    }

    #[inline(always)]
    pub fn refcount_delta(self) -> i64 {
        (self.0 as i64 - self.multiplicity_delta()) >> MULTIPLICITY_DELTA_BITS
    }

    #[inline(always)]
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// The word, as stored in a request.
    #[inline(always)]
    pub fn to_bits(self) -> u32 {
        self.0 as u32
    }

    #[inline(always)]
    pub fn from_bits(bits: u32) -> Self {
        Self(bits as i32)
    }

    /// What a counter slot adds for this pair on its own fields: the word sign-extended.
    #[inline(always)]
    pub fn counter_slot_addend(self) -> u64 {
        self.0 as i64 as u64
    }
}

/// `(multiplicity_delta, refcount_delta)` as pairs that fit, summing to it: the largest parts
/// first; nothing for `(0, 0)`.
pub fn split_into_packed_pairs(
    mut multiplicity_delta: i64,
    mut refcount_delta: i64,
) -> impl Iterator<Item = PackedDeltaPair> {
    std::iter::from_fn(move || {
        if multiplicity_delta == 0 && refcount_delta == 0 {
            return None;
        }
        let part = (
            multiplicity_delta.clamp(-MULTIPLICITY_DELTA_MAX, MULTIPLICITY_DELTA_MAX),
            refcount_delta.clamp(-REFCOUNT_DELTA_MAX, REFCOUNT_DELTA_MAX),
        );
        (multiplicity_delta, refcount_delta) =
            (multiplicity_delta - part.0, refcount_delta - part.1);
        PackedDeltaPair::try_pack(part.0, part.1)
    })
}

#[cfg(test)]
#[path = "../../../../../../dev/minimizer_bucketing/lz_superkmers/queue/prune/pair/tests.rs"]
mod tests;
