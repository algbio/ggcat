//! A request: a multiplicity delta for the element holding a half-unit boundary `q`, with
//! `q`'s offset in its window (the window is its bucket's). Two 32-bit fields, 8 bytes. Passing a
//! request on changes its offset only.
//!
//! A delta always fits 32 bits: it is a sum of the multiplicities of ranges whose sources start or
//! end at `q` (some negated), each counted in the multiplicity of a k-mer next to `q`, below
//! `2^31` (see [`super::super::MAX_STREAM_RANGES`]).

/// The most bits an offset in a window holds.
pub const HALF_IN_WINDOW_BITS: u32 = u32::BITS;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Request {
    /// The position in its window (half units).
    pub half_in_window: u32,
    /// Its multiplicity delta, never 0.
    pub delta: i32,
}

impl Request {
    /// A request of `delta` (not 0, within `i32`), at offset 0 (see [`Self::with_half_in_window`]).
    #[inline(always)]
    pub fn from_delta(delta: i64) -> Self {
        debug_assert!(delta != 0, "a request of nothing");
        debug_assert!(i32::try_from(delta).is_ok(), "a delta {delta} past 32 bits");
        Self { half_in_window: 0, delta: delta as i32 }
    }

    /// The same request at `half_in_window` in its window.
    #[inline(always)]
    pub fn with_half_in_window(self, half_in_window: u64) -> Self {
        debug_assert!(half_in_window <= u32::MAX as u64, "offset {half_in_window} past 32 bits");
        Self { half_in_window: half_in_window as u32, ..self }
    }
}

#[cfg(test)]
#[path = "../../../../../../dev/minimizer_bucketing/lz_superkmers/queue/flush/request/tests.rs"]
mod tests;
