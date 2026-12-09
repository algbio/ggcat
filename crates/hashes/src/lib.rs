use bincode::{Decode, Encode};
use dynamic_dispatch::dynamic_dispatch;

pub mod cn_nthash;
pub mod cn_seqhash;
pub mod fw_seqhash;
mod nthash_base;

pub mod cn_rkhash;
pub mod dummy_hasher;
pub mod extremal;
pub mod fw_rkhash;
pub mod rolling;
pub mod simd;

use std::fmt::{Debug, Display};
use std::hash::{BuildHasher, Hash};

use config::BucketIndexType;

pub mod default {
    pub type MNHFactory = super::cn_nthash::CanonicalNtHashIteratorFactory;
    pub type MNHExtendable = super::cn_nthash::ExtCanonicalNtHash;
    pub type MNHUnextendable = u64;
}

pub trait UnextendableHashTraitType:
    Copy
    + Clone
    + Debug
    + Default
    + Display
    + Eq
    + Ord
    + Hash
    + Send
    + Sync
    + Encode
    + Decode<()>
    + 'static
{
}

impl<
    T: Copy
        + Clone
        + Debug
        + Default
        + Display
        + Eq
        + Ord
        + Hash
        + Send
        + Sync
        + Encode
        + Decode<()>
        + 'static,
> UnextendableHashTraitType for T
{
}

pub trait ExtendableHashTraitType: Copy + Clone + Debug + Eq + Ord + Send + Sync {
    type HashTypeUnextendable: UnextendableHashTraitType;
    fn to_unextendable(self) -> Self::HashTypeUnextendable;
    fn is_forward(&self) -> bool;
    fn is_rc_symmetric(&self) -> bool;
}

#[dynamic_dispatch]
pub trait HashFunctionFactory: Sized + Clone + Debug + Send + Sync + 'static {
    type HashTypeUnextendable: UnextendableHashTraitType;
    type HashTypeExtendable: ExtendableHashTraitType<
        HashTypeUnextendable = Self::HashTypeUnextendable,
    >;
    type HashIterator<N: HashableSequence>: HashFunction<Self>;

    type PreferredRandomState: BuildHasher;
    fn get_random_state() -> Self::PreferredRandomState;

    const NULL_BASE: u8;
    const USABLE_HASH_BITS: usize;

    /// What hashing k-mers of one length needs, computed once per length by
    /// [`Self::hash_config`]: kept next to `k` by whoever hashes, and given to every constructor
    /// and manual roll. Opaque: its content is the factory's own (a shift, masks, a multiplier).
    type HashConfig: Copy + Debug + Send + Sync + 'static;

    /// The configuration for k-mers of `k` bases. Pure (no global state): call it once per
    /// length in use (e.g. `k` and `k - 1`) and keep the result. Panics if the factory cannot
    /// hash k-mers of that length.
    fn hash_config(k: usize) -> Self::HashConfig;

    /// The hashes of the k-mers of `seq`, k-mers of the length `config` was made for.
    fn new<N: HashableSequence>(seq: N, config: Self::HashConfig) -> Self::HashIterator<N>;

    fn can_get_bucket(used_bits: usize, requested_bits: usize) -> bool {
        Self::USABLE_HASH_BITS >= (used_bits + requested_bits)
    }

    /// Gets the first buckets count, used in MinimizerBucketing phase and to sort hashes
    fn get_bucket(
        used_bits: usize,
        requested_bits: usize,
        hash: <Self as HashFunctionFactory>::HashTypeUnextendable,
    ) -> BucketIndexType;

    fn get_shifted(hash: Self::HashTypeUnextendable, shift: u8) -> u8;
    fn get_u64(hash: Self::HashTypeUnextendable) -> u64;

    fn debug_eq_to_u128(hash: Self::HashTypeUnextendable, value: u128) -> bool;

    // The manual operations take the configuration of the k-mer `hash` is of, even those that
    // return the hash of a (k - 1)-mer.

    /// The hash of the k-mer one base on: `out_base` its first, `in_base` the next after its last.
    fn manual_roll_forward(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable;

    /// The hash of the k-mer one base back: `out_base` its last, `in_base` the one before its
    /// first.
    fn manual_roll_reverse(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable;

    /// The hash of the (k - 1)-mer left without the first base, `out_base`.
    fn manual_remove_only_forward(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        out_base: u8,
    ) -> Self::HashTypeExtendable;

    /// The hash of the (k - 1)-mer left without the last base, `out_base`.
    fn manual_remove_only_reverse(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        out_base: u8,
    ) -> Self::HashTypeExtendable;

    const INVERTIBLE: bool;
    const CANONICAL: bool;
    type SeqType: AsRef<[u8]>;
    fn invert(hash: Self::HashTypeUnextendable) -> Self::SeqType;
}

pub trait HashFunction<HF: HashFunctionFactory> {
    fn iter(self) -> impl ExactSizeIterator + Iterator<Item = HF::HashTypeExtendable>;
    fn iter_enumerate(
        self,
    ) -> impl ExactSizeIterator + Iterator<Item = (usize, HF::HashTypeExtendable)>;
}

pub trait HashableSequence: Clone {
    // If true the base is in the classical compressed form ((chr >> 1) & 0x3)
    const IS_COMPRESSED: bool;
    fn subslice(&self, start: usize, end: usize) -> Self;
    unsafe fn get_unchecked_cbase(&self, index: usize) -> u8;
    fn bases_count(&self) -> usize;
}

impl HashableSequence for &[u8] {
    const IS_COMPRESSED: bool = false;

    #[inline(always)]
    fn subslice(&self, start: usize, end: usize) -> Self {
        &self[start..end]
    }

    #[inline(always)]
    unsafe fn get_unchecked_cbase(&self, index: usize) -> u8 {
        unsafe { *self.get_unchecked(index) }
    }

    #[inline(always)]
    fn bases_count(&self) -> usize {
        self.len()
    }
}

/// `multiplier` to the power `k - 1` (wrapping): the factor of a Rabin-Karp hash's first base,
/// which rolling removes. Computed once per k-mer length, by the factories' `hash_config`.
fn rabin_karp_rmmult(k: usize, multiplier: u128) -> u128 {
    let (mut result, mut square, mut exp) = (1u128, multiplier, k.saturating_sub(1));
    while exp > 0 {
        if exp & 1 == 1 {
            result = result.wrapping_mul(square);
        }
        exp /= 2;
        square = square.wrapping_mul(square);
    }
    result
}

#[cfg(test)]
#[path = "../../../dev/hashes/tests.rs"]
pub mod tests;
