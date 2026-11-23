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

    fn initialize(k: usize);
    fn new<N: HashableSequence>(seq: N, k: usize) -> Self::HashIterator<N>;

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

    fn manual_roll_forward(
        hash: Self::HashTypeExtendable,
        k: usize,
        out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable;

    fn manual_roll_reverse(
        hash: Self::HashTypeExtendable,
        k: usize,
        out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable;

    fn manual_remove_only_forward(
        hash: Self::HashTypeExtendable,
        k: usize,
        out_base: u8,
    ) -> Self::HashTypeExtendable;

    fn manual_remove_only_reverse(
        hash: Self::HashTypeExtendable,
        k: usize,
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

const RMMULT_CACHE_SIZE: usize = 8;

fn init_rmmult(k: usize, multiplier: u128) -> [u128; RMMULT_CACHE_SIZE] {
    fn fastexp(base: u128, mut exp: usize) -> u128 {
        let mut result: u128 = 1;
        let mut sqv = base;

        while exp > 0 {
            if exp & 0x1 == 1 {
                result = result.wrapping_mul(sqv);
            }
            exp /= 2;
            sqv = sqv.wrapping_mul(sqv);
        }

        result
    }

    let mut cache = [0; RMMULT_CACHE_SIZE];
    for k in k.saturating_sub(RMMULT_CACHE_SIZE / 2)..(k + RMMULT_CACHE_SIZE / 2) {
        cache[k % RMMULT_CACHE_SIZE] = fastexp(multiplier, k.saturating_sub(1));
    }

    cache
}

#[cfg(test)]
#[path = "../../../dev/hashes/tests.rs"]
pub mod tests;
