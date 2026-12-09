use crate::{ExtendableHashTraitType, HashFunction, HashFunctionFactory, HashableSequence};
use config::BucketIndexType;
use dynamic_dispatch::dynamic_dispatch;
use std::cmp::min;
use std::mem::size_of;
use utils::Utils;

pub struct CanonicalSeqHashIterator<N: HashableSequence> {
    seq: N,
    mask: HashIntegerType,
    fh: HashIntegerType,
    rc: HashIntegerType,
    k_minus1: usize,
}

#[inline(always)]
fn get_mask(k: usize) -> HashIntegerType {
    HashIntegerType::MAX >> ((((size_of::<HashIntegerType>() * 4) - k) * 2) as HashIntegerType)
}

/// See [`HashFunctionFactory::HashConfig`]: `k - 1`, and the masks of `k` and `k - 1` bases.
#[derive(Copy, Clone, Debug)]
pub struct CanonicalSeqHashConfig {
    k_minus1: usize,
    mask: HashIntegerType,
    mask_minus1: HashIntegerType,
}

impl<N: HashableSequence> CanonicalSeqHashIterator<N> {
    pub fn new(
        seq: N,
        config: CanonicalSeqHashConfig,
    ) -> Result<CanonicalSeqHashIterator<N>, &'static str> {
        let k = config.k_minus1 + 1;
        if k > seq.bases_count() {
            return Err("K out of range!");
        }

        let mut fh = 0;
        let mut bw = 0;
        for i in 0..(k - 1) {
            let base = unsafe {
                if N::IS_COMPRESSED {
                    seq.get_unchecked_cbase(i)
                } else {
                    Utils::compress_base(seq.get_unchecked_cbase(i))
                }
            };

            fh |= (base as HashIntegerType) << (i * 2);
            bw = (bw << 2) | xrc(base as HashIntegerType);
        }

        let mask = config.mask;

        Ok(CanonicalSeqHashIterator {
            seq,
            mask,
            fh: fh << 2,
            rc: bw & mask,
            k_minus1: k - 1,
        })
    }

    #[inline(always)]
    fn roll_hash(&mut self, index: usize) -> ExtCanonicalSeqHash {
        let base = unsafe {
            if N::IS_COMPRESSED {
                self.seq.get_unchecked_cbase(index)
            } else {
                Utils::compress_base(self.seq.get_unchecked_cbase(index))
            }
        };

        debug_assert!(base < 4);

        self.fh = (self.fh >> 2) | ((base as HashIntegerType) << (self.k_minus1 * 2));
        self.rc = ((self.rc << 2) | xrc(base as HashIntegerType)) & self.mask;

        ExtCanonicalSeqHash(self.fh, self.rc)
    }
}

impl<N: HashableSequence> HashFunction<CanonicalSeqHashFactory> for CanonicalSeqHashIterator<N> {
    fn iter(
        mut self,
    ) -> impl ExactSizeIterator
    + Iterator<Item = <CanonicalSeqHashFactory as HashFunctionFactory>::HashTypeExtendable> {
        (self.k_minus1..self.seq.bases_count()).map(move |idx| self.roll_hash(idx))
    }

    fn iter_enumerate(
        mut self,
    ) -> impl ExactSizeIterator
    + Iterator<
        Item = (
            usize,
            <CanonicalSeqHashFactory as HashFunctionFactory>::HashTypeExtendable,
        ),
    > {
        (self.k_minus1..self.seq.bases_count())
            .map(move |idx| (idx - self.k_minus1, self.roll_hash(idx)))
    }
}

#[derive(Copy, Clone, Ord, PartialOrd, Eq, PartialEq, Debug)]
pub struct CanonicalSeqHashFactory;

#[derive(Copy, Clone, Debug, Ord, PartialOrd, Eq, PartialEq)]
pub struct ExtCanonicalSeqHash(HashIntegerType, HashIntegerType);

impl ExtendableHashTraitType for ExtCanonicalSeqHash {
    type HashTypeUnextendable = HashIntegerType;

    #[inline(always)]
    fn to_unextendable(self) -> Self::HashTypeUnextendable {
        min(self.0, self.1)
    }

    #[inline(always)]
    fn is_forward(&self) -> bool {
        self.0 < self.1
    }

    fn is_rc_symmetric(&self) -> bool {
        self.0 == self.1
    }
}

#[dynamic_dispatch]
impl HashFunctionFactory for CanonicalSeqHashFactory {
    type HashTypeUnextendable = HashIntegerType;
    type HashTypeExtendable = ExtCanonicalSeqHash;
    type HashIterator<N: HashableSequence> = CanonicalSeqHashIterator<N>;
    type PreferredRandomState = ahash::RandomState;

    #[inline(always)]
    fn get_random_state() -> Self::PreferredRandomState {
        ahash::RandomState::new()
    }

    const NULL_BASE: u8 = 0;
    const USABLE_HASH_BITS: usize = size_of::<Self::HashTypeUnextendable>() * 8;

    type HashConfig = CanonicalSeqHashConfig;

    fn hash_config(k: usize) -> Self::HashConfig {
        assert!(
            k >= 1 && k <= size_of::<HashIntegerType>() * 4,
            "k {k} out of range for this hash"
        );
        CanonicalSeqHashConfig {
            k_minus1: k - 1,
            mask: get_mask(k),
            mask_minus1: if k >= 2 { get_mask(k - 1) } else { 0 },
        }
    }

    fn new<N: HashableSequence>(seq: N, config: Self::HashConfig) -> Self::HashIterator<N> {
        CanonicalSeqHashIterator::new(seq, config).unwrap()
    }

    #[inline(always)]
    fn get_bucket(
        used_bits: usize,
        requested_bits: usize,
        hash: Self::HashTypeUnextendable,
    ) -> BucketIndexType {
        let hash = hash
            .wrapping_mul(BUCKET_MULTIPLIER)
            .wrapping_add(BUCKET_BASIS)
            .rotate_right(3);
        ((hash >> used_bits) % (1 << requested_bits)) as BucketIndexType
    }

    fn get_shifted(hash: Self::HashTypeUnextendable, shift: u8) -> u8 {
        (hash >> shift) as u8
    }

    #[inline(always)]
    fn get_u64(hash: Self::HashTypeUnextendable) -> u64 {
        hash as u64
    }

    fn debug_eq_to_u128(hash: Self::HashTypeUnextendable, value: u128) -> bool {
        hash as u128 == value
    }

    fn manual_roll_forward(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        _out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable {
        assert!(in_base < 4);
        // K = 2
        // 00AABB => roll CC
        // 00CCAA
        ExtCanonicalSeqHash(
            (hash.0 >> 2) | ((in_base as HashIntegerType) << (config.k_minus1 * 2)),
            ((hash.1 << 2) | (xrc(in_base as HashIntegerType))) & config.mask,
        )
    }

    fn manual_roll_reverse(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        _out_base: u8,
        in_base: u8,
    ) -> Self::HashTypeExtendable {
        assert!(in_base < 4);
        // K = 2
        // 00AABB => roll rev CC
        // 00BBCC

        ExtCanonicalSeqHash(
            ((hash.0 << 2) | (in_base as HashIntegerType)) & config.mask,
            (hash.1 >> 2) | (xrc(in_base as HashIntegerType) << (config.k_minus1 * 2)),
        )
    }

    fn manual_remove_only_forward(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        _out_base: u8,
    ) -> Self::HashTypeExtendable {
        // K = 2
        // 00AABB => roll
        // 0000AA
        ExtCanonicalSeqHash(hash.0 >> 2, hash.1 & config.mask_minus1)
    }

    fn manual_remove_only_reverse(
        hash: Self::HashTypeExtendable,
        config: Self::HashConfig,
        _out_base: u8,
    ) -> Self::HashTypeExtendable {
        // K = 2
        // 00AABB => roll rev
        // 0000BB
        ExtCanonicalSeqHash(hash.0 & config.mask_minus1, hash.1 >> 2)
    }

    const INVERTIBLE: bool = true;
    const CANONICAL: bool = true;
    type SeqType = [u8; size_of::<Self::HashTypeUnextendable>()];

    fn invert(hash: Self::HashTypeUnextendable) -> Self::SeqType {
        hash.to_le_bytes()
    }
}

// Returns the complement of a compressed format base
#[inline(always)]
fn xrc(base: HashIntegerType) -> HashIntegerType {
    base ^ 2
}

#[cfg(test)]
mod tests {
    use super::CanonicalSeqHashFactory;
    use super::HashIntegerType;
    use crate::tests::test_hash_function;
    use std::mem::size_of;

    #[test]
    fn cn_seqhash_test() {
        test_hash_function::<CanonicalSeqHashFactory>(
            &(2..(size_of::<HashIntegerType>() * 4)).collect::<Vec<_>>(),
            true,
        );
    }
}
