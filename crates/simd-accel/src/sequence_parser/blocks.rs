//! The block loop of [`SequenceParser`]: the per-kernel entry points, compiled for each
//! kernel, and the loop over the blocks of a slice.

use super::*;

/// Bytes the mask kernels classify at once.
pub const BLOCK_SIZE: usize = 64;

/// What the parser needs to know of one block: one bit per byte, two for the bases.
///
/// A line ends at every `\r`, and at every `\n` not right after a `\r`: the `\n` of a `\r\n`
/// belongs to no line, and is skipped. So `\n\r`, `\r\r\n` and `\r\n\n` are two line ends each,
/// and no byte of a line is a `\r` or a `\n`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct BlockMasks {
    /// Bit `i` is set when byte `i` ends a line: a `\r`, or a `\n` not right after one.
    pub(super) line_ends: u64,
    /// Bit `i` is set when byte `i` is the `\n` of a `\r\n`, past the line the `\r` ended: bit 0
    /// when the previous block ended with that `\r`.
    pub(super) skipped_line_feeds: u64,
    /// Bit `i` is set when byte `i` is not one of `ACGTacgt`.
    pub(super) non_acgt: u64,
    /// Bits `2i` and `2i + 1` hold bits 1 and 2 of byte `i`, which are A=0, C=1, T=2, G=3 for
    /// the bases in either case. Meaningful only where `non_acgt` is clear.
    pub(super) two_bits: u128,
}

impl BlockMasks {
    /// The masks of `block`, at most [`BLOCK_SIZE`] bytes, by kernel `K`, `carry` if the
    /// previous block of the same input ended with a `\r`. A shorter block, the end of the
    /// input, is copied into a zeroed buffer first so the kernel never reads past it: its bits
    /// past the end describe that zero padding, which ends no line.
    ///
    /// # Safety
    ///
    /// The CPU must support `K`.
    #[inline(always)]
    pub(super) unsafe fn of<K: Kernel>(block: &[u8], carry: bool) -> Self {
        // SAFETY: the caller's.
        let masks = unsafe {
            match <&[u8; BLOCK_SIZE]>::try_from(block) {
                Ok(block) => K::extract(block),
                Err(_) => {
                    let mut padded = [0u8; BLOCK_SIZE];
                    padded[..block.len()].copy_from_slice(block);
                    K::extract(&padded)
                }
            }
        };
        // The kernels also find `>`, which is not kept: they are inlined, so what is not used
        // here is not computed.
        let (carriage_returns, line_feeds) = (masks.carriage_returns, masks.line_feeds);
        let skipped_line_feeds = line_feeds & ((carriage_returns << 1) | carry as u64);
        Self {
            line_ends: carriage_returns | (line_feeds & !skipped_line_feeds),
            skipped_line_feeds,
            non_acgt: masks.mask_non_acgt,
            two_bits: masks.two_bits,
        }
    }

    /// The first line end of the block at or after byte `from`, which is in the block.
    #[inline(always)]
    pub(super) fn line_end_from(&self, from: usize) -> Option<usize> {
        // Bits of a shorter last block past its end are zero padding, never a line end.
        let line_ends = self.line_ends & (u64::MAX << from);
        (line_ends != 0).then(|| line_ends.trailing_zeros() as usize)
    }

    /// Where the line after the one that ends at byte `line_end` starts: past the line end, and
    /// past the `\n` of a `\r\n`. A `\n` that starts the next block is skipped there instead.
    #[inline(always)]
    pub(super) fn next_line_start(&self, line_end: usize) -> usize {
        // Shifted twice, as `line_end` can be the last bit.
        line_end + 1 + ((self.skipped_line_feeds >> line_end >> 1) & 1) as usize
    }
}

impl SequenceParser {
    #[inline(always)]
    pub(super) fn parse_with_kernel(
        &mut self,
        data: &[u8],
        callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        assert!(
            !self.ended_short,
            "only the last slice of an input can be shorter than a whole number of blocks"
        );
        self.ended_short = !data.len().is_multiple_of(BLOCK_SIZE);
        match self.kernel {
            // SAFETY: `new` and `with_kernel` keep only a kernel this CPU supports.
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Avx2 => unsafe { self.parse_blocks_avx2(data, callback) },
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Ssse3 => unsafe { self.parse_blocks_ssse3(data, callback) },
            #[cfg(target_arch = "aarch64")]
            MaskKernel::Neon => unsafe { self.parse_blocks_neon(data, callback) },
            // SAFETY: the portable kernel runs anywhere.
            MaskKernel::Portable => unsafe { self.parse_blocks::<Portable>(data, callback) },
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    pub(super) fn parse_blocks_avx2(
        &mut self,
        data: &[u8],
        callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where AVX2 is enabled.
        unsafe { self.parse_blocks::<Avx2>(data, callback) }
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "ssse3")]
    pub(super) fn parse_blocks_ssse3(
        &mut self,
        data: &[u8],
        callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where SSSE3 is enabled.
        unsafe { self.parse_blocks::<Ssse3>(data, callback) }
    }

    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "neon")]
    pub(super) fn parse_blocks_neon(
        &mut self,
        data: &[u8],
        callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where NEON is enabled.
        unsafe { self.parse_blocks::<Neon>(data, callback) }
    }

    /// The block loop, compiled into each of the functions above for its kernel.
    ///
    /// Each block is parsed by [`Self::parse_block_range`], from where the previous block left
    /// the line it ends in.
    ///
    /// # Safety
    ///
    /// The CPU must support `K`.
    #[inline(always)]
    pub(super) unsafe fn parse_blocks<K: Kernel>(
        &mut self,
        data: &[u8],
        mut callback: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let mut carry = self.last_block_ended_with_cr;
        for block in data.chunks(BLOCK_SIZE) {
            // SAFETY: the caller's.
            let masks = unsafe { BlockMasks::of::<K>(block, carry) };
            carry = block.last() == Some(&b'\r');
            // Past a `\n` right after the `\r` that ended the previous block: that `\r` ended the
            // line, and set the next state already.
            let processed_index = (masks.skipped_line_feeds & 1) as usize;
            self.parse_block_range(block, &masks, processed_index, &mut callback);
        }
        self.last_block_ended_with_cr = carry;
    }
}
