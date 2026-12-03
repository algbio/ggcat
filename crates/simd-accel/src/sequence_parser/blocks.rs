//! The block loop of [`SequenceParser`]: the per-kernel entry points, compiled for each
//! kernel, and the loop over the blocks of a slice, with the tracker's stops and skips.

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

    /// The masks of the block cut at byte `limit`, where a skip starts, below [`BLOCK_SIZE`]:
    /// no line end from there on.
    #[inline(always)]
    pub(super) fn cut_at(&self, limit: usize) -> Self {
        Self {
            line_ends: self.line_ends & !(u64::MAX << limit),
            ..*self
        }
    }
}

impl SequenceParser {
    #[inline(always)]
    pub(super) fn parse_with_kernel<T: CopyStops>(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut T,
        exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        assert!(
            !self.ended_short,
            "only the last slice of an input can be shorter than a whole number of blocks"
        );
        self.ended_short = !data.len().is_multiple_of(BLOCK_SIZE);
        match self.kernel {
            // SAFETY: `new` and `with_kernel` keep only a kernel this CPU supports.
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Avx2 => unsafe {
                self.parse_blocks_avx2::<T>(data, offset, tracker, exchange_buffer)
            },
            #[cfg(target_arch = "x86_64")]
            MaskKernel::Ssse3 => unsafe {
                self.parse_blocks_ssse3::<T>(data, offset, tracker, exchange_buffer)
            },
            #[cfg(target_arch = "aarch64")]
            MaskKernel::Neon => unsafe {
                self.parse_blocks_neon::<T>(data, offset, tracker, exchange_buffer)
            },
            // SAFETY: the portable kernel runs anywhere.
            MaskKernel::Portable => unsafe {
                self.parse_blocks::<Portable, T>(data, offset, tracker, exchange_buffer)
            },
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    pub(super) fn parse_blocks_avx2<T: CopyStops>(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut T,
        exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where AVX2 is enabled.
        unsafe { self.parse_blocks::<Avx2, T>(data, offset, tracker, exchange_buffer) }
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "ssse3")]
    pub(super) fn parse_blocks_ssse3<T: CopyStops>(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut T,
        exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where SSSE3 is enabled.
        unsafe { self.parse_blocks::<Ssse3, T>(data, offset, tracker, exchange_buffer) }
    }

    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "neon")]
    pub(super) fn parse_blocks_neon<T: CopyStops>(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut T,
        exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        // SAFETY: this function only runs where NEON is enabled.
        unsafe { self.parse_blocks::<Neon, T>(data, offset, tracker, exchange_buffer) }
    }

    /// The block loop, compiled into each of the functions above for its kernel and for
    /// `tracker`'s type, `tracker` told of the blocks at stream offset `offset` on.
    ///
    /// Each block is parsed by [`Self::parse_block_range`], from where the previous block left
    /// the line it ends in. Untracked ([`NoStops`]), that is the whole loop.
    ///
    /// Tracked, the parser also stops at [`CopyStops::next_skip_start`]: it parses up to
    /// it (or, when it lies in bytes not parsed, stops at the first piece past it), and goes on
    /// as [`Self::stop_at`] says: from the stop, at a copy's destination; where the skip ends, at
    /// a skip's start, in a new sequence: later in the block, in a later block of the chunk, or
    /// in a later chunk (see `skip_end`). A block that holds no stop costs one compare.
    ///
    /// # Safety
    ///
    /// The CPU must support `K`.
    #[inline(always)]
    pub(super) unsafe fn parse_blocks<K: Kernel, T: CopyStops>(
        &mut self,
        data: &[u8],
        offset: u64,
        tracker: &mut T,
        mut exchange_buffer: impl FnMut(SequenceBuffer) -> SequenceBuffer,
    ) {
        let mut carry = self.last_block_ended_with_cr;
        // The block to parse next, and where it starts when a skip ends in it.
        let (mut block_index, mut resume_index): (usize, Option<usize>) = (0, None);
        if T::TRACKS && self.stops.skip_end > offset {
            // A skip from an earlier chunk, over this one or ending in it.
            let resume = self.stops.skip_end - offset;
            if resume >= data.len() as u64 {
                self.last_block_ended_with_cr = false;
                return;
            }
            carry = false;
            let resume = resume as usize;
            (block_index, resume_index) = (resume / BLOCK_SIZE, Some(resume % BLOCK_SIZE));
        }
        while block_index * BLOCK_SIZE < data.len() {
            let block_start = block_index * BLOCK_SIZE;
            let block = &data[block_start..data.len().min(block_start + BLOCK_SIZE)];
            let block_offset = offset + block_start as u64;
            let block_end = block_offset + block.len() as u64;
            // SAFETY: the caller's.
            let mut masks = unsafe { BlockMasks::of::<K>(block, carry) };
            carry = block.last() == Some(&b'\r');
            // Where a skip ended in the block, or past a `\n` right after the `\r` that
            // ended the previous block: that `\r` ended the line, and set the next state
            // already.
            let mut processed_index = match resume_index.take() {
                Some(index) if T::TRACKS => index,
                _ => (masks.skipped_line_feeds & 1) as usize,
            };

            let next_stop = if T::TRACKS {
                tracker.next_skip_start()
            } else {
                u64::MAX
            };
            // A stop behind the block, in bytes not parsed, is taken at its first piece; one past
            // it leaves the block whole.
            let stop = if T::TRACKS {
                next_stop.clamp(block_offset, block_end) - block_offset
            } else {
                block.len() as u64
            };

            processed_index = self.parse_block_range::<T>(
                block,
                &mut masks,
                processed_index,
                stop as usize,
                block_offset,
                tracker,
                &mut exchange_buffer,
            );

            if T::TRACKS && processed_index < block.len() {
                // Stopped: at the stop, parsed up to it; or, a stop behind the block, at its
                // first piece.
                let position = next_stop.max(block_offset + processed_index as u64);
                let first = block[(position - block_offset) as usize];
                let resume = self.stop_at(position, first, tracker, &mut exchange_buffer);
                // On from the stop or where the skip ends, in this chunk or a later one, its
                // block's masks made again, whole: the cut dropped their line ends past the
                // stop. Right after a base or at a line end, never past a `\r` whose `\n` would
                // start the block.
                let resume = (resume - offset) as usize;
                carry = false;
                if resume >= data.len() {
                    // Skipped to the chunk's end or past it: on in a later chunk.
                    break;
                }
                (block_index, resume_index) = (resume / BLOCK_SIZE, Some(resume % BLOCK_SIZE));
                continue;
            }

            block_index += 1;
        }
        self.last_block_ended_with_cr = carry;
    }
}
