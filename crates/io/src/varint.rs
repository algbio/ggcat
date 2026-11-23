//! Varint primitives shared by every bucket format.
//!
//! Both directions are written around the case that dominates every caller: a
//! value below 128, which is a single byte. Past that, an encoder with eight
//! bytes of room and a decoder that can see eight bytes ahead work a machine
//! word at a time rather than a byte at a time, which is what [`scatter`] and
//! [`decode_varint_word`] are for. The workspace builds release at opt-level 1,
//! so the byte loops these replace really are loops there.

use std::mem::MaybeUninit;

pub const VARINT_FLAGS_MAX_SIZE: usize = 10;
pub const VARINT_MAX_SIZE: usize = 9;

/// The continuation bit of every byte of a word.
const CONTINUATION: u64 = 0x8080_8080_8080_8080;

/// The largest value that still fits in the eight byte fast paths.
const WORD_MAX: u64 = 1 << 56;

/// Number of bytes the varint encoding of `value` occupies.
#[inline(always)]
const fn varint_len(value: u64) -> usize {
    // One seven-bit group per byte, and zero still takes a byte.
    let bits = 64 - value.leading_zeros() as usize;
    if bits == 0 { 1 } else { bits.div_ceil(7) }
}

/// Spreads the seven-bit groups of `value` into one byte each, the inverse of
/// the fold in [`decode_varint_word`]. Only defined below [`WORD_MAX`], where
/// the groups still fit in eight bytes.
#[inline(always)]
const fn scatter(value: u64) -> u64 {
    let mut x = value;
    x = (x & 0x0000_0000_0FFF_FFFF) | ((x & 0x00FF_FFFF_F000_0000) << 4);
    x = (x & 0x0000_3FFF_0000_3FFF) | ((x & 0x0FFF_C000_0FFF_C000) << 2);
    x = (x & 0x007F_007F_007F_007F) | ((x & 0x3F80_3F80_3F80_3F80) << 1);
    x
}

/// The continuation bit of every byte but the last of a `size` byte varint.
#[inline(always)]
const fn continuation_mask(size: usize) -> u64 {
    CONTINUATION & !(u64::MAX << ((size - 1) * 8))
}

/// The general encoder, for the values too wide for a single word.
#[inline(always)]
#[allow(clippy::uninit_assumed_init)]
fn encode_varint_wide<T>(write_bytes: impl FnOnce(&[u8]) -> T, mut value: u64) -> T {
    #[allow(invalid_value)]
    let mut bytes: [u8; VARINT_MAX_SIZE] = unsafe { MaybeUninit::uninit().assume_init() };
    let mut index = 0;
    while index < bytes.len() {
        let rem = ((value > 127) as u8) << 7;
        bytes[index] = ((value as u8) & 0b1111111) | rem;
        value >>= 7;
        index += 1;
        if value == 0 {
            break;
        }
    }
    write_bytes(&bytes[..index])
}

#[inline(always)]
pub fn encode_varint<T>(write_bytes: impl FnOnce(&[u8]) -> T, value: u64) -> T {
    if value < 0x80 {
        // The common case everywhere: lengths, indices and color deltas are
        // nearly always one byte.
        return write_bytes(&[value as u8]);
    }
    if value < WORD_MAX {
        // Lay the whole varint out in one word and store it at once, instead of
        // a compare and a store per byte.
        let size = varint_len(value);
        let word = scatter(value) | continuation_mask(size);
        return write_bytes(&word.to_le_bytes()[..size]);
    }
    encode_varint_wide(write_bytes, value)
}

/// Appends a varint to a buffer, which is what every bucket serializer writes
/// into. The one byte case is a `push`: no slice, no length, no `Result`.
#[inline(always)]
pub fn encode_varint_to_vec(out: &mut Vec<u8>, value: u64) {
    if value < 0x80 {
        out.push(value as u8);
    } else {
        encode_varint(|bytes| out.extend_from_slice(bytes), value);
    }
}

#[inline(always)]
#[allow(clippy::uninit_assumed_init)]
pub fn encode_varint_flags<T, F: FnOnce(&[u8]) -> T, FlagsCount: typenum::Unsigned>(
    write_bytes: F,
    mut value: u64,
    flags: u8,
) -> T {
    let useful_first_bits: usize = 8 - FlagsCount::to_usize();
    let first_byte_max_value: u8 = ((1u16 << (useful_first_bits - 1)) - 1) as u8;
    let flags_bits = ((flags as u16) << useful_first_bits) as u8;

    if value <= first_byte_max_value as u64 {
        // The whole value rides in the flags byte, which is the usual case for
        // a read length that fits.
        return write_bytes(&[flags_bits | (value as u8)]);
    }

    #[allow(invalid_value)]
    let mut bytes: [u8; VARINT_FLAGS_MAX_SIZE] = unsafe { MaybeUninit::uninit().assume_init() };

    let fr_rem = 1u8 << (useful_first_bits - 1);
    bytes[0] = flags_bits | (value as u8 & first_byte_max_value) | fr_rem;

    value >>= useful_first_bits - 1;
    let mut index = 1;

    while index < bytes.len() {
        if value == 0 {
            break;
        }
        let rem = ((value > 127) as u8) << 7;
        bytes[index] = ((value as u8) & 0b1111111) | rem;
        value >>= 7;
        index += 1;
    }
    write_bytes(&bytes[..index])
}

#[inline(always)]
pub fn decode_varint_flags<F: FnMut() -> Option<u8>, FlagsCount: typenum::Unsigned>(
    mut read_byte: F,
) -> Option<(u64, u8)> {
    let first_byte = read_byte()?;

    let useful_first_bits: usize = 8 - FlagsCount::to_usize();
    let first_byte_max_value: u8 = ((1u16 << (useful_first_bits - 1)) - 1) as u8;

    let flags = ((first_byte as u16) >> useful_first_bits) as u8;
    let mut result = (first_byte & first_byte_max_value) as u64;
    if first_byte & (1 << (useful_first_bits - 1)) == 0 {
        return Some((result, flags));
    }

    let mut offset = useful_first_bits - 1;
    loop {
        let value = read_byte()?;
        result |= ((value & 0b1111111) as u64) << offset;
        if value & 0b10000000 == 0 {
            break;
        }
        offset += 7;
    }
    Some((result, flags))
}

#[inline(always)]
pub fn decode_varint(mut read_byte: impl FnMut() -> Option<u8>) -> Option<u64> {
    let first = read_byte()?;
    if first < 0x80 {
        return Some(first as u64);
    }
    let mut result = (first & 0b1111111) as u64;
    let mut offset = 7u32;
    loop {
        let value = read_byte()?;
        result |= ((value & 0b1111111) as u64) << offset;
        if value & 0b10000000 == 0 {
            break;
        }
        offset += 7;
    }
    Some(result)
}

/// Decodes the varint that starts at the low end of `word`, as a mask and a
/// fold instead of one unpredictable branch per byte. Returns the value and the
/// number of bytes it occupied, or `None` when the word holds no terminator, so
/// that the caller falls back to the byte-at-a-time decoder.
#[inline(always)]
pub fn decode_varint_word(word: u64) -> Option<(u64, usize)> {
    let terminators = !word & CONTINUATION;
    if terminators == 0 {
        // Eight continuation bytes in a row: a varint this wide is rare enough
        // that the general decoder can have it.
        return None;
    }
    let size = (terminators.trailing_zeros() >> 3) as usize + 1;
    // Drop the bytes past the terminator and every continuation bit, then fold
    // the surviving seven-bit groups together, halving the gaps each round.
    let mut value = word & (u64::MAX >> (64 - (size << 3))) & !CONTINUATION;
    value = (value & 0x007F_007F_007F_007F) | ((value & 0x7F00_7F00_7F00_7F00) >> 1);
    value = (value & 0x0000_3FFF_0000_3FFF) | ((value & 0x3FFF_0000_3FFF_0000) >> 2);
    value = (value & 0x0000_0000_0FFF_FFFF) | ((value & 0x0FFF_FFFF_0000_0000) >> 4);
    Some((value, size))
}

/// Source of the bytes of one encoded record.
///
/// [`SliceVarintSource`] is the one worth reaching for: owning the bytes is
/// what lets it read a word at a time. The other two exist for the entry points
/// that can only hand over one byte, and fall back to the byte loops.
pub trait VarintSource {
    fn next_byte(&mut self) -> Option<u8>;

    #[inline(always)]
    fn next_varint(&mut self) -> Option<u64> {
        decode_varint(|| self.next_byte())
    }

    #[inline(always)]
    fn next_varint_flags<FlagsCount: typenum::Unsigned>(&mut self) -> Option<(u64, u8)> {
        decode_varint_flags::<_, FlagsCount>(|| self.next_byte())
    }
}

/// Reads from a buffer that already holds the whole record.
pub struct SliceVarintSource<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> SliceVarintSource<'a> {
    #[inline(always)]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    /// How many bytes have been consumed, so a caller can walk to the next
    /// record.
    #[inline(always)]
    pub fn position(&self) -> usize {
        self.position
    }

    #[inline(always)]
    pub fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }
}

impl VarintSource for SliceVarintSource<'_> {
    #[inline(always)]
    fn next_byte(&mut self) -> Option<u8> {
        let byte = *self.bytes.get(self.position)?;
        self.position += 1;
        Some(byte)
    }

    #[inline(always)]
    fn next_varint(&mut self) -> Option<u64> {
        let first = *self.bytes.get(self.position)?;
        if first < 0x80 {
            self.position += 1;
            return Some(first as u64);
        }
        if self.bytes.len() - self.position >= 8 {
            // SAFETY: eight bytes remain from `position`; the load is unaligned.
            let word = u64::from_le_bytes(unsafe {
                self.bytes
                    .as_ptr()
                    .add(self.position)
                    .cast::<[u8; 8]>()
                    .read_unaligned()
            });
            if let Some((value, size)) = decode_varint_word(word) {
                self.position += size;
                return Some(value);
            }
        }
        decode_varint(|| self.next_byte())
    }
}

/// Reads from a buffer whose end is not known.
pub struct PointerVarintSource {
    pointer: *const u8,
}

impl PointerVarintSource {
    /// # Safety
    /// A whole encoded record must start at `pointer`.
    #[inline(always)]
    pub unsafe fn new(pointer: *const u8) -> Self {
        Self { pointer }
    }

    #[inline(always)]
    pub fn pointer(&self) -> *const u8 {
        self.pointer
    }
}

impl VarintSource for PointerVarintSource {
    #[inline(always)]
    fn next_byte(&mut self) -> Option<u8> {
        // SAFETY: guaranteed by the caller of `new`.
        unsafe {
            let byte = *self.pointer;
            self.pointer = self.pointer.add(1);
            Some(byte)
        }
    }
}

/// Reads from a buffered stream, taking the look-ahead straight out of the
/// buffer the reader already keeps. This is the way to get the word-at-a-time
/// decode on a stream: a bare `Read` cannot be looked ahead of without
/// consuming, but `fill_buf` hands over the bytes without committing to them.
pub struct BufVarintSource<'a, R: std::io::BufRead> {
    reader: &'a mut R,
}

impl<'a, R: std::io::BufRead> BufVarintSource<'a, R> {
    #[inline(always)]
    pub fn new(reader: &'a mut R) -> Self {
        Self { reader }
    }
}

impl<R: std::io::BufRead> VarintSource for BufVarintSource<'_, R> {
    #[inline(always)]
    fn next_byte(&mut self) -> Option<u8> {
        let byte = *self.reader.fill_buf().ok()?.first()?;
        self.reader.consume(1);
        Some(byte)
    }

    #[inline(always)]
    fn next_varint(&mut self) -> Option<u64> {
        let buffer = self.reader.fill_buf().ok()?;
        let first = *buffer.first()?;
        if first < 0x80 {
            self.reader.consume(1);
            return Some(first as u64);
        }
        if buffer.len() >= 8 {
            // SAFETY: eight bytes are buffered; the load is unaligned.
            let word =
                u64::from_le_bytes(unsafe { buffer.as_ptr().cast::<[u8; 8]>().read_unaligned() });
            if let Some((value, size)) = decode_varint_word(word) {
                self.reader.consume(size);
                return Some(value);
            }
        }
        // A varint straddling the end of the buffer falls back to bytes, which
        // refill as they go. It happens once per buffer, not once per value.
        decode_varint(|| self.next_byte())
    }
}

/// Reads from a stream, one call per byte. Nothing here can look ahead, because
/// a record is only delimited by its own contents.
pub struct ReadVarintSource<'a, R: std::io::Read> {
    reader: &'a mut R,
}

impl<'a, R: std::io::Read> ReadVarintSource<'a, R> {
    #[inline(always)]
    pub fn new(reader: &'a mut R) -> Self {
        Self { reader }
    }
}

impl<R: std::io::Read> VarintSource for ReadVarintSource<'_, R> {
    #[inline(always)]
    fn next_byte(&mut self) -> Option<u8> {
        let mut byte = 0u8;
        self.reader
            .read_exact(std::slice::from_mut(&mut byte))
            .ok()?;
        Some(byte)
    }
}

#[cfg(test)]
#[path = "../../../dev/io/varint/tests.rs"]
mod tests;
