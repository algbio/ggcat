const MAX_BYTES: usize = 7;
const FLAGS_OFFSET: usize = 4;

#[inline(always)]
pub fn compute_memvarint_bytes_count(value: u64) -> usize {
    debug_assert!(value <= ((1 << (MAX_BYTES * 8)) - 1));
    (8 - value.leading_zeros() / 8) as usize
}

#[inline(always)]
pub fn encode_memvarint_flags_with_size<const WITH_FLAGS: bool>(
    bytes_count: usize,
    value: u64,
    flags: u8,
    write_fn: impl FnOnce(&[u8; 8], usize),
) {
    let encoded = (value << 8)
        | (bytes_count as u64)
        | if WITH_FLAGS {
            (flags << FLAGS_OFFSET) as u64
        } else {
            0
        };
    write_fn(&encoded.to_le_bytes(), bytes_count + 1)
}

/// Encodes a memory varint, with up to 4 bits for flags
#[inline(always)]
pub fn encode_memvarint_flags<const WITH_FLAGS: bool>(
    value: u64,
    flags: u8,
    write_fn: impl FnOnce(&[u8; 8], usize),
) {
    let size = compute_memvarint_bytes_count(value);
    encode_memvarint_flags_with_size::<WITH_FLAGS>(size, value, flags, write_fn);
}

#[inline(always)]
pub fn decode_memvarint_flags<const WITH_FLAGS: bool>(data: &[u8; 8]) -> (usize, (u64, u8)) {
    let control = data[0];
    let num_bytes = control & 0xF;
    let flags = if WITH_FLAGS {
        control >> FLAGS_OFFSET
    } else {
        0
    };

    let value = u64::from_le_bytes(*data) >> 8;
    let mask = (1u64 << (num_bytes * 8)) - 1;

    ((num_bytes + 1) as usize, (value & mask, flags))
}

#[cfg(test)]
#[path = "../../../../dev/io/memstorage/memvarint/tests.rs"]
mod tests;
