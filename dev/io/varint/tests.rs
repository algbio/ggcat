use super::*;
use byteorder::ReadBytesExt;
use std::io::{Cursor, Write};

/// The encoder before the word fast paths, kept as the definition of the
/// on-disk format: the new one has to agree with it byte for byte, or every
/// bucket already on disk becomes unreadable.
fn reference_encode(mut value: u64) -> Vec<u8> {
    let mut bytes = [0u8; VARINT_MAX_SIZE];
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
    bytes[..index].to_vec()
}

fn reference_decode(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut result = 0;
    let mut offset = 0u32;
    let mut index = 0;
    loop {
        let value = *bytes.get(index)?;
        index += 1;
        let next = (value & 0b10000000) != 0;
        result |= ((value & 0b1111111) as u64) << offset;
        if !next {
            break;
        }
        offset += 7;
    }
    Some((result, index))
}

/// Values chosen to land on every varint length and on both sides of each
/// boundary, plus a spread of arbitrary ones.
fn corpus() -> Vec<u64> {
    let mut values = vec![0, 1, 127, 128, u64::MAX];
    for shift in 0..64 {
        let base = 1u64 << shift;
        values.extend([base - 1, base, base + 1]);
    }
    let mut state = 0x243F_6A88_85A3_08D3u64;
    for _ in 0..20000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        values.push(state);
        values.push(state >> (state % 64));
    }
    values
}

/// The buffer targeted encoder is a second implementation of the same
/// format, so it has to agree with the reference byte for byte too.
#[test]
fn vec_encoder_matches_the_reference() {
    for value in corpus() {
        let mut encoded = Vec::new();
        encode_varint_to_vec(&mut encoded, value);
        assert_eq!(encoded, reference_encode(value), "value {value:#x}");
    }
    // Appending must not disturb what is already in the buffer.
    let mut appended = vec![0xAA, 0xBB];
    encode_varint_to_vec(&mut appended, 300);
    assert_eq!(&appended[..2], &[0xAA, 0xBB]);
    assert_eq!(&appended[2..], &reference_encode(300)[..]);
}

#[test]
fn encoding_matches_the_on_disk_format_exactly() {
    for value in corpus() {
        let mut encoded = Vec::new();
        encode_varint(|b| encoded.extend_from_slice(b), value);
        assert_eq!(encoded, reference_encode(value), "value {value:#x}");
        assert!(encoded.len() <= VARINT_MAX_SIZE);
    }
}

#[test]
fn every_decoder_agrees_with_the_reference() {
    for value in corpus() {
        let encoded = reference_encode(value);
        let Some((expected, length)) = reference_decode(&encoded) else {
            continue;
        };

        let mut cursor = Cursor::new(&encoded);
        assert_eq!(
            decode_varint(|| cursor.read_u8().ok()),
            Some(expected),
            "value {value:#x}"
        );

        // Once with the eight byte look-ahead available, once without, so
        // both the word path and the fallback are covered.
        for padding in [16, 0] {
            let mut padded = encoded.clone();
            padded.resize(encoded.len() + padding, 0xAA);
            let mut source = SliceVarintSource::new(&padded);
            assert_eq!(source.next_varint(), Some(expected), "value {value:#x}");
            assert_eq!(source.position(), length, "value {value:#x}");
        }

        let mut source = unsafe { PointerVarintSource::new(encoded.as_ptr()) };
        assert_eq!(source.next_varint(), Some(expected), "value {value:#x}");

        let mut stream = encoded.as_slice();
        let mut source = ReadVarintSource::new(&mut stream);
        assert_eq!(source.next_varint(), Some(expected), "value {value:#x}");

        // Buffered, both with the whole value in the buffer and with the
        // buffer cut short so the byte fallback has to refill.
        for capacity in [16, 1] {
            let mut buffered = std::io::BufReader::with_capacity(capacity, encoded.as_slice());
            let mut source = BufVarintSource::new(&mut buffered);
            assert_eq!(source.next_varint(), Some(expected), "value {value:#x}");
            assert_eq!(
                std::io::BufRead::fill_buf(&mut buffered).unwrap().len(),
                0,
                "value {value:#x} left bytes unconsumed at capacity {capacity}"
            );
        }
    }
}

#[test]
fn truncated_input_is_rejected_rather_than_read_past() {
    // A lone continuation byte has no terminator in either decoder.
    assert_eq!(decode_varint(|| None), None);
    let mut source = SliceVarintSource::new(&[0x80]);
    assert_eq!(source.next_varint(), None);
    let mut source = SliceVarintSource::new(&[0x80; 7]);
    assert_eq!(source.next_varint(), None);
    let mut source = SliceVarintSource::new(&[0x80; 9]);
    assert_eq!(source.next_varint(), None);
    let mut empty = &[][..];
    let mut source = ReadVarintSource::new(&mut empty);
    assert_eq!(source.next_varint(), None);
    let mut buffered = std::io::BufReader::new(&[0x80u8; 3][..]);
    let mut source = BufVarintSource::new(&mut buffered);
    assert_eq!(source.next_varint(), None);
}

#[test]
fn varints() {
    let mut result: Vec<u8> = vec![];

    for i in 0..100000 {
        result.clear();
        encode_varint(|b| result.write_all(b), i).unwrap();
        let mut cursor = Cursor::new(&result);
        assert_eq!(
            i,
            decode_varint(|| Some(cursor.read_u8().unwrap())).unwrap()
        );
    }
}

#[test]
fn varints_flags() {
    let mut result: Vec<u8> = vec![];

    for i in 0..100000 {
        result.clear();
        encode_varint_flags::<_, _, typenum::U2>(|b| result.write_all(b), i, (i % 4) as u8)
            .unwrap();
        let mut cursor = Cursor::new(&result);
        assert_eq!(
            (i, (i % 4) as u8),
            decode_varint_flags::<_, typenum::U2>(|| Some(cursor.read_u8().unwrap())).unwrap()
        );
    }
}

/// The flags encoder has the same obligation to the on-disk format as the
/// plain one, for every flag width the codebase uses.
#[test]
fn flag_encoding_round_trips_at_every_width() {
    fn check<FlagsCount: typenum::Unsigned>(value: u64, flags: u8) {
        let flags = flags & ((1u16 << FlagsCount::to_usize()) - 1) as u8;
        let mut encoded = Vec::new();
        encode_varint_flags::<_, _, FlagsCount>(|b| encoded.extend_from_slice(b), value, flags);
        assert!(encoded.len() <= VARINT_FLAGS_MAX_SIZE);
        let mut cursor = Cursor::new(&encoded);
        assert_eq!(
            decode_varint_flags::<_, FlagsCount>(|| cursor.read_u8().ok()),
            Some((value, flags)),
            "value {value:#x} flags {flags}"
        );
    }
    for value in corpus().into_iter().filter(|v| *v < 1 << 56) {
        check::<typenum::U0>(value, 0);
        check::<typenum::U1>(value, 1);
        check::<typenum::U2>(value, 3);
        check::<typenum::U3>(value, 5);
    }
}
