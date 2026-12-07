use super::*;
use config::ColorIndexType;
use parallel_processor::buckets::bucket_writer::BucketItemSerializer;

type Wide = CompressedReadsBucketDataSerializer<
    ColorIndexType,
    WithSecondBucket,
    WithMultiplicity,
    AssemblerMinimizerPosition,
    typenum::U2,
    NoAlignment,
>;

const MIN_SIZE: usize = 15;

fn sequence(seed: usize) -> Vec<u8> {
    let len = MIN_SIZE + (seed * 7) % 50;
    (0..len)
        .map(|i| b"ACGT"[(i * 31 + seed * 17 + (i >> 2)) % 4])
        .collect()
}

/// A record's record bytes say its length, bases, flags and minimizer position, and written
/// again with a second bucket, a multiplicity and colours they are what the serializer writes
/// for the whole record.
#[test]
fn record_bytes_rebuild_the_record() {
    let (mut whole, mut rebuilt) = (Wide::new(MIN_SIZE), Wide::new(MIN_SIZE));
    let (mut expected, mut written) = (Vec::new(), Vec::new());
    let mut record = Vec::new();
    for index in 0..200 {
        let seq = sequence(index);
        let (flags, second_bucket) = ((index % 4) as u8, (index % 7) as u8);
        let (multiplicity, minimizer_pos) = (1 + (index * 13 % 300) as u32, (index % 9) as u16);
        let color = (index * 5 % 11) as ColorIndexType;
        let element = CompressedReadsBucketData::new_with_multiplicity(
            &seq,
            flags,
            second_bucket,
            multiplicity,
            minimizer_pos,
        );
        whole.write_to(&element, &mut expected, &color, &());

        record.clear();
        rebuilt.write_record_bytes(&element, &mut record);
        let header = rebuilt.decode_record_header(&record);
        assert_eq!(header.record_byte_len, record.len(), "record {index}");
        assert_eq!(header.base_count, seq.len(), "record {index}");
        assert_eq!(header.flags, flags, "record {index}");
        assert_eq!(header.minimizer_pos, minimizer_pos, "record {index}");
        assert_eq!(
            header.record_byte_len - header.packed_bases_start_byte,
            seq.len().div_ceil(4)
        );
        assert_eq!(
            rebuilt.decode_record_len_bases_flags(&record),
            (header.record_byte_len, header.base_count, header.flags)
        );
        let bases = CompressedRead::new_offset(
            &record[header.packed_bases_start_byte..],
            0,
            header.base_count,
        );
        assert_eq!(bases.to_string().as_bytes(), &seq[..], "record {index}");

        let before = written.len();
        rebuilt.write_superkmer_from_record(
            second_bucket,
            multiplicity as u64,
            &record,
            &color,
            &(),
            &mut written,
        );
        assert!(written.len() - before <= Wide::max_serialized_size(seq.len(), &color));
    }
    assert_eq!(written, expected);
}
