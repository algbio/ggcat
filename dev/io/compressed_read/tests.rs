use std::{cmp::Ordering, io::Cursor};

use crate::{
    compressed_read::{ALIGNMENT_WORD_SIZE, CompressedRead, CompressedReadIndipendent},
    concurrent::temp_reads::creads_utils::{
        AssemblerMinimizerPosition, CompressedReadsBucketData, NoAlignment, ReadData,
    },
};

#[test]
fn test_compression() {
    let mut buffer = vec![];
    let bases = b"ACGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATG";
    CompressedRead::compress_from_plain(bases, |b| buffer.extend_from_slice(b));
    let read = CompressedRead::from_compressed_reads(&buffer, 0, bases.len());
    assert_eq!(read.to_string().as_bytes(), bases);
}

#[test]
fn test_rc_compression() {
    let mut buffer = vec![];
    let bases = b"ACGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATG";
    let expected_rc = b"CATGGTTAAACACGATCGGCATCGATGCTTAGCTACCGCGTACGT";

    // Compress the reverse complement
    CompressedRead::compress_from_plain_rc(bases, |b| buffer.extend_from_slice(b));
    let read = CompressedRead::from_compressed_reads(&buffer, 0, bases.len());

    // Verify the reverse complement
    assert_eq!(read.to_string(), std::str::from_utf8(expected_rc).unwrap());
}

#[test]
fn test_rc_compression_and_unpacking() {
    let mut buffer = vec![];
    let bases = b"ACGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATG";
    let expected_rc = b"CATGGTTAAACACGATCGGCATCGATGCTTAGCTACCGCGTACGT";

    // Compress the reverse complement
    CompressedRead::compress_from_plain_rc(bases, |b| buffer.extend_from_slice(b));
    let read = CompressedRead::from_compressed_reads(&buffer, 0, bases.len());

    // Unpack the reverse complement and verify
    let mut unpacked = vec![];
    read.write_unpacked_to_vec(&mut unpacked, false);
    assert_eq!(
        std::str::from_utf8(&unpacked).unwrap(),
        std::str::from_utf8(expected_rc).unwrap()
    );
}

#[test]
fn test_offset_read() {
    let mut buffer = vec![];
    let bases = b"ACGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATG";

    CompressedRead::compress_from_plain_rc(bases, |b| buffer.extend_from_slice(b));
    let before = CompressedRead::from_compressed_reads(&buffer, 0, bases.len()).to_string();

    for offset in 1..3 {
        let mut buffer = buffer.clone();
        buffer.reserve(ALIGNMENT_WORD_SIZE);
        CompressedRead::offset_read(offset, &mut buffer, bases.len());

        let final_val = CompressedRead::new_offset(&buffer, offset, bases.len()).to_string();

        if before != final_val {
            panic!(
                "Alignment mismatch: before = {}, after = {} required offset: {}",
                before, final_val, offset
            );
        }
    }
}

#[test]
fn test_suffix_difference_check() {
    let mut buffer = vec![];
    let bases1 = b"GAGCAAGTCCTTGCTCTCACTC";
    let bases2 = b"GAGCAAGTCCTG";

    let first = CompressedReadIndipendent::from_plain(bases1, &mut buffer);
    let second = CompressedReadIndipendent::from_plain(bases2, &mut buffer);
    buffer.reserve(ALIGNMENT_WORD_SIZE);

    let result = unsafe { first.get_centered_suffix_difference(&second, &buffer, 0, 0) };
    assert_eq!(result, (11, Ordering::Less))
}

// #[test]
// fn test_prefix_difference_check() {
//     let mut buffer = vec![];
//     let bases1 = b"ACGTACGCAGTAGCTAATCATCGATGCCGATCACGTACGCGGTAGCTAATCATCGATGCCGATC";
//     let bases2 = b"AAAAACGTACGCAGTAGCTAATCATCGATGCCGATCACGTACGCGGTAGCTAATCATCGATGCCGATC";

//     let first = CompressedReadIndipendent::from_plain(bases1, &mut buffer);
//     let second = CompressedReadIndipendent::from_plain(bases2, &mut buffer);
//     buffer.reserve(ALIGNMENT_WORD_SIZE);

//     let result = unsafe { first.get_centered_prefix_difference(&second, &buffer, 4, 8) };
//     assert_eq!(result, (usize::MAX, Ordering::Less))
// }

// #[test]
// fn test_unsafe_hash() {
//     let mut buffer = Vec::with_capacity(64 + 16);

//     let mut hashes1 = vec![];
//     for i in 0..64u8 {
//         buffer.push((i.wrapping_add(7)).wrapping_mul(117));
//         let hash = unsafe { get_hash_repr_aligned_overflow16(&buffer, buffer.len() * 4, 64) };
//         println!("Hash{}: {}", i, hash);
//         hashes1.push(hash);
//     }
//     buffer.fill(123);
//     buffer.clear();
//     for i in 0..64u8 {
//         buffer.push((i.wrapping_add(7)).wrapping_mul(117));
//         let hash = unsafe { get_hash_repr_aligned_overflow16(&buffer, buffer.len() * 4, 64) };
//         println!("Hash{}: {}", i, hash);
//         assert_eq!(hashes1[i as usize], hash);
//     }
// }

#[test]
fn test_unsafe_hash2() {
    let read1 = "CGATCATATCACCGGCAATGAGAATCCCATCCGGTCTGTACCG";
    let read2 = "ATTTGAGGAAACGTAAAATGAGAATCCATAAGGCAAAGGAAAA";
    let offset = 16;

    let mut buffer = Vec::with_capacity(64 + 16);

    CompressedRead::compress_from_plain(read1.as_bytes(), |b| buffer.extend_from_slice(b));

    let start2 = buffer.len();
    CompressedRead::compress_from_plain(read2.as_bytes(), |b| buffer.extend_from_slice(b));
    let compressed_read1 = CompressedRead::from_compressed_reads(&buffer, 0, read1.len());
    let compressed_read2 = CompressedRead::from_compressed_reads(&buffer, start2 * 4, read2.len());

    println!("CR1: {}", compressed_read1.sub_slice(16..27).to_string());
    println!("CR2: {}", compressed_read2.sub_slice(16..27).to_string());

    let (hash1, hash2) = unsafe {
        (
            compressed_read1
                .sub_slice(16..27)
                .compute_hash_aligned_overflow16(),
            compressed_read2
                .sub_slice(16..27)
                .compute_hash_aligned_overflow16(),
        )
    };

    println!("CR1H: {}", hash1);
    println!("CR2H: {}", hash2);

    assert_eq!(hash1, hash2);
}

#[test]
fn test_read_copy_to_buffer() {
    fn rc_string(input: &str) -> String {
        input
            .chars()
            .rev()
            .map(|c| match c {
                'A' => 'T',
                'T' => 'A',
                'C' => 'G',
                'G' => 'C',
                _ => c,
            })
            .collect()
    }

    for rc in [false, true] {
        for s in 0..17 {
            let mut bases1 = b"GCGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATG".to_vec();
            let mut bases2 = b"GCGTACGCGGTAGCTAAGCATCGATGCCGATCGTGTTTAACCATC".to_vec();

            for i in 0..17 {
                println!("Iteration {} with start offset: {} rc: {}", i, s, rc);
                let mut buffer = vec![];
                let mut buffer2 = vec![];
                CompressedRead::compress_from_plain(&bases1, |b| buffer.extend_from_slice(b));
                CompressedRead::compress_from_plain(&bases2, |b| buffer2.extend_from_slice(b));
                let read = CompressedRead::from_compressed_reads(&buffer, 0, bases1.len());
                let read2 = CompressedRead::from_compressed_reads(&buffer2, 0, bases2.len());

                println!(
                    "Bases: {} Bases2: {}",
                    std::str::from_utf8(&bases1).unwrap(),
                    std::str::from_utf8(&bases2).unwrap()
                );

                if rc {
                    println!(
                        "BaseR: {} BaseR2: {}",
                        rc_string(std::str::from_utf8(&bases1).unwrap()),
                        rc_string(std::str::from_utf8(&bases2).unwrap())
                    );
                }

                let mut test_buf1 = vec![];
                if rc {
                    read.sub_slice(s..(bases1.len() - 1))
                        .copy_to_buffer_rc(&mut test_buf1);
                } else {
                    read.sub_slice(s..(bases1.len() - 1))
                        .copy_to_buffer(&mut test_buf1);
                }

                let mut test_buf2 = vec![];
                if rc {
                    read2
                        .sub_slice(s..(bases1.len() - 1))
                        .copy_to_buffer_rc(&mut test_buf2);
                } else {
                    read2
                        .sub_slice(s..(bases1.len() - 1))
                        .copy_to_buffer(&mut test_buf2);
                }

                assert_eq!(
                    read.sub_slice(s..(bases1.len() - 1)).to_string(),
                    read2.sub_slice(s..(bases2.len() - 1)).to_string()
                );

                let read_c =
                    CompressedRead::from_compressed_reads(&test_buf1, 0, bases1.len() - 1 - s);
                let read_c2 =
                    CompressedRead::from_compressed_reads(&test_buf2, 0, bases2.len() - 1 - s);

                if rc {
                    assert_eq!(
                        read_c.to_string(),
                        rc_string(&read.sub_slice(s..(bases1.len() - 1)).to_string()),
                        "First byte: {:08b}",
                        read.get_packed_slice()[0]
                    );
                } else {
                    assert_eq!(
                        read_c.to_string(),
                        read.sub_slice(s..(bases1.len() - 1)).to_string()
                    );
                }
                if rc {
                    assert_eq!(
                        read_c.to_string(),
                        rc_string(&read2.sub_slice(s..(bases1.len() - 1)).to_string())
                    );
                } else {
                    assert_eq!(
                        read_c.to_string(),
                        read2.sub_slice(s..(bases1.len() - 1)).to_string()
                    );
                }
                assert_eq!(read_c.to_string(), read_c2.to_string());

                println!(" Left: {}", read_c.to_string());
                println!("Right: {}", read_c2.to_string());

                assert_eq!(
                    test_buf1,
                    test_buf2,
                    "Last binary repr: {:08b} vs {:08b}",
                    test_buf1.last().unwrap(),
                    test_buf2.last().unwrap()
                );

                bases1.insert(bases1.len() - 1, b'T');
                bases2.insert(bases2.len() - 1, b'T');
            }
        }
    }
}

#[test]
#[ignore]
fn check_read_deserialization() {
    // Error while encoding 100066 27/5! MM: ggcat_io::concurrent::temp_reads::creads_utils::AssemblerMinimizerPosition
    // FC: typenum::uint::UInt<typenum::uint::UInt<typenum::uint::UTerm, typenum::bit::B1>, typenum::bit::B0>
    // read_size: 99 read:  flags: 3 minimi_pos: 80 iwd: false mult: 1

    let plain = b"CAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAGACAAACAG";
    let mut tmp_buf = vec![];
    CompressedRead::compress_from_plain(plain, |b| tmp_buf.extend_from_slice(b));
    let read = unsafe { CompressedReadIndipendent::from_start_buffer_position(0, plain.len()) };
    let read = read.as_reference(&tmp_buf);

    assert_eq!(read.to_string().as_bytes(), plain);

    let element = CompressedReadsBucketData {
        read: ReadData::Packed(read),
        multiplicity: 1,
        minimizer_pos: 80,
        extra_bucket: 0,
        flags: 3,
    };
    let mut tbuffer = vec![];

    {
        let is_rc = matches!(element.read, ReadData::PackedRc(_));
        CompressedRead::encode_length::<AssemblerMinimizerPosition, typenum::U2>(
            &mut tbuffer,
            read.size,
            27,
            element.minimizer_pos,
            5,
            element.flags,
        );

        if is_rc {
            read.copy_to_buffer_rc(&mut tbuffer);
        } else {
            read.copy_to_buffer(&mut tbuffer);
        }
    }

    let input = std::fs::read("/tmp/error100066.dat").unwrap();
    assert_eq!(tbuffer, input);
    let mut tmp_buffer = vec![];
    println!("Input len: {}", input.len());
    let decompressed = CompressedRead::read_from_stream::<
        _,
        crate::concurrent::temp_reads::creads_utils::AssemblerMinimizerPosition,
        typenum::U2,
        NoAlignment,
    >(&mut tmp_buffer, &mut Cursor::new(&input), 27, 5);
    assert!(decompressed.is_some());
}

#[test]
fn simd_reads_convert_without_changing_their_bases() {
    // T G C A G T A C, four per byte.
    let data = [2 | 3 << 2 | 1 << 4, 3 | 2 << 2 | 1 << 6];
    let simd = simd_accel::compressed_read::SimdCompressedRead::new(&data, 1, 6);
    let read: CompressedRead = simd.into();
    assert_eq!(read.to_string(), "GCAGTA");
    assert_eq!(read.to_string(), format!("{simd:?}"));
    assert_eq!((read.start, read.get_length()), (1, 6));
}
