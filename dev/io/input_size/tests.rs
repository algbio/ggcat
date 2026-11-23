use super::*;
use std::io::{Cursor, Write};

fn inspect(bytes: &[u8], format: &str) -> Option<u64> {
    let mut reader = MetadataReader::new(Cursor::new(bytes), bytes.len() as u64);
    match format {
        "xz" => xz_size(&mut reader),
        "gz" => gzip_size(&mut reader),
        "lz4" => framed_size(&mut reader, true).map(|size| size.total),
        "zst" => framed_size(&mut reader, false).map(|size| size.total),
        _ => unreachable!(),
    }
}
fn compress(bytes: &[u8], format: &str, record_size: bool) -> Vec<u8> {
    match format {
        "xz" => {
            let mut encoder = liblzma::write::XzEncoder::new(Vec::new(), 1);
            encoder.write_all(bytes).unwrap();
            encoder.finish().unwrap()
        }
        "gz" => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(bytes).unwrap();
            encoder.finish().unwrap()
        }
        "lz4" => {
            let mut builder = lz4::EncoderBuilder::new();
            if record_size {
                builder.content_size(bytes.len() as u64);
            }
            let mut encoder = builder.build(Vec::new()).unwrap();
            encoder.write_all(bytes).unwrap();
            encoder.finish().0
        }
        "zst" => {
            let mut encoder = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
            if record_size {
                encoder
                    .set_pledged_src_size(Some(bytes.len() as u64))
                    .unwrap();
            }
            encoder.write_all(bytes).unwrap();
            encoder.finish().unwrap()
        }
        _ => unreachable!(),
    }
}

fn files(count: usize, stored: u64) -> Vec<InputFile> {
    (0..count)
        .map(|index| InputFile {
            index,
            path: format!("input-{index}.gz").into(),
            stored,
        })
        .collect()
}

#[test]
fn group_sampling_uses_ten_percent_or_128_mib() {
    for (count, stored, expected_quota) in [(10, 100, 100), (2, 1 << 30, FORMAT_SAMPLE_LIMIT)] {
        let mut inputs = files(count, stored);
        let mut inspected = 0;
        let ratio = sample_group(&mut inputs, |file, metadata_left| {
            inspected += 1;
            *metadata_left -= 14;
            Ok(file.stored * 8)
        })
        .unwrap();
        assert_eq!(ratio.stored, expected_quota);
        assert_eq!(ratio.files, 1);
        assert_eq!(inspected, 1);
        assert_eq!(ratio.metadata_bytes, 14);
        assert_eq!(
            ratio.apply(stored * count as u64),
            stored * count as u64 * 8
        );
    }
}

#[test]
fn group_ratio_aggregates_samples_and_preserves_input_order_independence() {
    let mut inputs = files(20, 5);
    let mut observed = Vec::new();
    let ratio = sample_group(&mut inputs, |file, _| {
        observed.push(file.index);
        Ok(if observed.len() == 1 { 5 } else { 50 })
    })
    .unwrap();
    assert_eq!(ratio.stored, 10);
    assert_eq!(ratio.decoded, 55);
    assert_eq!(ratio.apply(100), 550);
    let mut reversed = files(20, 5);
    reversed.reverse();
    let mut again = Vec::new();
    sample_group(&mut reversed, |file, _| {
        again.push(file.index);
        Ok(5)
    })
    .unwrap();
    assert_eq!(observed, again);
    let ratio = sample_group(&mut files(10, 0), |_, _| panic!("empty input sampled")).unwrap();
    assert_eq!(ratio.apply(0), 0);
}

#[test]
fn compression_groups_include_aliases() {
    for (left, right) in [
        ("fa.gz", "input.tgz"),
        ("fa.xz", "input.txz"),
        ("fa.bz2", "input.tbz2"),
        ("fa.zst", "tar.zstd"),
        ("fa.zst", "input.tzst"),
        ("fa.lz4", "input.tlz4"),
    ] {
        assert_eq!(codec_of(Path::new(left)), codec_of(Path::new(right)));
    }
    assert_ne!(codec_of(Path::new("a.gz")), codec_of(Path::new("a.xz")));
    assert_eq!(codec_of(Path::new("a.tar")), Codec::Plain);
}

#[test]
fn grouped_blocks_apply_separate_ratios_to_full_input_sizes() {
    let directory = std::env::temp_dir().join(format!("ggcat-group-size-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut blocks = Vec::new();
    let mut expected = Vec::new();
    for (format, suffix, size) in [
        ("gz", "gz", 30_000),
        ("xz", "xz", 60_000),
        ("lz4", "lz4", 80_000),
        ("zst", "zst", 100_000),
    ] {
        let bytes = compress(&vec![b'A'; size], format, true);
        for index in 0..10 {
            let path = directory.join(format!("input-{index}.tar.{suffix}"));
            std::fs::write(&path, &bytes).unwrap();
            blocks.push(GeneralSequenceBlockData::FILE((path, None)));
            expected.push(size as u64);
        }
    }
    let plain = directory.join("plain.fa");
    std::fs::write(&plain, b">read\nACGT\n").unwrap();
    blocks.push(GeneralSequenceBlockData::FILE((plain, None)));
    expected.push(11);
    assert_eq!(estimate_blocks(&blocks).unwrap(), expected);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn full_sizes_from_real_compressors() {
    for size in [0, 1, 256, 300_000] {
        let contents = vec![b'A'; size];
        for format in ["xz", "gz", "lz4", "zst"] {
            let bytes = compress(&contents, format, true);
            assert_eq!(
                inspect(&bytes, format),
                Some(size as u64),
                "{format}, {size}"
            );
        }
    }
}
#[test]
fn concatenated_streams_and_padding() {
    for format in ["xz", "lz4", "zst"] {
        let mut bytes = compress(&vec![b'A'; 20_000], format, true);
        if format == "xz" {
            bytes.extend([0; 16]);
        } else {
            // Shared LZ4/Zstandard skippable-frame format.
            bytes.extend(0x184d2a50u32.to_le_bytes());
            bytes.extend(7u32.to_le_bytes());
            bytes.extend(b"ignored");
        }
        bytes.extend(compress(&vec![b'C'; 40_000], format, true));
        if format == "xz" {
            bytes.extend([0; 8]);
        }
        assert_eq!(inspect(&bytes, format), Some(60_000), "{format}");
    }
}
#[test]
fn missing_frame_sizes_use_block_estimates() {
    for format in ["lz4", "zst"] {
        let bytes = compress(&vec![b'A'; 300_000], format, false);
        let estimate = inspect(&bytes, format).unwrap();
        assert!(estimate > 0 && estimate <= 300_000, "{format}: {estimate}");
    }
    // A zstd RLE block stores just one byte, but declares the decoded size.
    let mut bytes = 0xfd2fb528u32.to_le_bytes().to_vec();
    bytes.extend([0, 0]); // no content size, window descriptor
    bytes.extend(&((100u32 << 3) | 3).to_le_bytes()[..3]);
    bytes.push(b'A');
    assert_eq!(inspect(&bytes, "zst"), Some(100));
}

// A sparse, guarded file model: any read into a compressed payload panics.
struct MetadataOnly {
    length: u64,
    offset: u64,
    regions: Vec<(u64, Vec<u8>)>,
    bytes_read: usize,
}
impl Read for MetadataOnly {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let (start, bytes) = self
            .regions
            .iter()
            .find(|(start, bytes)| {
                self.offset >= *start && self.offset < start + bytes.len() as u64
            })
            .expect("estimation attempted to read payload");
        let index = (self.offset - start) as usize;
        let count = buffer.len().min(bytes.len() - index);
        buffer[..count].copy_from_slice(&bytes[index..index + count]);
        self.offset += count as u64;
        self.bytes_read += count;
        Ok(count)
    }
}
impl Seek for MetadataOnly {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        let SeekFrom::Start(offset) = pos else {
            panic!("unexpected seek");
        };
        assert!(offset <= self.length);
        self.offset = offset;
        Ok(offset)
    }
}
fn encode_vli(mut value: u64, bytes: &mut Vec<u8>) {
    while value >= 128 {
        bytes.push(value as u8 | 128);
        value >>= 7;
    }
    bytes.push(value as u8);
}
#[test]
fn xz_multiple_blocks_above_4gib_without_reading_payloads() {
    let header = compress(b"", "xz", true)[..12].to_vec();
    let unpadded = [1024u64, 2048];
    let sizes = [(1u64 << 32) + 19, (1u64 << 33) + 7];
    let mut index = vec![0, 2];
    for (stored, decoded) in unpadded.into_iter().zip(sizes) {
        encode_vli(stored, &mut index);
        encode_vli(decoded, &mut index);
    }
    while index.len() % 4 != 0 {
        index.push(0);
    }
    index.extend(crc32fast::hash(&index).to_le_bytes());
    let mut footer = ((index.len() as u32 / 4) - 1).to_le_bytes().to_vec();
    footer.extend(&header[6..8]);
    let mut tail = crc32fast::hash(&footer).to_le_bytes().to_vec();
    tail.extend(footer);
    tail.extend(b"YZ");
    let index_start = 12 + unpadded.iter().sum::<u64>();
    let length = index_start + index.len() as u64 + 12;
    let source = MetadataOnly {
        length,
        offset: 0,
        bytes_read: 0,
        regions: vec![(0, header), (index_start, index), (length - 12, tail)],
    };
    let mut reader = MetadataReader::new(source, length);
    assert_eq!(xz_size(&mut reader), Some(sizes.iter().sum()));
    assert!(reader.source.bytes_read < 100);
}
#[test]
fn gzip_wrap_estimation_reads_only_header_and_isize() {
    let length = 3u64 << 30;
    let source = MetadataOnly {
        length,
        offset: 0,
        bytes_read: 0,
        regions: vec![
            (0, vec![31, 139, 8, 0, 0, 0, 0, 0, 0, 0]),
            (length - 4, 123u32.to_le_bytes().to_vec()),
        ],
    };
    let mut reader = MetadataReader::new(source, length);
    let size = gzip_size(&mut reader).unwrap();
    assert!(size >= length);
    assert_eq!(size % (1 << 32), 123);
    assert_eq!(reader.source.bytes_read, 14);
    assert_eq!(unwrap_gzip_size(20, 0), 0);
    assert_eq!(unwrap_gzip_size(1024, 1000), 1000);
    let mut concatenated = compress(&vec![b'A'; 10_000], "gz", true);
    concatenated.extend(compress(b"", "gz", true));
    assert_eq!(
        inspect(&concatenated, "gz"),
        Some(concatenated.len() as u64 * EXPANSION_RATIO)
    );
}
#[test]
fn framed_payloads_are_only_seeked_over() {
    let length = 1_000_030;
    let mut header = 0x184d2204u32.to_le_bytes().to_vec();
    header.extend([0x68, 0x70]);
    header.extend((1u64 << 34).to_le_bytes());
    header.push(0);
    header.extend(1_000_000u32.to_le_bytes());
    let source = MetadataOnly {
        length: length - 7,
        offset: 0,
        bytes_read: 0,
        regions: vec![(0, header), (1_000_019, vec![0; 4])],
    };
    let mut reader = MetadataReader::new(source, length - 7);
    let size = framed_size(&mut reader, true).unwrap();
    assert_eq!((size.total, size.recorded), (1 << 34, true));
    assert!(reader.source.bytes_read < 30);

    let mut header = 0xfd2fb528u32.to_le_bytes().to_vec();
    header.push(0xa0); // single segment, four-byte content size
    header.extend(131_072u32.to_le_bytes());
    header.extend(&(65_536u32 << 3).to_le_bytes()[..3]);
    let second = ((65_536u32 << 3) | 1).to_le_bytes()[..3].to_vec();
    let length = 131_087;
    let source = MetadataOnly {
        length,
        offset: 0,
        bytes_read: 0,
        regions: vec![(0, header), (65_548, second)],
    };
    let mut reader = MetadataReader::new(source, length);
    let size = framed_size(&mut reader, false).unwrap();
    assert_eq!((size.total, size.recorded), (131_072, true));
    assert_eq!(reader.source.bytes_read, 15);
}
#[test]
fn malformed_and_excessive_metadata_fall_back() {
    for format in ["xz", "gz", "lz4", "zst"] {
        assert!(inspect(b"not compressed", format).is_none());
        let mut bytes = compress(&vec![b'A'; 1000], format, true);
        if format == "gz" {
            bytes.truncate(5);
        } else {
            bytes.truncate(bytes.len() - 3);
        }
        assert!(inspect(&bytes, format).is_none(), "{format}");
    }
    let bytes = compress(b"data", "xz", true);
    let mut reader = MetadataReader::new(Cursor::new(&bytes), bytes.len() as u64);
    reader.bytes_left = 10;
    assert!(xz_size(&mut reader).is_none());
    let bytes = compress(b"data", "lz4", true);
    let mut reader = MetadataReader::new(Cursor::new(&bytes), bytes.len() as u64);
    reader.reads_left = 1;
    assert!(framed_size(&mut reader, true).is_none());
}
#[test]
fn file_estimates_include_all_tar_bytes_and_aliases() {
    let directory = std::env::temp_dir().join(format!("ggcat-input-size-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let mut builder = tar::Builder::new(Vec::new());
    let contents = vec![b'x'; 30_000];
    let mut header = tar::Header::new_gnu();
    header.set_size(contents.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, "ignored.txt", contents.as_slice())
        .unwrap();
    let tar = builder.into_inner().unwrap();
    for (suffix, format) in [
        ("tar", ""),
        ("txz", "xz"),
        ("tgz", "gz"),
        ("tar.lz4", "lz4"),
        ("tar.zstd", "zst"),
        ("fa.xz", "xz"),
    ] {
        let bytes = if format.is_empty() {
            tar.clone()
        } else {
            compress(&tar, format, true)
        };
        let path = directory.join(format!("input.{suffix}"));
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(estimate(&path).unwrap(), tar.len() as u64, "{suffix}");
    }
    for suffix in ["bz2", "tbz2", "xz", "gz", "lz4", "zst"] {
        let path = directory.join(format!("invalid.{suffix}"));
        std::fs::write(&path, b"invalid").unwrap();
        assert_eq!(estimate(&path).unwrap(), 28);
    }
    std::fs::remove_dir_all(directory).unwrap();
}
