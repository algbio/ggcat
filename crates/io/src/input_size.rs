//! Estimate the entire decoded input stream, never its FASTA/FASTQ fraction.
//! Only compression metadata is read: payloads are skipped with seeks.
//! Codecs are told apart by name as the binary reader does, short tar names included.
use crate::binary_reader::{Codec, codec_of};
use crate::sequences_stream::general::GeneralSequenceBlockData;
use anyhow::Context;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

// Missing sizes (notably bzip2 and streaming encoders) need a heuristic.
const EXPANSION_RATIO: u64 = 4;
const METADATA_BUDGET: usize = 8 * 1024 * 1024;
const READ_BUDGET: usize = 65_536;

const FORMAT_SAMPLE_LIMIT: u64 = 128 * 1024 * 1024;

struct InputFile {
    index: usize,
    path: std::path::PathBuf,
    stored: u64,
}

/// Estimate each compression group once, then reuse the per-input results.
pub fn estimate_blocks(blocks: &[GeneralSequenceBlockData]) -> anyhow::Result<Vec<u64>> {
    let mut sizes = vec![0; blocks.len()];
    let mut groups = std::collections::BTreeMap::<Codec, Vec<InputFile>>::new();
    for (index, block) in blocks.iter().enumerate() {
        let path = match block {
            GeneralSequenceBlockData::FILE((path, _)) => path.clone(),
            GeneralSequenceBlockData::Dynamic(_) => {
                sizes[index] = block.estimated_bases_count()?;
                continue;
            }
        };
        let metadata = std::fs::metadata(&path)
            .with_context(|| format!("Cannot read input metadata: {}", path.display()))?;
        let stored = metadata.len();
        match codec_of(&path) {
            Codec::Plain => sizes[index] = stored,
            _ if !metadata.is_file() => sizes[index] = stored.saturating_mul(EXPANSION_RATIO),
            format => groups.entry(format).or_default().push(InputFile {
                index,
                path,
                stored,
            }),
        }
    }
    for (format, mut files) in groups {
        if files.len() == 1 {
            let file = &files[0];
            let mut budget = METADATA_BUDGET;
            sizes[file.index] = inspect_file(&file.path, file.stored, format, &mut budget)?;
            continue;
        }
        let ratio = sample_group(&mut files, |file, budget| {
            inspect_file(&file.path, file.stored, format, budget)
        })?;
        for file in &files {
            sizes[file.index] = ratio.apply(file.stored);
        }
        ggcat_logging::info!(
            "Input size estimation {:?}: sampled {}/{} files, {} compressed bytes represented, {} metadata bytes read, ratio {:.3}",
            format,
            ratio.files,
            files.len(),
            ratio.stored,
            ratio.metadata_bytes,
            if ratio.stored == 0 {
                EXPANSION_RATIO as f64
            } else {
                ratio.decoded as f64 / ratio.stored as f64
            }
        );
    }
    Ok(sizes)
}

struct SampleRatio {
    stored: u64,
    decoded: u128,
    files: usize,
    metadata_bytes: usize,
}
impl SampleRatio {
    fn apply(&self, size: u64) -> u64 {
        if self.stored == 0 {
            return size.saturating_mul(EXPANSION_RATIO);
        }
        ((size as u128)
            .saturating_mul(self.decoded)
            .div_ceil(self.stored as u128))
        .min(u64::MAX as u128) as u64
    }
}

fn sample_group(
    files: &mut [InputFile],
    mut inspect: impl FnMut(&InputFile, &mut usize) -> anyhow::Result<u64>,
) -> anyhow::Result<SampleRatio> {
    use std::hash::{Hash, Hasher};
    // Stable pseudo-random order avoids always selecting the first input batch.
    files.sort_by_cached_key(|file| {
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        file.path.hash(&mut hash);
        hash.finish()
    });
    let total = files
        .iter()
        .fold(0u64, |total, file| total.saturating_add(file.stored));
    let budget = total.div_ceil(10).min(FORMAT_SAMPLE_LIMIT);
    let mut metadata_left = budget as usize;
    let mut ratio = SampleRatio {
        stored: 0,
        decoded: 0,
        files: 0,
        metadata_bytes: 0,
    };
    for file in files {
        let weight = file.stored.min(budget - ratio.stored);
        if weight == 0 {
            continue;
        }
        let decoded = inspect(file, &mut metadata_left)?;
        // Metadata gives the whole-file ratio. Weight the final sampled file only
        // by the remaining quota: sampling never needs to read its payload.
        ratio.decoded += decoded as u128 * weight as u128 / file.stored as u128;
        ratio.stored += weight;
        ratio.files += 1;
        if ratio.stored == budget {
            break;
        }
    }
    ratio.metadata_bytes = budget as usize - metadata_left;
    Ok(ratio)
}

pub fn estimate(path: &Path) -> anyhow::Result<u64> {
    let metadata = std::fs::metadata(path)?;
    let length = metadata.len();
    let format = codec_of(path);
    if format == Codec::Plain {
        return Ok(length);
    }
    if !metadata.is_file() {
        return Ok(length.saturating_mul(EXPANSION_RATIO));
    }
    let mut budget = METADATA_BUDGET;
    inspect_file(path, length, format, &mut budget)
}

/// How many times its size `path` decompresses to, if its metadata records how much: always for
/// xz, for zstd and lz4 when every frame header has its content size, and for gzip when the
/// size in its trailer is plausibly the whole file's. None where it could only be estimated.
pub(crate) fn recorded_ratio(path: &Path) -> Option<f64> {
    let metadata = std::fs::metadata(path).ok()?;
    let length = metadata.len();
    if !metadata.is_file() || length == 0 {
        return None;
    }
    let mut reader = MetadataReader::new(File::open(path).ok()?, length);
    let decoded = match codec_of(path) {
        Codec::Gzip => {
            gzip_trailer_size(&mut reader).and_then(|size| whole_gzip_size(length, size))
        }
        Codec::Xz => xz_size(&mut reader),
        Codec::Lz4 => recorded_framed_size(framed_size(&mut reader, true)?),
        Codec::Zstd => recorded_framed_size(framed_size(&mut reader, false)?),
        Codec::Bzip2 | Codec::Plain => None,
    }?;
    Some(decoded as f64 / length as f64)
}

fn inspect_file(
    path: &Path,
    length: u64,
    format: Codec,
    budget: &mut usize,
) -> anyhow::Result<u64> {
    let fallback = length.saturating_mul(EXPANSION_RATIO);
    if format == Codec::Bzip2 || *budget == 0 {
        return Ok(fallback);
    }
    let file =
        File::open(path).with_context(|| format!("Cannot inspect input: {}", path.display()))?;
    let mut reader = MetadataReader::new(file, length);
    let allowance = (*budget).min(METADATA_BUDGET);
    reader.bytes_left = allowance;
    let result = match format {
        Codec::Gzip => gzip_size(&mut reader),
        Codec::Xz => xz_size(&mut reader),
        Codec::Lz4 => framed_size(&mut reader, true).map(|size| size.total),
        Codec::Zstd => framed_size(&mut reader, false).map(|size| size.total),
        Codec::Bzip2 | Codec::Plain => unreachable!(),
    };
    *budget -= allowance - reader.bytes_left;
    Ok(result.unwrap_or(fallback))
}

struct MetadataReader<R> {
    source: R,
    length: u64,
    bytes_left: usize,
    reads_left: usize,
}
impl<R: Read + Seek> MetadataReader<R> {
    fn new(source: R, length: u64) -> Self {
        Self {
            source,
            length,
            bytes_left: METADATA_BUDGET,
            reads_left: READ_BUDGET,
        }
    }
    fn read(&mut self, offset: u64, length: usize) -> Option<Vec<u8>> {
        if offset.checked_add(length as u64)? > self.length {
            return None;
        }
        self.bytes_left = self.bytes_left.checked_sub(length)?;
        self.reads_left = self.reads_left.checked_sub(1)?;
        self.source.seek(SeekFrom::Start(offset)).ok()?;
        let mut bytes = vec![0; length];
        self.source.read_exact(&mut bytes).ok()?;
        Some(bytes)
    }
    fn take(&mut self, offset: &mut u64, length: usize) -> Option<Vec<u8>> {
        let bytes = self.read(*offset, length)?;
        *offset = offset.checked_add(length as u64)?;
        Some(bytes)
    }
    fn skip(&self, offset: &mut u64, length: u64) -> Option<()> {
        *offset = offset.checked_add(length)?;
        (*offset <= self.length).then_some(())
    }
}
fn le(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .enumerate()
        .fold(0, |value, (i, b)| value | ((*b as u64) << (8 * i)))
}

// RFC 1952: ISIZE is the last member's decoded length modulo 2^32.
fn gzip_size<R: Read + Seek>(reader: &mut MetadataReader<R>) -> Option<u64> {
    let size = gzip_trailer_size(reader)?;
    Some(unwrap_gzip_size(reader.length, size))
}
fn gzip_trailer_size<R: Read + Seek>(reader: &mut MetadataReader<R>) -> Option<u64> {
    if reader.length < 18 {
        return None;
    }
    let header = reader.read(0, 10)?;
    if header[..3] != [0x1f, 0x8b, 8] || header[3] & 0xe0 != 0 {
        return None;
    }
    Some(le(&reader.read(reader.length - 4, 4)?))
}
const GZIP_SIZE_MODULUS: u64 = 1 << 32;
/// ISIZE as it is, when it can be the whole decoded size: no wrap, and not the small last member
/// of several.
fn whole_gzip_size(stored: u64, size: u64) -> Option<u64> {
    // Permit header/trailer and incompressible DEFLATE overhead without inventing
    // a 4 GiB wrap for small/empty inputs. Invisible wraps cannot be recovered.
    let lower_bound = stored.saturating_sub(32 + stored / 1000);
    (stored < GZIP_SIZE_MODULUS && size >= lower_bound).then_some(size)
}
fn unwrap_gzip_size(stored: u64, size: u64) -> u64 {
    const MODULUS: u64 = GZIP_SIZE_MODULUS;
    let lower_bound = stored.saturating_sub(32 + stored / 1000);
    if let Some(size) = whole_gzip_size(stored, size) {
        return size;
    }
    // An implausibly small final member may instead indicate concatenated gzip.
    // Do not turn a small multi-member file into a multi-gigabyte estimate.
    if stored.saturating_mul(EXPANSION_RATIO) < MODULUS / 2 {
        return size.max(stored.saturating_mul(EXPANSION_RATIO));
    }
    let minimum_wraps = lower_bound.saturating_sub(size).div_ceil(MODULUS);
    let expected = stored.saturating_mul(EXPANSION_RATIO);
    let wraps = expected.saturating_sub(size).saturating_add(MODULUS / 2) / MODULUS;
    size.saturating_add(wraps.max(minimum_wraps).saturating_mul(MODULUS))
}

// XZ specification sections 2 and 4: walk backwards through compression indexes,
// summing every block's 63-bit uncompressed size; never inspect block contents.
fn xz_size<R: Read + Seek>(reader: &mut MetadataReader<R>) -> Option<u64> {
    let mut end = reader.length;
    if end % 4 != 0 {
        return None;
    }
    let mut total = 0u64;
    let mut streams = 0;
    while end > 0 {
        // Stream padding consists of groups of four zero bytes.
        while reader.read(end.checked_sub(4)?, 4)? == [0; 4] {
            end = end.checked_sub(4)?;
            if end == 0 {
                return None;
            }
        }
        let footer = reader.read(end.checked_sub(12)?, 12)?;
        if &footer[10..] != b"YZ"
            || footer[8] != 0
            || footer[9] & 0xf0 != 0
            || crc32fast::hash(&footer[4..10]) as u64 != le(&footer[..4])
        {
            return None;
        }
        let index_size = (le(&footer[4..8]) + 1).checked_mul(4)?;
        let index_start = end.checked_sub(12)?.checked_sub(index_size)?;
        let index = reader.read(index_start, index_size.try_into().ok()?)?;
        if index.len() < 8 || index[0] != 0 {
            return None;
        }
        let data_end = index.len() - 4;
        if crc32fast::hash(&index[..data_end]) as u64 != le(&index[data_end..]) {
            return None;
        }
        let mut pos = 1;
        let records = vli(&index[..data_end], &mut pos)?;
        if records > (data_end - pos) as u64 / 2 {
            return None;
        }
        let mut blocks_size = 0u64;
        for _ in 0..records {
            let unpadded = vli(&index[..data_end], &mut pos)?;
            if unpadded < 5 {
                return None;
            }
            blocks_size = blocks_size.checked_add(unpadded.checked_add(3)? & !3)?;
            total = total.checked_add(vli(&index[..data_end], &mut pos)?)?;
        }
        if data_end - pos > 3 || index[pos..data_end].iter().any(|b| *b != 0) {
            return None;
        }
        let start = index_start.checked_sub(blocks_size)?.checked_sub(12)?;
        let header = reader.read(start, 12)?;
        if &header[..6] != b"\xfd7zXZ\0"
            || header[6..8] != footer[8..10]
            || crc32fast::hash(&header[6..8]) as u64 != le(&header[8..])
        {
            return None;
        }
        end = start;
        streams += 1;
    }
    (streams > 0).then_some(total)
}
fn vli(bytes: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value = 0;
    for i in 0..9 {
        let byte = *bytes.get(*pos)?;
        *pos += 1;
        if i > 0 && byte == 0 {
            return None;
        }
        value |= ((byte & 127) as u64) << (7 * i);
        if byte & 128 == 0 {
            return Some(value);
        }
    }
    None
}

/// The decoded size of LZ4 or Zstandard frames.
struct FramedSize {
    total: u64,
    /// Whether every frame header carried its content size, rather than some being estimated.
    recorded: bool,
}
fn recorded_framed_size(size: FramedSize) -> Option<u64> {
    size.recorded.then_some(size.total)
}

// LZ4 and Zstandard frame headers optionally carry full content sizes. Block
// headers let us seek to following frames even when sizes were not recorded.
fn framed_size<R: Read + Seek>(reader: &mut MetadataReader<R>, lz4: bool) -> Option<FramedSize> {
    let mut offset = 0;
    let mut total = 0u64;
    let mut recorded = true;
    while offset < reader.length {
        let magic = le(&reader.take(&mut offset, 4)?);
        if (0x184d2a50..=0x184d2a5f).contains(&magic) {
            let size = le(&reader.take(&mut offset, 4)?);
            reader.skip(&mut offset, size)?;
            continue;
        }
        let (size, frame_recorded) = if lz4 && magic == 0x184d2204 {
            lz4_size(reader, &mut offset)?
        } else if !lz4 && magic == 0xfd2fb528 {
            zstd_size(reader, &mut offset)?
        } else {
            return None;
        };
        total = total.checked_add(size)?;
        recorded &= frame_recorded;
    }
    Some(FramedSize { total, recorded })
}
/// A frame's decoded size, and whether its header records it.
fn lz4_size<R: Read + Seek>(
    reader: &mut MetadataReader<R>,
    offset: &mut u64,
) -> Option<(u64, bool)> {
    let header = reader.take(offset, 2)?;
    let flags = header[0];
    let block_id = (header[1] >> 4) & 7;
    if flags & 0xc2 != 0x40 || header[1] & 0x8f != 0 || !(4..=7).contains(&block_id) {
        return None;
    }
    let content = if flags & 8 != 0 {
        Some(le(&reader.take(offset, 8)?))
    } else {
        None
    };
    if flags & 1 != 0 {
        reader.skip(offset, 4)?;
    } // Dictionary ID
    reader.skip(offset, 1)?; // Header checksum; estimation is not decompression validation.
    let mut estimate = 0u64;
    loop {
        let block = le(&reader.take(offset, 4)?) as u32;
        if block == 0 {
            break;
        }
        let size = (block & 0x7fffffff) as u64;
        if size > (1 << (8 + 2 * block_id)) {
            return None;
        }
        let decoded = if block & 0x80000000 != 0 {
            size
        } else {
            size.checked_mul(EXPANSION_RATIO)?
        };
        estimate = estimate.checked_add(decoded)?;
        reader.skip(offset, size)?;
        if flags & 16 != 0 {
            reader.skip(offset, 4)?;
        }
    }
    if flags & 4 != 0 {
        reader.skip(offset, 4)?;
    }
    Some((content.unwrap_or(estimate), content.is_some()))
}
/// A frame's decoded size, and whether its header records it.
fn zstd_size<R: Read + Seek>(
    reader: &mut MetadataReader<R>,
    offset: &mut u64,
) -> Option<(u64, bool)> {
    let flags = reader.take(offset, 1)?[0];
    if flags & 0x18 != 0 {
        return None;
    }
    let single = flags & 32 != 0;
    if !single {
        reader.skip(offset, 1)?;
    } // Window descriptor
    reader.skip(offset, [0, 1, 2, 4][(flags & 3) as usize])?;
    let size_bytes = match flags >> 6 {
        0 => usize::from(single),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let content = if size_bytes == 0 {
        None
    } else {
        Some(le(&reader.take(offset, size_bytes)?) + if size_bytes == 2 { 256 } else { 0 })
    };
    let mut estimate = 0u64;
    loop {
        let block = le(&reader.take(offset, 3)?);
        let size = block >> 3;
        if size > 128 * 1024 {
            return None;
        }
        let (stored, decoded) = match (block >> 1) & 3 {
            0 => (size, size),
            1 => (1, size),
            2 => (size, size.checked_mul(EXPANSION_RATIO)?),
            _ => return None,
        };
        estimate = estimate.checked_add(decoded)?;
        reader.skip(offset, stored)?;
        if block & 1 != 0 {
            break;
        }
    }
    if flags & 4 != 0 {
        reader.skip(offset, 4)?;
    }
    Some((content.unwrap_or(estimate), content.is_some()))
}

#[cfg(test)]
#[path = "../../../dev/io/input_size/tests.rs"]
mod tests;
