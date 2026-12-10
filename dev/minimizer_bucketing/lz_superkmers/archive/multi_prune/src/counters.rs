//! The multiplicities a counting stream's queue gives its held superkmers, in the stream's count
//! file, `lz-counts.{stream}` in the bucketing's temp folder.
//!
//! A superkmer is named by the packet it was cut from and its local index, its place among the
//! superkmers the packet held, in the order they were cut (see [`super::files`]). Every
//! superkmer a packet holds is written to the stream's superkmer file, so the local indices of a
//! packet are `0..n`. The counts are grouped by shard: shard `s` holds the packets
//! `[s * shard_packets, (s + 1) * shard_packets)`, and one pairing job pairs a shard.
//!
//! Each superkmer gets exactly one [`SuperkmerMultiplicity`]: its multiplicity, as the queue holds
//! exactly one entry of it (ranges only reference superkmers).
//!
//! The stream appends its pairs, raw, to one buffer, in the order the queue gives them. When it
//! holds [`COUNT_PAIRS_PER_WRITE`], and at the stream's end, the buffer is written: one section per
//! shard it holds (sorted first by shard only if it holds more than one), each encoded into one
//! small buffer, reused. A section is a block of its own, whose checkpoint data is its
//! [`CountSectionHeader`] header, so that a reader finds a shard's sections without reading the
//! others. Its pairs are `[varint: packet step][varint: local][varint: value]`: the packet step is
//! the packet minus the previous pair's (the shard's first packet for the first pair),
//! zigzag-encoded ([`zigzag_encode`]); the local index is the step from the previous pair's,
//! zigzag-encoded, if of the same packet, else as is; the value is the multiplicity.
//!
//! The queue gives the counts mostly in stream order, backwards, so a step mostly takes one byte.
//! The file starts with a block of no checkpoint data, empty: readers skip it.

use bincode::{Decode, Encode};
use config::{SwapPriority, get_memory_mode};
use io::varint::{decode_varint, encode_varint_to_vec};
use parallel_processor::buckets::LockFreeBucket;
use parallel_processor::buckets::readers::binary_reader::{BinaryChunkReader, BinaryReaderChunk};
use parallel_processor::buckets::readers::lock_free_decoder::LockFreeStreamDecoder;
use parallel_processor::buckets::writers::lock_free_binary_writer::LockFreeBinaryWriter;
use std::io::Read;
use std::path::{Path, PathBuf};

/// The pairs a stream's buffer holds before it is written: the more, the fewer and longer the
/// sections, at 12 bytes each.
pub const COUNT_PAIRS_PER_WRITE: usize = 1 << 19;

/// What the queue gives a held superkmer: its multiplicity, at least 1.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SuperkmerMultiplicity(pub u32);

impl SuperkmerMultiplicity {
    /// The multiplicity it gives its k-mers.
    pub fn value(self) -> u32 {
        self.0
    }
}

/// A signed step as an unsigned varint value: 0, -1, 1, -2, 2... as 0, 1, 2, 3, 4...
#[inline(always)]
pub fn zigzag_encode(step: i64) -> u64 {
    ((step << 1) ^ (step >> 63)) as u64
}

/// The step [`zigzag_encode`] encoded as `value`.
#[inline(always)]
pub fn zigzag_decode(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

/// The checkpoint data of a count file's section: the shard whose counts it holds, and how many
/// pairs.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct CountSectionHeader {
    pub shard: u32,
    pub pair_count: u32,
}

/// The format information of a count file: the packets of each shard.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct CountFileFormat {
    pub packets_per_shard: u32,
}

/// A count not written yet: its packet, its local index, and its multiplicity.
#[derive(Copy, Clone, Debug)]
struct BufferedCount {
    packet: u32,
    local_index: u32,
    multiplicity: u32,
}

/// A counting stream's counts, and its count file, made at its first section: see the module's
/// documentation.
pub struct StreamCountWriter {
    folder: PathBuf,
    stream: u64,
    packets_per_shard: u32,
    file_writer: Option<LockFreeBinaryWriter>,
    /// The pairs, in the order they were given.
    buffered_counts: Vec<BufferedCount>,
    /// How many pairs are written at once.
    counts_per_write: usize,
    /// Reused: a section's encoded pairs.
    section_bytes: Vec<u8>,
    /// The pairs given and their multiplicities, summed.
    counts_given: u64,
    multiplicity_sum: u64,
}

impl StreamCountWriter {
    /// The counts of stream `stream`, its count file in `folder`, in shards of `packets_per_shard`
    /// packets.
    pub fn new(folder: &Path, stream: u64, packets_per_shard: u32) -> Self {
        assert!(packets_per_shard > 0, "pairing shards of no packet");
        Self {
            folder: folder.to_path_buf(),
            stream,
            packets_per_shard,
            file_writer: None,
            buffered_counts: Vec::new(),
            counts_per_write: COUNT_PAIRS_PER_WRITE,
            section_bytes: Vec::new(),
            counts_given: 0,
            multiplicity_sum: 0,
        }
    }

    /// The same counts, written `counts_per_write` pairs at once.
    pub fn with_counts_per_write(self, counts_per_write: usize) -> Self {
        Self {
            counts_per_write,
            ..self
        }
    }

    /// The packets of each shard.
    pub fn packets_per_shard(&self) -> u32 {
        self.packets_per_shard
    }

    /// Gives the superkmer of local index `local` of packet `packet` its count `count`.
    #[inline]
    pub fn push_count(&mut self, (packet, local): (u64, u32), count: SuperkmerMultiplicity) {
        let packet = u32::try_from(packet).expect("a stream of more than 4 Gi packets");
        let value = count.value();
        debug_assert!(value > 0, "a count of 0 for {local} of {packet}");
        self.buffered_counts.push(BufferedCount {
            packet,
            local_index: local,
            multiplicity: value,
        });
        self.counts_given += 1;
        self.multiplicity_sum += count.value() as u64;
        if self.buffered_counts.len() >= self.counts_per_write {
            self.flush_buffered_counts();
        }
    }

    /// Writes the pairs left, at the stream's end: the count file, written whole, if any pair
    /// was given.
    pub fn flush_and_close_file(&mut self) -> Option<PathBuf> {
        self.flush_buffered_counts();
        self.buffered_counts = Vec::new();
        self.section_bytes = Vec::new();
        let writer = self.file_writer.take()?;
        let path = writer.get_path();
        writer.finalize();
        Some(path)
    }

    /// The pairs given so far, and their multiplicities summed.
    pub fn count_totals(&self) -> (u64, u64) {
        (self.counts_given, self.multiplicity_sum)
    }

    /// Writes the pairs held, one section per shard; and empties the buffer.
    fn flush_buffered_counts(&mut self) {
        if self.buffered_counts.is_empty() {
            return;
        }
        let shard_packets = self.packets_per_shard;
        let pairs = &mut self.buffered_counts;
        let first_shard = pairs[0].packet / shard_packets;
        let mixed = pairs
            .iter()
            .any(|pair| pair.packet / shard_packets != first_shard);
        if mixed {
            pairs.sort_unstable_by_key(|pair| pair.packet / shard_packets);
        }
        let writer = self.file_writer.get_or_insert_with(|| {
            LockFreeBinaryWriter::new(
                &self.folder.join("lz-counts"),
                &(
                    get_memory_mode(SwapPriority::MinimizerBuckets),
                    LockFreeBinaryWriter::CHECKPOINT_SIZE_UNLIMITED,
                ),
                self.stream as usize,
                &CountFileFormat {
                    packets_per_shard: shard_packets,
                },
            )
        });
        let mut from = 0;
        while from < pairs.len() {
            let shard = pairs[from].packet / shard_packets;
            let to = if mixed {
                from + pairs[from..].partition_point(|pair| pair.packet / shard_packets == shard)
            } else {
                pairs.len()
            };
            encode_count_section(
                &pairs[from..to],
                shard * shard_packets,
                &mut self.section_bytes,
            );
            let section = CountSectionHeader {
                shard,
                pair_count: (to - from) as u32,
            };
            writer.set_checkpoint_data(Some(&section), None);
            writer.write_data(&self.section_bytes);
            from = to;
        }
        pairs.clear();
    }
}

/// Encodes the pairs `pairs` of a shard whose first packet is `shard_first_packet` into
/// `section_bytes`, cleared first.
fn encode_count_section(
    pairs: &[BufferedCount],
    shard_first_packet: u32,
    section_bytes: &mut Vec<u8>,
) {
    section_bytes.clear();
    let (mut packet, mut local) = (shard_first_packet, None);
    for pair in pairs {
        encode_varint_to_vec(
            section_bytes,
            zigzag_encode(pair.packet as i64 - packet as i64),
        );
        let local_value = match local {
            Some(last) if pair.packet == packet => {
                zigzag_encode(pair.local_index as i64 - last as i64)
            }
            _ => pair.local_index as u64,
        };
        encode_varint_to_vec(section_bytes, local_value);
        (packet, local) = (pair.packet, Some(pair.local_index));
        encode_varint_to_vec(section_bytes, pair.multiplicity as u64);
    }
}

/// Decodes the pairs of a count file's section `block`, whose header is `section_header`, of shards
/// of `packets_per_shard` packets, giving each to `on_count` as (packet in the shard, local index,
/// count); `section_bytes` is reused for the section's bytes.
pub fn decode_count_section(
    block: BinaryReaderChunk,
    section_header: CountSectionHeader,
    packets_per_shard: u32,
    section_bytes: &mut Vec<u8>,
    mut on_count: impl FnMut(u32, u32, SuperkmerMultiplicity),
) {
    section_bytes.clear();
    let mut reader = BinaryChunkReader::<LockFreeStreamDecoder>::new(block);
    reader.read_to_end(section_bytes).unwrap();
    let mut at = 0;
    let mut next = || {
        decode_varint(|| {
            let byte = section_bytes.get(at).copied();
            at += 1;
            byte
        })
    };
    let first = section_header.shard as u64 * packets_per_shard as u64;
    let (mut packet, mut local) = (first, None::<u64>);
    let mut read = 0;
    while let Some(step) = next() {
        let cut_short = || panic!("a count pair of {section_header:?} cut short");
        let next_packet = packet.wrapping_add_signed(zigzag_decode(step));
        let local_value = next().unwrap_or_else(cut_short);
        local = Some(match local {
            Some(last) if next_packet == packet => {
                last.wrapping_add_signed(zigzag_decode(local_value))
            }
            _ => local_value,
        });
        packet = next_packet;
        let multiplicity = next().unwrap_or_else(cut_short);
        assert!(multiplicity > 0, "a count of 0 in {section_header:?}");
        let count = SuperkmerMultiplicity(multiplicity as u32);
        let offset = packet.wrapping_sub(first);
        assert!(
            offset < packets_per_shard as u64,
            "a count of {section_header:?} past its shard"
        );
        on_count(offset as u32, local.unwrap() as u32, count);
        read += 1;
    }
    assert_eq!(
        read, section_header.pair_count,
        "{section_header:?} cut short"
    );
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/counters/tests.rs"]
mod tests;
