//! A counting stream's held superkmers, in its superkmer file, until its pairing writes them to
//! their buckets with their multiplicities (see [`super::pairing`]).
//!
//! **The superkmer file**, `lz-superkmers.{stream}` in the bucketing's temp folder: the thread that
//! cuts a packet writes the record of each superkmer it holds to a buffer of its own, one per SIMD
//! lane ([`super::lanes::HeldSuperkmerLanes`]): one lane after the other, they are in stream order,
//! which numbers them from 0 (the superkmer's local index in its packet). At the packet's end, the
//! lanes' buffers, in order, are one block of the file, whose checkpoint data is a
//! [`PacketBlockHeader`] naming the packet, written before the packet goes to its commit. The
//! blocks come in any packet order: packets are cut in parallel. A packet that holds no superkmer
//! writes no block. A record is `[bucket: u16 LE][second bucket: u8][record bytes]`, the record
//! bytes those a wide bucket record has after its second bucket and multiplicity, in the
//! orientation the record writes them (see [`RecordHeaderDecoder`]). The file is not compressed:
//! the 2-bit packed records barely compress, and it lives only until its stream's pairing.
//!
//! The file starts with a block of no checkpoint data, empty: readers skip it.

use bincode::{Decode, Encode};
use config::{SwapPriority, get_memory_mode};
use io::concurrent::temp_reads::creads_utils::RecordHeader;
use parallel_processor::buckets::LockFreeBucket;
use parallel_processor::buckets::writers::lock_free_binary_writer::LockFreeBinaryWriter;
use parking_lot::Mutex;
use std::path::{Path, PathBuf};

/// The bytes of a superkmer record's prefix: its bucket and second bucket.
pub const RECORD_PREFIX_LEN: usize = 3;

/// The checkpoint data of a superkmer file's block: the packet whose held superkmers it holds, and
/// how many.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacketBlockHeader {
    pub packet: u64,
    pub superkmer_count: u32,
}

/// The format information of a superkmer file: the packets of each of its stream's pairing
/// shards, as its count file has them.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct SuperkmerFileFormat {
    pub packets_per_shard: u32,
}

/// The decoder of the held superkmers' bucket record headers, which the pairing, not generic,
/// needs to read a superkmer file's records: see [`crate::deduplicator::WideRecordSerializer`].
pub trait RecordHeaderDecoder: Send + Sync {
    /// What the record bytes at the start of `record` say of their superkmer.
    fn decode_record_header(&self, record: &[u8]) -> RecordHeader;
}

/// Appends to `bytes` the record of a superkmer of bucket `bucket` and second bucket
/// `second_bucket`, as the superkmer file has it, whose record bytes `write_record_bytes` writes.
#[inline(always)]
pub fn append_superkmer_record(
    bytes: &mut Vec<u8>,
    bucket: u16,
    second_bucket: u8,
    write_record_bytes: impl FnOnce(&mut Vec<u8>),
) {
    let [low, high] = bucket.to_le_bytes();
    bytes.extend_from_slice(&[low, high, second_bucket]);
    write_record_bytes(bytes);
}

/// A counting stream's superkmer file, made at its first block, written by the threads cutting
/// its packets.
pub struct SuperkmerFileWriter {
    folder: PathBuf,
    stream: u64,
    packets_per_shard: u32,
    file_writer: Mutex<Option<LockFreeBinaryWriter>>,
}

impl SuperkmerFileWriter {
    /// The superkmer file of stream `stream`, in `folder`, paired by shards of `packets_per_shard`
    /// packets.
    pub fn new(folder: &Path, stream: u64, packets_per_shard: u32) -> Self {
        Self {
            folder: folder.to_path_buf(),
            stream,
            packets_per_shard,
            file_writer: Mutex::new(None),
        }
    }

    /// Writes the records of the `superkmer_count` superkmers packet `packet` holds, `records` one
    /// after the other, as the packet's block, if it holds any.
    pub fn write_packet_block<'a>(
        &self,
        packet: u64,
        superkmer_count: u32,
        records: impl IntoIterator<Item = &'a [u8]>,
    ) {
        if superkmer_count == 0 {
            return;
        }
        let block = PacketBlockHeader {
            packet,
            superkmer_count,
        };
        let mut writer = self.file_writer.lock();
        let writer = writer.get_or_insert_with(|| {
            LockFreeBinaryWriter::new(
                &self.folder.join("lz-superkmers"),
                &(
                    get_memory_mode(SwapPriority::MinimizerBuckets),
                    LockFreeBinaryWriter::CHECKPOINT_SIZE_UNLIMITED,
                ),
                self.stream as usize,
                &SuperkmerFileFormat {
                    packets_per_shard: self.packets_per_shard,
                },
            )
        });
        // Under the file's lock: a block's header and its records are one block, the checkpoints
        // unlimited in size, so that only the header starts one.
        writer.set_checkpoint_data(Some(&block), None);
        for records in records {
            if !records.is_empty() {
                writer.write_data(records);
            }
        }
    }

    /// The file, written whole, if any block was written: by the stream's last commit, once
    /// every packet is cut.
    pub fn close_file(&self) -> Option<PathBuf> {
        let writer = self.file_writer.lock().take()?;
        let path = writer.get_path();
        writer.finalize();
        Some(path)
    }
}
