//! A counting stream's queue inputs, kept in files until the queue takes them (see
//! [`super::stream`]): one file per chunk of
//! [`config::LZ_QUEUE_FILE_CHUNK_PACKETS`] consecutive packets, which the queue takes whole, in
//! chunk order, once each of its packets has written its block.
//!
//! **A chunk file**, `lz-queue-blocks-{stream}.{chunk}` in the bucketing's temp folder: the thread
//! that cuts a packet writes one block for it, whatever it holds (none held, no copy skipped: an
//! empty queue input), its checkpoint data a [`QueueBlockHeader`] naming the packet. The blocks
//! come in any packet order: packets are cut in parallel; read back, they are sorted. A block's
//! bytes, little endian: the packet's range start and end and its window (`u64` each), its end flag
//! (`u8`), then its queue input (see [`PacketQueueBlock::append_bytes`]). The file starts with a
//! block of no checkpoint data, empty: readers skip it.
//!
//! A chunk is complete once it holds a block of each of its packets: all of them, or up to the
//! stream's last for the last chunk, whose count its end packet gives (written into it: so the
//! count is known when that chunk is checked). Complete, its file is written whole and waits for
//! the queue ([`QueueChunkFiles::take_next_complete_chunk`]).

use super::queue::block::{ByteCursor, PacketQueueBlock};
use super::stream::CutPacket;
use bincode::{Decode, Encode};
use config::{SwapPriority, get_memory_mode};
use io::simd::LzPacketInfo;
use parallel_processor::buckets::LockFreeBucket;
use parallel_processor::buckets::readers::binary_reader::{
    BinaryChunkReader, BinaryReaderChunk, ChunkedBinaryReaderIndex,
};
use parallel_processor::buckets::readers::lock_free_decoder::LockFreeStreamDecoder;
use parallel_processor::buckets::writers::lock_free_binary_writer::LockFreeBinaryWriter;
use parallel_processor::memory_fs::RemoveFileMode;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

/// The checkpoint data of a chunk file's block: its packet.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueBlockHeader {
    pub packet: u64,
}

/// The format information of a chunk file.
#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueFileFormat {
    pub version: u32,
}

/// The version of the blocks' format (block captures record it too, see `super::capture`).
pub const QUEUE_FILE_VERSION: u32 = 1;

/// A complete chunk, its file written whole: its packets `[first_packet, first_packet +
/// packet_count)`.
pub struct CompleteChunk {
    pub path: PathBuf,
    pub first_packet: u64,
    pub packet_count: u64,
}

/// A chunk being written: its file and the blocks written to it.
struct OpenChunk {
    writer: LockFreeBinaryWriter,
    blocks_written: u64,
}

#[derive(Default)]
struct ChunksState {
    open: FxHashMap<u64, OpenChunk>,
    /// The complete chunks the queue has not taken, by chunk.
    complete: BTreeMap<u64, CompleteChunk>,
    /// The chunk the queue takes next.
    next_chunk: u64,
    /// The stream's packets, once its end packet's block is written.
    packet_count: Option<u64>,
}

/// A counting stream's chunk files (see the module's documentation), written by the threads
/// cutting its packets.
pub struct QueueChunkFiles {
    folder: PathBuf,
    stream: u64,
    chunk_packets: u64,
    state: Mutex<ChunksState>,
}

impl QueueChunkFiles {
    /// The chunk files of stream `stream`, in `folder`, of `chunk_packets` packets each.
    pub fn new(folder: &Path, stream: u64, chunk_packets: u64) -> Self {
        assert!(chunk_packets > 0);
        Self {
            folder: folder.to_path_buf(),
            stream,
            chunk_packets,
            state: Mutex::default(),
        }
    }

    /// Writes `packet`'s block, its range, window, end flag and queue input, to its chunk's file.
    /// Returns whether its chunk is complete now: then its file is written whole, waiting for the
    /// queue.
    pub fn write_packet_block(&self, packet: &CutPacket) -> bool {
        let info = &packet.packet_info;
        let mut bytes = Vec::with_capacity(32 + packet.queue_block.byte_len());
        for value in [info.base_range.start, info.base_range.end, info.window] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        bytes.push(info.stream_end as u8);
        packet.queue_block.append_bytes(&mut bytes);
        let chunk = info.packet / self.chunk_packets;
        let mut state = self.state.lock();
        assert!(
            chunk >= state.next_chunk,
            "stream {}: a block of a chunk taken",
            self.stream
        );
        let open = (state.open.entry(chunk)).or_insert_with(|| OpenChunk {
            writer: LockFreeBinaryWriter::new(
                &self.folder.join(format!("lz-queue-blocks-{}", self.stream)),
                &(
                    get_memory_mode(SwapPriority::MinimizerBuckets),
                    LockFreeBinaryWriter::CHECKPOINT_SIZE_UNLIMITED,
                ),
                chunk as usize,
                &QueueFileFormat {
                    version: QUEUE_FILE_VERSION,
                },
            ),
            blocks_written: 0,
        });
        // Under the lock: a block's header and its bytes are one block (never empty: the range
        // comes first).
        (open.writer).set_checkpoint_data(
            Some(&QueueBlockHeader {
                packet: info.packet,
            }),
            None,
        );
        open.writer.write_data(&bytes);
        open.blocks_written += 1;
        let blocks_written = open.blocks_written;
        if info.stream_end {
            state.packet_count = Some(info.packet + 1);
        }
        let first_packet = chunk * self.chunk_packets;
        let packet_count = match state.packet_count {
            Some(count) => self.chunk_packets.min(count.saturating_sub(first_packet)),
            None => self.chunk_packets,
        };
        assert!(
            blocks_written <= packet_count,
            "stream {}: chunk {chunk} past its packets",
            self.stream
        );
        if blocks_written < packet_count {
            return false;
        }
        let open = state.open.remove(&chunk).unwrap();
        let path = open.writer.get_path();
        open.writer.finalize();
        let complete = CompleteChunk {
            path,
            first_packet,
            packet_count,
        };
        state.complete.insert(chunk, complete);
        true
    }

    /// The next chunk for the queue, if complete, taken: chunks are taken in order.
    pub fn take_next_complete_chunk(&self) -> Option<CompleteChunk> {
        let mut state = self.state.lock();
        let next = state.next_chunk;
        let chunk = state.complete.remove(&next)?;
        state.next_chunk += 1;
        Some(chunk)
    }

    /// Whether the next chunk for the queue is complete.
    pub fn is_next_chunk_complete(&self) -> bool {
        let state = self.state.lock();
        state.complete.contains_key(&state.next_chunk)
    }
}

/// The blocks of the complete chunk `chunk` of stream `stream`, one per packet, in packet order;
/// its file is removed once they are read.
pub fn read_chunk_blocks(chunk: &CompleteChunk, stream: u64) -> Vec<BinaryReaderChunk> {
    let index = ChunkedBinaryReaderIndex::from_file(
        &chunk.path,
        RemoveFileMode::Remove { remove_fs: true },
    );
    let format: QueueFileFormat = index.get_data_format_info();
    assert_eq!(format.version, QUEUE_FILE_VERSION);
    let mut blocks: Vec<(u64, BinaryReaderChunk)> = (index.into_chunks().into_iter())
        .filter_map(|block| Some((block.get_extra_data::<QueueBlockHeader>()?.packet, block)))
        .collect();
    blocks.sort_unstable_by_key(|&(packet, _)| packet);
    assert_eq!(
        blocks.len() as u64,
        chunk.packet_count,
        "stream {stream}: {} blocks in the chunk of packets from {}, of {}",
        blocks.len(),
        chunk.first_packet,
        chunk.packet_count
    );
    (blocks.into_iter().enumerate())
        .map(|(at, (packet, block))| {
            assert_eq!(
                packet,
                chunk.first_packet + at as u64,
                "stream {stream}: queue block of packet {packet} twice or missing"
            );
            block
        })
        .collect()
}

/// The packet of stream `stream` of the queue file block `block`, numbered `packet`, read through
/// `bytes`.
pub fn read_queue_file_packet(
    block: BinaryReaderChunk,
    stream: u64,
    packet: u64,
    bytes: &mut Vec<u8>,
) -> CutPacket {
    bytes.clear();
    BinaryChunkReader::<LockFreeStreamDecoder>::new(block)
        .read_to_end(bytes)
        .unwrap();
    let mut cursor = ByteCursor { bytes, at: 0 };
    let (start, end, window) = (cursor.read_u64(), cursor.read_u64(), cursor.read_u64());
    let stream_end = cursor.take(1)[0] != 0;
    let (queue_block, len) = PacketQueueBlock::from_bytes(&bytes[cursor.at..]);
    assert_eq!(
        cursor.at + len,
        bytes.len(),
        "stream {stream}: queue block of packet {packet} longer than its input"
    );
    CutPacket {
        packet_info: LzPacketInfo {
            stream,
            packet,
            base_range: start..end,
            stream_end,
            window,
            // Used only where the packet is cut, see `LzStreamRegistry::write_and_commit`.
            cut: None,
            // Credited where the packet is cut, see `CutPacket::cut`.
            feedback: None,
            arena_charge: 0,
        },
        queue_block,
    }
}
