//! The ordered commit of the counting streams' packets across compute threads. Each thread cuts any
//! packet and stages it with its stream (its staging: see [`super::lanes`]); whichever thread holds
//! the stream's queue commits the staged packets to it in packet order, until the next one is
//! missing (see [`StreamQueue`]). A thread finding the queue held leaves its packet to the holder,
//! which looks once more after letting the queue go: no thread waits for another's commit, and no
//! packet is left behind.

use super::buffer::StreamQueue;
use super::files::SuperkmerFileWriter;
use super::lanes::PacketStaging;
use super::pairing::FinishedStreamFiles;
use io::simd::LzPacketInfo;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A packet of a counting stream, owned from its staging to its commit: its stamp and its held
/// superkmers.
pub struct StagedPacket {
    pub packet_info: LzPacketInfo,
    pub staging: PacketStaging,
}

/// A stream's packets staged and not committed yet, and the next one to commit.
#[derive(Default)]
struct PendingPackets {
    next_packet: u64,
    staged_by_index: BTreeMap<u64, StagedPacket>,
}

struct CountingStream {
    pending: Mutex<PendingPackets>,
    /// Taken with `try_lock` only: whoever holds it commits.
    lz_queue: Mutex<StreamQueue>,
    /// Written by the threads cutting the packets, each packet's block before its staging.
    superkmer_file: SuperkmerFileWriter,
}

impl CountingStream {
    /// The next packet to commit, taken out, if staged.
    fn take_next_staged_packet(&self) -> Option<StagedPacket> {
        let mut pending = self.pending.lock();
        let next = pending.next_packet;
        let packet = pending.staged_by_index.remove(&next)?;
        pending.next_packet += 1;
        Some(packet)
    }
}

/// The counting streams of the run, by stream id: each made by the first of its packets, and
/// gone once its end marker is committed.
pub struct LzStreamRegistry {
    streams: Mutex<FxHashMap<u64, Arc<CountingStream>>>,
    /// Where the streams write their superkmer files, and the packets of each pairing shard.
    folder: PathBuf,
    packets_per_shard: u32,
    /// The files of the streams ended, waiting for their pairing jobs.
    finished_files: Mutex<Vec<FinishedStreamFiles>>,
}

impl LzStreamRegistry {
    /// Streams writing their superkmer files in `folder`, paired in shards of
    /// `packets_per_shard` packets.
    pub fn new(folder: &Path, packets_per_shard: u32) -> Self {
        Self {
            streams: Mutex::default(),
            folder: folder.to_path_buf(),
            packets_per_shard,
            finished_files: Mutex::default(),
        }
    }

    /// The stream of id `stream_id`, made if it is its first packet.
    fn get_stream_or_insert(&self, stream_id: u64) -> Arc<CountingStream> {
        let mut streams = self.streams.lock();
        (streams.entry(stream_id))
            .or_insert_with(|| {
                Arc::new(CountingStream {
                    pending: Mutex::default(),
                    lz_queue: Mutex::new(StreamQueue::new(stream_id, self.packets_per_shard)),
                    superkmer_file: SuperkmerFileWriter::new(
                        &self.folder,
                        stream_id,
                        self.packets_per_shard,
                    ),
                })
            })
            .clone()
    }

    /// Writes the records of `packet`'s held superkmers, `superkmer_records` one after the other,
    /// to its stream's superkmer file as the packet's block; stages it, then commits the stream's
    /// staged packets in order if no other thread is: see the module's documentation.
    pub fn stage_and_commit<'a>(
        &self,
        packet: StagedPacket,
        superkmer_records: impl Iterator<Item = &'a [u8]>,
    ) {
        let (id, number) = (packet.packet_info.stream, packet.packet_info.packet);
        let stream = self.get_stream_or_insert(id);
        if !packet.staging.superkmers.is_empty() {
            stream.superkmer_file.write_packet_block(
                number,
                packet.staging.superkmer_count(),
                superkmer_records,
            );
        }
        {
            let mut pending = stream.pending.lock();
            assert!(
                number >= pending.next_packet && !pending.staged_by_index.contains_key(&number),
                "packet {number} of stream {id} committed twice"
            );
            pending.staged_by_index.insert(number, packet);
        }
        while let Some(mut queue) = stream.lz_queue.try_lock() {
            while let Some(packet) = stream.take_next_staged_packet() {
                queue.commit_packet(&packet);
            }
            if queue.is_ended {
                // Every packet is cut by now, its block written before its staging.
                let files = queue.take_finished_files(stream.superkmer_file.close_file());
                drop(queue);
                self.finished_files.lock().push(files);
                self.streams.lock().remove(&id);
                return;
            }
            drop(queue);
            // A packet staged while the queue was held, by a thread that found it held.
            let pending = stream.pending.lock();
            if !pending.staged_by_index.contains_key(&pending.next_packet) {
                return;
            }
        }
    }

    /// Takes the files of the streams ended since the last call, for their pairing.
    pub fn take_finished_files(&self) -> Vec<FinishedStreamFiles> {
        std::mem::take(&mut *self.finished_files.lock())
    }

    pub fn has_no_open_streams(&self) -> bool {
        self.streams.lock().is_empty()
    }
}
