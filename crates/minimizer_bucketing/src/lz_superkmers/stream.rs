//! The ordered commit of the counting streams' packets across compute threads. Each thread cuts any
//! packet and writes its queue input to its stream's queue files, by chunks of consecutive packets
//! (see [`super::queue_file`]); once a chunk holds every one of its packets, whichever thread holds
//! the stream's queue commits the complete chunks to it in order, until the next one is not
//! complete (see [`StreamQueue`]). A thread finding the queue held leaves its chunk to the holder,
//! which looks once more after letting the queue go: no thread waits for another's commit, and no
//! chunk is left behind. Nothing waits for the commits: a packet is in its chunk's file once cut.

use super::buffer::{CountingParams, StreamQueue, build_queue_block};
use super::deferred::CountingFilesConfig;
use super::files::SuperkmerFileWriter;
use super::lanes::PacketStaging;
use super::pairing::FinishedStream;
use super::queue::QueuePool;
use super::queue::block::{PacketQueueBlock, PacketQueueBlockBuilder};
use super::queue_file::{QueueChunkFiles, read_chunk_blocks, read_queue_file_packet};
use io::simd::{CopyDestination, LzPacketInfo};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use std::sync::Arc;

#[cfg(any(test, feature = "lz-queue-capture"))]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/stream/replay.rs"]
mod replay;
#[cfg(any(test, feature = "detailed-stats"))]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/stream/stats.rs"]
mod stats;
#[cfg(any(test, feature = "lz-queue-capture"))]
pub use replay::{QueueReplay, ReplayStepTimes};
#[cfg(any(test, feature = "detailed-stats"))]
pub(super) use stats::StreamCommitTimes;

/// A packet of a counting stream as cut: its stamp, and its queue input, encoded where it was cut
/// (see [`super::queue::block`]).
pub struct CutPacket {
    pub packet_info: LzPacketInfo,
    pub queue_block: PacketQueueBlock,
}

impl CutPacket {
    /// The packet `packet_info` as cut: its held superkmers and the edges of its skipped copies
    /// `staging`, the copies `destinations`, its queue input encoded by `builder`, and fed back to
    /// the parser for its stream's limits (see `io::simd::LzStreamFeedback`).
    pub fn cut(
        packet_info: LzPacketInfo,
        staging: &PacketStaging,
        destinations: &[CopyDestination],
        builder: &mut PacketQueueBlockBuilder,
    ) -> Self {
        let queue_block = build_queue_block(builder, packet_info.packet, staging, destinations);
        if let Some(feedback) = &packet_info.feedback {
            feedback.credit(
                packet_info.arena_charge,
                queue_block.arena_byte_len() as u64,
                queue_block.run_count() as u64,
            );
        }
        Self {
            packet_info,
            queue_block,
        }
    }
}

struct CountingStream {
    /// Taken with `try_lock` only: whoever holds it commits.
    lz_queue: Mutex<StreamQueue>,
    /// Written by the threads cutting the packets, each packet's block before its queue block.
    superkmer_file: SuperkmerFileWriter,
    /// Its packets' queue inputs, by chunks of packets.
    queue_files: QueueChunkFiles,
}

/// The counting streams of the run, by stream id: each made by the first of its packets, and
/// gone once its end marker is committed.
pub struct LzStreamRegistry {
    streams: Mutex<FxHashMap<u64, Arc<CountingStream>>>,
    pub counting_params: CountingParams,
    /// Where the streams write their superkmers and queue inputs (their counts stay in memory).
    files_config: CountingFilesConfig,
    /// The packets of a chunk of a stream's queue files
    /// ([`config::LZ_QUEUE_FILE_CHUNK_PACKETS`]).
    queue_file_chunk_packets: u64,
    /// The streams ended, waiting for their pairing (by the thread that ends each, right after
    /// its commit).
    finished_streams: Mutex<Vec<FinishedStream>>,
    /// The streams' flushed queues, for the next streams.
    queue_pool: Arc<QueuePool>,
    #[cfg(any(test, feature = "detailed-stats"))]
    stats: stats::StreamRegistryStats,
}

impl LzStreamRegistry {
    /// Streams counting with `counting_params`, their files as `files_config` says.
    pub fn new(counting_params: CountingParams, files_config: CountingFilesConfig) -> Self {
        Self {
            streams: Mutex::default(),
            counting_params,
            files_config,
            queue_file_chunk_packets: *config::LZ_QUEUE_FILE_CHUNK_PACKETS,
            finished_streams: Mutex::default(),
            queue_pool: Arc::default(),
            #[cfg(any(test, feature = "detailed-stats"))]
            stats: stats::StreamRegistryStats::default(),
        }
    }

    /// With chunks of `chunk_packets` packets in the streams' queue files, whatever the
    /// configuration says (tests).
    pub fn with_queue_file_chunk_packets(mut self, chunk_packets: u64) -> Self {
        self.queue_file_chunk_packets = chunk_packets;
        self
    }

    /// The stream of id `stream_id`, made if it is its first packet.
    fn get_stream_or_insert(&self, stream_id: u64) -> Arc<CountingStream> {
        let files = &self.files_config;
        let mut streams = self.streams.lock();
        (streams.entry(stream_id))
            .or_insert_with(|| {
                Arc::new(CountingStream {
                    lz_queue: Mutex::new(StreamQueue::new(
                        stream_id,
                        self.counting_params,
                        self.queue_pool.clone(),
                    )),
                    superkmer_file: SuperkmerFileWriter::new(&files.folder, stream_id),
                    queue_files: QueueChunkFiles::new(
                        &files.folder,
                        stream_id,
                        self.queue_file_chunk_packets,
                    ),
                })
            })
            .clone()
    }

    /// Writes the records of `packet`'s held superkmers, `superkmer_records` one after the other,
    /// to its stream's superkmer file as the packet's block, and its queue input to its chunk's
    /// file; if that completes the chunk, commits the stream's complete chunks in order if no
    /// other thread is, and ends the stream after its last: see the module's documentation.
    pub fn write_and_commit<'a>(
        &self,
        packet: CutPacket,
        superkmer_records: impl Iterator<Item = &'a [u8]> + Clone,
    ) {
        let (id, number) = (packet.packet_info.stream, packet.packet_info.packet);
        if ggcat_logging::STATS
            && let Some(cut) = &packet.packet_info.cut
        {
            // Its first packet: which counting stream of its decoder stream it continues.
            ggcat_logging::info!(
                "LZ stream {id} continues {} at base {} ({:?} limit)",
                cut.previous_stream,
                cut.origin_base,
                cut.reason
            );
        }
        let stream = self.get_stream_or_insert(id);
        stat!(self.stats.record_packet_written(&packet));
        if packet.queue_block.superkmer_count() > 0 {
            stat!(self.stats.record_held_bytes(superkmer_records.clone()));
            stream.superkmer_file.write_packet_block(
                number,
                packet.queue_block.superkmer_count(),
                superkmer_records,
            );
        }
        let chunk_complete = stream.queue_files.write_packet_block(&packet);
        drop(packet);
        if !chunk_complete {
            return;
        }
        let mut bytes = Vec::new();
        while let Some(mut queue) = stream.lz_queue.try_lock() {
            while let Some(chunk) = stream.queue_files.take_next_complete_chunk() {
                let blocks = read_chunk_blocks(&chunk, id);
                for (at, block) in blocks.into_iter().enumerate() {
                    let number = chunk.first_packet + at as u64;
                    let packet = read_queue_file_packet(block, id, number, &mut bytes);
                    #[cfg(feature = "lz-queue-capture")]
                    super::capture::capture_queue_block(id, self.counting_params, number, &bytes);
                    queue.commit_packet(&packet);
                }
            }
            if queue.is_ended {
                stat!(self.record_ended_stream(id, &queue));
                // Every packet is cut by now, its superkmer block written before its queue block.
                let finished = queue.take_finished_stream(stream.superkmer_file.close_file());
                drop(queue);
                self.finished_streams.lock().push(finished);
                self.streams.lock().remove(&id);
                return;
            }
            drop(queue);
            // A chunk completed while the queue was held, by a thread that found it held.
            if !stream.queue_files.is_next_chunk_complete() {
                return;
            }
        }
    }

    /// Takes the streams ended since the last call, for their pairing.
    pub fn take_finished_streams(&self) -> Vec<FinishedStream> {
        std::mem::take(&mut *self.finished_streams.lock())
    }

    pub fn has_no_open_streams(&self) -> bool {
        self.streams.lock().is_empty()
    }
}
