//! A stream's queue of superkmers and ranges that tracks its skipped copies (see [`super::queue`]).
//! The superkmers themselves are in their stream's superkmer file, deferred: the queue keeps
//! their positions and local indices only.
//!
//! [`StreamQueue`] is what a counting stream's commits do to it (see [`super::stream`]): each
//! packet's queue input, encoded where the packet was cut ([`build_queue_block`]), pushed in
//! stream order. No prune yet: the queue is dropped at the stream's end, and the stream's
//! superkmers get their multiplicities from the pairing's placeholder (see [`super::pairing`]).

use super::lanes::{PacketStaging, StagedSuperkmer};
use super::margins::CopyEdges;
use super::pairing::FinishedStreamFiles;
use super::queue::block::{PacketQueueBlock, PacketQueueBlockBuilder};
use super::queue::{PushedSuperkmer, Queue, QueueStats, SkippedCopy};
use super::stream::{CutPacket, StreamCommitTimes};
use io::simd::{CopyDestination, LZ_STREAM_MAX_BASES};
use std::path::PathBuf;
use std::time::Instant;

/// What a stream counting its skipped copies needs to filter its margins' superkmers: the
/// k-mers' and the minimizers' lengths, and the first bucket past the minimizers' own, from which
/// the buckets (the duplicates') keep no minimizer position.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CountingParams {
    pub k: usize,
    pub m: usize,
    pub first_extra_bucket: usize,
}

/// The held superkmers of one stream, see the module's documentation.
#[derive(Default)]
pub struct PrunableQueue {
    /// Made by the first packet of a counting stream.
    lz_queue: Option<Queue>,
    /// Superkmers ever pushed.
    superkmers_pushed: u64,
    pub stats: QueueStats,
}

impl PrunableQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn superkmers_pushed(&self) -> u64 {
        self.superkmers_pushed
    }

    pub fn queue_stats(&self) -> QueueStats {
        self.stats
    }

    /// The elements the queue holds (runs of superkmers and ranges).
    pub fn queue_element_count(&self) -> usize {
        self.lz_queue
            .as_ref()
            .map_or(0, |queue| queue.elements().len())
    }

    /// The bytes the queue holds besides its elements: its run arena's capacity.
    pub fn run_arena_capacity_bytes(&self) -> usize {
        self.lz_queue
            .as_ref()
            .map_or(0, |queue| queue.arena_byte_len_and_capacity().1)
    }

    /// A packet of a stream counting with `counting_params` begins: its superkmers and copies
    /// follow.
    #[inline]
    pub fn begin_packet(&mut self, counting_params: CountingParams) {
        let queue = self
            .lz_queue
            .get_or_insert_with(|| Queue::new(counting_params.k, counting_params.m));
        queue.begin_packet();
        stat!(self.stats.packets_committed += 1);
    }

    /// The superkmer `superkmer` the stream wrote, in stream order.
    #[inline(always)]
    pub fn push_superkmer(&mut self, superkmer: &PushedSuperkmer) {
        self.superkmers_pushed += 1;
        self.queue_mut().push_superkmer(superkmer);
        stat!(self.stats.superkmers_pushed += 1);
    }

    /// The skipped copy `copy`, before the first superkmer at or after its skip.
    #[inline(always)]
    pub fn push_skipped_copy(&mut self, copy: &SkippedCopy) {
        self.queue_mut().push_range(copy);
        stat!(self.stats.ranges_pushed += 1);
    }

    /// A packet's queue input, encoded where it was cut (see [`super::queue::block`]).
    pub fn push_block(&mut self, block: &PacketQueueBlock) {
        let superkmers = block.superkmer_count() as u64;
        self.superkmers_pushed += superkmers;
        self.queue_mut().push_block(block);
        stat!({
            self.stats.superkmers_pushed += superkmers;
            self.stats.ranges_pushed += block.range_count() as u64;
        });
    }

    #[inline(always)]
    fn queue_mut(&mut self) -> &mut Queue {
        self.lz_queue.as_mut().expect("a push outside a packet")
    }

    /// The open packet ends.
    pub fn end_packet(&mut self) {
        let Some(queue) = &mut self.lz_queue else {
            return;
        };
        queue.end_packet();
        stat!({
            let elements = queue.elements().len() as u64;
            self.stats.max_elements_at_packet_end =
                self.stats.max_elements_at_packet_end.max(elements);
            self.stats.max_run_arena_capacity_bytes = (self.stats.max_run_arena_capacity_bytes)
                .max(queue.arena_byte_len_and_capacity().1 as u64);
        });
    }

    /// The stream ends: the queue is dropped (no prune gives its superkmers their counts yet).
    pub fn drop_queue(&mut self) {
        self.lz_queue = None;
    }
}

/// A counting stream's queue, as its commits drive it: only the thread committing the stream
/// holds it (see [`super::stream`]).
pub struct StreamQueue {
    stream_id: u64,
    pub(super) lz_queue: PrunableQueue,
    counting_params: CountingParams,
    /// The packets of each pairing shard of its superkmer file.
    packets_per_shard: u32,
    /// Where the base range of the last packet committed ends.
    last_packet_end_base: u64,
    pub(super) is_ended: bool,
    /// Where its commits spent their time.
    pub(super) commit_times: StreamCommitTimes,
}

impl StreamQueue {
    /// The queue of stream `stream_id`, counting with `counting_params`, its superkmer file
    /// paired in shards of `packets_per_shard` packets.
    pub fn new(stream_id: u64, counting_params: CountingParams, packets_per_shard: u32) -> Self {
        Self {
            stream_id,
            lz_queue: PrunableQueue::new(),
            counting_params,
            packets_per_shard,
            last_packet_end_base: 0,
            is_ended: false,
            commit_times: StreamCommitTimes::default(),
        }
    }

    /// Commits `packet`, the stream's next: its superkmers and copies to the queue; at the
    /// stream's end, the queue is dropped.
    pub fn commit_packet(&mut self, packet: &CutPacket) {
        let started = ggcat_logging::STATS.then(Instant::now);
        self.push_packet(packet);
        if packet.packet_info.stream_end {
            self.lz_queue.drop_queue();
            self.is_ended = true;
        }
        // No prune yet: its time is none.
        let prune_started = ggcat_logging::STATS.then(Instant::now);
        stat!(self.commit_times.record_commit(started, prune_started));
    }

    /// Once the stream ended: its files, its superkmer file `superkmer_file` (if it held any), for
    /// their pairing.
    pub fn take_finished_files(&mut self, superkmer_file: Option<PathBuf>) -> FinishedStreamFiles {
        assert!(self.is_ended, "files of a stream not ended");
        FinishedStreamFiles {
            stream: self.stream_id,
            superkmer_file,
            packets_per_shard: self.packets_per_shard,
        }
    }

    /// The first step of [`Self::commit_packet`]: the packet's queue input, encoded where it was
    /// cut (see [`build_queue_block`]), its ranges collapsed here.
    pub(super) fn push_packet(&mut self, packet: &CutPacket) {
        let (info, block) = (&packet.packet_info, &packet.queue_block);
        assert!(!self.is_ended, "a packet after its stream's end");
        assert_eq!(
            info.base_range.start, self.last_packet_end_base,
            "packet ranges that do not join up"
        );
        // Past it, the queue elements' positions would overflow into their flags.
        assert!(
            info.base_range.end < LZ_STREAM_MAX_BASES,
            "stream {}: a counting stream past {LZ_STREAM_MAX_BASES} bases",
            self.stream_id
        );
        self.last_packet_end_base = info.base_range.end;
        let buffer = &mut self.lz_queue;
        buffer.begin_packet(self.counting_params);
        buffer.push_block(block);
        buffer.end_packet();
    }
}

/// The queue input of packet `packet`, its held superkmers and the edges of its skipped copies
/// `staging`, its skipped copies `destinations`, encoded by `builder` (see
/// [`super::queue::block`]). Each skipped copy counts the k-mers of its full copy between its
/// edges, which its margins gave (see [`super::margins`]), through the whole superkmers of its
/// source there, as a range; the destination's superkmers left from its margins count the rest.
/// In stream order: the superkmers before each copy's skip, then the copy (every whole superkmer
/// of its source, which ends before the copy's full start, is in the queue then), then those
/// after. A run of the queue names its superkmers by the first's local index and their places
/// after it: the local index of a staged superkmer is its place.
pub fn build_queue_block(
    builder: &mut PacketQueueBlockBuilder,
    packet: u64,
    staging: &PacketStaging,
    destinations: &[CopyDestination],
) -> PacketQueueBlock {
    let PacketStaging {
        superkmers: entries,
        copy_edges: edges,
    } = staging;
    debug_assert!(
        entries.is_sorted_by_key(StagedSuperkmer::stream_order_key),
        "superkmers committed out of stream order"
    );
    assert_eq!(
        edges.len(),
        destinations.len(),
        "packet {packet}: skipped copies with no edges"
    );
    let mut next = 0;
    for (local, entry) in entries.iter().enumerate() {
        while let Some(destination) = destinations.get(next)
            && destination.start_base <= entry.start_base
        {
            builder.push_range(&skipped_copy_from_edges(destination, edges[next]));
            next += 1;
        }
        builder.push_superkmer(&PushedSuperkmer {
            start_base: entry.start_base,
            base_len: entry.base_len,
            local_index: local as u32,
            end_kmers_included: entry.end_kmers_included(),
        });
    }
    for (destination, &edges) in destinations[next..].iter().zip(&edges[next..]) {
        builder.push_range(&skipped_copy_from_edges(destination, edges));
    }
    builder.take_block()
}

/// The skipped copy `destination` as the queue takes it: the part of its full copy between its
/// edges `edges`, counted through the whole superkmers of its source there.
fn skipped_copy_from_edges(destination: &CopyDestination, edges: CopyEdges) -> SkippedCopy {
    debug_assert!(
        edges.start_base() < edges.end_base(),
        "{destination:?}: edges {edges:?}"
    );
    SkippedCopy {
        edge_bases: (edges.start_base(), edges.end_base()),
        end_kmers_split: (edges.is_first_kmer_split(), edges.is_last_kmer_split()),
        source_delta: destination.start_base - destination.source_start_base,
    }
}
