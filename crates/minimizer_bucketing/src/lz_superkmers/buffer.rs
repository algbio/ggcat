//! A stream's queue of superkmers and ranges that tracks its skipped copies (see [`super::queue`]).
//! The superkmers themselves are in their stream's superkmer file, deferred: the queue keeps
//! their positions and local indices only, and gives each its multiplicity once, at the stream's
//! end.
//!
//! [`StreamQueue`] is what a counting stream's commits do to it (see [`super::stream`]): each
//! packet's queue input pushed in stream order, then, at the stream's end, the flush. Nothing
//! leaves the queue before the flush: the stream's limits bound what it holds (see
//! `io::simd::LzStreamLimits`).

use super::counters::{StreamCountWriter, StreamCounts};
use super::deferred::StreamCountRouter;
use super::lanes::{PacketStaging, StagedSuperkmer};
use super::margins::CopyEdges;
use super::pairing::FinishedStream;
use super::queue::block::{PacketQueueBlock, PacketQueueBlockBuilder};
use super::queue::flush::{self, CountTarget};
use super::queue::{PushedSuperkmer, Queue, QueuePool, SkippedCopy};
#[cfg(any(test, feature = "detailed-stats"))]
use super::queue::QueueStats;
use super::stream::CutPacket;
#[cfg(any(test, feature = "detailed-stats"))]
use super::stream::StreamCommitTimes;
use io::simd::{CopyDestination, LZ_STREAM_MAX_BASES};
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(any(test, feature = "detailed-stats"))]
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

/// The held superkmers of one stream: its queue, taken from the run's pool by the stream's first
/// packet (see [`QueuePool`]) and given back to it by the flush.
pub struct FlushQueue {
    /// Taken by the first packet of a counting stream.
    lz_queue: Option<Queue>,
    pool: Arc<QueuePool>,
    /// Superkmers ever pushed.
    superkmers_pushed: u64,
    #[cfg(any(test, feature = "detailed-stats"))]
    pub stats: QueueStats,
}

impl FlushQueue {
    pub fn new(pool: Arc<QueuePool>) -> Self {
        Self {
            lz_queue: None,
            pool,
            superkmers_pushed: 0,
            #[cfg(any(test, feature = "detailed-stats"))]
            stats: QueueStats::default(),
        }
    }

    pub fn superkmers_pushed(&self) -> u64 {
        self.superkmers_pushed
    }

    #[cfg(any(test, feature = "detailed-stats"))]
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

    /// A packet's queue input, encoded where it was cut (see [`super::queue::block`]), of a
    /// stream counting with `counting_params`.
    pub fn push_block(&mut self, counting_params: CountingParams, block: &PacketQueueBlock) {
        let pool = &self.pool;
        let queue = (self.lz_queue)
            .get_or_insert_with(|| pool.take(counting_params.k, counting_params.m));
        let superkmers = block.superkmer_count() as u64;
        self.superkmers_pushed += superkmers;
        queue.push_block(block);
        stat!({
            let stats = &mut self.stats;
            stats.packets_committed += 1;
            stats.superkmers_pushed += superkmers;
            stats.ranges_pushed += block.range_count() as u64;
            stats.max_elements_at_packet_end =
                (stats.max_elements_at_packet_end).max(queue.elements().len() as u64);
            stats.max_run_arena_capacity_bytes = (stats.max_run_arena_capacity_bytes)
                .max(queue.arena_byte_len_and_capacity().1 as u64);
        });
    }

    /// The flush (see [`flush::flush_queue`]), at the stream's end: every superkmer is given its
    /// multiplicity, to `target`, run by run from the queue's end back. The queue goes back to
    /// the run's pool.
    pub fn flush(&mut self, target: &mut impl CountTarget) {
        let Some(mut queue) = self.lz_queue.take() else {
            return;
        };
        stat_let!(started = super::STATS_ENABLED.then(Instant::now));
        // Read by the diagnostic counters only.
        #[allow(unused_variables)]
        let flushed = flush::flush_queue::<{ super::STATS_ENABLED }>(&mut queue, target);
        self.pool.give(queue);
        stat!({
            let nanos = started.map_or(0, |started| started.elapsed().as_nanos() as u64);
            let stats = &mut self.stats;
            stats.flush_counted_superkmers += flushed.superkmers_given;
            stats.flush_nanos += nanos;
            stats.multiplicity_sum += flushed.multiplicity_sum;
            stats.multiplicity_max = stats.multiplicity_max.max(flushed.multiplicity_max);
        });
    }
}

/// A counting stream's queue, as its commits drive it: only the thread committing the stream
/// holds it (see [`super::stream`]).
pub struct StreamQueue {
    stream_id: u64,
    pub(super) lz_queue: FlushQueue,
    counting_params: CountingParams,
    /// The counts the queue gives, named by packet and local index (see [`super::deferred`]).
    pub(super) deferral: StreamCountRouter,
    /// Where the base range of the last packet committed ends: the stream's span, once ended.
    pub(super) last_packet_end_base: u64,
    pub(super) is_ended: bool,
    /// Once the stream ends: its counts, the counts given and their multiplicities, summed.
    final_counts: Option<(StreamCounts, u64, u64)>,
    /// Where its commits spent their time.
    #[cfg(any(test, feature = "detailed-stats"))]
    pub(super) commit_times: StreamCommitTimes,
}

impl StreamQueue {
    /// The queue of stream `stream_id`, counting with `counting_params`, taken from `pool`.
    pub fn new(stream_id: u64, counting_params: CountingParams, pool: Arc<QueuePool>) -> Self {
        let deferral = StreamCountRouter::new(StreamCountWriter::new());
        Self {
            stream_id,
            lz_queue: FlushQueue::new(pool),
            counting_params,
            deferral,
            last_packet_end_base: 0,
            is_ended: false,
            final_counts: None,
            #[cfg(any(test, feature = "detailed-stats"))]
            commit_times: StreamCommitTimes::default(),
        }
    }

    /// Commits `packet`, the stream's next: its superkmers and copies to the queue, then at the
    /// stream's end the flush.
    pub fn commit_packet(&mut self, packet: &CutPacket) {
        stat_let!(started = ggcat_logging::STATS.then(Instant::now));
        self.push_packet(packet);
        stat_let!(flush_started = ggcat_logging::STATS.then(Instant::now));
        if packet.packet_info.stream_end {
            self.end_stream();
        }
        stat!(self.commit_times.record_commit(started, flush_started));
    }

    /// Once the stream ended: what it leaves for its pairing, its superkmer file `superkmer_file`
    /// (if it held any) and its counts.
    pub fn take_finished_stream(&mut self, superkmer_file: Option<PathBuf>) -> FinishedStream {
        let (counts, counts_given, multiplicity_sum) = self
            .final_counts
            .take()
            .expect("a stream not ended");
        FinishedStream {
            stream: self.stream_id,
            superkmer_file,
            counts,
            counts_given,
            multiplicity_sum,
        }
    }

    /// Once the stream ended: the counts given and their multiplicities, summed (until it is
    /// taken, see [`Self::take_finished_stream`]).
    pub fn counts_given(&self) -> Option<(u64, u64)> {
        (self.final_counts.as_ref()).map(|&(_, given, multiplicity_sum)| (given, multiplicity_sum))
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
        if let Some((first, last)) = block.superkmer_start_bases() {
            (self.deferral).record_pushed_packet(info.packet, first, last, block.superkmer_count());
        }
        self.lz_queue.push_block(self.counting_params, block);
    }

    /// At the stream's end: the flush gives every count, kept for the stream's pairing.
    pub(super) fn end_stream(&mut self) {
        self.lz_queue.flush(&mut self.deferral);
        self.final_counts = Some(self.deferral.take_counts());
        self.is_ended = true;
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
