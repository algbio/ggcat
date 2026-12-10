//! A stream's queue of superkmers and ranges that tracks its skipped copies (see [`super::queue`]).
//! The superkmers themselves are in their stream's superkmer file, deferred: the queue keeps
//! their positions and local indices only, and gives each its multiplicity once.
//!
//! [`StreamQueue`] is what a counting stream's commits do to it (see [`super::stream`]): each
//! packet's superkmers and skipped copies pushed in stream order, the prunes, and the final sweep.

use super::counters::StreamCountWriter;
use super::deferred::{CountingFilesConfig, StreamCountRouter};
use super::lanes::{PacketStaging, StagedSuperkmer};
use super::margins::CopyEdges;
use super::pairing::FinishedStreamFiles;
use super::queue::block::{PacketQueueBlock, PacketQueueBlockBuilder};
use super::queue::prune::{self, PruneSummary, PruneWorkspace};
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

/// The weight of the last packet in the estimate of a packet's growth (an exponential average).
const PACKET_GROWTH_AVERAGE_WEIGHT: f64 = 1.0 / 8.0;

/// The held superkmers of one stream, see the module's documentation.
#[derive(Default)]
pub struct PrunableQueue {
    /// Made by the first packet of a counting stream.
    lz_queue: Option<Queue>,
    prune_workspace: PruneWorkspace,
    /// Superkmers ever pushed.
    superkmers_pushed: u64,
    /// The multiplicities given so far, summed.
    given_multiplicity_sum: u64,
    /// The elements and the arena bytes the queue held when the open packet began.
    open_packet_start_size: (usize, usize),
    /// The growth of one packet, estimated: elements and arena bytes, the exponential average of
    /// the packets', and the last one's.
    packet_growth_average: (f64, f64),
    last_packet_growth: (f64, f64),
    /// The packets ended.
    packets_ended: u64,
    pub stats: QueueStats,
}

impl PrunableQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn superkmers_pushed(&self) -> u64 {
        self.superkmers_pushed
    }

    /// The multiplicities the queue gave so far, summed.
    pub fn given_multiplicity_sum(&self) -> u64 {
        self.given_multiplicity_sum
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
        self.open_packet_start_size = (
            queue.elements().len(),
            queue.arena_byte_len_and_capacity().0,
        );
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

    /// The open packet ends: its growth goes to the estimate of the next one's.
    pub fn end_packet_record_growth(&mut self) {
        let Some(queue) = &mut self.lz_queue else {
            return;
        };
        queue.end_packet();
        let (elements, arena) = (
            queue.elements().len(),
            queue.arena_byte_len_and_capacity().0,
        );
        let grown = (
            elements.saturating_sub(self.open_packet_start_size.0) as f64,
            arena.saturating_sub(self.open_packet_start_size.1) as f64,
        );
        let average = &mut self.packet_growth_average;
        if self.packets_ended == 0 {
            *average = grown;
        } else {
            average.0 += (grown.0 - average.0) * PACKET_GROWTH_AVERAGE_WEIGHT;
            average.1 += (grown.1 - average.1) * PACKET_GROWTH_AVERAGE_WEIGHT;
        }
        self.last_packet_growth = grown;
        self.packets_ended += 1;
        stat!({
            self.stats.max_elements_at_packet_end =
                self.stats.max_elements_at_packet_end.max(elements as u64);
            self.stats.max_run_arena_capacity_bytes = (self.stats.max_run_arena_capacity_bytes)
                .max(queue.arena_byte_len_and_capacity().1 as u64);
        });
    }

    /// Whether to prune now, at a packet's end, so that the next packet (as large as the larger of
    /// the last one and the average) does not take the queue to `element_limit` elements; or, once
    /// the queue would hold `arena_element_ratio` times `element_limit` elements, does not
    /// reallocate the run arena (the prune compacts it instead). Returns the reason: `Some(true)`
    /// the arena's.
    pub fn prune_due_check(&self, element_limit: u64, arena_element_ratio: f64) -> Option<bool> {
        let queue = self.lz_queue.as_ref()?;
        let next = |at: usize| self.estimated_packet_growth(at);
        let elements = queue.elements().len() as f64 + next(0);
        if elements >= element_limit as f64 {
            return Some(false);
        }
        let (len, capacity) = queue.arena_byte_len_and_capacity();
        (arena_element_ratio > 0.0
            && elements >= arena_element_ratio * element_limit as f64
            && len as f64 + next(1) > capacity as f64)
            .then_some(true)
    }

    /// The estimate of the next packet's growth: elements (`element_or_arena` 0) or arena bytes
    /// (`element_or_arena` 1).
    fn estimated_packet_growth(&self, element_or_arena: usize) -> f64 {
        let (average, last) = if element_or_arena == 0 {
            (self.packet_growth_average.0, self.last_packet_growth.0)
        } else {
            (self.packet_growth_average.1, self.last_packet_growth.1)
        };
        average.max(last)
    }

    /// A prune (see [`prune::prune_queue`]): the elements ending in the last `live_kmer_len` k-mers
    /// of the queue and everything they reach are kept; every superkmer removed is given its
    /// multiplicity, `give_multiplicity(start, local, multiplicity)`, from the queue's end back; at
    /// the stream's end (`is_final_sweep`), every superkmer left, and the queue is dropped.
    /// `is_arena_triggered`: the arena's rule asked for it (statistics only).
    pub fn prune(
        &mut self,
        live_kmer_len: u64,
        is_final_sweep: bool,
        is_arena_triggered: bool,
        give_multiplicity: &mut impl FnMut(u64, u32, u64),
    ) -> PruneSummary {
        let Some(queue) = &mut self.lz_queue else {
            return PruneSummary::default();
        };
        let started = super::STATS_ENABLED.then(Instant::now);
        let pruned = prune::prune_queue::<{ super::STATS_ENABLED }>(
            queue,
            &mut self.prune_workspace,
            live_kmer_len,
            is_final_sweep,
            give_multiplicity,
        );
        self.given_multiplicity_sum += pruned.multiplicity_sum;
        stat!({
            let nanos = started.map_or(0, |started| started.elapsed().as_nanos() as u64);
            let stats = &mut self.stats;
            if is_final_sweep {
                stats.final_sweep_counted_superkmers += pruned.superkmers_given;
                stats.final_sweep_nanos += nanos;
            } else {
                stats.prune_count += 1;
                stats.arena_rule_prune_count += is_arena_triggered as u64;
                stats.prune_removed_elements += pruned.removed_elements as u64;
                stats.prune_kept_elements += pruned.kept_elements as u64;
                stats.prune_counted_superkmers += pruned.superkmers_given;
                stats.prune_nanos += nanos;
            }
            stats.multiplicity_sum += pruned.multiplicity_sum;
            stats.multiplicity_max = stats.multiplicity_max.max(pruned.multiplicity_max);
        });
        if is_final_sweep {
            self.lz_queue = None;
            self.prune_workspace = PruneWorkspace::default();
        }
        pruned
    }

    /// The first base of the queue's first element, if any: no superkmer left starts before it.
    pub fn front_element_kmer_start(&self) -> Option<u64> {
        let queue = self.lz_queue.as_ref()?;
        queue.elements().front().map(|element| element.start_kmer())
    }
}

/// A counting stream's queue, as its commits drive it: only the thread committing the stream
/// holds it (see [`super::stream`]).
pub struct StreamQueue {
    stream_id: u64,
    pub(super) lz_queue: PrunableQueue,
    counting_params: CountingParams,
    /// The packets of each pairing shard of its files.
    packets_per_shard: u32,
    /// The counts the queue gives, named by packet and local index (see [`super::deferred`]).
    deferral: StreamCountRouter,
    /// The queue's length (elements) at which it is pruned next (see
    /// [`PrunableQueue::prune_due_check`]): at least `min_prune_element_count`
    /// ([`config::LZ_QUEUE_PRUNE_MIN_ELEMENTS`]), and `prune_growth_factor` times what the last
    /// prune kept ([`config::LZ_QUEUE_PRUNE_GROWTH_FACTOR`]), so that the prunes' work stays
    /// proportional to the elements pushed; from `arena_prune_ratio` of it, a packet that would
    /// reallocate the run arena prunes first ([`config::LZ_QUEUE_PRUNE_ARENA_RATIO`]).
    next_prune_element_count: u64,
    min_prune_element_count: u64,
    prune_growth_factor: f64,
    arena_prune_ratio: f64,
    pub(super) prune_count: u64,
    /// Where the base range of the last packet committed ends.
    last_packet_end_base: u64,
    /// The stream's LZ window, the largest its packets said.
    max_lz_window_bytes: u64,
    pub(super) is_ended: bool,
    /// Once the stream ends: its count file, the counts given and their multiplicities, summed.
    final_count_file: Option<(Option<PathBuf>, u64, u64)>,
    /// Where its commits spent their time.
    pub(super) commit_times: StreamCommitTimes,
}

impl StreamQueue {
    /// The queue of stream `stream_id`, counting with `counting_params`, its counts to its count
    /// file as `files_config` says.
    pub fn create(
        stream_id: u64,
        counting_params: CountingParams,
        files_config: &CountingFilesConfig,
    ) -> Self {
        let counters = StreamCountWriter::new(
            &files_config.folder,
            stream_id,
            files_config.packets_per_shard,
        );
        Self::new(
            stream_id,
            counting_params,
            StreamCountRouter::new(counters),
            files_config.packets_per_shard,
        )
    }

    /// The queue of stream `stream_id`, counting with `counting_params`, giving its counts to
    /// `deferral`, its files in pairing shards of `packets_per_shard` packets.
    pub fn new(
        stream_id: u64,
        counting_params: CountingParams,
        deferral: StreamCountRouter,
        packets_per_shard: u32,
    ) -> Self {
        let min_prune_element_count = *config::LZ_QUEUE_PRUNE_MIN_ELEMENTS;
        Self {
            stream_id,
            lz_queue: PrunableQueue::new(),
            counting_params,
            packets_per_shard,
            deferral,
            next_prune_element_count: min_prune_element_count,
            min_prune_element_count,
            prune_growth_factor: *config::LZ_QUEUE_PRUNE_GROWTH_FACTOR,
            arena_prune_ratio: *config::LZ_QUEUE_PRUNE_ARENA_RATIO,
            prune_count: 0,
            last_packet_end_base: 0,
            max_lz_window_bytes: 0,
            is_ended: false,
            final_count_file: None,
            commit_times: StreamCommitTimes::default(),
        }
    }

    /// Commits `packet`, the stream's next: its superkmers and copies to the queue, then the
    /// prune, or at the stream's end the final sweep.
    pub fn commit_packet(&mut self, packet: &CutPacket) {
        let started = ggcat_logging::STATS.then(Instant::now);
        self.push_packet(packet);
        if packet.packet_info.stream_end {
            self.end_stream();
        }
        let prune_started = ggcat_logging::STATS.then(Instant::now);
        if !packet.packet_info.stream_end {
            self.prune_if_due();
        }
        stat!(self.commit_times.record_commit(started, prune_started));
    }

    /// Once the stream ended: its files, its superkmer file `superkmer_file` (if it held any) and
    /// its count file, for their pairing.
    pub fn take_finished_files(&mut self, superkmer_file: Option<PathBuf>) -> FinishedStreamFiles {
        let (counts, counts_given, multiplicity_sum) = self
            .final_count_file
            .take()
            .expect("files of a stream not ended");
        FinishedStreamFiles {
            stream: self.stream_id,
            superkmer_file,
            count_file: counts,
            packets_per_shard: self.packets_per_shard,
            counts_given,
            multiplicity_sum,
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
        self.max_lz_window_bytes = self.max_lz_window_bytes.max(info.window);
        if let Some((first, last)) = block.superkmer_start_bases() {
            self.deferral.record_pushed_packet(info.packet, first, last);
        }
        let buffer = &mut self.lz_queue;
        buffer.begin_packet(self.counting_params);
        buffer.push_block(block);
        buffer.end_packet_record_growth();
    }

    /// The k-mers at the queue's end a later copy may still reach: a later copy's source is at
    /// most the LZ window back (taken in bytes, never fewer than bases), and its full source
    /// reaches a margin further.
    fn live_kmer_len(&self) -> u64 {
        self.max_lz_window_bytes + (2 * self.counting_params.k - self.counting_params.m) as u64
    }

    /// The prune at the end of a packet, if due (see [`PrunableQueue::prune_due_check`]): the
    /// elements no later copy can reach, once there are enough of them.
    pub(super) fn prune_if_due(&mut self) {
        let Some(by_arena) = self
            .lz_queue
            .prune_due_check(self.next_prune_element_count, self.arena_prune_ratio)
        else {
            return;
        };
        let live = self.live_kmer_len();
        let deferral = &mut self.deferral;
        deferral.begin_count_walk();
        let pruned =
            (self.lz_queue).prune(live, false, by_arena, &mut |start, local, multiplicity| {
                deferral.route_count(start, local, multiplicity)
            });
        deferral.end_count_walk(self.lz_queue.front_element_kmer_start());
        self.prune_count += 1;
        self.next_prune_element_count = (self.min_prune_element_count)
            .max((self.prune_growth_factor * pruned.kept_elements as f64) as u64);
    }

    /// At the stream's end: the final sweep gives the counts left, and the count file is written
    /// whole.
    pub(super) fn end_stream(&mut self) {
        let live = self.live_kmer_len();
        let deferral = &mut self.deferral;
        deferral.begin_count_walk();
        (self.lz_queue).prune(live, true, false, &mut |start, local, multiplicity| {
            deferral.route_count(start, local, multiplicity)
        });
        deferral.end_count_walk(None);
        let (path, given, multiplicity_sum) = deferral.close_count_file();
        assert_eq!(
            multiplicity_sum,
            self.lz_queue.given_multiplicity_sum(),
            "the count file's multiplicities differ from the queue's"
        );
        self.final_count_file = Some((path, given, multiplicity_sum));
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
