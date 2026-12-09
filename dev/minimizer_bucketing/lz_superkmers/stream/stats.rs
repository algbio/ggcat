//! The diagnostics of the LZ streams' commits, kept with `detailed-stats` only: the totals of the
//! ended streams' queues, where the commits spent their time, and their log lines.

use super::*;
use crate::lz_superkmers::queue::QueueStats;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Where a stream's commits spent their time, for the log at the end of the bucketing.
#[derive(Copy, Clone, Debug, Default)]
pub struct StreamCommitTimes {
    pub packets_committed: u64,
    /// Every commit, whole.
    pub commit_time: Duration,
    /// The prunes.
    pub prune_time: Duration,
    /// When the first commit started, and the last ended.
    pub first_commit_start: Option<Instant>,
    pub last_commit_end: Option<Instant>,
}

impl StreamCommitTimes {
    /// A commit started at `commit_started`, whose prune started at `prune_started`, ended now:
    /// both timed with `detailed-stats` only.
    pub fn record_commit(
        &mut self,
        commit_started: Option<Instant>,
        prune_started: Option<Instant>,
    ) {
        let (Some(started), Some(prune_started)) = (commit_started, prune_started) else {
            return;
        };
        let ended = Instant::now();
        self.first_commit_start.get_or_insert(started);
        self.prune_time += ended - prune_started;
        self.packets_committed += 1;
        self.commit_time += ended - started;
        self.last_commit_end = Some(ended);
    }

    fn add_totals_from(&mut self, other: &Self) {
        self.packets_committed += other.packets_committed;
        self.commit_time += other.commit_time;
        self.prune_time += other.prune_time;
    }

    fn format_summary(&self) -> String {
        format!(
            "{:.2} s over {} packets (prune {:.2} s)",
            self.commit_time.as_secs_f64(),
            self.packets_committed,
            self.prune_time.as_secs_f64()
        )
    }
}

/// What the commits did, for `detailed-stats`, but the skipped copies and the cuts, always
/// counted.
pub(super) struct StreamRegistryStats {
    /// The streams ended, the packets written, and the skipped copies they brought.
    streams_ended: AtomicU64,
    packets_written: AtomicU64,
    skipped_copies_written: AtomicU64,
    /// The counting streams that continue one cut by a limit (see `StreamCut`).
    streams_continuing_cuts: AtomicU64,
    /// The superkmers held, and the bytes of their records in the superkmer files.
    held_superkmers: AtomicU64,
    held_record_bytes: AtomicU64,
    /// The superkmers dropped as their lanes found them, inside a full copy (see `margins.rs`),
    /// and those kept outside every source range, written to their buckets at once.
    dropped_superkmers: AtomicU64,
    normal_superkmers: AtomicU64,
    /// What the ended streams' queues did, summed; the commits' times, summed, and those of the
    /// stream whose commits took longest.
    queue_totals: Mutex<QueueStats>,
    commit_times_total_and_longest: Mutex<(StreamCommitTimes, StreamCommitTimes)>,
    created_at: Instant,
}

impl Default for StreamRegistryStats {
    fn default() -> Self {
        Self {
            streams_ended: AtomicU64::new(0),
            packets_written: AtomicU64::new(0),
            skipped_copies_written: AtomicU64::new(0),
            streams_continuing_cuts: AtomicU64::new(0),
            held_superkmers: AtomicU64::new(0),
            held_record_bytes: AtomicU64::new(0),
            dropped_superkmers: AtomicU64::new(0),
            normal_superkmers: AtomicU64::new(0),
            queue_totals: Mutex::default(),
            commit_times_total_and_longest: Mutex::default(),
            created_at: Instant::now(),
        }
    }
}

impl StreamRegistryStats {
    /// A packet's records, written to its stream's superkmer file.
    pub(super) fn record_held_bytes<'a>(&self, records: impl Iterator<Item = &'a [u8]>) {
        let bytes = records.map(<[u8]>::len).sum::<usize>();
        self.held_record_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// `packet` is written to its stream's files, its skipped copies counted, and its stream if
    /// it continues a cut one.
    pub(super) fn record_packet_written(&self, packet: &CutPacket) {
        (self.skipped_copies_written)
            .fetch_add(packet.queue_block.range_count() as u64, Ordering::Relaxed);
        if packet.packet_info.cut.is_some() {
            (self.streams_continuing_cuts).fetch_add(1, Ordering::Relaxed);
        }
        stat!(self.packets_written.fetch_add(1, Ordering::Relaxed));
    }
}

impl LzStreamRegistry {
    /// Records that a packet's lanes dropped `dropped_superkmers` superkmers inside full copies,
    /// and kept `normal_superkmers` outside every source range.
    pub fn record_lane_verdicts(&self, dropped_superkmers: u64, normal_superkmers: u64) {
        (self.stats.dropped_superkmers).fetch_add(dropped_superkmers, Ordering::Relaxed);
        (self.stats.normal_superkmers).fetch_add(normal_superkmers, Ordering::Relaxed);
    }

    /// Logs the skipped copies committed and the counting streams continuing cut ones; with `detailed-stats`, what the commits did, the
    /// queues' totals and where the commits spent their time.
    pub fn log_summary(&self) {
        let stats = &self.stats;
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        ggcat_logging::info!(
            "LZ copies: {} destination records, {} streams continuing cut ones",
            load(&stats.skipped_copies_written),
            load(&stats.streams_continuing_cuts)
        );
        if !ggcat_logging::STATS {
            return;
        }
        let queue = *stats.queue_totals.lock();
        let (times, longest) = *stats.commit_times_total_and_longest.lock();
        ggcat_logging::info!(
            "Bucketing: at {:.2} s: {} streams with LZ copies, {} packets, {} destination records, \
             {} superkmers held ({} bytes of records in superkmer files), {} dropped in margins, \
             {} outside the sources to their buckets; queue: {} packets, {} \
             superkmers, {} destinations, peak {} elements, arena {} bytes; commits {}, the \
             longest stream's {}; {}",
            stats.created_at.elapsed().as_secs_f64(),
            load(&stats.streams_ended),
            load(&stats.packets_written),
            load(&stats.skipped_copies_written),
            load(&stats.held_superkmers),
            load(&stats.held_record_bytes),
            load(&stats.dropped_superkmers),
            load(&stats.normal_superkmers),
            queue.packets_committed,
            queue.superkmers_pushed,
            queue.ranges_pushed,
            queue.max_elements_at_packet_end,
            queue.max_run_arena_capacity_bytes,
            times.format_summary(),
            longest.format_summary(),
            format_prune_summary(&queue),
        );
    }

    /// What the ended streams' queues did, summed.
    #[cfg(test)]
    pub(in crate::lz_superkmers) fn queue_totals(&self) -> QueueStats {
        *self.stats.queue_totals.lock()
    }

    /// Logs what an ended stream's queue did and where its commits spent their time, and adds
    /// them to the totals.
    pub(super) fn record_ended_stream(&self, stream: u64, stream_queue: &StreamQueue) {
        let stats = &self.stats;
        let queue = stream_queue.lz_queue.queue_stats();
        stats.streams_ended.fetch_add(1, Ordering::Relaxed);
        (stats.held_superkmers)
            .fetch_add(stream_queue.lz_queue.superkmers_pushed(), Ordering::Relaxed);
        stats.queue_totals.lock().merge_from(&queue);
        {
            let (times, longest) = &mut *stats.commit_times_total_and_longest.lock();
            times.add_totals_from(&stream_queue.commit_times);
            if stream_queue.commit_times.commit_time > longest.commit_time {
                *longest = stream_queue.commit_times;
            }
        }
        let at = |time: Option<Instant>| {
            time.map_or(0.0, |time| (time - stats.created_at).as_secs_f64())
        };
        ggcat_logging::info!(
            "LZ stream {}: {} packets committed from {:.2} s to {:.2} s, busy {:.2} s \
             (prune {:.2} s); {} superkmers, {} destinations, peak {} elements, arena {} bytes; {}",
            stream,
            stream_queue.commit_times.packets_committed,
            at(stream_queue.commit_times.first_commit_start),
            at(stream_queue.commit_times.last_commit_end),
            stream_queue.commit_times.commit_time.as_secs_f64(),
            stream_queue.commit_times.prune_time.as_secs_f64(),
            queue.superkmers_pushed,
            queue.ranges_pushed,
            queue.max_elements_at_packet_end,
            queue.max_run_arena_capacity_bytes,
            format_prune_summary(&queue),
        );
    }
}

/// The prunes of `queue_stats`'s statistics, described.
fn format_prune_summary(queue_stats: &QueueStats) -> String {
    format!(
        "prunes {} ({} for the arena): {} elements removed, {} kept, {} superkmers given, {:.2} s; \
         the last prune: {} superkmers, {:.2} s; multiplicities {}, largest {}",
        queue_stats.prune_count,
        queue_stats.arena_rule_prune_count,
        queue_stats.prune_removed_elements,
        queue_stats.prune_kept_elements,
        queue_stats.prune_counted_superkmers,
        queue_stats.prune_nanos as f64 * 1e-9,
        queue_stats.final_sweep_counted_superkmers,
        queue_stats.final_sweep_nanos as f64 * 1e-9,
        queue_stats.multiplicity_sum,
        queue_stats.multiplicity_max,
    )
}
