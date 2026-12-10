//! The queue replay benchmark's stream (`dev/minimizer_bucketing/benches/lz-queue-replay.rs`): a counting stream's commits
//! replayed from a capture (see [`super::super::capture`]), timed by step. Compiled in, but only
//! the bench and the counting tests use it.

use super::*;
use crate::lz_superkmers::queue::QueueStats;
use std::time::{Duration, Instant};

/// A counting stream's queue replayed from the capture of its commits (see [`super::super::capture`]),
/// its counts kept in memory until it is dropped: the queue replay benchmark's. Each commit runs
/// the steps of a real one, timed apart.
pub struct QueueReplay {
    stream_queue: StreamQueue,
    /// The most bytes of the queue's run arena after a commit, and the longest queue then.
    max_run_arena_capacity_bytes: usize,
    max_elements: usize,
}

/// The time a replay spent in each step of its commits: the packets' superkmers and copies to the
/// queue, and the flush at the stream's end.
#[derive(Copy, Clone, Debug, Default)]
pub struct ReplayStepTimes {
    pub push_time: Duration,
    pub flush_time: Duration,
}

impl QueueReplay {
    /// A replay of a stream counting with `counting`.
    pub fn new(counting: CountingParams) -> Self {
        Self {
            stream_queue: StreamQueue::new(0, counting, Default::default()),
            max_run_arena_capacity_bytes: 0,
            max_elements: 0,
        }
    }

    /// Commits the captured packet `packet`, as the stream's next, adding each step's time to
    /// `times`; its queue input is dropped then.
    pub fn commit_and_free_queue_input(
        &mut self,
        packet: &mut CutPacket,
        times: &mut ReplayStepTimes,
    ) {
        self.commit_keeping_packet(packet, times);
        packet.queue_block = Default::default();
    }

    /// [`Self::commit_and_free_queue_input`] leaving the packet as it was: for a capture replayed by
    /// several queues at once.
    pub fn commit_keeping_packet(&mut self, packet: &CutPacket, times: &mut ReplayStepTimes) {
        let queue = &mut self.stream_queue;
        let started = Instant::now();
        queue.push_packet(packet);
        times.push_time += started.elapsed();
        // Before the flush, at its longest.
        self.max_elements = self.max_elements.max(queue.lz_queue.queue_element_count());
        self.max_run_arena_capacity_bytes =
            (self.max_run_arena_capacity_bytes).max(queue.lz_queue.run_arena_capacity_bytes());
        if packet.packet_info.stream_end {
            let flush_started = Instant::now();
            queue.end_stream();
            times.flush_time += flush_started.elapsed();
        }
    }

    /// The most bytes of the queue's run arena after a commit.
    pub fn max_run_arena_capacity_bytes(&self) -> usize {
        self.max_run_arena_capacity_bytes
    }

    /// The most elements the queue held.
    pub fn max_elements(&self) -> usize {
        self.max_elements
    }

    /// Whether the stream's end was replayed.
    pub fn is_stream_ended(&self) -> bool {
        self.stream_queue.is_ended
    }

    /// The multiplicities the queue gave, summed: once the stream's end was replayed.
    pub fn multiplicity_sum(&self) -> u64 {
        self.stream_queue.counts_given().map_or(0, |(_, sum)| sum)
    }

    /// The queue's diagnostic counters: kept with `detailed-stats` only.
    pub fn queue_stats(&self) -> QueueStats {
        self.stream_queue.lz_queue.queue_stats()
    }
}
