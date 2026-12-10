//! The diagnostic counters of a stream's queue: kept with `detailed-stats` only (see the
//! `stat!` macro), and in the crate's tests, which check them.

/// What a queue did, for the log at the end of the bucketing.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    /// Packets committed, superkmers and skipped copies (ranges) pushed.
    pub packets_committed: u64,
    pub superkmers_pushed: u64,
    pub ranges_pushed: u64,
    /// The most elements the queue held at a packet's end, and its run arena's largest capacity.
    pub max_elements_at_packet_end: u64,
    pub max_run_arena_capacity_bytes: u64,
    /// The flush at the stream's end: the superkmers it gave their multiplicities, and its time.
    pub flush_counted_superkmers: u64,
    pub flush_nanos: u64,
    /// Every multiplicity given, summed, and the largest.
    pub multiplicity_sum: u64,
    pub multiplicity_max: u64,
}

impl QueueStats {
    pub fn merge_from(&mut self, other: &Self) {
        self.packets_committed += other.packets_committed;
        self.superkmers_pushed += other.superkmers_pushed;
        self.ranges_pushed += other.ranges_pushed;
        self.max_elements_at_packet_end = self
            .max_elements_at_packet_end
            .max(other.max_elements_at_packet_end);
        self.max_run_arena_capacity_bytes = self
            .max_run_arena_capacity_bytes
            .max(other.max_run_arena_capacity_bytes);
        self.flush_counted_superkmers += other.flush_counted_superkmers;
        self.flush_nanos += other.flush_nanos;
        self.multiplicity_sum += other.multiplicity_sum;
        self.multiplicity_max = self.multiplicity_max.max(other.multiplicity_max);
    }
}
