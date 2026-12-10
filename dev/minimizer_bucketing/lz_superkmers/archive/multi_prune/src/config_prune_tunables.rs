// The prune tunables of crates/config/src/lib.rs (inside its `tunables!` block), 2026-12-09.
    /// The smallest queue length (elements: runs of superkmers and ranges) at which a stream's
    /// queue prunes the elements no later copy can reach, at a packet's end (ahead of a packet
    /// estimated to reach it); `always` (the largest value) never prunes them.
    pub const LZ_QUEUE_PRUNE_MIN_ELEMENTS: u64 = 1_000_000;
    /// How many times the elements a prune kept the queue grows to before it prunes again, if past
    /// [`LZ_QUEUE_PRUNE_MIN_ELEMENTS`]: the prunes' work stays proportional to the elements pushed.
    #[min = 1.0]
    pub const LZ_QUEUE_PRUNE_GROWTH_FACTOR: f64 = 2.0;
    /// From which share of the next prune's length a packet estimated to reallocate the queue's
    /// run arena prunes first, so that the arena keeps its size; 0 never.
    pub const LZ_QUEUE_PRUNE_ARENA_RATIO: f64 = 0.85;
