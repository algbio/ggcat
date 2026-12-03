//! The buckets waiting for a compaction, shared by the bucketing's compute threads.
//!
//! Whatever calls for a compaction only queues its bucket: a write that made a new chunk of it.
//! The compute threads
//! run the queued compactions when no packet is waiting for them (see
//! `ExecutorAddressOperations::receive_packet_or`), and drain the queue once the packets end. A
//! thread that queued a compaction while more than [`CompactionQueue::new`]'s limit wait runs
//! some itself before going on, so that the uncompacted chunks cannot pile up while every thread
//! is busy with packets.

use config::BucketIndexType;
use crossbeam::channel::{Receiver, Sender, unbounded};
use parallel_processor::execution_manager::executor::PacketsWaker;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

pub struct CompactionQueue {
    sender: Sender<BucketIndexType>,
    receiver: Receiver<BucketIndexType>,
    /// By bucket, whether it is queued: a bucket is queued once, as its compaction takes all its
    /// uncompacted chunks that are ready.
    queued: Vec<AtomicBool>,
    /// Wakes the compute threads waiting for a packet, so that they take the compaction.
    waker: OnceLock<PacketsWaker>,
    /// Past how many queued compactions a thread that queued one helps.
    help_above: usize,
}

impl CompactionQueue {
    /// The queue of `buckets` buckets, whose producers help past `help_above` queued compactions.
    pub fn new(buckets: usize, help_above: usize) -> Self {
        let (sender, receiver) = unbounded();
        Self {
            sender,
            receiver,
            queued: (0..buckets).map(|_| AtomicBool::new(false)).collect(),
            waker: OnceLock::new(),
            help_above,
        }
    }

    /// Sets what wakes the compute threads waiting for a packet: the first thread to run sets it.
    pub fn set_waker(&self, waker: PacketsWaker) {
        let _ = self.waker.set(waker);
    }

    /// Queues bucket `bucket` for a compaction, unless it is queued already.
    pub fn push(&self, bucket: BucketIndexType) {
        if self.queued[bucket as usize].swap(true, Ordering::AcqRel) {
            return;
        }
        self.sender.send(bucket).unwrap();
        if let Some(waker) = self.waker.get() {
            waker.wake_all();
        }
    }

    /// Whether a compaction is queued.
    pub fn has_jobs(&self) -> bool {
        !self.receiver.is_empty()
    }

    /// The next bucket to compact, if any: from now on it can be queued again, so that a chunk
    /// made while it is compacted calls for another compaction.
    pub fn pop(&self) -> Option<BucketIndexType> {
        let bucket = self.receiver.try_recv().ok()?;
        self.queued[bucket as usize].store(false, Ordering::Release);
        Some(bucket)
    }

    /// Whether a thread that queued compactions should run some before going on.
    pub fn needs_help(&self) -> bool {
        self.receiver.len() > self.help_above
    }
}
