//! The pairing of a counted stream's held superkmers with their multiplicities, once its last
//! commit is done: the blocks of its superkmer file (see [`super::files`]) of each shard of its
//! packets become a [`PairingJob`], sent through the bucketing's [`PairingQueue`] to the compute
//! threads, which write its superkmers to their buckets with their multiplicities, between
//! packets.
//!
//! The multiplicities are a placeholder: every superkmer is given [`PLACEHOLDER_MULTIPLICITY`].
//! A job reads each packet's block, its records in local order, and gives each record its
//! multiplicity.
//!
//! The queue is a channel. Each compute thread takes a sender and a receiver when it starts; the
//! queue's own sender is dropped by the first thread out of its packets, as no thread can then
//! start a commit. A thread out of its packets drops its sender, then takes the jobs left,
//! blocking, until every sender is dropped: so all threads pair until the last job is sent. A
//! thread waiting for a packet is woken to take a job sent meanwhile.

use super::files::{
    PacketBlockHeader, RECORD_PREFIX_LEN, RecordHeaderDecoder, SuperkmerFileFormat,
};
use crossbeam::channel::{Receiver, Sender, unbounded};
use parallel_processor::buckets::readers::binary_reader::{
    BinaryChunkReader, BinaryReaderChunk, ChunkedBinaryReaderIndex,
};
use parallel_processor::buckets::readers::lock_free_decoder::LockFreeStreamDecoder;
use parallel_processor::execution_manager::executor::PacketsWaker;
use parallel_processor::memory_fs::RemoveFileMode;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/pairing/stats.rs"]
mod stats;
pub use stats::PairingJobStats;
use stats::PairingJobTotals;

/// The multiplicity every held superkmer is given.
pub const PLACEHOLDER_MULTIPLICITY: u64 = 1;

/// A counted stream's superkmer file, written whole by its last commit.
pub struct FinishedStreamFiles {
    pub stream: u64,
    /// Its superkmer file, if it held any superkmer.
    pub superkmer_file: Option<PathBuf>,
    pub packets_per_shard: u32,
}

/// The blocks of a shard of a stream's packets: see the module's documentation.
pub struct PairingJob {
    pub stream: u64,
    pub shard: u32,
    pub packets_per_shard: u32,
    pub superkmer_blocks: Vec<(PacketBlockHeader, BinaryReaderChunk)>,
}

/// The jobs of a stream's file, one per shard of its packets holding any superkmer. The file is
/// removed once the last of its jobs is done, unless `keep_files`.
pub fn split_into_pairing_jobs(files: &FinishedStreamFiles, keep_files: bool) -> Vec<PairingJob> {
    let stream = files.stream;
    let Some(superkmers) = &files.superkmer_file else {
        return Vec::new();
    };
    let remove = if keep_files {
        RemoveFileMode::Keep
    } else {
        RemoveFileMode::Remove { remove_fs: true }
    };
    let shard_packets = files.packets_per_shard;
    let mut jobs = BTreeMap::<u32, PairingJob>::new();
    let new_job = |shard| PairingJob {
        stream,
        shard,
        packets_per_shard: shard_packets,
        superkmer_blocks: Vec::new(),
    };
    let index = ChunkedBinaryReaderIndex::from_file(superkmers, remove);
    let format: SuperkmerFileFormat = index.get_data_format_info();
    assert_eq!(format.packets_per_shard, shard_packets);
    for block in index.into_chunks() {
        // The file's first block, empty, has no header.
        let Some(packet) = block.get_extra_data::<PacketBlockHeader>() else {
            continue;
        };
        let shard = u32::try_from(packet.packet / shard_packets as u64)
            .expect("a stream of more than 4 Gi shards");
        (jobs.entry(shard))
            .or_insert_with(|| new_job(shard))
            .superkmer_blocks
            .push((packet, block));
    }
    jobs.into_values().collect()
}

/// What a compute thread's jobs reuse.
#[derive(Default)]
pub struct PairingScratch {
    /// By packet of the shard, whether it has a block.
    packet_has_block: Vec<bool>,
    chunk_bytes: Vec<u8>,
}

/// Pairs the job `job`: gives each superkmer of its blocks to `emit_superkmer` as (its packet and
/// local index, bucket, second bucket, multiplicity, record bytes), read through `decoder`.
pub fn pair_shard(
    job: PairingJob,
    scratch: &mut PairingScratch,
    decoder: &dyn RecordHeaderDecoder,
    mut emit_superkmer: impl FnMut((u64, u32), u16, u8, u64, &[u8]),
) -> PairingJobStats {
    let PairingJob {
        stream,
        shard,
        packets_per_shard: shard_packets,
        superkmer_blocks: blocks,
    } = job;
    let mut stats = PairingJobStats::default();
    let PairingScratch {
        packet_has_block: has_block,
        chunk_bytes: bytes,
    } = scratch;

    // Each packet's block once, in its shard.
    let first_packet = shard as u64 * shard_packets as u64;
    has_block.clear();
    has_block.resize(shard_packets as usize, false);
    for (block_header, _) in &blocks {
        let packet = block_header.packet;
        let offset = packet
            .checked_sub(first_packet)
            .filter(|&offset| offset < shard_packets as u64)
            .unwrap_or_else(|| panic!("stream {stream}: packet {packet}'s block in shard {shard}"))
            as usize;
        assert!(
            !std::mem::replace(&mut has_block[offset], true),
            "stream {stream}: two blocks of packet {packet}"
        );
    }

    for (block_header, block) in blocks {
        let PacketBlockHeader {
            packet,
            superkmer_count: count,
        } = block_header;
        bytes.clear();
        let mut reader = BinaryChunkReader::<LockFreeStreamDecoder>::new(block);
        reader.read_to_end(bytes).unwrap();
        let mut at = 0;
        for local in 0..count {
            let bucket = u16::from_le_bytes([bytes[at], bytes[at + 1]]);
            let second_bucket = bytes[at + 2];
            let record_start = at + RECORD_PREFIX_LEN;
            let len = decoder
                .decode_record_header(&bytes[record_start..])
                .record_byte_len;
            let record = &bytes[record_start..record_start + len];
            at = record_start + len;
            let multiplicity = PLACEHOLDER_MULTIPLICITY;
            emit_superkmer((packet, local), bucket, second_bucket, multiplicity, record);
            stats.multiplicity_sum += multiplicity;
            stats.superkmers_paired += 1;
        }
        assert_eq!(
            at,
            bytes.len(),
            "stream {stream}: packet {packet}'s block holds more than {count} superkmers"
        );
    }
    stats
}

/// The pairing jobs of the run, see the module's documentation.
pub struct PairingQueue {
    shared_sender: Mutex<Option<Sender<PairingJob>>>,
    receiver: Receiver<PairingJob>,
    /// Wakes the compute threads waiting for a packet, so that they take the jobs.
    packets_waker: OnceLock<PacketsWaker>,
    pub paired_multiplicity_sum: AtomicU64,
    diagnostics: PairingJobTotals,
}

impl Default for PairingQueue {
    fn default() -> Self {
        let (sender, receiver) = unbounded();
        Self {
            shared_sender: Mutex::new(Some(sender)),
            receiver,
            packets_waker: OnceLock::new(),
            paired_multiplicity_sum: AtomicU64::new(0),
            diagnostics: PairingJobTotals::default(),
        }
    }
}

impl PairingQueue {
    /// A compute thread's sender, `None` once the queue's own is dropped, and its receiver.
    pub fn clone_endpoints(&self) -> (Option<Sender<PairingJob>>, Receiver<PairingJob>) {
        (self.shared_sender.lock().clone(), self.receiver.clone())
    }

    /// Sets what wakes the compute threads waiting for a packet: the first thread to run sets it.
    pub fn set_packets_waker(&self, waker: PacketsWaker) {
        let _ = self.packets_waker.set(waker);
    }

    /// Sends `job` through `sender`, waking the threads waiting for a packet.
    pub fn send_job(&self, sender: &Sender<PairingJob>, job: PairingJob) {
        sender.send(job).expect("the pairing queue closed");
        if let Some(waker) = self.packets_waker.get() {
            waker.wake_all();
        }
    }

    /// Whether a job is waiting.
    pub fn has_waiting_jobs(&self) -> bool {
        !self.receiver.is_empty()
    }

    /// Drops the queue's own sender: by the first compute thread out of its packets.
    pub fn drop_shared_sender(&self) {
        self.shared_sender.lock().take();
    }

    /// Counts a job done, of stats `stats`, started at `started` (if timed), after the packets if
    /// `is_tail`.
    pub fn record_job_done(
        &self,
        stats: &PairingJobStats,
        started: Option<Instant>,
        is_tail: bool,
    ) {
        (self.paired_multiplicity_sum).fetch_add(stats.multiplicity_sum, Ordering::Relaxed);
        stat!(self.diagnostics.record_job(stats, started, is_tail));
    }
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/pairing/tests.rs"]
mod tests;
