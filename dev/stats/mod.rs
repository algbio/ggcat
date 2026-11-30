pub mod macros;

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io::BufWriter,
    ops::AddAssign,
    path::{Path, PathBuf},
    time::Duration,
};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatId(u64);

#[derive(Clone, Copy, Default)]
pub struct PrintableDuration(pub Duration);

impl From<Duration> for PrintableDuration {
    fn from(duration: Duration) -> Self {
        Self(duration)
    }
}

impl AddAssign<Duration> for PrintableDuration {
    fn add_assign(&mut self, other: Duration) {
        self.0.add_assign(other);
    }
}

impl std::fmt::Debug for PrintableDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let secs = self.0.as_secs();
        let millis = self.0.subsec_nanos();
        write!(f, "{}.{}", secs, millis)
    }
}

impl Serialize for PrintableDuration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let secs = self.0.as_secs_f64();
        serializer.serialize_f64(secs)
    }
}

#[derive(Default, Serialize)]
pub struct SubbucketReport {
    pub subbucket_index: usize,
    pub super_kmers_count: usize,
    pub start_time: PrintableDuration,
    pub reset_capacity_time: PrintableDuration,
    pub end_reset_capacity_time: PrintableDuration,
    // pub sequences_count: usize,
}

#[derive(Default, Serialize)]
pub struct InputFileStats {
    pub file_name: PathBuf,
    pub file_size: usize,
    pub start_time: PrintableDuration,
    pub end_time: PrintableDuration,
}

#[derive(Default, Serialize)]
pub struct CompactReport {
    pub report_id: StatId,
    pub bucket_index: usize,
    pub input_files: Vec<InputFileStats>,
    /// The multi-chunk file, if any, then the single-chunk file
    pub output_files: Vec<PathBuf>,
    pub start_time: PrintableDuration,
    pub end_time: PrintableDuration,
    pub subbucket_reports: Vec<SubbucketReport>,
    pub input_total_size: usize,
    pub output_total_size: usize,
    pub compression_ratio: f64,
}

#[derive(Clone, Default, Serialize)]
pub struct KmersMergeBucketReport {
    pub report_id: StatId,
    pub total_sequences: usize,
    pub start_time: PrintableDuration,
    pub elapsed_processor_time: PrintableDuration,
    pub end_processor_time: PrintableDuration,

    pub sequences_sizes: u64,
    pub all_kmers_count: u64,

    pub start_finalize_time: PrintableDuration,
    pub end_finalize_time: PrintableDuration,
    pub output_kmers_count: u64,
}

#[derive(Default, Serialize)]
pub struct BucketMergeInputStat {
    pub id: StatId,
    pub bucket_index: usize,
    pub is_resplit: bool,
    pub input_subbucket_sizes: Vec<usize>,
}

#[derive(Default, Serialize)]
pub struct InputChunkStats {
    pub id: StatId,
    pub index: usize,
    pub sequences_count: usize,
    pub sequences_size: usize,
    pub start_time: PrintableDuration,
    pub end_time: PrintableDuration,
    pub finished_send_time: PrintableDuration,
    pub is_last: bool,
}

#[derive(Default, Serialize)]
pub struct InputChunkProcessStats {
    pub id: StatId,
    pub start_time: PrintableDuration,
    pub end_time: PrintableDuration,
    pub thread_id: StatId,
}

#[derive(Default, Serialize)]
pub struct CompactCheckpointStats {
    pub trigger_time: PrintableDuration,
    pub buckets: Vec<u16>,
    pub trigger_input_chunk: StatId,
    pub thread_id: StatId,
}

#[derive(Default, Serialize)]
pub struct ResplitInfo {
    pub resplit_id: StatId,
    pub bucket_index: usize,
}

#[derive(Default, Serialize)]
pub struct ResplitFinalInfo {
    pub resplit_id: StatId,
    pub start_time: PrintableDuration,
    pub end_time: PrintableDuration,
    pub out_files: Vec<PathBuf>,
}

#[derive(Default, Serialize)]
pub struct RewriteInfo {
    pub rewrite_id: StatId,
    pub bucket_index: usize,
    pub file_name: PathBuf,
}

#[derive(Default, Serialize)]
pub struct ProcessOnlineInfo {
    pub process_id: StatId,
    pub bucket_index: usize,
}

#[derive(Default, Serialize)]
pub struct KmersTransformInputBucketStats {
    pub stat_id: StatId,
    pub paths: Vec<PathBuf>,
    pub sub_bucket_counters: Vec<u64>,
    pub compaction_delta: i64,
    pub compacted: bool,
    pub resplitted: bool,
    pub rewritten: bool,
    pub allow_online_processing: bool,
    pub queue: BinaryHeap<(Reverse<u64>, usize, bool)>,
    pub resplits: Vec<ResplitInfo>,
    pub processed: Vec<ProcessOnlineInfo>,
    pub rewrites: Vec<RewriteInfo>,
    pub threads_ratio: f64,
    pub addr_concurrency: usize,
    pub chunks_concurrency: usize,
    pub concurrency: usize,
    pub total_file_size: usize,
    pub used_hash_bits: usize,
}

#[derive(Serialize)]
pub struct KmersTransformStats {
    pub buckets: Vec<KmersTransformInputBucketStats>,
    pub resplits: Vec<ResplitFinalInfo>,
}

impl KmersTransformStats {
    pub const fn empty() -> Self {
        Self {
            buckets: vec![],
            resplits: vec![],
        }
    }
}

#[derive(Default, Serialize)]
pub struct AssemblerStats {
    pub preprocess_time: PrintableDuration,
    /// The buffers that hold input sequences
    pub input_chunks: Vec<InputChunkStats>,

    /// The processing stats of the input chunks
    pub input_process_stats: Vec<InputChunkProcessStats>,

    /// The compaction reports (every step)
    pub compact_reports: Vec<CompactReport>,
    /// Info about preliminary buckets analysis in the kmers merge phase
    pub bucket_input_merge_stats: Vec<BucketMergeInputStat>,

    pub kmers_merge_stats: Vec<KmersMergeBucketReport>,
    // pub kmers_merge_stats
    // pub kmers_merge_extension_stats
}

impl AssemblerStats {
    pub const fn empty() -> Self {
        Self {
            preprocess_time: PrintableDuration(Duration::from_secs(0)),
            input_chunks: Vec::new(),
            input_process_stats: Vec::new(),
            compact_reports: Vec::new(),
            bucket_input_merge_stats: Vec::new(),
            kmers_merge_stats: Vec::new(),
        }
    }
}

#[derive(Serialize)]
pub struct StatsManager {
    pub input_counter: usize,
    pub assembler: AssemblerStats,
    pub transform: KmersTransformStats,
}

impl StatsManager {
    pub const fn empty() -> Self {
        Self {
            input_counter: 0,
            assembler: AssemblerStats::empty(),
            transform: KmersTransformStats::empty(),
        }
    }
}

impl StatsManager {
    /// Moves every record into `merged`, and the scalars that were set.
    fn drain_into(&mut self, merged: &mut StatsManager) {
        let (from, to) = (&mut self.assembler, &mut merged.assembler);
        if from.preprocess_time.0 != Duration::ZERO {
            to.preprocess_time = from.preprocess_time;
        }
        to.input_chunks.append(&mut from.input_chunks);
        to.input_process_stats.append(&mut from.input_process_stats);
        to.compact_reports.append(&mut from.compact_reports);
        to.bucket_input_merge_stats
            .append(&mut from.bucket_input_merge_stats);
        to.kmers_merge_stats.append(&mut from.kmers_merge_stats);
        let (from, to) = (&mut self.transform, &mut merged.transform);
        to.buckets.append(&mut from.buckets);
        to.resplits.append(&mut from.resplits);
    }
}

/// Every thread's records, each thread writing only its own shard: no lock is shared between
/// the threads that record. The registry keeps the shards alive past their threads, until
/// [`write_stats`] moves their records out.
static REGISTRY: Mutex<Vec<Arc<Mutex<StatsManager>>>> = Mutex::new(Vec::new());

thread_local! {
    static SHARD: Arc<Mutex<StatsManager>> = {
        let shard = Arc::new(Mutex::new(StatsManager::empty()));
        REGISTRY.lock().push(shard.clone());
        shard
    };
}

/// Runs `f` on the calling thread's records.
pub fn with_shard<R>(f: impl FnOnce(&mut StatsManager) -> R) -> R {
    SHARD.with(|shard| f(&mut shard.lock()))
}

/// The records of every shard written so far, which each [`write_stats`] adds to.
pub static STATS: Mutex<StatsManager> = Mutex::new(StatsManager::empty());
static MERGED: Mutex<StatsManager> = Mutex::new(StatsManager::empty());

/// The first start time set: the run's start is kept as an offset from it, which a new run in
/// the same process can overwrite with no lock.
static ANCHOR: OnceLock<Instant> = OnceLock::new();
static START_NANOS: AtomicU64 = AtomicU64::new(0);

/// Sets the run's start time, read by [`start_time`].
pub fn set_start_time(time: Instant) {
    let anchor = *ANCHOR.get_or_init(|| time);
    let nanos = time.saturating_duration_since(anchor).as_nanos() as u64;
    START_NANOS.store(nanos, Ordering::Relaxed);
}

/// The run's start time, as [`set_start_time`] set it last.
pub fn start_time() -> Instant {
    let anchor = *ANCHOR.get().expect("no start time set");
    anchor + Duration::from_nanos(START_NANOS.load(Ordering::Relaxed))
}

/// The input chunks numbered so far.
static INPUT_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// The number of the next input chunk, from 1.
pub fn next_input_chunk_id() -> usize {
    INPUT_COUNTER.fetch_add(1, Ordering::Relaxed) + 1
}

pub fn write_stats(output_file: &Path) {
    let output_file = output_file.with_extension("json");
    let file = BufWriter::new(std::fs::File::create(output_file).unwrap());
    let mut merged = MERGED.lock();
    for shard in REGISTRY.lock().iter() {
        shard.lock().drain_into(&mut merged);
    }
    merged.input_counter = INPUT_COUNTER.load(Ordering::Relaxed);
    serde_json::to_writer(file, &*merged).unwrap();
}
