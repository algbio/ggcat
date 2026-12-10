#[macro_use]
mod tunable;
pub use tunable::{Tunable, TunablesReport, init_tunables};

#[cfg(feature = "tunables")]
#[path = "../../../dev/config/tunables.rs"]
mod tunables_env;

// use crate::RunLengthColorsSerializer;
use parallel_processor::buckets::writers::compressed_binary_writer::{
    CompressedCheckpointSize, CompressionLevelInfo,
};
use parallel_processor::buckets::writers::lock_free_binary_writer::LockFreeCheckpointSize;
use parallel_processor::memory_data_size::MemoryDataSize;
use parallel_processor::memory_fs::file::internal::MemoryFileMode;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

pub type BucketIndexType = u16;
pub type MinimizerType = u32;
pub type ColorIndexType = u32;
pub type ColorCounterType = usize;
pub type MultiplicityCounterType = u32;

// Identifiers, not settings.
pub const PACKETS_PRIORITY_DEFAULT: usize = 0;
pub const PACKETS_PRIORITY_REWRITTEN: usize = 0;
pub const PACKETS_PRIORITY_COMPACT: usize = 1;
pub const PACKETS_PRIORITY_DONE_RESPLIT: usize = 0;
pub const PACKETS_PRIORITY_FILES: usize = 1;

// pub type DefaultColorsSerializer = RunLengthColorsSerializer;

// The tunable members of this group are in the `tunables!` block below.
// Set from the command line.
pub static READ_INTERMEDIATE_QUEUE_MULTIPLIER: AtomicUsize = AtomicUsize::new(2);

// Unused.
pub const KMERS_TRANSFORM_READS_CHUNKS_SIZE: usize = 1024 * 24;

/// The maximum number of threads that can be spawned for each bucket
// Unused.
pub const MAX_KMERS_TRANSFORM_READERS_PER_BUCKET: usize = 4;

// Checkpoint sizes: their types store only the base-2 logarithm of the size, with no getter, so
// they can neither be printed nor range-checked as tunables.
pub const PARTIAL_VECS_CHECKPOINT_SIZE: CompressedCheckpointSize =
    CompressedCheckpointSize::new_from_size(MemoryDataSize::from_mebioctets(2));

pub const MINIMIZER_BUCKETS_CHECKPOINT_SIZE: LockFreeCheckpointSize =
    LockFreeCheckpointSize::new_from_size(MemoryDataSize::from_mebioctets(8));

pub const MINIMIZER_BUCKETS_COMPACTED_CHECKPOINT_SIZE: CompressedCheckpointSize =
    CompressedCheckpointSize::new_from_size(MemoryDataSize::from_mebioctets(8));

pub const PARTIAL_UNITIGS_COMPACTED_CHECKPOINT_SIZE: CompressedCheckpointSize =
    CompressedCheckpointSize::new_from_size(MemoryDataSize::from_mebioctets(8));

// Used as a const generic.
pub const DEFAULT_OUTPUT_BUFFER_SIZE: usize = 1024 * 1024 * 4;

// The tunable members of the resplitting and bucket-size groups are in the `tunables!` block
// below.
// Unused.
pub const MAX_RESPLIT_BUCKETS_COUNT_LOG: usize = 9;

// Unused.
pub const MIN_BUCKET_CHUNKS_FOR_READING_THREAD: usize = 2;

// Unused.
pub const MIN_SUBSPLIT_COUNT: usize = 16;

// Unused.
pub const MAX_INTERMEDIATE_MAP_SIZE: u64 = 1024 * 1024 * 32;

// Assembler include flags
pub const READ_FLAG_INCL_BEGIN: u8 = 1 << 0;
pub const READ_FLAG_INCL_END: u8 = 1 << 1;

// The tunable members of this group are in the `tunables!` block below.
// Used as const generics.
pub const COLORS_SINGLE_INDEX_DEFAULT_COLORS: usize = 1024;
pub const COLORS_BUFFER_DEFAULT_SIZE: usize = 1024 * 16;

// Used as a const generic.
pub const DEFAULT_COMPACTION_MAP_SUBBUCKET_ELEMENTS: usize = 8192;
// Unused.
pub const DEFAULT_COMPACTION_MAP_SUBBUCKET_VEC_ELEMENTS: usize = 8192;
pub const DEFAULT_COMPACTION_STORAGE_PER_BUCKET_SIZE: usize = 8192;
pub const DEFAULT_UNCOMPACTED_TEMP_STORAGE: usize = 2 * DEFAULT_BUCKETS_CHUNK_SIZE as usize;

// Identifiers, not settings.
pub const PRIORITY_SCHEDULING_HIGH: usize = 0;
pub const PRIORITY_SCHEDULING_BASE: usize = 1;
pub const PRIORITY_SCHEDULING_LOW: usize = 2;

// The tunable members of this group are in the `tunables!` block below.
// Used in other constants' initializers.
// Each chunk in a bucket must be between 256KB and 8MB
pub const MIN_BUCKETS_CHUNK_SIZE: u64 = 1024 * 256;
pub const DEFAULT_BUCKETS_CHUNK_SIZE: u64 = 1024 * 1024 * 2;

// Unused.
pub const TARGET_CHUNKS_PER_BUCKET: u64 = 16;

// Used in another constant's initializer, and the memory slack for hash over-reads.
pub const HASH_MAX_OVERREAD: usize = 16;

// Minimum size of the temporary files chunk pool per thread. With too few chunks for the
// threads' open files, the allocator keeps forcing flushes and waiting for free chunks.
// Chunks are only touched when used, so this does not raise the memory usage by itself.
pub const MINIMUM_CHUNKS_POOL_PER_THREAD: MemoryDataSize = MemoryDataSize::from_mebioctets(32);

tunables! {
    pub const READ_INTERMEDIATE_CHUNKS_SIZE: usize = 1024 * 512 * 1;

    #[min = 1]
    pub const FLUSH_QUEUE_FACTOR: usize = 16;

    #[min = 1]
    pub const MAX_SUBPARTITION_SIZE: u64 = 1024 * 1024 * 512;
    #[min = 1]
    pub const MAX_SUBSUBPARTITION_SIZE: usize = 1024 * 128;
    #[min = 1]
    pub const MAX_SUBPARTITIONS_COUNT: u64 = 1 << 11;
    #[min = 1]
    pub const MIN_SUBPARTITIONS_COUNT: u64 = 8;
    pub const MAX_EXTREMITIES_HASHMAP_SIZE: usize = 524288;

    /// The shortest LZ copy of a FASTA input that the SIMD reader follows, the matches that
    /// continue one another merged, in k-mer lengths: this many times `k` bytes, newlines included.
    /// It scales with `k`, as the copies lose `k - 1` bases at each end.
    pub const COPYBACKS_MIN_LEN_PER_K: u32 = 4;
    /// The shortest LZ match the decoders hand over at all, but for those that continue the last
    /// one handed over: the shorter ones never leave their C code.
    pub const COPYBACKS_HARD_MIN_LEN: u32 = 128;
    /// How many times a compressed input must decompress for the SIMD reader to follow its LZ
    /// copies: those of inputs compressing less, as single genomes in gzip do, are too short to use.
    pub const COPYBACKS_MIN_COMPRESSION_RATIO: f64 = 8.0;
    pub const DEFAULT_PER_CPU_BUFFER_SIZE: MemoryDataSize = MemoryDataSize::from_kibioctets(4);

    pub const MINIMUM_GLOBAL_MEMORY: MemoryDataSize = MemoryDataSize::from_gibioctets(2);
    pub const MEMORY_THRESHOLD_CLEAR_START_OFFSET: MemoryDataSize =
        MemoryDataSize::from_mebioctets(512);

    pub const MINIMUM_LOG_DELTA_TIME: Duration = Duration::from_secs(10);

    // A resplitted sub-bucket larger than this multiplier of the sequences average is processed with the hashmap:
    // these are the few sub-buckets that collect a highly repeated sequence (ex. an adapter), where the kmers are
    // much less than the superkmers and the hashmap is faster than sorting
    pub const MAX_RESPLIT_SUBBUCKET_AVERAGE_MULTIPLIER: u64 = 2;
    // A sub-bucket is resplitted if it is larger than this multiplier of the sequences average...
    pub const MAX_SUBBUCKET_AVERAGE_MULTIPLIER: u64 = 8;
    // ...and it has more than this number of sequences. Below this size sorting the whole sub-bucket
    // costs less than resplitting it and sorting the new sub-buckets.
    pub const MIN_RESPLIT_SEQUENCES: u64 = 256 * 1024;
    pub const MIN_AVERAGE_CAP: u64 = 5000;
    #[min = 1]
    pub const MIN_RESPLIT_BUCKETS_COUNT: u64 = 4;
    #[min = 1]
    pub const MAX_RESPLIT_BUCKETS_COUNT: u64 = 1024;
    // A resplitted bucket is split in parts of at least this size, that are processed in parallel
    #[min = 1]
    pub const MIN_RESPLIT_PART_SIZE: u64 = 32 * 1024 * 1024;

    // 1GB of reads max for each bucket
    pub const MIN_BUCKET_SIZE: u64 = 512 * 1024;
    pub const MAX_BUCKET_SIZE: u64 = 1024 * 1024 * 1024;
    // BucketIndexType is u16.
    #[min = 1]
    #[max = 16]
    pub const MIN_BUCKETS_COUNT_LOG: usize = 2;
    #[min = 1]
    #[max = 16]
    pub const DEFAULT_BUCKETS_COUNT_LOG: usize = 10;
    #[min = 1]
    #[max = 16]
    pub const MAX_BUCKETS_COUNT_LOG: usize = 13;

    pub const MIN_SECOND_BUCKET_SIZE: u64 = 2 * 1024;
    pub const MAX_SECOND_BUCKET_SIZE: u64 = 4 * 1024 * 1024;
    // The second-bucket index is stored as a u8, so there are at most 256 second buckets.
    #[min = 0]
    #[max = 8]
    pub const MIN_SECOND_BUCKETS_COUNT_LOG: usize = 1;
    #[min = 0]
    #[max = 8]
    pub const DEFAULT_SECOND_BUCKETS_COUNT_LOG: usize = 6;
    #[min = 0]
    #[max = 8]
    pub const MAX_SECOND_BUCKETS_COUNT_LOG: usize = 8;

    pub const RESPLITTING_MAX_K_M_DIFFERENCE: usize = 10;

    #[min = 1]
    pub const COLORS_SINGLE_BATCH_SIZE: u64 = 20000;
    #[min = 1]
    pub const QUERIES_COUNT_MIN_BATCH: u64 = 1000;
    #[min = 1]
    pub const MAX_COLORMAP_WRITING_THREADS: usize = 24;

    /// Total memory the per-bucket super-kmer deduplicators may hold between them.
    /// Split across the buckets, so the per-bucket window shrinks as the bucket
    /// count grows rather than the total growing with it.
    pub const MINIMIZER_DEDUPLICATION_MEMORY: usize = 2048 * 1024 * 1024;

    /// Collapse ratio, in percent of records removed over one drain window, below
    /// which a bucket's deduplicator is not paying for itself: it stops folding
    /// records and writes them straight out in the narrow form the bucketing
    /// threads already produced. 101 is unreachable, so every window bypasses.
    #[min = 0]
    #[max = 101]
    pub const MINIMIZER_DEDUP_BYPASS_COLLAPSE_PERCENT: u64 = 10;

    /// Smallest window allowed to decide. A drain triggered after a handful of
    /// records says nothing about the input.
    pub const MINIMIZER_DEDUP_BYPASS_MIN_RECORDS: u64 = 4096;

    /// How many storage-fulls of input one bypass covers before the bucket is
    /// measured again.
    ///
    /// A measured window folds a whole storage-full at several times the cost of
    /// forwarding it, so this is what bounds the price of staying adaptive: one
    /// window in sixty-four is under two percent. It is applied in full from the
    /// first bypass rather than ramped up to, because that decision already rests
    /// on a whole window's evidence and ramping would spend most of a run paying
    /// for the small budgets on the way.
    #[min = 1]
    pub const MINIMIZER_DEDUP_BYPASS_SKIP_FACTOR: u32 = 64;

    /// Largest an uncompacted bucket chunk may grow before it is compacted.
    ///
    /// Held down to 2 MiB so that compaction runs often and on little data at a
    /// time, which is what makes a light compaction -- one that never re-reads an
    /// already compacted chunk -- cheap enough to be the common case.
    pub const MAX_BUCKETS_CHUNK_SIZE: u64 = 1024 * 1024 * 2;

    // The soft limit to compaction iterations per bucket, sizes will be chosen to avoid exceeding this threshold
    #[min = 1]
    pub const MAX_COMPACTION_ITERATIONS: u64 = 8;

    pub const MIN_TARGET_CHUNK_SIZE: u64 = MIN_BUCKETS_CHUNK_SIZE;
    #[min = 1]
    pub const DEFAULT_TARGET_CHUNK_SIZE_MULTIPLIER: u64 = 8;
    pub const MAX_TARGET_CHUNK_SIZE: u64 = 1024 * 1024 * 64;

    pub const MAX_INLINE_UNITIG_SIZE: usize = 4096;

    /// How many of the bucketing's readers and compute threads run at once. 0: the compute
    /// threads, plus the readers when superkmers are held, as their streams' commits are the
    /// longest work.
    pub const BUCKETING_SCHEDULER_THREADS: usize = 0;

    /// The packets of one chunk of a counting stream's queue files: its packets' queue inputs are
    /// written to files by chunks of this many packets, and its queue commits a chunk whole once
    /// each of its packets is cut, in chunk order; `always` (the largest value) commits only once
    /// the stream ends.
    #[min = 16]
    pub const LZ_QUEUE_FILE_CHUNK_PACKETS: u64 = 128;
    /// When the parser cuts a counting stream, at the next hand-over or stop, the decoder stream
    /// going on in a new counting stream, counted on its own (the copies whose sources lie before
    /// the cut are parsed): once its packets' skipped copies (`COPIES`), the bases of their
    /// sequences (`PARSED_BASES`), the bases it spans, skips included (`SPAN_BASES`), or its queue
    /// (`ARENA_*`, `QUEUE_ELEMENTS`) reach a hard threshold, or a soft one once it spans
    /// [`LZ_STREAM_SOFT_MIN_WINDOWS`] LZ windows. The queue's counts are fed back by the threads
    /// encoding its packets, late by the packets in flight (see `io::simd::LzStreamFeedback`).
    /// `always` (the largest value) is none.
    ///
    /// Soft: the queue's arena bytes and its elements (the copies and the runs of superkmers).
    /// The largest arenas measured took 14 MiB (their capacity), so the arena limit is a guard.
    /// 400,000 elements against 510,000: the same graphs and counts, 0.3-0.4% fewer copies
    /// skipped, 5-10% more superkmers held, the same time and peak RSS. The span: the queue's
    /// rank bitset takes a bit per 256 k-mers spanned, about 9 MiB at `2^34` bases (140 MiB at
    /// the hard `2^38`); the longest streams measured spanned 7 G bases.
    #[min = 1]
    pub const LZ_STREAM_SOFT_ARENA_BYTES: u64 = 24 << 20;
    #[min = 1]
    pub const LZ_STREAM_SOFT_QUEUE_ELEMENTS: u64 = 400_000;
    #[min = 1]
    pub const LZ_STREAM_SOFT_SPAN_BASES: u64 = 1 << 34;
    #[min = 1]
    pub const LZ_STREAM_SOFT_PARSED_BASES: u64 = u64::MAX;
    /// The LZ windows a counting stream spans at least before a soft limit cuts it: a cut loses
    /// about half a window's copies, so 8 bound the loss to about 6% of the copies, even where
    /// a soft limit is reached within a few windows (copies dense enough to reach 200,000 in 2.7
    /// windows lost 18% of them).
    #[min = 0]
    pub const LZ_STREAM_SOFT_MIN_WINDOWS: u64 = 8;
    /// Hard: whatever the span. Each keeps the stream's queue within bounds, with room for the
    /// packets a cut comes late (checked as bucketing starts, see the queue's
    /// `check_stream_limits`): the copies its ranges (`2^31 - 2`), the bound on its arena bytes
    /// (the worst case of the packets in flight, the real bytes of the others) its run arena
    /// (4 GiB), and with the copies its elements (`2^32`, a run taking an arena byte at least),
    /// the span its positions (`2^39` bases). The arena's bound stays above the worst case of
    /// every packet in flight: about 13 MB each.
    #[min = 1]
    pub const LZ_STREAM_HARD_COPIES: u64 = 1 << 30;
    #[min = 1]
    pub const LZ_STREAM_HARD_ARENA_BOUND: u64 = 1 << 31;
    #[min = 1]
    pub const LZ_STREAM_HARD_SPAN_BASES: u64 = 1 << 38;
}

/// Checks that the tunables that bound one another are in order. Each listed value must be at
/// most the next one.
#[cfg(feature = "tunables")]
pub(crate) fn check_tunables() {
    fn ordered<T: PartialOrd + std::fmt::Debug>(values: &[(&str, T)]) {
        for pair in values.windows(2) {
            assert!(
                pair[0].1 <= pair[1].1,
                "{} = {:?} must be at most {} = {:?}",
                pair[0].0,
                pair[0].1,
                pair[1].0,
                pair[1].1
            );
        }
    }
    // Names each value after its expression, without the leading `*`.
    macro_rules! ordered {
        ($($value:expr),+) => {
            ordered(&[$((stringify!($value).trim_start_matches(['*', ' ']), $value)),+])
        };
    }

    ordered!(
        *MIN_BUCKETS_COUNT_LOG,
        *DEFAULT_BUCKETS_COUNT_LOG,
        *MAX_BUCKETS_COUNT_LOG
    );
    ordered!(
        *MIN_SECOND_BUCKETS_COUNT_LOG,
        *DEFAULT_SECOND_BUCKETS_COUNT_LOG,
        *MAX_SECOND_BUCKETS_COUNT_LOG
    );
    ordered!(*MIN_BUCKET_SIZE, *MAX_BUCKET_SIZE);
    ordered!(*MIN_SECOND_BUCKET_SIZE, *MAX_SECOND_BUCKET_SIZE);
    ordered!(*MIN_SUBPARTITIONS_COUNT, *MAX_SUBPARTITIONS_COUNT);
    ordered!(*MIN_RESPLIT_BUCKETS_COUNT, *MAX_RESPLIT_BUCKETS_COUNT);
    ordered!(*MIN_TARGET_CHUNK_SIZE, *MAX_TARGET_CHUNK_SIZE);
    ordered!(DEFAULT_BUCKETS_CHUNK_SIZE, *MAX_BUCKETS_CHUNK_SIZE);
}

// Higher priority means faster swap to disk
pub struct SwapPriority {}
#[allow(non_upper_case_globals)]
impl SwapPriority {
    pub const MinimizerUncompressedTempBuckets: usize = 0;
    pub const ResplitBuckets: usize = 0;
    pub const MinimizerBuckets: usize = 1;
    pub const FinalMaps: usize = 1;
    pub const ResultBuckets: usize = 1;
    pub const HashBuckets: usize = 2;
    pub const QueryCounters: usize = 2;
    pub const ReorganizeReads: usize = 3;
    pub const LinksBuckets: usize = 3;
    pub const LinkPairs: usize = 4;
    pub const KmersMergeTempColors: usize = 4;
    pub const ColoredQueryBuckets: usize = 5;
    pub const KmersMergeBuckets: usize = 6;
    pub const OversizeUnitigs: usize = 7;
}

// Functions depending on global config parameters set at runtime
pub static KEEP_FILES: AtomicBool = AtomicBool::new(false);
pub static INTERMEDIATE_COMPRESSION_LEVEL_SLOW: AtomicU32 = AtomicU32::new(3);
pub static INTERMEDIATE_COMPRESSION_LEVEL_FAST: AtomicU32 = AtomicU32::new(0);
pub static OUTPUT_COMPRESSION_LEVEL: AtomicU32 = AtomicU32::new(2);
pub static PREFER_MEMORY: AtomicBool = AtomicBool::new(false);
/// Whether the next builds read their inputs whole, ignoring their LZ copies.
pub static LZ_OFF: AtomicBool = AtomicBool::new(false);
/// For the next builds, the soft limits of a counting stream in place of
/// [`LZ_STREAM_SOFT_PARSED_BASES`] and [`LZ_STREAM_SOFT_QUEUE_ELEMENTS`], which are read once
/// per process: 0 is no override.
pub static LZ_STREAM_SOFT_PARSED_BASES_OVERRIDE: AtomicU64 = AtomicU64::new(0);
pub static LZ_STREAM_SOFT_QUEUE_ELEMENTS_OVERRIDE: AtomicU64 = AtomicU64::new(0);
/// For the next builds, [`LZ_STREAM_SOFT_MIN_WINDOWS`] in its place: `u64::MAX` is no override,
/// as 0 windows is a value.
pub static LZ_STREAM_SOFT_MIN_WINDOWS_OVERRIDE: AtomicU64 = AtomicU64::new(u64::MAX);

/// The soft limits of a counting stream, parsed bases, queue elements, then the windows it spans at
/// least before they cut it: the overrides if set, else the tunables.
pub fn lz_stream_soft_limits() -> (u64, u64, u64) {
    let pick = |over: &AtomicU64, tunable: u64| match over.load(Ordering::Relaxed) {
        0 => tunable,
        value => value,
    };
    let min_windows = match LZ_STREAM_SOFT_MIN_WINDOWS_OVERRIDE.load(Ordering::Relaxed) {
        u64::MAX => *LZ_STREAM_SOFT_MIN_WINDOWS,
        value => value,
    };
    (
        pick(
            &LZ_STREAM_SOFT_PARSED_BASES_OVERRIDE,
            *LZ_STREAM_SOFT_PARSED_BASES,
        ),
        pick(
            &LZ_STREAM_SOFT_QUEUE_ELEMENTS_OVERRIDE,
            *LZ_STREAM_SOFT_QUEUE_ELEMENTS,
        ),
        min_windows,
    )
}

pub fn get_memory_mode(swap_priority: usize) -> MemoryFileMode {
    if PREFER_MEMORY.load(Ordering::Relaxed) {
        MemoryFileMode::PreferMemory { swap_priority }
    } else {
        MemoryFileMode::DiskOnly
    }
}

pub fn get_compression_level_info() -> CompressionLevelInfo {
    CompressionLevelInfo {
        fast_disk: INTERMEDIATE_COMPRESSION_LEVEL_FAST.load(Ordering::Relaxed),
        slow_disk: INTERMEDIATE_COMPRESSION_LEVEL_SLOW.load(Ordering::Relaxed),
    }
}
