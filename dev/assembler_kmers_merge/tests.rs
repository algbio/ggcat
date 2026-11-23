use colors::colors_manager::{ColorsManager, ColorsMergeManager};
use colors::non_colored::NonColoredManager;
use config::{FLUSH_QUEUE_FACTOR, KEEP_FILES, PREFER_MEMORY};
use hashes::cn_seqhash::u128::CanonicalSeqHashFactory;
use io::concurrent::temp_reads::creads_utils::ReadsCheckpointData;
use minimizer_bucketing::MinimizerBucketMode;
use parallel_processor::buckets::readers::binary_reader::{
    BinaryReaderChunk, ChunkedBinaryReaderIndex,
};
use parallel_processor::buckets::{BucketsCount, ExtraBuckets};
use parallel_processor::memory_data_size::MemoryDataSize;
use parallel_processor::memory_fs::{MemoryFs, RemoveFileMode};
use rayon::ThreadPoolBuilder;
use std::cmp::max;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::ParallelKmersMergeFactory;

#[test]
#[ignore]
fn test_deserialization_mismatch() {
    let mut bucket_chunks = vec![];

    type F = ParallelKmersMergeFactory<CanonicalSeqHashFactory, NonColoredManager>;

    let paths = [
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-15123.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-16937.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-18709.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-6164.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-2799.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-mult-13259.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-20523.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-mult-21902.dat.0",
        "../../.temp_files/build_graph_8a973650-c549-4eb9-b9b1-ccac626dcfbe/comp-single-21902.dat.0",
    ];

    for file in &paths {
        let file_index = ChunkedBinaryReaderIndex::from_file(
            file,
            RemoveFileMode::Remove {
                remove_fs: false, // !KEEP_FILES.load(Ordering::Relaxed),
            },
        );

        let data_format = file_index.get_data_format_info::<MinimizerBucketMode>();

        bucket_chunks.extend(
            file_index
                .into_chunks()
                .into_iter()
                // The first element is empty and has no extra data, skip it
                .filter_map(|c| {
                    Some((
                        (
                            c.get_extra_data::<ReadsCheckpointData>()?,
                            data_format,
                            c.get_unique_file_id(),
                        ),
                        c,
                    ))
                }),
        );
    }

    bucket_chunks.sort_by_key(|c| c.0.0.target_subbucket);

    let mut sub_buckets: Vec<(
        Vec<(ReadsCheckpointData, MinimizerBucketMode, usize)>,
        Vec<BinaryReaderChunk>,
    )> = vec![];
    for chunk in bucket_chunks {
        if let Some(last) = sub_buckets.last_mut() {
            if last.0[last.0.len() - 1].0.target_subbucket == chunk.0.0.target_subbucket {
                last.0.push(chunk.0);
                last.1.push(chunk.1);
            } else {
                sub_buckets.push((vec![chunk.0], vec![chunk.1]));
            }
        } else {
            sub_buckets.push((vec![chunk.0], vec![chunk.1]));
        }
    }

    for (mut info, chunks) in sub_buckets {
        let mut single_chunks = vec![];
        let mut multi_chunks = vec![];

        // if info[0].0.target_subbucket != 54 {
        //     continue;
        // }

        // println!("Infos: {:?}", info[0].0.sequences_count);

        for (chunk, info) in chunks.into_iter().zip(info.iter()) {
            match info.1 {
                MinimizerBucketMode::Single | MinimizerBucketMode::UncompactedNarrow => {
                    unreachable!("uncompacted chunks are consumed by the compactor")
                }
                MinimizerBucketMode::SingleGrouped => single_chunks.push(chunk),
                MinimizerBucketMode::Compacted => multi_chunks.push(chunk),
            }
        }

        let mut tot_count = 0;

        info.dedup_by(|a, b| a == b);

        let sum_tot_count = info.iter().map(|i| i.0.sequences_count).sum::<usize>();

        println!(
            "Found {} buckets for sub-bucket {}/{} => total seq count: {} vs {} => correct: {}",
            info.len(),
            0,
            // index,
            info[0].0.target_subbucket,
            sum_tot_count,
            tot_count,
            sum_tot_count == tot_count
        );
    }
}

#[ignore]
#[test]
fn test_single_bucket_processing() {
    const TEMP_DIR: &str = "../../../../temp-gut-test-new";

    let buckets_count = BucketsCount::new(10, ExtraBuckets::None);
    let second_buckets_count = BucketsCount::new(4, ExtraBuckets::None);

    // let buckets =
    //     generate_bucket_names(Path::new(TEMP_DIR).join("bucket"), buckets_count, None)
    //         .into_iter()
    //         .map(SingleBucket::to_multi_chunk)
    // .collect();

    // let mut buckets = vec![buckets[322]];

    // buckets.remove(1009);
    // buckets.remove(886);
    // buckets.remove(829);
    // buckets.remove(806);
    // buckets.remove(727);
    // buckets.remove(440);
    // buckets.remove(113);
    // buckets.remove(33);

    let counters = Path::new(TEMP_DIR).join("buckets-counters.dat");

    let global_colors_table = Arc::new(
        <<NonColoredManager as ColorsManager>::ColorsMergeManagerType as ColorsMergeManager>::create_colors_table("", &[], None, 1, false).unwrap(),
    );

    let k = 63;
    let m = 12;
    let threads_count = 16;
    let min_multiplicity = 1;

    // Increase the maximum allowed number of open files
    let _ = fdlimit::raise_fd_limit();

    KEEP_FILES.store(true, Ordering::Relaxed);

    PREFER_MEMORY.store(false, Ordering::Relaxed);

    ThreadPoolBuilder::new()
        .num_threads(threads_count)
        .thread_name(|i| format!("rayon-thread-{}", i))
        .build_global()
        .unwrap();

    // enable_counters_logging(
    //     out_file.with_extension("stats.log"),
    //     Duration::from_millis(1000),
    //     |val| {
    //         val["phase"] = PHASES_TIMES_MONITOR.read().get_phase_desc().into();
    //     },
    // );

    MemoryFs::init(
        MemoryDataSize::from_bytes(
            (8.0 * (MemoryDataSize::OCTET_GIBIOCTET_FACTOR as f64)) as usize,
        ),
        *FLUSH_QUEUE_FACTOR * threads_count,
        max(1, threads_count / 4),
        32768,
        None,
    );

    ggcat_logging::info!("Using m: {} with k: {}", m, k);

    // #[cfg(feature = "mem-analysis")]
    // debug_print_allocations("/tmp/allocations", Duration::from_secs(5));
    // crate::kmers_merge::<hashes::cn_seqhash::u128::CanonicalSeqHashFactory, NonColoredManager, _>(
    //     buckets,
    //     global_colors_table.clone(),
    //     buckets_count,
    //     second_buckets_count,
    //     min_multiplicity,
    //     Path::new(TEMP_DIR),
    //     k,
    //     m,
    //     false,
    //     threads_count,
    //     false,
    // );
}
