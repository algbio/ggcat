use crate::final_executor::ParallelKmersMergeFinalExecutor;
use crate::map_processor::{KMERGE_TEMP_DIR, ParallelKmersMergeMapProcessor};
use crate::structs::RetType;
use ::dynamic_dispatch::dynamic_dispatch;
use assembler_minimizer_bucketing::AssemblerMinimizerBucketingExecutorFactory;
use assembler_minimizer_bucketing::rewrite_bucket::RewriteBucketComputeAssembler;
use colors::colors_manager::ColorsManager;
use colors::colors_manager::color_types::{
    GlobalColorsTableWriter, MinimizerBucketingMultipleSeqColorDataType,
    MinimizerBucketingSeqColorDataType,
};
use config::{
    BucketIndexType, MAX_SUBPARTITION_SIZE, MAX_SUBPARTITIONS_COUNT, MIN_SUBPARTITIONS_COUNT,
    PARTIAL_UNITIGS_COMPACTED_CHECKPOINT_SIZE, RESPLITTING_MAX_K_M_DIFFERENCE, SwapPriority,
    get_compression_level_info, get_memory_mode,
};
use hashes::HashFunctionFactory;
use hashes::default::MNHFactory;
use kmers_transform::{
    KmersTransform, KmersTransformExecutorFactory, KmersTransformGlobalExtraData,
};
use minimizer_bucketing::{MinimizerBucketingCommonData, MinimizerBucketingExecutorFactory};
use parallel_processor::buckets::writers::compressed_binary_writer::{
    CompressedBinaryWriter, EncoderMemoryUsage,
};
use parallel_processor::buckets::{
    BucketsCount, ExtraBuckets, MultiChunkBucket, MultiThreadBuckets,
};
use parallel_processor::memory_fs::MemoryFs;
use parallel_processor::phase_times_monitor::PHASES_TIMES_MONITOR;
use sequence_output::structured_sequences::concurrent::DynSequenceWriter;
use std::any::Any;
use std::cmp::min;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use unitigs_extender::GlobalExtenderParams;

mod final_executor;
mod map_processor;
pub mod sorting;
pub mod structs;
pub mod unitigs_extender;

pub struct GlobalMergeData<CX: ColorsManager> {
    k: usize,
    m: usize,
    _buckets_count: BucketsCount,
    sequential_partitions_count: BucketsCount,
    min_multiplicity: usize,
    /// Only the unitig extenders depend on it, as a const generic chosen at each call: the rest of
    /// the merge is compiled once for both modes
    compute_simplitigs: bool,
    colors_global_table: Arc<GlobalColorsTableWriter<CX>>,
    output_results_buckets: Arc<MultiThreadBuckets<CompressedBinaryWriter>>,
    final_unitigs_file: Arc<dyn DynSequenceWriter<CX>>,
    final_circular_unitigs_file: Option<Arc<dyn DynSequenceWriter<CX>>>,
    global_resplit_data: Arc<MinimizerBucketingCommonData<()>>,
    hasnmap_kmers_total: AtomicU64,
    kmer_batches_count: AtomicU64,
}

impl<CX: ColorsManager> KmersTransformGlobalExtraData for GlobalMergeData<CX> {
    #[inline(always)]
    fn get_k(&self) -> usize {
        self.k
    }
    #[inline(always)]
    fn get_m(&self) -> usize {
        self.m
    }

    fn get_m_resplit(&self) -> usize {
        self.global_resplit_data.m
    }
}

pub struct ParallelKmersMergeFactory<MH: HashFunctionFactory, CX: ColorsManager>(
    PhantomData<(MH, CX)>,
);

impl<MH: HashFunctionFactory, CX: ColorsManager>
    KmersTransformExecutorFactory for ParallelKmersMergeFactory<MH, CX>
{
    type KmersTransformPacketInitData = GlobalExtenderParams;
    type SequencesResplitterFactory =
        AssemblerMinimizerBucketingExecutorFactory<Self::AssociatedExtraDataWithMultiplicity>;
    type GlobalExtraData = GlobalMergeData<CX>;
    type AssociatedExtraData = MinimizerBucketingSeqColorDataType<CX>;
    type AssociatedExtraDataWithMultiplicity = MinimizerBucketingMultipleSeqColorDataType<CX>;

    type PreprocessorType = RewriteBucketComputeAssembler;
    type MapProcessorType = ParallelKmersMergeMapProcessor<MH, CX>;
    type FinalExecutorType = ParallelKmersMergeFinalExecutor<MH, CX>;

    type FlagsCount = typenum::U2;
    const HAS_COLORS: bool = CX::COLORS_ENABLED;
    const CANONICAL: bool = MH::CANONICAL;

    fn get_packets_init_data(
        global_data: &Arc<Self::GlobalExtraData>,
    ) -> Self::KmersTransformPacketInitData {
        GlobalExtenderParams {
            k: global_data.k,
            m: global_data.m,
            min_multiplicity: global_data.min_multiplicity,
        }
    }

    fn new_resplitter(
        global_data: &Arc<Self::GlobalExtraData>,
        buckets_count: &BucketsCount,
    ) -> <Self::SequencesResplitterFactory as MinimizerBucketingExecutorFactory>::ExecutorType {
        AssemblerMinimizerBucketingExecutorFactory::new_with_duplicates(
            &global_data.global_resplit_data,
            buckets_count.normal_buckets_count as BucketIndexType,
        )
    }

    fn new_map_processor(global_data: &Arc<Self::GlobalExtraData>) -> Self::MapProcessorType {
        ParallelKmersMergeMapProcessor::new(&global_data)
    }

    fn new_final_executor(global_data: &Arc<Self::GlobalExtraData>) -> Self::FinalExecutorType {
        Self::FinalExecutorType::new(global_data)
    }
}

/// `final_unitigs_file` and `final_circular_unitigs_file` each hold an `Arc<dyn DynSequenceWriter<CX>>`:
/// the output format is not a parameter of the merge, which is compiled once for all the formats.
#[dynamic_dispatch(MH = [
    #[cfg(all(feature = "hash-forward", feature = "hash-16bit"))] hashes::fw_seqhash::u16::ForwardSeqHashFactory,
    #[cfg(all(feature = "hash-forward", feature = "hash-32bit"))] hashes::fw_seqhash::u32::ForwardSeqHashFactory,
    #[cfg(all(feature = "hash-forward", feature = "hash-64bit"))] hashes::fw_seqhash::u64::ForwardSeqHashFactory,
    #[cfg(all(feature = "hash-forward", feature = "hash-128bit"))] hashes::fw_seqhash::u128::ForwardSeqHashFactory,
    #[cfg(feature = "hash-16bit")] hashes::cn_seqhash::u16::CanonicalSeqHashFactory,
    #[cfg(feature = "hash-32bit")] hashes::cn_seqhash::u32::CanonicalSeqHashFactory,
    #[cfg(feature = "hash-64bit")] hashes::cn_seqhash::u64::CanonicalSeqHashFactory,
    #[cfg(feature = "hash-128bit")] hashes::cn_seqhash::u128::CanonicalSeqHashFactory,
    #[cfg(feature = "hash-rkarp")] hashes::cn_rkhash::u128::CanonicalRabinKarpHashFactory,
    #[cfg(all(feature = "hash-forward", feature = "hash-rkarp"))] hashes::fw_rkhash::u128::ForwardRabinKarpHashFactory,
], CX = [
    #[cfg(feature = "enable-colors")] colors::bundles::multifile_building::ColorBundleMultifileBuilding,
    colors::non_colored::NonColoredManager,
])]
pub fn kmers_merge<MH: HashFunctionFactory, CX: ColorsManager>(
    file_inputs: Vec<MultiChunkBucket>,
    final_unitigs_file: Box<dyn Any + Send>,
    final_circular_unitigs_file: Option<Box<dyn Any + Send>>,
    colors_global_table: Arc<dyn Any + Send + Sync>,
    buckets_count: BucketsCount,
    second_buckets_count: BucketsCount,
    min_multiplicity: usize,
    out_directory: &Path,
    k: usize,
    m: usize,
    compute_simplitigs: bool,
    threads_count: usize,
) -> RetType {
    let colors_global_table: Arc<GlobalColorsTableWriter<CX>> =
        Arc::downcast(colors_global_table).unwrap();

    let final_unitigs_file: Arc<dyn DynSequenceWriter<CX>> =
        *final_unitigs_file.downcast().unwrap();

    let final_circular_unitigs_file: Option<Arc<dyn DynSequenceWriter<CX>>> =
        final_circular_unitigs_file.map(|final_circular_unitigs_file| {
            *final_circular_unitigs_file.downcast().unwrap()
        });

    PHASES_TIMES_MONITOR
        .write()
        .start_phase("phase: kmers merge".to_string());

    MNHFactory::initialize(k);
    MH::initialize(k);
    *KMERGE_TEMP_DIR.write() = Some(out_directory.to_path_buf());

    let total_input_size = file_inputs
        .iter()
        .map(|f| {
            f.chunks
                .iter()
                .map(|c| MemoryFs::get_file_size(c).unwrap() as u64)
                .sum::<u64>()
        })
        .sum::<u64>();

    let sequential_partitions_count = BucketsCount::from_power_of_two(
        (total_input_size / *MAX_SUBPARTITION_SIZE)
            .next_power_of_two()
            .max(*MIN_SUBPARTITIONS_COUNT)
            .min(*MAX_SUBPARTITIONS_COUNT) as usize,
        ExtraBuckets::None,
    );

    let reads_buckets = MultiThreadBuckets::<CompressedBinaryWriter>::new(
        sequential_partitions_count,
        out_directory.join("result"),
        None,
        &(
            get_memory_mode(SwapPriority::ResultBuckets),
            PARTIAL_UNITIGS_COMPACTED_CHECKPOINT_SIZE,
            get_compression_level_info(),
            EncoderMemoryUsage::Normal,
        ),
        &(),
    );

    let global_data = Arc::new(GlobalMergeData::<CX> {
        k,
        m,
        _buckets_count: buckets_count,
        sequential_partitions_count,
        min_multiplicity,
        compute_simplitigs,
        colors_global_table,
        output_results_buckets: Arc::new(reads_buckets),
        final_unitigs_file,
        final_circular_unitigs_file,
        global_resplit_data: Arc::new(MinimizerBucketingCommonData::new(
            k,
            if k > *RESPLITTING_MAX_K_M_DIFFERENCE + 1 {
                k - *RESPLITTING_MAX_K_M_DIFFERENCE
            } else {
                min(m, 2)
            }, // m
            buckets_count,
            BucketsCount::ONE,
            (),
            MH::CANONICAL,
        )),
        hasnmap_kmers_total: AtomicU64::new(0),
        kmer_batches_count: AtomicU64::new(0),
    });

    KmersTransform::<ParallelKmersMergeFactory<MH, CX>>::new(
        file_inputs,
        out_directory,
        buckets_count,
        second_buckets_count,
        global_data.clone(),
        threads_count,
        k,
    )
    .parallel_kmers_transform();

    let Ok(global_data) = Arc::try_unwrap(global_data) else {
        unreachable!()
    };

    RetType {
        sequences: global_data.output_results_buckets.finalize_single(),
    }
}

#[cfg(test)]
#[path = "../../../dev/assembler_kmers_merge/tests.rs"]
mod tests;
