//! The pairing's writer: a bucketing thread writes each stream it pairs to its buckets'
//! deduplicators, as wide records with their multiplicities.

use super::{FinishedStream, PairingScratch};
#[cfg(any(test, feature = "detailed-stats"))]
use super::PairingTotals;
use crate::compactor::BucketsCompactor;
use crate::deduplicator::{DedupExtraData, WideRecordEncoder, WideRecordSerializer};
use crate::lz_superkmers::{LzStreamRegistry, decode_colors};
use crate::{
    BucketDeduplicator, MinimizerBucketingExecWriter, MinimizerBucketingExecutionContext,
    MinimizerBucketingExecutorFactory, UncompactedWriter,
};
use config::KEEP_FILES;
use io::concurrent::temp_reads::extra_data::{
    SequenceExtraDataCombiner, SequenceExtraDataConsecutiveCompression, TempBuffer,
};
use parallel_processor::buckets::{ChunkingStatus, MultiThreadBuckets};
use std::sync::atomic::Ordering;

/// A bucketing thread's side of the LZ pairing (see [`super`]): what its
/// pairings reuse, and the encoder of their superkmers' wide records, which go with their
/// multiplicities to their buckets' deduplicators, written as they are.
pub(crate) struct ThreadPairing<
    'a,
    SingleData: SequenceExtraDataConsecutiveCompression + Sync + Send + Copy + 'static,
    MultipleData: SequenceExtraDataCombiner<SingleDataType = SingleData> + DedupExtraData,
    Executor: MinimizerBucketingExecutorFactory<ReadExtraData = SingleData> + Sync + Send + 'static,
> {
    context: &'a MinimizerBucketingExecutionContext<Executor>,
    uncompacted_buckets: &'a MultiThreadBuckets<UncompactedWriter>,
    /// One per bucket: their wide outputs take the superkmers paired.
    deduplicators: &'a [BucketDeduplicator<MultipleData, Executor>],
    scratch: PairingScratch,
    /// The record bytes of the held superkmers: written as they are cut, read back by the
    /// pairings.
    pub(crate) record_serializer: WideRecordSerializer<MultipleData, Executor::FlagsCount>,
    /// Made by the thread's first pairing: it needs an extra data type that can be combined, which
    /// the querier's and the dumper's bucketing lack, and they never pair.
    wide_encoder: Option<WideRecordEncoder<MultipleData, Executor::FlagsCount>>,
    colors_buffer: TempBuffer<SingleData>,
}

impl<
    'a,
    SingleData: SequenceExtraDataConsecutiveCompression + Sync + Send + Copy + 'static,
    MultipleData: SequenceExtraDataCombiner<SingleDataType = SingleData> + DedupExtraData,
    Executor: MinimizerBucketingExecutorFactory<ReadExtraData = SingleData> + Sync + Send + 'static,
> ThreadPairing<'a, SingleData, MultipleData, Executor>
{
    /// The pairing of a thread writing to `uncompacted_buckets`, through their `deduplicators`.
    pub(crate) fn new(
        context: &'a MinimizerBucketingExecutionContext<Executor>,
        uncompacted_buckets: &'a MultiThreadBuckets<UncompactedWriter>,
        deduplicators: &'a [BucketDeduplicator<MultipleData, Executor>],
    ) -> Self {
        let k = context.common.k;
        Self {
            context,
            uncompacted_buckets,
            deduplicators,
            scratch: PairingScratch::default(),
            record_serializer: WideRecordSerializer::new(k),
            wide_encoder: None,
            colors_buffer: SingleData::new_temp_buffer(),
        }
    }

    /// Writes the superkmers of the stream `finished` to their buckets, with their
    /// multiplicities, as wide records, queueing the compactions of the chunks they fill.
    pub(crate) fn pair_stream(
        &mut self,
        finished: FinishedStream,
        compactor: &mut Option<BucketsCompactor<SingleData, MultipleData, Executor::FlagsCount>>,
    ) {
        let Self {
            context,
            uncompacted_buckets,
            deduplicators,
            scratch,
            record_serializer: records,
            wide_encoder: encoder,
            colors_buffer: colors,
            ..
        } = self;
        let encoder = encoder.get_or_insert_with(|| WideRecordEncoder::new(context.common.k));
        stat_let!(started = PairingTotals::start_time());
        // Read by the diagnostic counters only.
        #[allow(unused_variables)]
        let stats = super::pair_stream(
            finished,
            KEEP_FILES.load(Ordering::Relaxed),
            scratch,
            records,
            |_, bucket, second_bucket, multiplicity, record| {
                // Only uncoloured streams count.
                let no_colors: SingleData = decode_colors(colors, &[], 0);
                let wide_record =
                    encoder.encode((second_bucket, multiplicity, record), no_colors, colors);
                if let ChunkingStatus::NewChunk =
                    deduplicators[bucket as usize].add_wide_record(wide_record)
                {
                    context.compactions.push(bucket);
                }
            },
        );
        stat!(context.pairing_totals.record_stream_paired(&stats, started));
        MinimizerBucketingExecWriter::<SingleData, MultipleData, Executor>::help_compact(
            context,
            uncompacted_buckets,
            compactor,
        );
    }

    /// Pairs the streams whose last commit is done, right after it.
    pub(crate) fn pair_finished_streams(
        &mut self,
        counting_streams: &LzStreamRegistry,
        compactor: &mut Option<BucketsCompactor<SingleData, MultipleData, Executor::FlagsCount>>,
    ) {
        for finished in counting_streams.take_finished_streams() {
            self.pair_stream(finished, compactor);
        }
    }
}
