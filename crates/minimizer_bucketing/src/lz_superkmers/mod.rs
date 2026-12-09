//! The held superkmers of the streams whose LZ copies are skipped and counted: each superkmer of
//! such a stream's packet is given a verdict by the margins of the packet's skipped copies (see
//! [`lanes`] and [`margins`]). Those the copies count through their sources are dropped; those
//! outside every source range go to their buckets at once; the others are written to their
//! stream's superkmer file as they are cut, and their coordinates, with the packet's skipped
//! copies, to the packet's queue input, which goes to its stream's queue files and is committed
//! in packet order to its stream's queue (see [`queue`], [`queue_file`], [`stream`] and
//! [`buffer`]). Once the stream's last commit is done, its pairing writes them to their buckets
//! with their multiplicities (see [`files`] and [`pairing`]).
//!
//! Everything here is compiled once: the records are bytes, their colours encoded by the
//! writer, which alone knows their type.

/// Whether the diagnostic counters of the queues and streams are kept: with `detailed-stats`,
/// and in this crate's tests, which check them.
pub(crate) const STATS_ENABLED: bool = ggcat_logging::STATS || cfg!(test);

/// A diagnostic counter update, run only when [`STATS_ENABLED`]: type-checked in every build, and
/// removed by the compiler without it.
macro_rules! stat {
    ($($update:tt)*) => {
        if $crate::lz_superkmers::STATS_ENABLED {
            $($update)*;
        }
    };
}

pub mod buffer;
pub mod files;
pub mod lanes;
pub mod margins;
pub mod pairing;
pub mod queue;
pub mod queue_file;
pub mod stream;

pub use buffer::{CountingParams, PrunableQueue, StreamQueue};
pub use files::RecordHeaderDecoder;
pub use lanes::{HeldSuperkmerLanes, PacketStaging, StagedSuperkmer};
pub use margins::Verdict;
pub use pairing::{
    FinishedStreamFiles, PairingJob, PairingQueue, PairingScratch, pair_shard,
    split_into_pairing_jobs,
};
pub use queue::{HeldSuperkmerRef, MAX_LZ_COUNTING_BUCKETS, MAX_SUPERKMER_BUCKETS, QueueStats};
pub use stream::{CutPacket, LzStreamRegistry};

use crate::{MinimizerBucketingExecutorFactory, NO_STREAM_BASE, PushSequenceInfo};
use io::concurrent::temp_reads::extra_data::{SequenceExtraDataConsecutiveCompression, TempBuffer};

/// Whether a superkmer of a tracked packet, with holding on, is held in its stream's buffer:
/// only one with a stream position, which only the SIMD finder gives.
#[inline(always)]
pub fn has_stream_base_position<S, F: MinimizerBucketingExecutorFactory>(
    info: &PushSequenceInfo<'_, S, F>,
) -> bool {
    info.start_base != NO_STREAM_BASE
}

/// The colours encoded at the start of `encoded_bytes`, with `temp_buffer` emptied first.
#[inline(always)]
pub fn decode_colors<T: SequenceExtraDataConsecutiveCompression>(
    temp_buffer: &mut TempBuffer<T>,
    encoded_bytes: &[u8],
    flags: u8,
) -> T {
    T::clear_temp_buffer(temp_buffer);
    T::decode_from_slice_extended(temp_buffer, encoded_bytes, T::LastData::default(), flags)
        .expect("the colours of a held superkmer")
}
