//! The held superkmers of the streams with LZ copies: when the hold condition is met, a
//! superkmer of a tracked packet is not written to its bucket at once, but committed in packet
//! order across compute threads, while its stream's queue tracks the skipped copies that repeat
//! it. A counting stream's superkmers are written to its superkmer file as they are cut, and the
//! counts its queue gives them, at the stream's end, are kept in memory; once the stream ends,
//! its pairing writes them to their buckets with their multiplicities (see [`deferred`],
//! [`files`], [`counters`] and [`pairing`]).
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
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/capture.rs"]
pub mod capture;
pub mod counters;
pub mod deferred;
pub mod queue_file;
pub mod files;
pub mod lanes;
pub mod margins;
pub mod pairing;
pub mod queue;
pub mod stream;

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/tests/mod.rs"]
mod tests;

pub use buffer::{CountingParams, FlushQueue, StreamQueue};
pub use deferred::CountingFilesConfig;
pub use files::RecordHeaderDecoder;
pub use lanes::{HeldSuperkmerLanes, PacketStaging, StagedSuperkmer};
pub use margins::Verdict;
pub use pairing::{FinishedStream, PairingScratch, PairingTotals, pair_stream};
pub(crate) use pairing::ThreadPairing;
pub use queue::QueueStats;
pub use stream::{LzStreamRegistry, QueueReplay, ReplayStepTimes, CutPacket};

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
