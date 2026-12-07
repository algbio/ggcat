//! The superkmers of the streams whose LZ copies are skipped and counted: each superkmer of such
//! a stream's packet is given a verdict by the margins of the packet's skipped copies (see
//! [`lanes`] and [`margins`]). The verdicts are not acted upon yet: every superkmer goes to its
//! bucket.

pub mod lanes;
pub mod margins;

pub use lanes::{HeldSuperkmerLanes, StagedSuperkmer};
pub use margins::Verdict;

use crate::{MinimizerBucketingExecutorFactory, NO_STREAM_BASE, PushSequenceInfo};

/// Whether a superkmer of a counted stream's packet has a stream position, which only the SIMD
/// finder gives.
#[inline(always)]
pub fn has_stream_base_position<S, F: MinimizerBucketingExecutorFactory>(
    info: &PushSequenceInfo<'_, S, F>,
) -> bool {
    info.start_base != NO_STREAM_BASE
}
