//! The bucketing's own diagnostics, printed with `detailed-stats` only.

use std::time::{Duration, Instant};

/// Logs how long the end of the bucketing took: the deduplicators drained in
/// `deduplicator_drain_time` from `drain_started`, then the buckets finalized until now. Both are
/// `None` without `detailed-stats`.
pub(crate) fn log_bucketing_end_times(
    drain_started: Option<Instant>,
    deduplicator_drain_time: Option<Duration>,
) {
    let (Some(started), Some(drained)) = (drain_started, deduplicator_drain_time) else {
        return;
    };
    ggcat_logging::info!(
        "Bucketing end: the deduplicators drained in {:.2} s, the buckets finalized in {:.2} s",
        drained.as_secs_f64(),
        (started.elapsed() - drained).as_secs_f64()
    );
}
