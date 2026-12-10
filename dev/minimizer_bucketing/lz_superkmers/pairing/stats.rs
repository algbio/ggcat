//! The diagnostics of the pairings, kept with `detailed-stats` only: what they wrote, the time
//! they took, and their log line.

use super::PairingStats;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// What the run's pairings did, summed over the compute threads.
#[derive(Default)]
pub struct PairingTotals {
    diagnostics: PairingDiagnostics,
}

/// What the pairings did, summed over the compute threads.
#[derive(Default)]
struct PairingDiagnostics {
    streams_paired: AtomicU64,
    superkmers_paired: AtomicU64,
    counts_read: AtomicU64,
    multiplicity_sum: AtomicU64,
    /// The time the pairings took, in nanoseconds, summed over the threads, and the longest.
    pairing_nanos: AtomicU64,
    longest_pairing_nanos: AtomicU64,
}

impl PairingDiagnostics {
    fn record_stream(&self, stats: &PairingStats, started: Option<Instant>) {
        let nanos = started.map_or(0, |started| started.elapsed().as_nanos() as u64);
        self.streams_paired.fetch_add(1, Ordering::Relaxed);
        (self.superkmers_paired).fetch_add(stats.superkmers_paired, Ordering::Relaxed);
        (self.counts_read).fetch_add(stats.counts_read, Ordering::Relaxed);
        (self.multiplicity_sum).fetch_add(stats.multiplicity_sum, Ordering::Relaxed);
        self.pairing_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.longest_pairing_nanos.fetch_max(nanos, Ordering::Relaxed);
    }
}

impl PairingTotals {
    /// Counts a stream paired, of stats `stats`, started at `started` (if timed).
    pub fn record_stream_paired(&self, stats: &PairingStats, started: Option<Instant>) {
        self.diagnostics.record_stream(stats, started);
    }

    /// The time now, to time a pairing with, if timed.
    pub fn start_time() -> Option<Instant> {
        ggcat_logging::STATS.then(Instant::now)
    }

    /// Logs what the pairings did, with `detailed-stats`.
    pub fn log_summary(&self) {
        if !ggcat_logging::STATS {
            return;
        }
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let diagnostics = &self.diagnostics;
        ggcat_logging::info!(
            "LZ pairing: {} streams, {} superkmers read with {} counts, multiplicities {}, {:.2} s \
             (longest stream {:.2} s)",
            load(&diagnostics.streams_paired),
            load(&diagnostics.superkmers_paired),
            load(&diagnostics.counts_read),
            load(&diagnostics.multiplicity_sum),
            load(&diagnostics.pairing_nanos) as f64 * 1e-9,
            load(&diagnostics.longest_pairing_nanos) as f64 * 1e-9,
        );
    }
}
