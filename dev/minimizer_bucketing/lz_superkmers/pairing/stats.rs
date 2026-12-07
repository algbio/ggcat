//! The diagnostics of the pairing jobs, kept with `detailed-stats` only: what they wrote, the
//! time they took, and their log line.

use super::*;

/// What a job did: the multiplicities it gave, summed, in every build; the rest is diagnostics.
#[derive(Copy, Clone, Debug, Default)]
pub struct PairingJobStats {
    pub superkmers_paired: u64,
    pub multiplicity_sum: u64,
}

/// What the jobs did, summed over the compute threads.
#[derive(Default)]
pub(super) struct PairingJobTotals {
    jobs_done: AtomicU64,
    superkmers_paired: AtomicU64,
    /// The time the jobs took, in nanoseconds, summed over the threads, and the part of it spent
    /// after the threads ran out of packets.
    job_nanos: AtomicU64,
    after_packets_job_nanos: AtomicU64,
}

impl PairingJobTotals {
    pub(super) fn record_job(
        &self,
        job_stats: &PairingJobStats,
        job_started: Option<Instant>,
        after_packets: bool,
    ) {
        let nanos = job_started.map_or(0, |started| started.elapsed().as_nanos() as u64);
        self.jobs_done.fetch_add(1, Ordering::Relaxed);
        (self.superkmers_paired).fetch_add(job_stats.superkmers_paired, Ordering::Relaxed);
        self.job_nanos.fetch_add(nanos, Ordering::Relaxed);
        if after_packets {
            self.after_packets_job_nanos
                .fetch_add(nanos, Ordering::Relaxed);
        }
    }
}

impl PairingQueue {
    /// The time now, to time a job with, if timed.
    pub fn job_start_time() -> Option<Instant> {
        ggcat_logging::STATS.then(Instant::now)
    }

    /// Logs what the jobs did, with `detailed-stats`.
    pub fn log_summary(&self) {
        if !ggcat_logging::STATS {
            return;
        }
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let diagnostics = &self.diagnostics;
        ggcat_logging::info!(
            "LZ pairing: {} jobs, {} superkmers, multiplicities {}, {:.2} s ({:.2} s after the \
             packets)",
            load(&diagnostics.jobs_done),
            load(&diagnostics.superkmers_paired),
            load(&self.paired_multiplicity_sum),
            load(&diagnostics.job_nanos) as f64 * 1e-9,
            load(&diagnostics.after_packets_job_nanos) as f64 * 1e-9,
        );
    }
}
