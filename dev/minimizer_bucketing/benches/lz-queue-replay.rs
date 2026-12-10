//! Replays counting streams' queues from their commit captures (see `lz_superkmers::capture`:
//! the `LZQUEUE2` and `LZQUEUE3` captures of earlier builds; the block captures this build writes
//! with the `lz-queue-capture` feature, `LZQBLKS1`, are not read here yet), the counts dropped, and prints
//! each queue's time, split by step: its packets' superkmers and copies to the queue, and its flush.
//!
//! With one thread (the default), each capture is read whole into memory, then replayed, before
//! the next is read. With `--threads N`, every capture is read into memory first, then N threads
//! replay them at once, each taking the largest queue left: each queue's time is then measured
//! while the others run, and the wall time of all of them is printed too.
//!
//! Each queue's multiplicities, summed, which no setting of the queue may change, check a run
//! against another; its longest length (before its flush), and its peak memory: the most heap
//! bytes live over the capture's, counted by the global allocator (process-wide, so per queue
//! with one thread only).
//!
//! Usage: cargo bench -p ggcat_minimizer_bucketing --bench lz-queue-replay -- [--threads N]
//!        CAPTURE... | DIR
//!        or -- --same N CAPTURE: N queues at once replaying the one capture (see `replay_same`).

use ggcat_minimizer_bucketing::lz_superkmers::capture::CapturedStream;
use ggcat_minimizer_bucketing::lz_superkmers::{QueueReplay, QueueStats, ReplayStepTimes};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// The heap in use, counted as the new queue design's harness counts it
/// (`experiments-logs/2026-11-26_lz-queue-new-design/src/heap.rs`): a global allocator over the
/// system's keeping the bytes live and their peak, so a queue's memory is measured apart from its
/// capture's and from what the allocator keeps. Process-wide: per queue with one thread only.
mod heap {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    struct Counting;

    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);

    #[inline(always)]
    fn grew(bytes: usize) {
        let live = LIVE.fetch_add(bytes, Relaxed) + bytes;
        PEAK.fetch_max(live, Relaxed);
    }

    // SAFETY: every call goes to `System`, the counts only follow it.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc(layout) };
            if !p.is_null() {
                grew(layout.size());
            }
            p
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let p = unsafe { System.alloc_zeroed(layout) };
            if !p.is_null() {
                grew(layout.size());
            }
            p
        }

        unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
            unsafe { System.dealloc(p, layout) };
            LIVE.fetch_sub(layout.size(), Relaxed);
        }

        unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let q = unsafe { System.realloc(p, layout, size) };
            if !q.is_null() {
                if size >= layout.size() {
                    grew(size - layout.size());
                } else {
                    LIVE.fetch_sub(layout.size() - size, Relaxed);
                }
            }
            q
        }
    }

    #[global_allocator]
    static ALLOCATOR: Counting = Counting;

    /// The bytes live now.
    pub fn live() -> usize {
        LIVE.load(Relaxed)
    }

    /// The peak reset to the bytes live now; returns them.
    pub fn reset_peak() -> usize {
        let live = LIVE.load(Relaxed);
        PEAK.store(live, Relaxed);
        live
    }

    /// The most bytes live since the last reset.
    pub fn peak() -> usize {
        PEAK.load(Relaxed)
    }
}

/// What one queue's replay measured.
struct Measured {
    name: String,
    packets: usize,
    superkmers: u64,
    destinations: u64,
    times: ReplayStepTimes,
    load: Duration,
    counts: u64,
    peak_len: usize,
    /// Heap bytes over the capture's (see [`heap`]): the peak during the replay, and those held
    /// at its end (the queue not dropped yet). Meaningful with one thread only.
    heap_peak: usize,
    heap_held: usize,
    /// The queue's diagnostic counters (with `detailed-stats` only).
    stats: QueueStats,
}

/// `--same N`: N queues at once, one thread each, all replaying the one capture `stream` (shared,
/// read only: [`QueueReplay::commit_keeping_packet`]). Prints each queue's times, the wall clock of
/// all, and the heap over the capture's: the peak of all queues together. Every queue's counts
/// checked equal.
fn replay_same(stream: &CapturedStream, n: usize) {
    let heap_before = heap::reset_peak();
    let started = Instant::now();
    let results: Vec<(ReplayStepTimes, u64, Duration)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..n)
            .map(|_| {
                scope.spawn(|| {
                    let mut replay = QueueReplay::new(stream.counting);
                    let mut times = ReplayStepTimes::default();
                    for packet in &stream.packets {
                        replay.commit_keeping_packet(packet, &mut times);
                    }
                    assert!(replay.is_stream_ended(), "no stream end in the capture");
                    let counts = std::hint::black_box(replay.multiplicity_sum());
                    (times, counts, started.elapsed())
                })
            })
            .collect();
        handles.into_iter().map(|handle| handle.join().unwrap()).collect()
    });
    let wall = started.elapsed();
    let peak = heap::peak().saturating_sub(heap_before);
    let left = heap::live().saturating_sub(heap_before);
    let mut totals = Vec::new();
    for (i, (times, counts, finished)) in results.iter().enumerate() {
        assert_eq!(*counts, results[0].1, "queue {i}: other counts");
        let total = times.push_time + times.flush_time;
        totals.push(total.as_secs_f64());
        println!(
            "queue {:>2}: commits {:.3} s, flush {:.3} s, total {:.3} s; finished at {:.3} s",
            i + 1,
            times.push_time.as_secs_f64(),
            times.flush_time.as_secs_f64(),
            total.as_secs_f64(),
            finished.as_secs_f64()
        );
    }
    totals.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mib = |bytes: usize| bytes as f64 / (1 << 20) as f64;
    println!(
        "{n} queues at once: wall {:.3} s; per queue total median {:.3} s ({:.3}-{:.3}); counts \
         equal, summed {}",
        wall.as_secs_f64(),
        totals[totals.len() / 2],
        totals[0],
        totals[totals.len() - 1],
        results[0].1
    );
    println!(
        "  heap over the capture's, all queues (counted allocator): peak {:.1} MiB ({:.1} MiB per \
         queue), left after all were dropped {:.1} MiB",
        mib(peak),
        mib(peak) / n as f64,
        mib(left)
    );
}

/// Replays `stream`, loaded in `load`.
fn replay(mut stream: CapturedStream, load: Duration) -> Measured {
    // The capture is loaded whole and its buffers keep their capacity through the replay, but
    // for a packet's staging over 4 MiB (`PacketStaging::clear`), so the bytes live now are
    // its own.
    let heap_before = heap::reset_peak();
    let mut replay = QueueReplay::new(stream.counting);
    let mut times = ReplayStepTimes::default();
    for packet in &mut stream.packets {
        replay.commit_and_free_queue_input(packet, &mut times);
    }
    assert!(
        replay.is_stream_ended(),
        "{}: no stream end in the capture",
        stream.path.display()
    );
    let counts = std::hint::black_box(replay.multiplicity_sum());
    let heap_peak = heap::peak().saturating_sub(heap_before);
    let heap_held = heap::live().saturating_sub(heap_before);
    let measured = Measured {
        name: stream
            .path
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
        packets: stream.packets.len(),
        superkmers: stream.staged_superkmer_count,
        destinations: stream.skipped_copy_count,
        times,
        load,
        counts,
        peak_len: replay.max_elements(),
        heap_peak,
        heap_held,
        stats: replay.queue_stats(),
    };
    // The capture's memory goes at once, before the next one.
    drop((replay, stream));
    measured
}

fn row(name: &str, counts: Option<&Measured>, times: &ReplayStepTimes, load: Duration) -> String {
    let total = times.push_time + times.flush_time;
    let (packets, superkmers, copies) = counts.map_or(
        (String::new(), String::new(), String::new()),
        |m| {
            (
                m.packets.to_string(),
                m.superkmers.to_string(),
                m.destinations.to_string(),
            )
        },
    );
    let (counts, peak_len, peak_mb) =
        counts.map_or((String::new(), String::new(), String::new()), |m| {
            (
                m.counts.to_string(),
                m.peak_len.to_string(),
                format!(
                    "{:.1}",
                    m.heap_peak as f64 / (1 << 20) as f64
                ),
            )
        });
    format!(
        "{:<28} {:>8} {:>12} {:>10} {:>8.3}s {:>8.3}s {:>8.3}s {:>7.2}s {:>13} {:>11} {:>9}",
        name,
        packets,
        superkmers,
        copies,
        times.push_time.as_secs_f64(),
        times.flush_time.as_secs_f64(),
        total.as_secs_f64(),
        load.as_secs_f64(),
        counts,
        peak_len,
        peak_mb,
    )
}

fn main() {
    let mut paths: Vec<PathBuf> = Vec::new();
    let mut threads = 1usize;
    let mut same = 0usize;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--threads" {
            threads = (args.next())
                .and_then(|n| n.parse().ok())
                .filter(|&n| n > 0)
                .expect("--threads N, N at least 1");
            continue;
        }
        if arg == "--same" {
            same = (args.next())
                .and_then(|n| n.parse().ok())
                .filter(|&n| n > 0)
                .expect("--same N, N at least 1");
            continue;
        }
        // Cargo's own flags, such as `--bench`.
        if arg.starts_with("--") {
            continue;
        }
        let path = PathBuf::from(arg);
        if path.is_dir() {
            let mut files: Vec<PathBuf> = std::fs::read_dir(&path)
                .expect("reading the capture folder")
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "bin"))
                .collect();
            files.sort();
            paths.extend(files);
        } else {
            paths.push(path);
        }
    }
    assert!(
        !paths.is_empty(),
        "usage: lz-queue-replay [--threads N] CAPTURE... | DIR, or --same N CAPTURE"
    );
    if same > 0 {
        assert_eq!(paths.len(), 1, "--same N: one capture");
        let loading = Instant::now();
        let stream = CapturedStream::read(&paths[0]);
        println!(
            "{}: loaded in {:.2} s; {same} queues replaying it at once",
            paths[0].display(),
            loading.elapsed().as_secs_f64()
        );
        replay_same(&stream, same);
        return;
    }

    let (mut measured, wall) = if threads == 1 {
        let started = Instant::now();
        let mut measured = Vec::new();
        let mut loads = Duration::ZERO;
        for path in &paths {
            let loading = Instant::now();
            let stream = CapturedStream::read(path);
            let load = loading.elapsed();
            loads += load;
            measured.push(replay(stream, load));
        }
        (measured, started.elapsed() - loads)
    } else {
        // Every capture in memory first, the largest queues taken first.
        let mut streams: Vec<(CapturedStream, Duration)> = (paths.iter())
            .map(|path| {
                let loading = Instant::now();
                let stream = CapturedStream::read(path);
                (stream, loading.elapsed())
            })
            .collect();
        streams.sort_by_key(|(stream, _)| stream.staged_superkmer_count);
        let left = Mutex::new(streams);
        let done = Mutex::new(Vec::new());
        let started = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    loop {
                        let Some((stream, load)) = left.lock().pop() else {
                            break;
                        };
                        let measured = replay(stream, load);
                        done.lock().push(measured);
                    }
                });
            }
        });
        (done.into_inner(), started.elapsed())
    };
    measured.sort_by(|a, b| a.name.cmp(&b.name));

    println!(
        "{:<28} {:>8} {:>12} {:>10} {:>9} {:>9} {:>9} {:>8} {:>13} {:>11} {:>9}",
        "capture",
        "packets",
        "superkmers",
        "copies",
        "commits",
        "flush",
        "total",
        "load",
        "counts",
        "peak len",
        "peak MiB"
    );
    let mut sum = ReplayStepTimes::default();
    let mut sum_load = Duration::ZERO;
    for m in &measured {
        println!("{}", row(&m.name, Some(m), &m.times, m.load));
        sum.push_time += m.times.push_time;
        sum.flush_time += m.times.flush_time;
        sum_load += m.load;
    }
    let label = format!("total ({} queues)", measured.len());
    println!("{}", row(&label, None, &sum, sum_load));
    println!();
    // With `detailed-stats`: what the queues did.
    let mut stats = QueueStats::default();
    measured.iter().for_each(|m| stats.merge_from(&m.stats));
    if stats.packets_committed > 0 {
        let seconds = |nanos: u64| nanos as f64 * 1e-9;
        println!(
            "queue: {} packets, {} superkmers, {} destinations, peak {} elements, arena {:.1} MiB; \
             flushes {:.3} s: {} superkmers; multiplicities {}, largest {}",
            stats.packets_committed,
            stats.superkmers_pushed,
            stats.ranges_pushed,
            stats.max_elements_at_packet_end,
            stats.max_run_arena_capacity_bytes as f64 / (1 << 20) as f64,
            seconds(stats.flush_nanos),
            stats.flush_counted_superkmers,
            stats.multiplicity_sum,
            stats.multiplicity_max,
        );
    }
    let peak = measured
        .iter()
        .map(|m| m.heap_peak)
        .max()
        .unwrap_or(0);
    println!(
        "largest queue peak memory {:.1} MiB; counts summed {}",
        peak as f64 / (1 << 20) as f64,
        measured.iter().map(|m| m.counts).sum::<u64>()
    );
    let mib = |bytes: usize| bytes as f64 / (1 << 20) as f64;
    for m in &measured {
        println!(
            "{}: heap over the capture's (counted allocator{}): peak of the replay {:.1} MiB, held at \
             its end {:.1} MiB",
            m.name,
            if threads == 1 { "" } else { ", process-wide: queues overlap" },
            mib(m.heap_peak),
            mib(m.heap_held)
        );
    }
    println!(
        "{threads} thread(s): wall {:.3} s for the replays (loads excluded)",
        wall.as_secs_f64()
    );
}
