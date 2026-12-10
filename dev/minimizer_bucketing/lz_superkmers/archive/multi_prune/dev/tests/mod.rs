use super::queue::{PushedSuperkmer, SkippedCopy};
use super::*;
use io::simd::LzPacketInfo;
use rustc_hash::FxHashMap;

fn random(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound.max(1)
    }
}

fn packet_info(stream: u64, packet: u64, range: std::ops::Range<u64>, end: bool) -> LzPacketInfo {
    LzPacketInfo {
        stream,
        packet,
        base_range: range,
        stream_end: end,
        window: 0,
        cut: None,
    }
}

/// The k-mers' and minimizers' lengths of the synthetic streams.
const K: usize = 15;
const M: usize = 7;

/// An event of a synthetic stream for the queue, in stream order, in k-mer coordinates (a piece
/// `[start, end)` holds the k-mers starting there).
#[derive(Copy, Clone, Debug)]
enum Event {
    Superkmer { start: u64, len: u64 },
    /// A skipped copy: the k-mers `[start, start + len)` repeat those at `source`. Its source
    /// starts and ends on boundaries of the superkmers there (as the margins' edges do).
    Destination { start: u64, source: u64, len: u64 },
}

/// Runs of adjacent superkmers, gaps between some, and skipped copies whose sources lie at most
/// `window` before them, often over earlier copies, from a superkmer's start to a superkmer's end
/// of the virtual stream (the copies expanded): starts never decrease.
fn synthetic_stream(next: &mut impl FnMut(u64) -> u64, events: usize, window: u64) -> Vec<Event> {
    let (mut stream, mut position) = (Vec::new(), 0u64);
    // The virtual stream's superkmers, `[start, end)`.
    let mut virtual_stream: Vec<(u64, u64)> = Vec::new();
    while stream.len() < events {
        if next(5) < 3 || virtual_stream.len() < 3 {
            for _ in 0..1 + next(12) {
                let len = 1 + next(20);
                stream.push(Event::Superkmer { start: position, len });
                virtual_stream.push((position, position + len));
                position += len;
            }
            position += next(3);
        } else {
            // A source from the first superkmer starting in the window to one of those after it.
            let from = position.saturating_sub(window);
            let first = virtual_stream.partition_point(|&(start, _)| start < from);
            let last = virtual_stream.len() - 1;
            if first > last {
                position += 1;
                continue;
            }
            let a = first + next((last - first + 1) as u64) as usize;
            let b = a + next((last - a + 1).min(40) as u64) as usize;
            let (source, end) = (virtual_stream[a].0, virtual_stream[b].1);
            let len = end - source;
            stream.push(Event::Destination { start: position, source, len });
            let repeated: Vec<(u64, u64)> = (virtual_stream[a..=b].iter())
                .map(|&(s, e)| (s + position - source, e + position - source))
                .collect();
            virtual_stream.extend(repeated);
            position += len + next(3);
        }
    }
    stream
}

/// The multiplicity of every superkmer of `stream`, from its virtual stream: each skipped copy
/// repeats, shifted, every virtual superkmer lying wholly inside its source.
fn oracle_multiplicities(stream: &[Event]) -> Vec<u64> {
    let mut virtual_stream: Vec<(u64, u64, usize)> = Vec::new();
    let mut multiplicities = Vec::new();
    for event in stream {
        match *event {
            Event::Superkmer { start, len } => {
                virtual_stream.push((start, start + len, multiplicities.len()));
                multiplicities.push(1);
            }
            Event::Destination { start, source, len } => {
                let repeated: Vec<(u64, u64, usize)> = (virtual_stream.iter())
                    .filter(|&&(s, e, _)| s >= source && e <= source + len)
                    .map(|&(s, e, id)| (s + start - source, e + start - source, id))
                    .collect();
                for &(_, _, id) in &repeated {
                    multiplicities[id] += 1;
                }
                virtual_stream.extend(repeated);
            }
        }
    }
    multiplicities
}

/// The multiplicities the queue gives each superkmer of `stream`, by the protocol a stream's
/// commit follows: packets of `packet` events, each superkmer pushed with its local index in its
/// packet (in stream order), each copy before the superkmers after it; a prune after a packet
/// when [`PrunableQueue::prune_due_check`] says so (from `limit` elements, low, to run it often),
/// the last prune at the end. Each superkmer is given its count exactly once, with its local
/// index, and starts never increase along a prune.
fn queue_multiplicities(
    stream: &[Event],
    window: u64,
    packet: usize,
    limit: u64,
) -> (Vec<u64>, QueueStats) {
    let counting = CountingParams {
        k: K,
        m: M,
        first_extra_bucket: 0,
    };
    let mut buffer = PrunableQueue::new();
    let mut multiplicities: Vec<u64> = Vec::new();
    // Each superkmer by its start: its index and local index.
    let mut by_start: FxHashMap<u64, (usize, u32)> = FxHashMap::default();
    let prune = |buffer: &mut PrunableQueue,
                 multiplicities: &mut Vec<u64>,
                 by_start: &FxHashMap<u64, (usize, u32)>,
                 last: bool| {
        let mut previous = u64::MAX;
        buffer.prune(window, last, false, &mut |start, local, count| {
            assert!(start <= previous, "superkmer at {start} given after one at {previous}");
            previous = start;
            let &(id, expected_local) = &by_start[&start];
            assert_eq!(local, expected_local, "superkmer {id} at {start}");
            assert_eq!(multiplicities[id], 0, "superkmer {id} given a count twice");
            multiplicities[id] = count;
        })
    };
    let mut next_prune_at = limit;
    for events in stream.chunks(packet) {
        buffer.begin_packet(counting);
        let mut local = 0;
        for event in events {
            match *event {
                Event::Superkmer { start, len } => {
                    buffer.push_superkmer(&PushedSuperkmer {
                        start_base: start,
                        base_len: (len + K as u64 - 1) as u32,
                        local_index: local,
                        end_kmers_included: (true, true),
                    });
                    by_start.insert(start, (multiplicities.len(), local));
                    multiplicities.push(0);
                    local += 1;
                }
                Event::Destination { start, source, len } => {
                    buffer.push_skipped_copy(&SkippedCopy {
                        edge_bases: (start, start + len + K as u64 - 1),
                        // No superkmer shares a k-mer with it.
                        end_kmers_split: (false, false),
                        source_delta: start - source,
                    });
                }
            }
        }
        buffer.end_packet_record_growth();
        if buffer.prune_due_check(next_prune_at, 0.85).is_some() {
            let pruned = prune(&mut buffer, &mut multiplicities, &by_start, false);
            next_prune_at = limit.max(2 * pruned.kept_elements as u64);
        }
    }
    prune(&mut buffer, &mut multiplicities, &by_start, true);
    for (id, &multiplicity) in multiplicities.iter().enumerate() {
        assert!(multiplicity > 0, "superkmer {id} given no count");
    }
    (multiplicities, buffer.queue_stats())
}

#[test]
fn long_queues_match_the_virtual_stream() {
    for seed in 0..2 {
        let mut next = random(900 + seed);
        let window = 250_000;
        let stream = synthetic_stream(&mut next, 40_000, window);
        let expected = oracle_multiplicities(&stream);
        let (multiplicities, stats) = queue_multiplicities(&stream, window, 37, 2000);
        assert_eq!(multiplicities, expected, "seed {seed}");
        assert!(
            stats.prune_count > 0
                && stats.prune_counted_superkmers > 0
                && stats.final_sweep_counted_superkmers > 0,
            "{stats:?}"
        );
    }
}

#[test]
fn queue_multiplicities_match_the_virtual_stream() {
    let mut totals = QueueStats::default();
    for seed in 0..40 {
        let mut next = random(100 + seed);
        let window = [300, 2000, 5000][seed as usize % 3];
        let stream = synthetic_stream(&mut next, 3000, window);
        let expected = oracle_multiplicities(&stream);
        let at = format!("seed {seed}, window {window}");
        let packet = [1, 37, 400][seed as usize % 3];
        let (multiplicities, stats) = queue_multiplicities(&stream, window, packet, 64);
        for (id, (got, want)) in multiplicities.iter().zip(&expected).enumerate() {
            assert_eq!(got, want, "{at}: superkmer {id}");
        }
        totals.merge_from(&stats);
    }
    assert!(
        totals.ranges_pushed > 1000
            && totals.prune_count > 0
            && totals.prune_counted_superkmers > 0,
        "{totals:?}"
    );
}

/// A chain of copies, each of the one before: the ranges collapse onto earlier sources, and
/// every superkmer counts every copy.
#[test]
fn queue_follows_chains_of_copies() {
    let mut stream = vec![
        Event::Superkmer { start: 0, len: 10 },
        Event::Superkmer { start: 10, len: 12 },
        Event::Superkmer { start: 22, len: 8 },
    ];
    let copies = 45;
    for copy in 1..=copies {
        stream.push(Event::Destination {
            start: 100 * copy,
            source: 100 * (copy - 1),
            len: 30,
        });
    }
    let expected = vec![1 + copies; 3];
    assert_eq!(oracle_multiplicities(&stream), expected);
    for packet in [1, 5, 1000] {
        let (multiplicities, _) = queue_multiplicities(&stream, 1000, packet, 2);
        assert_eq!(multiplicities, expected, "packets of {packet}");
    }
}

#[test]
fn queue_counts_a_worked_case() {
    let stream = [
        Event::Superkmer { start: 0, len: 10 },
        Event::Superkmer { start: 10, len: 10 },
        Event::Superkmer { start: 20, len: 10 },
        // All three, then the last two of that copy, then the middle one.
        Event::Destination { start: 100, source: 0, len: 30 },
        Event::Destination { start: 200, source: 110, len: 20 },
        Event::Destination { start: 300, source: 10, len: 10 },
    ];
    let expected = [2, 4, 3];
    assert_eq!(oracle_multiplicities(&stream), expected);
    let (multiplicities, stats) = queue_multiplicities(&stream, 1000, 100, 1000);
    assert_eq!(multiplicities, expected);
    assert_eq!((stats.superkmers_pushed, stats.ranges_pushed), (3, 3));
}

/// The check of the packets' ranges: ranges that join up pass, others fail.
mod range_checks {
    use super::*;

    /// A registry of streams with no superkmer, its files in a folder of its own, its queue files
    /// in chunks of `chunk_packets` packets.
    fn registry(name: &str, chunk_packets: u64) -> LzStreamRegistry {
        let folder = std::env::temp_dir().join(format!(
            "ggcat-lz-ranges-{}-{name}",
            std::process::id()
        ));
        std::fs::create_dir_all(&folder).unwrap();
        let counting = CountingParams {
            k: K,
            m: M,
            first_extra_bucket: 0,
        };
        let files = CountingFilesConfig {
            folder,
            packets_per_shard: 4,
        };
        LzStreamRegistry::new(counting, files).with_queue_file_chunk_packets(chunk_packets)
    }

    fn commit(registry: &LzStreamRegistry, packet: u64, range: std::ops::Range<u64>, end: bool) {
        let packet = CutPacket {
            packet_info: packet_info(1, packet, range, end),
            queue_block: Default::default(),
        };
        registry.write_and_commit(packet, std::iter::empty());
    }

    #[test]
    fn ranges_that_join_up_pass() {
        let registry = registry("join", 3);
        commit(&registry, 0, 0..100, false);
        commit(&registry, 1, 100..200, false);
        commit(&registry, 2, 200..300, false);
        commit(&registry, 3, 300..300, true);
        assert!(registry.has_no_open_streams());
        assert_eq!(registry.take_finished_files().len(), 1);
    }

    #[test]
    #[should_panic(expected = "do not join up")]
    fn ranges_must_join_up() {
        let registry = registry("gap", 1);
        commit(&registry, 0, 0..100, false);
        commit(&registry, 1, 101..200, false);
    }

    /// Packets written out of order, from several threads, commit in order, by chunks of one
    /// packet and of 16: the ranges' check would panic otherwise, and every packet commits once.
    #[test]
    fn packets_written_out_of_order_commit_in_order() {
        for chunk_packets in [1, 16] {
            packets_out_of_order_from_threads(chunk_packets);
        }
    }

    fn packets_out_of_order_from_threads(chunk_packets: u64) {
        let registry = registry(&format!("threads-{chunk_packets}"), chunk_packets);
        let packets: u64 = 2000;
        let mut order: Vec<u64> = (0..packets).collect();
        let mut next = random(7);
        for at in (1..order.len()).rev() {
            order.swap(at, next(at as u64 + 1) as usize);
        }
        // The end marker last: a reader sends it after the stream's other packets.
        let end = order.iter().position(|&packet| packet == packets - 1).unwrap();
        let last = order.len() - 1;
        order.swap(end, last);
        let chunks: Vec<&[u64]> = order.chunks(packets as usize / 8).collect();
        std::thread::scope(|scope| {
            for chunk in &chunks {
                let registry = &registry;
                scope.spawn(move || {
                    for &packet in chunk.iter() {
                        let range = 100 * packet..100 * (packet + 1);
                        let end = packet == packets - 1;
                        let range = if end { range.start..range.start } else { range };
                        commit(registry, packet, range, end);
                    }
                });
            }
        });
        assert!(registry.has_no_open_streams(), "the stream not ended");
        assert_eq!(registry.take_finished_files().len(), 1);
    }
}

mod counting;

/// A request on the first half of a split k-mer whose holder never came (a superkmer kept outside
/// every source range goes to its bucket), the next element starting on its second half: that
/// element is the first after the request, which reaches only what lies below it. Here the end
/// of copy B's source is the first half of k-mer 40, where copy A starts (its first k-mer split,
/// the first half the destination's); the superkmer holding that half went to its bucket. B
/// counts X only; A counts Y only, reached by no copy itself.
#[test]
fn a_request_on_a_missing_first_half_stops_at_the_next_element() {
    let counting = CountingParams {
        k: K,
        m: M,
        first_extra_bucket: 0,
    };
    let kmers_to_bases = |kmers: u64| kmers + K as u64 - 1;
    let mut buffer = PrunableQueue::new();
    buffer.begin_packet(counting);
    // Y: k-mers [0, 10), its first k-mer split (half bounds [1, 20)): A's source.
    buffer.push_superkmer(&PushedSuperkmer {
        start_base: 0,
        base_len: kmers_to_bases(10) as u32,
        local_index: 0,
        end_kmers_included: (false, true),
    });
    // X: k-mers [20, 30), whole: inside B's source.
    buffer.push_superkmer(&PushedSuperkmer {
        start_base: 20,
        base_len: kmers_to_bases(10) as u32,
        local_index: 1,
        end_kmers_included: (true, true),
    });
    // The superkmer of k-mers [30, 41), its last k-mer split, went to its bucket: not pushed.
    // A: k-mers [40, 50), the second half of k-mer 40 on, repeating Y (half bounds [81, 100)).
    buffer.push_skipped_copy(&SkippedCopy {
        edge_bases: (40, kmers_to_bases(50)),
        end_kmers_split: (true, false),
        source_delta: 40,
    });
    // B: k-mers [120, 140), repeating k-mers [20, 40) whole: its source ends on half 80, the
    // first half of k-mer 40, which nothing holds.
    buffer.push_skipped_copy(&SkippedCopy {
        edge_bases: (120, kmers_to_bases(140)),
        end_kmers_split: (false, false),
        source_delta: 100,
    });
    buffer.end_packet_record_growth();
    let mut multiplicities = FxHashMap::default();
    buffer.prune(1000, true, false, &mut |start, _, multiplicity| {
        multiplicities.insert(start, multiplicity);
    });
    assert_eq!(
        (multiplicities[&0], multiplicities[&20]),
        (2, 2),
        "Y (copy A) and X (copy B)"
    );
}
