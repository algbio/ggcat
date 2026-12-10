use super::super::block::PacketQueueBlockBuilder;
use super::super::{PushedSuperkmer, SkippedCopy};
use super::*;
use std::collections::HashMap;

/// Collects what the flush gives: `(run start, local index) -> multiplicity`, each once, each
/// run's superkmers in order.
#[derive(Default)]
struct Collect {
    run_start: u64,
    /// The run's local indices: the next to be given, and one past its last.
    run_locals: (u32, u32),
    given: HashMap<(u64, u32), u64>,
}

impl CountTarget for Collect {
    fn begin_run(&mut self, start: u64, first_local_index: u32, superkmer_count: u32) {
        assert_eq!(self.run_locals.0, self.run_locals.1, "a run not given whole");
        self.run_start = start;
        self.run_locals = (first_local_index, first_local_index + superkmer_count);
    }

    fn give_all(&mut self, multiplicity: u64) {
        while self.run_locals.0 < self.run_locals.1 {
            self.give(self.run_locals.0, multiplicity);
        }
    }

    fn give(&mut self, local_index: u32, multiplicity: u64) {
        assert_eq!(local_index, self.run_locals.0, "out of order in run {}", self.run_start);
        self.run_locals.0 += 1;
        let previous = self.given.insert((self.run_start, local_index), multiplicity);
        assert!(previous.is_none(), "superkmer {local_index} of run {} given twice", self.run_start);
    }
}

/// The multiplicity at half-unit position `p`, by its definition: 1, plus, for every range
/// whose source holds `p`, the multiplicity of the range's position repeating `p` (memoized).
fn reference_multiplicity(ranges: &[(u64, u64, u64)], p: u64, memo: &mut HashMap<u64, u64>) -> u64 {
    if let Some(&m) = memo.get(&p) {
        return m;
    }
    let mut m = 1;
    for &(start, end, d2) in ranges {
        if start - d2 <= p && p < end - d2 {
            m += reference_multiplicity(ranges, p + d2, memo);
        }
    }
    memo.insert(p, m);
    m
}

/// Random queues (runs with gaps, ranges whose sources lie in earlier ranges, so that they
/// collapse, or anywhere before them, some windows back, never overlapping them), spread over several of the flush's
/// windows: each superkmer is given once, its multiplicity the reference's at its last half
/// (a request at `q` reaches what lies below `q`).
#[test]
fn flush_gives_the_reference_multiplicities() {
    let (k, m) = (31u64, 12usize);
    let window_kmers = 1u64 << (WINDOW_HALF_BITS - 1);
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut superkmers = 0;
    for round in 0..300 {
        let mut queue = Queue::new(k as usize, m);
        let mut builder = PacketQueueBlockBuilder::new(k as usize, m);
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        let mut position = 1000u64;
        // Rounds spread over windows: jumps between packets, sources several windows back.
        let spread = round % 3 != 0;
        for _packet in 0..1 + next() % 8 {
            let mut local = 0u32;
            for _item in 0..next() % 120 {
                if next() % 6 == 0 {
                    let len = 1 + next() % 60;
                    let start = position + next() % 3;
                    let far = if spread { 3 * window_kmers } else { 5000 };
                    let delta = match ranges.iter().filter(|r| r.1 - r.0 >= len).last() {
                        Some(&(from, to)) if next() % 2 == 0 => {
                            start - (from + next() % (to - from - len + 1))
                        }
                        // A source ending at or before the range's start: a range never
                        // overlaps its source (the flush asserts it).
                        _ => len + next() % (start - len).min(far),
                    };
                    builder.push_range(&SkippedCopy {
                        edge_bases: (start, start + len + k - 1),
                        end_kmers_split: (false, false),
                        source_delta: delta,
                    });
                    ranges.push((start, start + len));
                    position = start + len;
                } else {
                    let len = 1 + next() % 40;
                    let start = position + if next() % 5 == 0 { next() % 300 } else { 0 };
                    builder.push_superkmer(&PushedSuperkmer {
                        start_base: start,
                        base_len: (len + k - 1) as u32,
                        local_index: local,
                        end_kmers_included: (true, true),
                    });
                    local += 1;
                    position = start + len;
                }
            }
            queue.push_block(&builder.take_block());
            position += if spread { next() % (2 * window_kmers) } else { next() % 500 };
        }
        let elements = queue.elements().to_vec();
        let queue_ranges: Vec<(u64, u64, u64)> = (elements.iter())
            .filter(|e| e.is_range())
            .map(|e| (e.half_bounds().0, e.half_bounds().1, 2 * e.source_delta()))
            .collect();
        let mut memo = HashMap::new();
        let mut expected = HashMap::new();
        for run in elements.iter().filter(|e| !e.is_range()) {
            for member in queue.run_members(run) {
                let p = member.half_bounds().1 - 1;
                let multiplicity = reference_multiplicity(&queue_ranges, p, &mut memo);
                expected.insert((run.start_kmer(), member.local_index), multiplicity);
            }
        }
        let mut collect = Collect::default();
        flush_queue::<false>(&mut queue, &mut collect);
        superkmers += expected.len();
        if collect.given != expected {
            let mut wrong: Vec<_> = (expected.iter())
                .filter(|(key, m)| collect.given.get(key) != Some(m))
                .map(|(key, m)| (*key, *m, collect.given.get(key).copied()))
                .collect();
            wrong.sort();
            panic!(
                "round {round}: {} of {} wrong (key, expected, given), first: {:?}",
                wrong.len(),
                expected.len(),
                &wrong[..wrong.len().min(5)]
            );
        }
    }
    assert!(superkmers > 10_000, "only {superkmers} superkmers");
}
