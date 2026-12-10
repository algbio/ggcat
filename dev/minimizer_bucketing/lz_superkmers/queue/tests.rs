use super::*;

/// The position (40 bits) and the split flags share a word, each read back as set, at their
/// limits.
#[test]
fn position_and_split_flags() {
    for position in [0, 1, 12345, (1 << 39) - 1, (1 << 40) - 1] {
        for flags in [
            0,
            HEAD_FIRST_KMER_SPLIT_BIT,
            HEAD_LAST_KMER_SPLIT_BIT,
            HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT,
        ] {
            let mut element = QueueElement::new_range(position, 7, 3);
            element.start_and_split_flags |= flags;
            assert_eq!(element.start_kmer(), position);
            assert_eq!(
                element.start_and_split_flags
                    & (HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT),
                flags
            );
            assert_eq!((element.kmer_len(), element.source_delta()), (7, 3));
        }
    }
}

/// The half bounds come with the elements pushed: an element's are the same when its
/// neighbour never comes (a superkmer gone to its bucket), whose half of their split k-mer is
/// then a gap.
#[test]
fn frozen_half_bounds() {
    let specs = [(0, 10), (9, 20), (20, 25), (24, 30)];
    // [0, 10), [9, 20) (sharing k-mer 9), [20, 25) (touching, nothing shared), [24, 30).
    let split = [(false, true), (true, false), (false, true), (true, false)];
    let build = |present: &dyn Fn(usize) -> bool| {
        let mut q = Queue::new(31, 12);
        for (at, (&(start, end), &split)) in specs.iter().zip(&split).enumerate() {
            if present(at) {
                q.push_element(QueueElement::new_range(start, end - start, 1).with_split_flags(split));
            }
        }
        q
    };
    let q = build(&|_| true);
    let bounds = |q: &Queue| q.elements().iter().map(|e| e.half_bounds()).collect::<Vec<_>>();
    assert_eq!(bounds(&q), [(0, 19), (19, 40), (40, 49), (49, 60)]);
    // Without the second and the fourth: the others' bounds the same, the missing halves gaps.
    let q = build(&|at| at % 2 == 0);
    assert_eq!(bounds(&q), [(0, 19), (40, 49)]);
}

/// Packets pushed as one block each and as many small blocks (one taken at every range, at the
/// packet's end, and at times between packets) give the same queue: the same elements, the ranges
/// collapsed alike (a range's collapse takes the batched path or the one-by-one path depending on
/// where its block starts), the same arena bytes. Random packets of runs (some past a run's
/// limits, some with gaps), ranges whose sources lie in earlier ranges (so that they collapse) or
/// runs.
#[test]
fn blocks_split_anywhere_push_alike() {
    let (k, m) = (31u64, 12usize);
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut collapsed_ranges = 0;
    for round in 0..200 {
        let mut by_small_blocks = Queue::new(k as usize, m);
        let mut by_blocks = Queue::new(k as usize, m);
        let mut small_builder = block::PacketQueueBlockBuilder::new(k as usize, m);
        let mut builder = block::PacketQueueBlockBuilder::new(k as usize, m);
        let take_small = |builder: &mut block::PacketQueueBlockBuilder, queue: &mut Queue| {
            if !builder.is_empty() {
                queue.push_block(&builder.take_block());
            }
        };
        // The ranges pushed so far, `[start, end)` in k-mers, for sources inside them.
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        let mut raw_deltas = Vec::new();
        let mut position = 1000u64;
        for _packet in 0..1 + next() % 6 {
            let mut local = 0u32;
            for _item in 0..next() % 150 {
                if next() % 8 == 0 {
                    // A range of 1 to 60 k-mers, its source in an earlier range (whole) or
                    // anywhere before it.
                    let len = 1 + next() % 60;
                    let start = position + next() % 3;
                    let delta = match ranges.iter().filter(|r| r.1 - r.0 >= len).last() {
                        Some(&(from, to)) if next() % 2 == 0 => {
                            start - (from + next() % (to - from - len + 1))
                        }
                        _ => 1 + next() % (start - 1).min(5000),
                    };
                    let copy = SkippedCopy {
                        edge_bases: (start, start + len + k - 1),
                        end_kmers_split: (false, false),
                        source_delta: delta,
                    };
                    small_builder.push_range(&copy);
                    take_small(&mut small_builder, &mut by_small_blocks);
                    builder.push_range(&copy);
                    ranges.push((start, start + len));
                    raw_deltas.push(delta);
                    position = start + len;
                } else {
                    // A superkmer of 1 to 40 k-mers, after a gap at times.
                    let len = 1 + next() % 40;
                    let start = position + if next() % 5 == 0 { next() % 300 } else { 0 };
                    let superkmer = PushedSuperkmer {
                        start_base: start,
                        base_len: (len + k - 1) as u32,
                        local_index: local,
                        end_kmers_included: (true, true),
                    };
                    local += 1;
                    small_builder.push_superkmer(&superkmer);
                    builder.push_superkmer(&superkmer);
                    position = start + len;
                }
            }
            take_small(&mut small_builder, &mut by_small_blocks);
            by_blocks.push_block(&builder.take_block());
            position += next() % 500;
        }
        assert_eq!(
            format!("{:?}", by_small_blocks.elements()),
            format!("{:?}", by_blocks.elements()),
            "round {round}: elements"
        );
        assert_eq!(
            by_small_blocks.run_arena.bytes(),
            by_blocks.run_arena.bytes(),
            "round {round}: arena"
        );
        assert_eq!(by_small_blocks.range_count, by_blocks.range_count);
        let ranges_pushed = by_blocks.elements().iter().filter(|e| e.is_range());
        for (element, &raw) in ranges_pushed.zip(&raw_deltas) {
            collapsed_ranges += (element.source_delta() != raw) as u64;
        }
    }
    assert!(collapsed_ranges > 0, "no range collapsed");
}
