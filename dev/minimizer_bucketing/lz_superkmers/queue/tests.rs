use super::*;

/// Packets of superkmers and ranges pushed one by one ([`Queue::push_superkmer`],
/// [`Queue::push_range`]) and as blocks encoded apart ([`Queue::push_block`]) give the same queue:
/// the same elements, the ranges collapsed alike, the same arena bytes. Random packets of runs
/// (some past a run's limits, some with gaps), ranges whose sources lie in earlier ranges (so that
/// they collapse) or runs, with prunes' run closes between packets.
#[test]
fn blocks_push_as_their_superkmers_and_ranges() {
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
        let mut one_by_one = Queue::new(k as usize, m);
        let mut by_blocks = Queue::new(k as usize, m);
        let mut builder = block::PacketQueueBlockBuilder::new(k as usize, m);
        // The ranges pushed so far, `[start, end)` in k-mers, for sources inside them.
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        let mut raw_deltas = Vec::new();
        let mut position = 1000u64;
        for _packet in 0..1 + next() % 6 {
            one_by_one.begin_packet();
            by_blocks.begin_packet();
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
                    one_by_one.push_range(&copy);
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
                    one_by_one.push_superkmer(&superkmer);
                    builder.push_superkmer(&superkmer);
                    position = start + len;
                }
            }
            one_by_one.end_packet();
            by_blocks.push_block(&builder.take_block());
            by_blocks.end_packet();
            if next() % 3 == 0 {
                one_by_one.close_run_for_prune();
                by_blocks.close_run_for_prune();
            }
            position += next() % 500;
        }
        assert_eq!(
            format!("{:?}", one_by_one.elements()),
            format!("{:?}", by_blocks.elements()),
            "round {round}: elements"
        );
        assert_eq!(
            one_by_one.run_arena.bytes(),
            by_blocks.run_arena.bytes(),
            "round {round}: arena"
        );
        assert_eq!(one_by_one.range_count(), by_blocks.range_count());
        let ranges_pushed = by_blocks.elements().iter().filter(|e| e.is_range());
        for (element, &raw) in ranges_pushed.zip(&raw_deltas) {
            collapsed_ranges += (element.source_delta() != raw) as u64;
        }
    }
    assert!(collapsed_ranges > 0, "no range collapsed");
}
