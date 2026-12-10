use super::*;

/// A queue of ranges `[10 i, 10 i + 5)`, some 256 positions apart (several bins).
fn queue(n: u64) -> Queue {
    let mut queue = Queue::new(31, 12);
    for i in 0..n {
        queue.push_element(QueueElement::new_range(10 * i + 300 * (i / 7), 5, 1));
    }
    queue
}

/// The position (40 bits) and the multiplicity post-delta (24 bits, signed) share a word,
/// each read back as set, at their limits.
#[test]
fn position_and_post_delta() {
    for position in [0, 1, 12345, (1 << 39) - 1, (1 << 40) - 1] {
        for delta in [0, 1, -1, 1000, -1000, (1 << 21) - 1, POST_DELTA_STORED_WIDE] {
            for flags in [
                0,
                HEAD_FIRST_KMER_SPLIT_BIT,
                HEAD_LAST_KMER_SPLIT_BIT,
                HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT,
            ] {
                let mut element = QueueElement::new_range(position, 7, 3);
                element.start_split_post_delta |= flags;
                assert_eq!(
                    (element.start_kmer(), element.post_delta_field()),
                    (position, 0)
                );
                element.set_post_delta_field(delta);
                assert_eq!(
                    (element.start_kmer(), element.post_delta_field()),
                    (position, delta)
                );
                assert_eq!(
                    element.start_split_post_delta
                        & (HEAD_FIRST_KMER_SPLIT_BIT | HEAD_LAST_KMER_SPLIT_BIT),
                    flags
                );
                assert_eq!((element.kmer_len(), element.source_delta()), (7, 3));
            }
        }
    }
    assert!(
        QueueElement::post_delta_fits_field((1 << 21) - 1)
            && !QueueElement::post_delta_fits_field(1 << 21)
    );
    assert!(
        QueueElement::post_delta_fits_field(-(1 << 21) + 1)
            && !QueueElement::post_delta_fits_field(-(1 << 21))
    );
}

/// The half bounds come with the elements pushed: an element's stay the same when
/// its neighbour is removed, whose half of their split k-mer becomes a gap.
#[test]
fn frozen_half_bounds() {
    let mut q = Queue::new(31, 12);
    // [0, 10), [9, 20) (sharing k-mer 9), [20, 25) (touching, nothing shared), [24, 30).
    let split = [(false, true), (true, false), (false, true), (true, false)];
    for ((start, end), split) in [(0, 10), (9, 20), (20, 25), (24, 30)].into_iter().zip(split) {
        q.push_element(QueueElement::new_range(start, end - start, 1).with_split_flags(split));
    }
    let before: Vec<(u64, u64)> = (0..4).map(|at| q.element_half_bounds(at)).collect();
    assert_eq!(before, [(0, 19), (19, 40), (40, 49), (49, 60)]);
    // Each half held by its owner.
    assert_eq!(q.element_at_half(18).map(|(i, _)| i), Ok(0));
    assert_eq!(q.element_at_half(19).map(|(i, _)| i), Ok(1));
    // Remove the second and the fourth: the others' bounds unchanged, the removed halves gaps.
    q.begin_retain_back();
    for at in (0..4).rev() {
        q.retain_back_element(at, at % 2 == 0, 0);
    }
    q.finish_retain_back();
    assert_eq!(
        (q.element_half_bounds(0), q.element_half_bounds(1)),
        ((0, 19), (40, 49))
    );
    assert_eq!(q.element_at_half(18).map(|(i, _)| i), Ok(0));
    // The removed halves: gaps, each before the next element kept (none after the last).
    assert_eq!(q.element_at_half(19).map(|(i, _)| i), Err(1));
    assert_eq!(q.element_at_half(49).map(|(i, _)| i), Err(2));
    assert_eq!(q.element_at_half(48).map(|(i, _)| i), Ok(1));
}

/// `element_at_half` against a scan of every element's half bounds, at every half: the element
/// holding it, or in a gap the place of the first element after it. Over queues whose neighbours
/// share a split k-mer (one half each), touch, or leave gaps, across several bins, then with
/// elements removed: split halves left without their holder (as a superkmer gone to its bucket
/// leaves them), the queue's first element among them.
#[test]
fn element_at_half_finds_the_holder_or_the_first_after() {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    // Gaps at a split k-mer's first half, the element starting on its second half next: in the
    // queue's first place, and after an element.
    let mut orphans = (0, 0);
    for round in 0..300 {
        // Each element: its start and length (k-mers), and whether it shares its first k-mer
        // with the one before (split), its first end split anyway, and its last end split.
        let count = 1 + next(40) as usize;
        let mut shared = vec![false; count + 1];
        let mut specs = Vec::with_capacity(count);
        let mut start = next(4);
        for at in 0..count {
            let len = 2 + next(12);
            specs.push((start, len));
            let end = start + len;
            start = match next(4) {
                0 => {
                    shared[at + 1] = true;
                    end - 1
                }
                1 => end,
                2 => end + next(3),
                _ => end + next(700),
            };
        }
        let mut q = Queue::new(31, 12);
        let mut bounds = Vec::with_capacity(count);
        for (at, &(start, len)) in specs.iter().enumerate() {
            // A split first end with no element sharing it: its holder never came.
            let split = (shared[at] || next(4) == 0, shared[at + 1] || next(4) == 0);
            q.push_element(QueueElement::new_range(start, len, 1).with_split_flags(split));
            bounds.push((2 * start + split.0 as u64, 2 * (start + len) - split.1 as u64));
        }
        check_element_at_half(&q, &bounds, round, &mut orphans);
        // Some removed: their halves become gaps, the split halves of their neighbours orphans.
        let kept: Vec<bool> = (0..count).map(|_| next(3) != 0).collect();
        q.begin_retain_back();
        for at in (0..count).rev() {
            q.retain_back_element(at, kept[at], 0);
        }
        q.finish_retain_back();
        let bounds: Vec<(u64, u64)> = (bounds.iter().zip(&kept))
            .filter(|(_, kept)| **kept)
            .map(|(bounds, _)| *bounds)
            .collect();
        assert_eq!(
            (0..bounds.len()).map(|at| q.element_half_bounds(at)).collect::<Vec<_>>(),
            bounds,
            "round {round}: half bounds after the retain"
        );
        check_element_at_half(&q, &bounds, round, &mut orphans);
    }
    assert!(orphans.0 > 0 && orphans.1 > 0, "{orphans:?}");
}

/// Checks [`Queue::element_at_half`] on `q` at every half up to past its last element, against
/// the half bounds `bounds` of its elements, in order; counts the orphan split halves met (see
/// [`element_at_half_finds_the_holder_or_the_first_after`]).
fn check_element_at_half(q: &Queue, bounds: &[(u64, u64)], round: u32, orphans: &mut (u64, u64)) {
    let first = q.first_element_index();
    let last = bounds.last().map_or(0, |&(_, end)| end);
    for half in 0..last + 4 {
        let expected = match bounds.iter().position(|&(start, end)| start <= half && half < end) {
            Some(at) => Ok(first + at as u64),
            None => {
                let after = (bounds.iter())
                    .position(|&(start, _)| start > half)
                    .unwrap_or(bounds.len());
                if half % 2 == 0 && bounds.get(after).is_some_and(|&(start, _)| start == half + 1) {
                    match after {
                        0 => orphans.0 += 1,
                        _ => orphans.1 += 1,
                    }
                }
                Err(after)
            }
        };
        assert_eq!(
            q.element_at_half(half).map(|(index, _)| index),
            expected,
            "round {round}: half {half}, half bounds {bounds:?}"
        );
    }
}

/// A retain from the back sets each kept element's persistent post-delta, and moves a
/// removed one's to the nearest kept element above it; values past 22 bits kept wide (8
/// bytes), through the renumbering; the kept elements old from then on.
#[test]
fn retain_back_post_deltas() {
    let n = 40usize;
    let mut q = queue(n as u64);
    let keep = |at: usize| at % 4 == 3 || at == 20;
    // Own post-deltas: small, past 24 bits for some (wide), negative for some.
    let post = |at: usize| match at {
        19 => 1 << 30,
        23 => -(1 << 25),
        _ => at as i64 * 3 - 50,
    };
    q.begin_retain_back();
    for at in (0..n).rev() {
        q.retain_back_element(at, keep(at), post(at));
    }
    q.finish_retain_back();
    // Each kept element: its own, plus those of the removed ones below it down to the next
    // kept one (those it is the nearest kept element above of); the removed ones below the
    // lowest kept element go to it too.
    let kept: Vec<usize> = (0..n).filter(|&at| keep(at)).collect();
    for (place, &at) in kept.iter().enumerate() {
        let below = if place == 0 { 0 } else { kept[place - 1] + 1 };
        let expected: i64 = post(at) + (below..at).map(post).sum::<i64>();
        assert_eq!(q.post_delta(place), expected, "kept element {at}");
    }
    assert!(q.wide_post_delta_count() > 0);
    assert!(
        (0..kept.len()).all(|place| q.was_kept_by_last_prune(place))
            && !q.was_kept_by_last_prune(kept.len())
    );
}

/// A retain compacts the arena with the elements: every kept run decodes to the same
/// superkmers, the arena holds only the kept slices (packed, in order), and a run pushed after
/// it is read back too. Runs of varied slices (steps, split one-k-mer superkmers) between
/// ranges.
#[test]
fn retain_back_compacts_arena() {
    use super::arena::RunMember;
    let build = || {
        let mut q = queue(0);
        let k = 31u64;
        let mut position = 0u64;
        // The end of the last element: one sharing a k-mer with it is split at its first end, and
        // a range at its last end when the next one starts inside it. In a run, two superkmers
        // sharing a k-mer are split there, both (in half units they do not overlap); past a gap,
        // or at a run's last end, the flags are free.
        let mut last_end = 0u64;
        for i in 0..120u64 {
            if i % 5 == 4 {
                q.close_run_for_prune();
                let range = QueueElement::new_range(position, 3 + i % 4, 1 + i);
                let next = position + 2 + i % 3;
                q.push_element(
                    range.with_split_flags((last_end > position, range.end_kmer() > next)),
                );
                last_end = range.end_kmer();
                position = next;
                continue;
            }
            // A run of 1 to 9 superkmers: consecutive, stepped, or of one k-mer.
            let count = 1 + (i * 7) % 9;
            let mut shared = false; // whether it shares a k-mer with the one before
            for j in 0..count {
                let len = if (i + j) % 6 == 0 { 1 } else { 2 + (i * 3 + j) % 11 };
                let flags = (i + j) % 4;
                let gap = (i + j) % 3 == 0;
                let shares_next = !gap && j + 1 < count;
                let first_included = match j {
                    0 => last_end <= position,
                    _ if shared => false,
                    _ => flags & 1 == 1,
                };
                q.push_superkmer(&PushedSuperkmer {
                    start_base: position,
                    base_len: (len + k - 1) as u32,
                    local_index: (10 * i + j) as u32,
                    end_kmers_included: (first_included, !shares_next && flags & 2 == 2),
                });
                last_end = last_end.max(position + len);
                position += if gap { len + 5 } else { len - 1 };
                shared = shares_next;
            }
            q.close_run_for_prune();
        }
        q.close_run_for_prune();
        q
    };
    let decode = |q: &Queue, e: &QueueElement| q.run_members(e).collect::<Vec<RunMember>>();
    let n = build().elements().len();
    for (name, keep) in [
        ("all", Box::new(|_: usize| true) as Box<dyn Fn(usize) -> bool>),
        ("last", Box::new(move |at: usize| at == n - 1)),
        ("thirds", Box::new(|at: usize| at % 3 != 1)),
        ("sparse", Box::new(move |at: usize| at % 7 == 2 || at == n - 1)),
    ] {
        let mut q = build();
        let original: Vec<(QueueElement, Option<Vec<RunMember>>)> = (q.elements().iter())
            .map(|e| (*e, (!e.is_range()).then(|| decode(&q, e))))
            .collect();
        q.begin_retain_back();
        for at in (0..n).rev() {
            q.retain_back_element(at, keep(at), 0);
        }
        q.finish_retain_back();
        let kept: Vec<_> = (0..n).filter(|&at| keep(at)).map(|at| &original[at]).collect();
        assert_eq!(q.elements().len(), kept.len(), "{name}");
        let mut packed = 0usize;
        for (element, (before, members)) in q.elements().iter().zip(&kept) {
            assert_eq!(element.start_kmer(), before.start_kmer(), "{name}");
            if let Some(members) = members {
                let (offset, size) = element.arena_slice();
                assert_eq!(
                    (offset as usize, size),
                    (packed, before.arena_slice().1),
                    "{name}"
                );
                packed += size;
                assert_eq!(&decode(&q, element), members, "{name}");
            }
        }
        assert_eq!(
            q.arena_byte_len_and_capacity().0,
            packed,
            "{name}: the arena holds the kept slices only"
        );
        // A run pushed after it lands after the kept slices, read back too: three superkmers each
        // sharing a k-mer with the next, split there.
        let position = q.elements().back().unwrap().end_kmer() + 10;
        let k = 31u64;
        for j in 0..3 {
            q.push_superkmer(&PushedSuperkmer {
                start_base: position + 4 * j,
                base_len: (5 + k - 1) as u32,
                local_index: 7 + j as u32,
                end_kmers_included: (j == 0, j == 2),
            });
        }
        q.close_run_for_prune();
        let run = *q.elements().back().unwrap();
        assert_eq!(run.arena_slice().0 as usize, packed, "{name}");
        let starts: Vec<u64> = decode(&q, &run).iter().map(|m| m.start_kmer).collect();
        assert_eq!(starts, (0..3).map(|j| position + 4 * j).collect::<Vec<_>>(), "{name}");
    }
}

/// A retain from the back keeps the elements asked, in order, unmarked, indexed again; while
/// it goes, the elements not yet reached are found as before.
#[test]
fn retain_back() {
    let n = 40;
    let mut q = queue(n);
    let original: Vec<u64> = q.elements().iter().map(|e| e.start_kmer()).collect();
    let keep = |at: usize| at % 3 == 0 || at == 17;
    q.mark_element(5);
    q.mark_element(6);
    q.begin_retain_back();
    for at in (0..n as usize).rev() {
        // Every element up to the one at hand found at its own start, as before.
        for below in [0, at / 2, at] {
            let found = q.element_at_kmer(original[below]).map(|(index, _)| index);
            assert_eq!(found, Some(below as u64), "at {at}, element {below}");
        }
        q.retain_back_element(at, keep(at), 0);
    }
    let kept: Vec<usize> = (0..n as usize).filter(|&at| keep(at)).collect();
    assert_eq!(q.finish_retain_back(), n as usize - kept.len());
    let positions: Vec<u64> = q.elements().iter().map(|e| e.start_kmer()).collect();
    assert_eq!(positions, kept.iter().map(|&at| original[at]).collect::<Vec<_>>());
    assert!(q.elements().iter().all(|e| !e.is_marked()));
    // The index made again: each kept element found at its start, a removed one's start in a
    // gap.
    for (place, &at) in kept.iter().enumerate() {
        assert_eq!(
            q.element_at_kmer(original[at]).map(|(index, _)| index),
            Some(place as u64)
        );
    }
    assert!(q.element_at_kmer(original[1]).is_none());
}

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
