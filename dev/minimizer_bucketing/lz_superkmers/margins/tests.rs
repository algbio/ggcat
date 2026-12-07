use super::*;

const K: u64 = 10;

/// A copy skipping `[1000, 2000)`, with margins of 16 bases (`2k - m`, `m = 4`): its full copy is
/// `[984, 2016)`.
fn copy() -> CopyDestination {
    CopyDestination {
        start_base: 1000,
        source_start_base: 100,
        bases: 1000,
        margin_before: 16,
        margin_after: 16,
    }
}

fn superkmer(
    position: u64,
    end: u64,
    first: SuperkmerEndKind,
    last: SuperkmerEndKind,
) -> MarginSuperkmer {
    MarginSuperkmer {
        start_base: position,
        end_base: end,
        first_end_kind: first,
        last_end_kind: last,
    }
}

/// The edges and the superkmers dropped, as their positions, `superkmers` found in lane `lanes[i]`
/// each, in the order given, every base inside the packet's one source range: none goes to its
/// bucket.
fn run_in_lanes(superkmers: &[MarginSuperkmer], lanes: &[u8]) -> (CopyEdges, Vec<u64>) {
    let (edges, verdicts) = verdicts_in_lanes(superkmers, lanes, &[copy()], &[0..u64::MAX]);
    assert!(!verdicts.contains(&Verdict::Normal));
    assert_eq!(edges.len(), 1);
    let edges = edges[0];
    let dropped = (superkmers.iter().zip(&verdicts))
        .filter(|(_, verdict)| **verdict == Verdict::Drop)
        .map(|(superkmer, _)| superkmer.start_base)
        .collect();
    (edges, dropped)
}

/// The edges and each superkmer's verdict, `superkmers` found in lane `lanes[i]` each, in the
/// order given, in a packet of the copies `destinations` and the source ranges `sources`.
fn verdicts_in_lanes(
    superkmers: &[MarginSuperkmer],
    lanes: &[u8],
    destinations: &[CopyDestination],
    sources: &[std::ops::Range<u64>],
) -> (Vec<CopyEdges>, Vec<Verdict>) {
    let mut copies = PacketCopies::default();
    copies.begin_packet(destinations, sources, K);
    let mut walks: Vec<LaneMarginWalk> = (0..4).map(|_| LaneMarginWalk::default()).collect();
    let verdicts = (superkmers.iter().zip(lanes))
        .map(|(superkmer, &lane)| walks[lane as usize].classify(lane, &mut copies, superkmer))
        .collect();
    for (lane, walk) in walks.iter_mut().enumerate() {
        walk.end_packet(lane as u8, &mut copies);
    }
    (copies.take_copy_edges(), verdicts)
}

/// [`run_in_lanes`], all in one lane.
fn run(superkmers: &[MarginSuperkmer]) -> (CopyEdges, Vec<u64>) {
    run_in_lanes(superkmers, &vec![0; superkmers.len()])
}

use SuperkmerEndKind::{Cut, Split, Truncated};

/// The start margin: a superkmer crossing the full copy's start and one starting on a lane's cut
/// (a truncation) are kept, the first one starting on a split decides the edge, and every one
/// from there to the skip is dropped. The end margin mirrors it.
#[test]
fn edges_are_the_first_and_last_boundaries_the_bases_decide() {
    let superkmers = [
        superkmer(970, 990, Truncated, Split),
        superkmer(985, 996, Truncated, Split),
        superkmer(986, 998, Split, Truncated),
        superkmer(988, 1000, Split, Truncated),
        // After the skip: the sequence restarts at its end.
        superkmer(2000, 2011, Truncated, Split),
        superkmer(2000, 2012, Truncated, Split),
        superkmer(2002, 2014, Split, Truncated),
        superkmer(2004, 2030, Split, Truncated),
    ];
    let (edges, dropped) = run(&superkmers);
    assert_eq!(edges, CopyEdges::new(986, 2012, true, true));
    assert_eq!(dropped, [986, 988, 2000, 2000]);
}

/// A superkmer of one k-mer at the start edge whose first end is included (a part's first k-mer,
/// split at its other end) is the destination's: kept, while the one starting on its split is
/// dropped. The mirror at the end edge.
#[test]
fn a_one_kmer_superkmer_with_an_included_outer_end_at_an_edge_is_kept() {
    let superkmers = [
        superkmer(980, 990, Truncated, Split),
        superkmer(990, 1000, Truncated, Split),
        superkmer(990, 1000, Split, Truncated),
        superkmer(2000, 2010, Truncated, Split),
        superkmer(2000, 2010, Split, Truncated),
    ];
    let (edges, dropped) = run(&superkmers);
    assert_eq!(edges, CopyEdges::new(990, 2010, true, true));
    // The size-k ones with an included outer end stay: the second at 990, the first at 2000.
    assert_eq!(dropped, [990, 2000]);
}

/// A cut decided by a window before the full copy is not an edge; the next boundary is, here a cut
/// past the copy's first base, and a one-k-mer superkmer starting on it stays with the
/// destination.
#[test]
fn a_cut_is_an_edge_only_past_the_full_copys_first_base() {
    let superkmers = [
        superkmer(984, 994, Cut, Truncated),
        superkmer(985, 995, Cut, Split),
        superkmer(985, 1000, Split, Truncated),
        superkmer(2000, 2016, Truncated, Cut),
    ];
    let (edges, dropped) = run(&superkmers);
    assert_eq!(edges, CopyEdges::new(985, 2016, true, false));
    assert_eq!(dropped, [985, 2000]);
}

/// A margin with no boundary its bases decide: the copy tracker's rules forbid it.
#[test]
#[should_panic(expected = "no superkmer boundary in its start margin")]
fn a_margin_with_no_boundary_panics() {
    run(&[
        superkmer(984, 1000, Truncated, Truncated),
        superkmer(2000, 2010, Split, Truncated),
    ]);
}

/// A one-k-mer superkmer holding only the second half of a split k-mer ends the end margin's walk:
/// the edge is at its end and it is kept, with every superkmer after it, even one whose last end
/// is a boundary inside the copy.
#[test]
fn a_one_kmer_second_half_ends_the_end_margin() {
    let (edges, dropped) = run(&[
        superkmer(980, 990, Truncated, Split),
        superkmer(986, 1000, Split, Truncated),
        superkmer(2000, 2012, Truncated, Split),
        // Sharing the split k-mer at 2002 with the one before, and a window with the one after.
        superkmer(2002, 2012, Split, Cut),
        superkmer(2003, 2015, Cut, Split),
        superkmer(2005, 2030, Split, Truncated),
    ]);
    assert_eq!(edges, CopyEdges::new(986, 2012, false, true));
    assert_eq!(dropped, [986, 2000]);
}

/// Both margins of a copy in lanes of their own, as when a lane starts at the skip: each lane
/// finds its edge alone.
#[test]
fn margins_in_different_lanes_give_their_edges_alone() {
    let superkmers = [
        superkmer(970, 990, Truncated, Split),
        superkmer(986, 998, Split, Truncated),
        superkmer(2000, 2012, Truncated, Split),
        superkmer(2002, 2030, Split, Truncated),
    ];
    let (edges, dropped) = run_in_lanes(&superkmers, &[0, 0, 1, 1]);
    assert_eq!(edges, CopyEdges::new(986, 2012, false, true));
    assert_eq!(dropped, [986, 2000]);
}

/// A margin whose superkmers two lanes found: what the lanes' placement rules out. Checked in
/// debug builds only.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "a margin across lanes")]
fn a_margin_across_lanes_panics() {
    run_in_lanes(
        &[
            superkmer(985, 996, Truncated, Split),
            superkmer(986, 998, Split, Truncated),
            superkmer(2000, 2030, Truncated, Truncated),
        ],
        &[0, 1, 1],
    );
}

use Verdict::{Drop, Normal, Separate};

/// Of the superkmers kept, those inside one source range are written apart, the others go to
/// their buckets: one from inside a range over its end and the gap into the next, one past them
/// all.
#[test]
fn a_kept_superkmer_goes_apart_only_inside_one_source_range() {
    let superkmers = [
        superkmer(100, 130, Truncated, Split),
        superkmer(120, 150, Split, Split),
        superkmer(140, 170, Split, Split),
        superkmer(165, 200, Split, Truncated),
        superkmer(400, 420, Truncated, Truncated),
    ];
    let sources = [90..150, 160..300];
    let (_, verdicts) = verdicts_in_lanes(&superkmers, &[0, 0, 0, 0, 1], &[], &sources);
    assert_eq!(verdicts, [Separate, Separate, Normal, Separate, Normal]);
}

/// A drop has priority over the source ranges: with none, the margins' superkmers the copy counts
/// through its source are dropped all the same, the kept ones go to their buckets, and the edges
/// are those found with every superkmer inside a range, the kept ones counting for them alike.
#[test]
fn a_superkmer_outside_the_sources_is_still_dropped_in_a_margin() {
    let superkmers = [
        superkmer(970, 990, Truncated, Split),
        superkmer(985, 996, Truncated, Split),
        superkmer(986, 998, Split, Truncated),
        superkmer(988, 1000, Split, Truncated),
        superkmer(2000, 2011, Truncated, Split),
        superkmer(2000, 2012, Truncated, Split),
        superkmer(2002, 2014, Split, Truncated),
        superkmer(2004, 2030, Split, Truncated),
    ];
    let lanes = [0; 8];
    let (edges, verdicts) = verdicts_in_lanes(&superkmers, &lanes, &[copy()], &[]);
    let (all_edges, all_verdicts) =
        verdicts_in_lanes(&superkmers, &lanes, &[copy()], &[0..u64::MAX]);
    assert_eq!(edges, all_edges);
    assert_eq!(edges, [CopyEdges::new(986, 2012, true, true)]);
    assert_eq!(verdicts, [Normal, Normal, Drop, Drop, Drop, Drop, Normal, Normal]);
    let as_kept = |verdict: &Verdict| match verdict {
        Normal => Separate,
        verdict => *verdict,
    };
    assert!(verdicts.iter().map(as_kept).eq(all_verdicts));
}
