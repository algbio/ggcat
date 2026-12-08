//! The edges of a counting packet's skipped copies, found in their margins with no lookup, and the
//! margins' superkmers the copies count through their sources, dropped before they are written:
//! each superkmer's verdict is given as its lane finds it ([`LaneMarginWalk::classify`]).
//!
//! A full copy's margins (see [`CopyDestination::margin_before`]) are the only bases of it the
//! parser reads: `2k - m` bases before the skip, and as many after it, of one record, in the
//! skip's packet (the copy tracker's reparse rules). The parser cuts the sequence at the skip: the
//! start margin ends a sequence, the end margin starts one.
//!
//! A margin can hold bytes that are not ACGT, such as `N`: the tracker sees lines, not bases.
//! Each is a break of the sequence at both ends, the copy holding it at both, which no k-mer
//! crosses. So each margin is first trimmed to the run of ACGT bases next to the skip, as the
//! packet's sequences (split at those bytes) show: the start margin from the last break before
//! the skip, the end margin up to the first after it (see [`PacketCopies::begin_packet`]). What is
//! left is one run of ACGT bases, and a break at its outer end is a boundary like a split: from
//! here on, the full copy is the trimmed one. A trimmed margin with no superkmer (its run shorter
//! than `k`, so no sequence) has its edge at its outer end: the copy's range takes it whole.
//!
//! A superkmer is its run of `(k - 1)`-mer windows sharing a minimizer, with the window before
//! the run and the one after, but at a part's edge. Its ends are of three kinds:
//! - a split: the windows on either side have different minimizers; the k-mer of those two
//!   windows ends this superkmer and starts the next, each holding one half of it (the include
//!   flag clear at that end);
//! - a cut: a duplicated minimizer whose rightmost copy changes; the two superkmers share a
//!   window, not a k-mer (the include flag set);
//! - a truncation: a part's edge, a sequence's start or end (a skip, a byte that is not ACGT, a
//!   record), a lane's or a packet's cut (the include flag set).
//!
//! A split or a cut depends on the bases of its two windows only: where those lie inside the
//! copy, the source has the same boundary at the same offset, however it was cut, and any such
//! boundary can be an edge. So the start edge `q2` is the first base of the first superkmer of
//! the start margin whose first end is such a boundary decided inside the copy, and the end edge
//! `l2` the end of the last superkmer of the end margin whose last end is one, before the first
//! superkmer of the end margin kept (below). A run of windows of one minimizer spans at most
//! `k - m` of them, so a margin of `2k - m` bases always holds one. Both edges are found walking
//! the superkmers in stream order, each decided at once: those of a margin are all in one lane
//! (see `SequenceBuffer::lane_starts_in_buffer`). No superkmer of either side
//! crosses `q2` or `l2`: before `q2` (after `l2`) the destination counts its own superkmers; from
//! `q2` to `l2` the source's are counted through the queue, the copy's range. The split k-mer at
//! `q2`, if any, gets its first half from the destination (the superkmer ending on it) and its
//! second from the source.
//!
//! One exception, a superkmer of one k-mer at `q2` holding only the first half of the split k-mer
//! there: its first end included (a truncation or a cut), its last end the split, as the first
//! k-mer of a part split at its other end. The destination keeps its own, and the queue leaves out
//! the source's (its half-k-mer bounds, see [`super::queue`]): either side may have one there or
//! not, that half being held otherwise by the superkmer ending on the split k-mer, the
//! destination's. The mirror ending at `l2`: a superkmer of one k-mer holding only the second half
//! of a split k-mer, its last end included, ends the end margin's walk, `l2` at its end (where its
//! last end, a cut, is a boundary decided inside the copy, or the edge before it already is). A
//! superkmer of one k-mer holding its k-mer whole (both ends included) is no exception: the
//! destination's goes, the source's counts.
//!
//! The edges also give the halves of the range's end k-mers (see [`CopyEdges`]): its first k-mer's
//! first half is the destination's when the last superkmer kept before the range holds it (one
//! ending on the split k-mer at `q2`, or the kept one-k-mer one there); the mirror at its last
//! k-mer. These are the superkmers the queue gets just before and just after the range, all in the
//! copy's packet; with no margin there are none (the parser cuts the sequence at the skip), and a
//! cut at an edge shares a window with its neighbour, not a k-mer.

use io::simd::CopyDestination;
use std::ops::Range;

/// Where a superkmer's end lies, see the module's documentation.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SuperkmerEndKind {
    Split,
    Cut,
    Truncated,
}

impl SuperkmerEndKind {
    /// The kind of an end with the include flag `is_included`, a cut at a duplicated minimizer's
    /// copy change if `is_cut`.
    #[inline(always)]
    pub fn from_flags(is_included: bool, is_cut: bool) -> Self {
        match (is_included, is_cut) {
            (false, _) => SuperkmerEndKind::Split,
            (true, true) => SuperkmerEndKind::Cut,
            (true, false) => SuperkmerEndKind::Truncated,
        }
    }
}

/// A superkmer of a counting packet, as the margins see it, in stream order: its content
/// `[start_base, end_base)` and its ends' kinds.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MarginSuperkmer {
    pub start_base: u64,
    pub end_base: u64,
    pub first_end_kind: SuperkmerEndKind,
    pub last_end_kind: SuperkmerEndKind,
}

/// A skipped copy's edges at its destination, `[start, end)`: the part of the full copy counted
/// through the source, see the module's documentation. `is_first_kmer_split`: its first k-mer's
/// first half is held by the destination's superkmer kept before it; `is_last_kmer_split`: its last
/// k-mer's second half by the one kept after it. Each flag is kept in the top bit of its edge
/// ([`EDGE_SPLIT_FLAG_BIT`]): stream bases never reach it.
#[derive(Copy, Clone, PartialEq, Eq)]
pub struct CopyEdges {
    /// The start edge, `is_first_kmer_split` in [`EDGE_SPLIT_FLAG_BIT`].
    packed_start: u64,
    /// The end edge, `is_last_kmer_split` in [`EDGE_SPLIT_FLAG_BIT`].
    packed_end: u64,
}

/// The bit of an edge of [`CopyEdges`] that holds its split flag.
const EDGE_SPLIT_FLAG_BIT: u64 = 1 << 63;

/// `edge_base` with the split flag `is_split` in [`EDGE_SPLIT_FLAG_BIT`].
#[inline(always)]
fn pack_edge(edge_base: u64, is_split: bool) -> u64 {
    debug_assert!(
        edge_base & EDGE_SPLIT_FLAG_BIT == 0,
        "an edge at base {edge_base}, over the split bit"
    );
    edge_base | (is_split as u64) << EDGE_SPLIT_FLAG_BIT.trailing_zeros()
}

/// The edge of `packed`, its split flag cleared.
#[inline(always)]
fn unpack_edge_base(packed: u64) -> u64 {
    packed & !EDGE_SPLIT_FLAG_BIT
}

/// The split flag of `packed`.
#[inline(always)]
fn unpack_edge_split(packed: u64) -> bool {
    packed & EDGE_SPLIT_FLAG_BIT != 0
}

impl CopyEdges {
    /// The edges `[start_base, end_base)`, with their split flags `is_first_kmer_split` and
    /// `is_last_kmer_split`.
    #[inline(always)]
    pub fn new(
        start_base: u64,
        end_base: u64,
        is_first_kmer_split: bool,
        is_last_kmer_split: bool,
    ) -> Self {
        Self {
            packed_start: pack_edge(start_base, is_first_kmer_split),
            packed_end: pack_edge(end_base, is_last_kmer_split),
        }
    }

    #[inline(always)]
    pub fn start_base(&self) -> u64 {
        unpack_edge_base(self.packed_start)
    }

    #[inline(always)]
    pub fn end_base(&self) -> u64 {
        unpack_edge_base(self.packed_end)
    }

    #[inline(always)]
    pub fn is_first_kmer_split(&self) -> bool {
        unpack_edge_split(self.packed_start)
    }

    #[inline(always)]
    pub fn is_last_kmer_split(&self) -> bool {
        unpack_edge_split(self.packed_end)
    }
}

impl std::fmt::Debug for CopyEdges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyEdges")
            .field("start", &self.start_base())
            .field("end", &self.end_base())
            .field("split_first", &self.is_first_kmer_split())
            .field("split_last", &self.is_last_kmer_split())
            .finish()
    }
}

/// A copy's full copy and skip, in stream bases: `[full_start_base, full_end_base)` and
/// `[skip_start_base, skip_end_base)`, the full copy's margins trimmed to the ACGT bases next to
/// the skip (see the module's documentation). Per margin, `*_at_break`: the sequence the skip cuts
/// there reaches past a byte that is not ACGT inside the copy, the margin trimmed at it, so a
/// truncation there is a boundary; `*_empty`: no sequence reaches the skip there (the bases next
/// to it, up to a break, fewer than `k`), so the margin holds no superkmer.
#[derive(Copy, Clone, Debug)]
struct CopyBounds {
    full_start_base: u64,
    skip_start_base: u64,
    skip_end_base: u64,
    full_end_base: u64,
    start_at_break: bool,
    start_empty: bool,
    end_at_break: bool,
    end_empty: bool,
}

impl CopyBounds {
    /// The bounds of `destination`, its margins trimmed by the packet's sequences: `before`, the
    /// last one starting before the skip, if any, and `after`, the first one starting past it.
    fn trimmed(
        destination: &CopyDestination,
        before: Option<&Range<u64>>,
        after: Option<&Range<u64>>,
    ) -> Self {
        let skip_start_base = destination.start_base;
        let skip_end_base = skip_start_base + destination.bases as u64;
        let full_start_base = skip_start_base - destination.margin_before as u64;
        let full_end_base = skip_end_base + destination.margin_after as u64;
        // The start margin from the last break before the skip: the start of the sequence the
        // skip cuts; with none (too short to be kept), the end of the one before, a break.
        let (start_break, start_empty) = match before {
            Some(sequence) if sequence.end == skip_start_base => (sequence.start, false),
            Some(sequence) => (sequence.end, true),
            None => (full_start_base, true),
        };
        // The end margin up to the first break after the skip: the end of the sequence starting
        // at the skip; with none, the break just before the next one.
        let (end_break, end_empty) = match after {
            Some(sequence) if sequence.start == skip_end_base => (sequence.end, false),
            Some(sequence) => (sequence.start - 1, true),
            None => (full_end_base, true),
        };
        debug_assert!(
            before.is_none_or(|sequence| sequence.end <= skip_start_base)
                && after.is_none_or(|sequence| sequence.start >= skip_end_base),
            "{destination:?}: a sequence inside its skip, {before:?} {after:?}"
        );
        Self {
            full_start_base: full_start_base.max(start_break),
            skip_start_base,
            skip_end_base,
            full_end_base: full_end_base.min(end_break),
            start_at_break: !start_empty && start_break > full_start_base,
            start_empty: start_empty && destination.margin_before > 0,
            end_at_break: !end_empty && end_break < full_end_base,
            end_empty: end_empty && destination.margin_after > 0,
        }
    }
}

/// No lane yet, in [`PacketCopies`]'s owners.
#[cfg(debug_assertions)]
const NO_OWNER_LANE: u8 = u8::MAX;

/// A packet's skipped copies, as its lanes walk them (see [`LaneMarginWalk`]), and the edges they
/// find: each margin is in one lane (see `SequenceBuffer::lane_starts_in_buffer`), whose walk gives
/// its edge alone.
#[derive(Default)]
pub struct PacketCopies {
    kmer_len: u64,
    copy_bounds: Vec<CopyBounds>,
    /// One per copy: the edges of an empty margin, at its full copy's ends (at the skip for a
    /// margin of no base), until a lane finds them.
    copy_edges: Vec<CopyEdges>,
    /// Per copy, the lane that saw its start margin's superkmers and the one that saw its end
    /// margin's, [`NO_OWNER_LANE`] for none. Debug builds only: the lanes' placement keeps each
    /// margin in one lane, and this checks it.
    #[cfg(debug_assertions)]
    margin_owner_lanes: Vec<[u8; 2]>,
    /// The bases covered by a copy's source (see `SequenceBuffer::source_base_ranges`): a superkmer
    /// kept outside them is counted through by no copy.
    source_base_ranges: Vec<Range<u64>>,
}

impl PacketCopies {
    /// The packet's skipped copies `destinations`, in stream order, of `k`-mers, its source
    /// ranges `source_base_ranges`, and its sequences `sequences`, in base coordinates, in stream
    /// order: their gaps, bytes that are not ACGT, trim the copies' margins (see the module's
    /// documentation).
    pub fn begin_packet(
        &mut self,
        destinations: &[CopyDestination],
        source_base_ranges: &[Range<u64>],
        sequences: impl IntoIterator<Item = Range<u64>>,
        k: u64,
    ) {
        self.kmer_len = k;
        self.source_base_ranges.clear();
        self.source_base_ranges
            .extend_from_slice(source_base_ranges);
        self.copy_bounds.clear();
        let mut sequences = sequences.into_iter().peekable();
        let mut before = None;
        for destination in destinations {
            // The last sequence starting before the skip; then the next one, which starts past
            // it, as no sequence is inside it.
            while let Some(sequence) =
                sequences.next_if(|sequence| sequence.start < destination.start_base)
            {
                before = Some(sequence);
            }
            let bounds = CopyBounds::trimmed(destination, before.as_ref(), sequences.peek());
            self.copy_bounds.push(bounds);
        }
        self.copy_edges.clear();
        (self.copy_edges).extend(
            self.copy_bounds
                .iter()
                .map(|copy| CopyEdges::new(copy.full_start_base, copy.full_end_base, false, false)),
        );
        #[cfg(debug_assertions)]
        {
            self.margin_owner_lanes.clear();
            self.margin_owner_lanes
                .resize(destinations.len(), [NO_OWNER_LANE; 2]);
        }
    }

    /// Lane `lane` sees a superkmer of copy `copy_index`'s start margin (`margin_side` 0) or end
    /// margin (1). Debug builds panic if another lane saw one of the same; release builds do
    /// nothing.
    #[inline(always)]
    fn claim_margin(&mut self, copy_index: usize, margin_side: usize, lane: u8) {
        #[cfg(debug_assertions)]
        {
            let owner = &mut self.margin_owner_lanes[copy_index][margin_side];
            debug_assert!(
                *owner == NO_OWNER_LANE || *owner == lane,
                "{:?}: a margin across lanes {} and {lane}",
                self.copy_bounds[copy_index],
                *owner
            );
            *owner = lane;
        }
        #[cfg(not(debug_assertions))]
        let _ = (copy_index, margin_side, lane);
    }

    /// The edges, one per copy in order, moved out. Debug builds panic if a margin that holds a
    /// sequence was seen by no lane, so with no edge found.
    pub fn take_copy_edges(&mut self) -> Vec<CopyEdges> {
        #[cfg(debug_assertions)]
        for (copy, owners) in self.copy_bounds.iter().zip(&self.margin_owner_lanes) {
            let start_seen = copy.full_start_base == copy.skip_start_base
                || copy.start_empty
                || owners[0] != NO_OWNER_LANE;
            let end_seen = copy.full_end_base == copy.skip_end_base
                || copy.end_empty
                || owners[1] != NO_OWNER_LANE;
            debug_assert!(
                start_seen && end_seen,
                "{copy:?}: a margin with no superkmer"
            );
        }
        std::mem::take(&mut self.copy_edges)
    }
}

/// What a superkmer of a held packet becomes (see [`LaneMarginWalk::classify`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// A skipped copy counts it through its source: not written.
    Drop,
    /// Written to its stream's superkmer file, its count from the queue: kept, and inside a
    /// source range, so that a copy may count through it.
    Separate,
    /// Written to its bucket at once: kept outside every source range, so counted through by no
    /// copy, its count its own.
    Normal,
}

/// Where a lane is in the copy its walk is at.
#[derive(Copy, Clone, Debug, Default)]
enum MarginState {
    /// No superkmer of its margins seen yet.
    #[default]
    BeforeMargins,
    /// In its start margin: its start edge, once found.
    InStartMargin(Option<u64>),
    /// In its end margin, every superkmer of which so far dropped: the end of the last.
    InEndMargin(u64),
    /// Past its end edge.
    PastEndEdge,
}

/// A lane's walk through its packet's copies: each superkmer it finds, in stream order, gets its
/// verdict at once, from the copy it is in and the superkmers before it in the lane only.
#[derive(Default)]
pub struct LaneMarginWalk {
    /// The copy the walk is at: the first whose full copy does not end at or before the last
    /// superkmer's first base; found at the lane's first superkmer of the packet.
    copy_cursor: Option<usize>,
    /// Likewise, the first source range not ending at or before the last superkmer kept's first
    /// base.
    source_range_cursor: Option<usize>,
    state: MarginState,
    /// The end of the last superkmer kept, for the start edge's split.
    last_kept_end_base: u64,
    /// The last superkmer's first base and end (debug builds: stream order within a lane).
    last_superkmer_span: (u64, u64),
}

impl LaneMarginWalk {
    /// The verdict of `superkmer`, lane `lane`'s next, of the packet of copies `copies`: see the
    /// module's documentation. Finds the edges of the margins it is in.
    #[inline(always)]
    pub fn classify(
        &mut self,
        lane: u8,
        copies: &mut PacketCopies,
        superkmer: &MarginSuperkmer,
    ) -> Verdict {
        let MarginSuperkmer {
            start_base: position,
            end_base: end,
            first_end_kind: first,
            last_end_kind: last,
        } = *superkmer;
        debug_assert!(
            (position, end) >= self.last_superkmer_span,
            "lane {lane}: {superkmer:?} after {:?}",
            self.last_superkmer_span
        );
        self.last_superkmer_span = (position, end);
        let k = copies.kmer_len;
        let cursor = *(self.copy_cursor).get_or_insert_with(|| {
            copies
                .copy_bounds
                .partition_point(|copy| copy.full_end_base <= position)
        });
        let mut cursor = cursor;
        while let Some(copy) = copies.copy_bounds.get(cursor)
            && copy.full_end_base <= position
        {
            self.leave_copy(lane, copies, cursor);
            cursor += 1;
        }
        self.copy_cursor = Some(cursor);
        let Some(&copy) = copies.copy_bounds.get(cursor) else {
            return self.keep_and_classify_by_source(copies, position, end);
        };
        if position < copy.full_start_base {
            return self.keep_and_classify_by_source(copies, position, end);
        }

        if position < copy.skip_start_base {
            // The start margin: the edge is the first superkmer starting on a boundary the bases
            // inside the copy decide; every one from it is dropped, but a one-k-mer superkmer at
            // it holding only the first half of the split k-mer there.
            copies.claim_margin(cursor, 0, lane);
            let edge = match self.state {
                MarginState::BeforeMargins => None,
                MarginState::InStartMargin(edge) => edge,
                state => unreachable!("{copy:?}: {superkmer:?} in its start margin after {state:?}"),
            };
            if edge.is_some() {
                return Verdict::Drop;
            }
            let boundary = match first {
                SuperkmerEndKind::Split => true,
                // Decided by the window before its first, inside the copy past its first base.
                SuperkmerEndKind::Cut => position > copy.full_start_base,
                // Only at the break the margin was trimmed at, inside the copy.
                SuperkmerEndKind::Truncated => {
                    copy.start_at_break && position == copy.full_start_base
                }
            };
            if !boundary {
                self.state = MarginState::InStartMargin(None);
                return self.keep_and_classify_by_source(copies, position, end);
            }
            let first_half = end - position == k
                && first != SuperkmerEndKind::Split
                && last == SuperkmerEndKind::Split;
            debug_assert!(
                self.last_kept_end_base <= position + k,
                "{copy:?}: a superkmer ending at {} crossing its start edge {position}",
                self.last_kept_end_base
            );
            // The range's first k-mer's first half is the destination's when the last superkmer
            // kept before the range holds it.
            let split_first = first_half || self.last_kept_end_base >= position + k;
            let edges = &mut copies.copy_edges[cursor];
            *edges = CopyEdges::new(
                position,
                edges.end_base(),
                split_first,
                edges.is_last_kmer_split(),
            );
            self.state = MarginState::InStartMargin(Some(position));
            return match first_half {
                true => self.keep_and_classify_by_source(copies, position, end),
                false => Verdict::Drop,
            };
        }

        // The end margin: from the skip, where the parser restarts the sequence. Each superkmer
        // ending on a boundary the bases inside the copy decide is dropped, the edge moving to
        // its end, up to the first one kept: one that does not (crossing the full copy's end,
        // or the sequence's last), which ends the search at the last edge; or a one-k-mer
        // superkmer holding only the second half of a split k-mer, which ends the search with
        // the edge at its end, and is kept.
        debug_assert!(
            position >= copy.skip_end_base,
            "{copy:?}: {superkmer:?} inside its skip"
        );
        copies.claim_margin(cursor, 1, lane);
        let edge = match self.state {
            MarginState::BeforeMargins | MarginState::InStartMargin(Some(_)) => None,
            MarginState::InStartMargin(None) => self.panic_no_boundary(copy, "start"),
            MarginState::InEndMargin(edge) => Some(edge),
            MarginState::PastEndEdge => {
                return self.keep_and_classify_by_source(copies, position, end);
            }
        };
        let boundary = match last {
            SuperkmerEndKind::Split | SuperkmerEndKind::Cut => end <= copy.full_end_base,
            // Only at the break the margin was trimmed at, inside the copy.
            SuperkmerEndKind::Truncated => copy.end_at_break && end == copy.full_end_base,
        };
        let second_half = end - position == k
            && first == SuperkmerEndKind::Split
            && last != SuperkmerEndKind::Split;
        if boundary && !second_half {
            self.state = MarginState::InEndMargin(end);
            return Verdict::Drop;
        }
        let edge = match boundary {
            true => end,
            false => edge.unwrap_or_else(|| self.panic_no_boundary(copy, "end")),
        };
        debug_assert!(
            position + k >= edge,
            "{copy:?}: {superkmer:?} crossing its end edge {edge}"
        );
        // The first superkmer kept after the range holds its last k-mer's second half if it
        // starts on that k-mer.
        self.set_end_edge(copies, cursor, edge, position + k <= edge);
        self.keep_and_classify_by_source(copies, position, end)
    }

    /// The lane's packet is cut: the copy its walk is at is left.
    pub fn end_packet(&mut self, lane: u8, copies: &mut PacketCopies) {
        if let Some(cursor) = self.copy_cursor
            && cursor < copies.copy_bounds.len()
        {
            self.leave_copy(lane, copies, cursor);
        }
        *self = Self::default();
    }

    /// The walk leaves copy `copy_index`, no superkmer of the lane being in it from here: an end
    /// edge the lane was moving is final, with no superkmer of the lane kept after it on its last
    /// k-mer.
    fn leave_copy(&mut self, _lane: u8, copies: &mut PacketCopies, copy_index: usize) {
        match self.state {
            MarginState::InStartMargin(None) => {
                self.panic_no_boundary(copies.copy_bounds[copy_index], "start")
            }
            MarginState::InEndMargin(edge) => self.set_end_edge(copies, copy_index, edge, false),
            _ => {}
        }
        self.state = MarginState::BeforeMargins;
    }

    fn set_end_edge(
        &mut self,
        copies: &mut PacketCopies,
        copy_index: usize,
        end_base: u64,
        is_last_kmer_split: bool,
    ) {
        let edges = &mut copies.copy_edges[copy_index];
        *edges = CopyEdges::new(
            edges.start_base(),
            end_base,
            edges.is_first_kmer_split(),
            is_last_kmer_split,
        );
        self.state = MarginState::PastEndEdge;
    }

    /// The verdict of the superkmer `[start_base, end_base)`, kept, the walk deciding not to drop
    /// it: [`Verdict::Separate`] inside one source range of `copies`, [`Verdict::Normal`] outside.
    /// Kept either way, for the edges: the destination counts it.
    #[inline(always)]
    fn keep_and_classify_by_source(
        &mut self,
        copies: &PacketCopies,
        start_base: u64,
        end_base: u64,
    ) -> Verdict {
        self.last_kept_end_base = end_base;
        let sources = &copies.source_base_ranges;
        let mut at = *(self.source_range_cursor)
            .get_or_insert_with(|| sources.partition_point(|range| range.end <= start_base));
        while sources.get(at).is_some_and(|range| range.end <= start_base) {
            at += 1;
        }
        self.source_range_cursor = Some(at);
        match sources.get(at) {
            Some(range) if range.start <= start_base && end_base <= range.end => Verdict::Separate,
            _ => Verdict::Normal,
        }
    }

    #[cold]
    fn panic_no_boundary(&self, copy: CopyBounds, side: &str) -> ! {
        panic!("{copy:?}: no superkmer boundary in its {side} margin")
    }
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/margins/tests.rs"]
mod tests;
