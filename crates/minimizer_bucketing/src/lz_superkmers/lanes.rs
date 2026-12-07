//! A compute thread's margin walks through the packet it cuts, one per SIMD lane. Each
//! superkmer of a counted stream's packet gets its verdict as its lane finds it
//! ([`HeldSuperkmerLanes::classify`], see [`super::margins`]): dropped, as the packet's skipped
//! copies count it through their sources; kept apart, inside a source range; or normal, outside
//! every source range, as no copy counts through it.
//!
//! The SIMD finder splits a packet's bases into lanes, stretches one after the other, each
//! overlapping the next by `k - 1` bases (see [`crate::buffer_minimizers`]), and calls back with
//! the superkmers of its lanes interleaved, each lane's in stream order: each lane walks the
//! packet's copies on its own.

use super::margins::{LaneMarginWalk, MarginSuperkmer, PacketCopies, SuperkmerEndKind, Verdict};
use hashes::simd::SIMD_LANES;
use io::simd::CopyDestination;
use std::ops::Range;

/// A superkmer of a counted stream's packet: its first base in stream coordinates, its length,
/// its bucket, and its ends (see [`Self::new`]).
#[derive(Copy, Clone, Debug)]
pub struct StagedSuperkmer {
    pub start_base: u64,
    pub base_len: u32,
    pub bucket: u16,
    /// In stream order: bit 0 set if its first k-mer is included (not a split point), bit 1 if
    /// its last is; bit 2 set if its first end is a cut, bit 3 if its last is (see
    /// [`crate::PushSequenceInfo::cuts`]).
    end_flags: u8,
}

impl StagedSuperkmer {
    /// The superkmer whose first base is at `start_base` in the stream, of `base_len` bases and
    /// bucket `bucket`, include flags `record_flags` as its record writes them (bit 0 for its first
    /// base as written, its last in stream order if `is_rc`), its cuts `cut_flags` in stream order.
    #[inline(always)]
    pub fn new(
        start_base: u64,
        base_len: usize,
        bucket: u16,
        (record_flags, is_rc, cut_flags): (u8, bool, u8),
    ) -> Self {
        let rc = is_rc as u8;
        let (first, last) = ((record_flags >> rc) & 1, (record_flags >> (1 - rc)) & 1);
        Self {
            start_base,
            base_len: base_len as u32,
            bucket,
            end_flags: first | (last << 1) | ((cut_flags & 0b11) << 2),
        }
    }

    /// Whether its first and last k-mers, in stream order, are included (not split points).
    pub fn end_kmers_included(&self) -> (bool, bool) {
        (self.end_flags & 1 != 0, self.end_flags & 2 != 0)
    }

    /// As the margins see it.
    fn to_margin_superkmer(&self) -> MarginSuperkmer {
        let (first, last) = self.end_kmers_included();
        MarginSuperkmer {
            start_base: self.start_base,
            end_base: self.start_base + self.base_len as u64,
            first_end_kind: SuperkmerEndKind::from_flags(first, self.end_flags & 4 != 0),
            last_end_kind: SuperkmerEndKind::from_flags(last, self.end_flags & 8 != 0),
        }
    }
}

/// See the module's documentation.
#[derive(Default)]
pub struct HeldSuperkmerLanes {
    margin_walks: [LaneMarginWalk; SIMD_LANES],
    packet_copies: PacketCopies,
}

impl HeldSuperkmerLanes {
    /// A packet whose skipped copies are `destinations`, in stream order, of `k`-mers, its source
    /// ranges `source_base_ranges`, starts.
    pub fn begin_packet(
        &mut self,
        destinations: &[CopyDestination],
        source_base_ranges: &[Range<u64>],
        k: u64,
    ) {
        self.packet_copies
            .begin_packet(destinations, source_base_ranges, k);
    }

    /// The verdict of `superkmer`, the next superkmer lane `lane` found (see
    /// [`LaneMarginWalk::classify`]).
    #[inline(always)]
    pub fn classify(&mut self, lane: usize, superkmer: &StagedSuperkmer) -> Verdict {
        self.margin_walks[lane].classify(
            lane as u8,
            &mut self.packet_copies,
            &superkmer.to_margin_superkmer(),
        )
    }

    /// The packet is cut: each lane ends its walk, and the edges of its copies are dropped.
    pub fn end_packet(&mut self) {
        for (index, walk) in self.margin_walks.iter_mut().enumerate() {
            walk.end_packet(index as u8, &mut self.packet_copies);
        }
        drop(self.packet_copies.take_copy_edges());
    }
}
