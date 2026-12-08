//! A compute thread's held superkmers of the packet it cuts, one buffer per SIMD lane. Each
//! superkmer gets its verdict as its lane finds it ([`HeldSuperkmerLanes::classify`], see
//! [`super::margins`]): those the packet's skipped copies count through their sources are
//! dropped there; of those kept, the ones outside every source range of the packet go to their
//! buckets at once, as no copy counts through them; each other one goes to its lane's records
//! and staging, final. At the packet's end, the lanes' records, one lane after the other, are
//! the packet's block of the superkmer file, and their staging, likewise, the packet's commit,
//! both untouched.
//!
//! The SIMD finder splits a packet's bases into lanes, stretches one after the other, each
//! overlapping the next by `k - 1` bases (see [`crate::buffer_minimizers`]), and calls back with
//! the superkmers of its lanes interleaved, each lane's in stream order. A superkmer holds a
//! k-mer whole in its lane, so it starts before the next lane's first base: the lanes'
//! superkmers, one lane after the other, are in stream order. So each one's local index (its
//! order in the packet's block of the superkmer file, and in its staging) is how many the lanes
//! before its hold plus its place in its lane, with no sort; the packet's end checks the order
//! in debug builds, as a change to the finder's lanes would break it.

use super::files::append_superkmer_record;
use super::margins::{LaneMarginWalk, MarginSuperkmer, PacketCopies, SuperkmerEndKind, Verdict};
use hashes::simd::SIMD_LANES;
use io::simd::CopyDestination;
use std::ops::Range;

/// Above how many bytes of capacity a lane's buffer is given back after its packet.
const MAX_KEPT_LANE_CAPACITY_BYTES: usize = 4 << 20;

/// A held superkmer, staged for its packet's commit: its first base in stream coordinates, its
/// length, its bucket, and its ends (see [`Self::new`]). Its local index is its place in its
/// packet's staging.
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

    /// Stream order: by first base, then by length.
    pub fn stream_order_key(&self) -> (u64, u32) {
        (self.start_base, self.base_len)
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

/// A packet's held superkmers, staged for its commit, in stream order.
#[derive(Default)]
pub struct PacketStaging {
    pub(super) superkmers: Vec<StagedSuperkmer>,
}

impl PacketStaging {
    /// How many superkmers it holds: its packet's block of the superkmer file holds as many.
    pub fn superkmer_count(&self) -> u32 {
        self.superkmers.len() as u32
    }

    /// Each staged superkmer's first base, length and bucket, in order: its place is its local
    /// index (tests).
    #[cfg(test)]
    pub(super) fn test_staged_superkmers(&self) -> Vec<(u64, u32, u16)> {
        (self.superkmers.iter())
            .map(|entry| (entry.start_base, entry.base_len, entry.bucket))
            .collect()
    }
}

/// One lane's superkmers of the packet written to the superkmer file: their records, as the file
/// has them, and their staging; and its walk through the packet's copies.
#[derive(Default)]
struct LaneStaging {
    record_bytes: Vec<u8>,
    superkmers: Vec<StagedSuperkmer>,
    margin_walk: LaneMarginWalk,
}

impl LaneStaging {
    fn clear_and_shrink(&mut self) {
        if self.record_bytes.capacity() > MAX_KEPT_LANE_CAPACITY_BYTES {
            self.record_bytes = Vec::new();
        }
        if self.superkmers.capacity() * size_of::<StagedSuperkmer>() > MAX_KEPT_LANE_CAPACITY_BYTES
        {
            self.superkmers = Vec::new();
        }
        self.record_bytes.clear();
        self.superkmers.clear();
    }
}

/// See the module's documentation.
#[derive(Default)]
pub struct HeldSuperkmerLanes {
    lanes: [LaneStaging; SIMD_LANES],
    packet_copies: PacketCopies,
}

impl HeldSuperkmerLanes {
    /// A packet whose skipped copies are `destinations`, in stream order, of `k`-mers, its source
    /// ranges `source_base_ranges`, and its sequences `sequences` in base coordinates, starts: the
    /// lanes are empty.
    pub fn begin_packet(
        &mut self,
        destinations: &[CopyDestination],
        source_base_ranges: &[Range<u64>],
        sequences: impl IntoIterator<Item = Range<u64>>,
        k: u64,
    ) {
        debug_assert!(
            (self.lanes.iter())
                .all(|lane| lane.superkmers.is_empty() && lane.record_bytes.is_empty()),
            "a packet started on lanes not cleared"
        );
        self.packet_copies
            .begin_packet(destinations, source_base_ranges, sequences, k);
    }

    /// The verdict of `superkmer`, the next superkmer lane `lane` found (see
    /// [`LaneMarginWalk::classify`]).
    #[inline(always)]
    pub fn classify(&mut self, lane: usize, superkmer: &StagedSuperkmer) -> Verdict {
        (self.lanes[lane].margin_walk).classify(
            lane as u8,
            &mut self.packet_copies,
            &superkmer.to_margin_superkmer(),
        )
    }

    /// Writes `superkmer`, lane `lane`'s superkmer of [`Verdict::Separate`], of second bucket
    /// `second_bucket`, whose record bytes `write_record_bytes` writes: its record to the lane's,
    /// its entry to the lane's staging.
    #[inline(always)]
    pub fn stage_separate_superkmer(
        &mut self,
        lane: usize,
        superkmer: StagedSuperkmer,
        second_bucket: u8,
        write_record_bytes: impl FnOnce(&mut Vec<u8>),
    ) {
        let lane = &mut self.lanes[lane];
        append_superkmer_record(
            &mut lane.record_bytes,
            superkmer.bucket,
            second_bucket,
            write_record_bytes,
        );
        lane.superkmers.push(superkmer);
    }

    /// The packet is cut: its staging, the lanes' entries one lane after the other in a vector of
    /// its own, sized to them. The edges of its copies are dropped, once checked (see
    /// [`PacketCopies::take_copy_edges`]). The staging is the packet's to keep until its commit:
    /// the lanes keep their buffers. In debug builds, panics if that is not stream order (first
    /// bases, then lengths, never decreasing).
    pub fn take_packet_staging(&mut self) -> PacketStaging {
        let superkmers = self.lanes.iter().map(|lane| lane.superkmers.len()).sum();
        let mut entries = Vec::with_capacity(superkmers);
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            lane.margin_walk
                .end_packet(index as u8, &mut self.packet_copies);
            entries.extend_from_slice(&lane.superkmers);
        }
        u32::try_from(entries.len()).expect("4 Gi superkmers in a packet");
        drop(self.packet_copies.take_copy_edges());
        let staged = PacketStaging {
            superkmers: entries,
        };
        if cfg!(debug_assertions)
            && let Some(pair) = (staged.superkmers.windows(2))
                .find(|pair| pair[0].stream_order_key() > pair[1].stream_order_key())
        {
            panic!(
                "held superkmers out of stream order: [{}, +{}) after [{}, +{})",
                pair[1].start_base, pair[1].base_len, pair[0].start_base, pair[0].base_len
            );
        }
        staged
    }

    /// The records of the packet's superkmers written, lane after lane: its block of the
    /// superkmer file.
    pub fn lane_record_bytes(&self) -> impl Iterator<Item = &[u8]> + Clone {
        self.lanes.iter().map(|lane| lane.record_bytes.as_slice())
    }

    /// Empties the lanes, after the packet's block is written.
    pub fn clear_lanes(&mut self) {
        for lane in &mut self.lanes {
            lane.clear_and_shrink();
        }
    }
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/lanes/tests.rs"]
mod tests;
