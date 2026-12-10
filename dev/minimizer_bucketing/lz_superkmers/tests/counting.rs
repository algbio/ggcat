//! Counting copies against the k-mers of a full parse: a virtual stream of bases, cut into
//! records and broken by bytes that are not ACGT, whose copies repeat earlier bases, records and
//! breaks and all, is cut into superkmers twice.
//! Once whole, as [`io::simd::LzMode::Off`] reads it; once with every copy skipped but its
//! margins, each superkmer written to the stream's superkmer file as it is cut, numbered in its
//! packet, but those the copies count through their sources (dropped as their lanes find them), the
//! skipped copies going to a counting registry that gives their multiplicities to the stream's
//! counts, the two paired back by the stream's pairing. Each k-mer must end with the same state in
//! the merge from both: its summed count and the flags of its ignored ends, as the merge keeps
//! them.

use super::super::*;
use crate::deduplicator::WideRecordSerializer;
use crate::lz_superkmers::queue::block::PacketQueueBlock;
use colors::non_colored::NonColoredManager;
use io::compressed_read::CompressedRead;
use io::concurrent::temp_reads::creads_utils::CompressedReadsBucketData;
use super::{packet_info, random};
use io::simd::{CopyDestination, LzPacketInfo};
use rustc_hash::FxHashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

/// The bucket of the superkmers whose windows share no minimizer position.
const DUPLICATES: u16 = 1000;

/// A superkmer of a sequence, as the finder cuts it: its content in stream coordinates, and
/// what its record keeps.
#[derive(Clone, Debug)]
struct Cut {
    position: u64,
    bases: usize,
    bucket: u16,
    minimizer_pos: u16,
    /// Written orientation, as the finder gives them.
    flags: u8,
    rc: bool,
    /// The sequence the skipping parse cut it from, by index (see [`Stream::skipping_parse`]).
    sequence: usize,
    /// Its ends that are cuts at a duplicated minimizer's copy change, in stream order (see
    /// [`crate::PushSequenceInfo::cuts`]).
    cuts: u8,
}

/// The value of the m-mer of `codes` at `at`: a mix of its bases, so that minimizers repeat
/// rarely but for repeated bases.
fn mmer_value(codes: &[u8], at: usize, m: usize) -> u64 {
    let mut value = 0u64;
    for &code in &codes[at..at + m] {
        value = (value << 2) | code as u64;
    }
    value.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(17) >> 8
}

/// The superkmers of the sequence `codes`, whose first base is at `position` in the stream:
/// runs of windows of `k - 1` bases with the same minimizer, each with the windows next to it,
/// as the finder's split gives them. A window whose minimal value occurs once has its
/// minimizer at that position; one where it occurs more often is duplicated, and its runs go to
/// the duplicates bucket, never reversed. A k-mer is a split point if and only if its two
/// windows have different minimizers, a property of its own bases.
///
/// Without `positions`, as a packet the LZ queue does not take: a duplicated minimizer is its
/// value only, its superkmers as long as its value lasts. With `positions`, as a counting LZ
/// packet (`MinimizerBucketingCommonData::duplicate_positions`): a duplicated minimizer is also
/// its rightmost copy, and where that copy changes with the value going on, the superkmers are
/// cut as at a part's edge, sharing the window there, not a k-mer, the one before keeping the
/// k-mer of the two windows, both ends included. Every superkmer is then `2k - m` bases at most.
fn cut(codes: &[u8], position: u64, k: usize, m: usize, positions: bool, out: &mut Vec<Cut>) {
    if codes.len() < k {
        return;
    }
    let w = k - 1;
    let windows = codes.len() - w + 1;
    let mmers: Vec<u64> = (0..=codes.len() - m)
        .map(|at| mmer_value(codes, at, m))
        .collect();
    // (value, position or `usize::MAX`, duplicated)
    let minimizer = |window: usize| {
        let mmers = &mmers[window..=window + w - m];
        let value = *mmers.iter().min().unwrap();
        let copies: Vec<usize> = (mmers.iter().enumerate())
            .filter(|&(_, &mmer)| mmer == value)
            .map(|(at, _)| window + at)
            .collect();
        match copies.len() {
            1 => (value, copies[0], false),
            _ if positions => (value, *copies.last().unwrap(), true),
            _ => (value, usize::MAX, true),
        }
    };
    let minimizers: Vec<(u64, usize, bool)> = (0..windows).map(minimizer).collect();
    // Whether the windows `a` and `b = a + 1` are a cut: the same duplicated value, its copy
    // changed.
    let is_cut = |a: usize| {
        let ((value, at, dup), (next_value, next_at, next_dup)) = (minimizers[a], minimizers[a + 1]);
        positions && dup && next_dup && value == next_value && at != next_at
    };
    let mut first = 0;
    while first < windows {
        let mut last = first;
        while last + 1 < windows && minimizers[last + 1] == minimizers[first] {
            last += 1;
        }
        let cut_before = first > 0 && is_cut(first - 1);
        let cut_after = last + 1 < windows && is_cut(last);
        let start = if cut_before { first } else { first.saturating_sub(1) };
        let end = (last + 1).min(windows - 1) + w;
        let (include_first, include_last) =
            (first == 0 || cut_before, last == windows - 1 || cut_after);
        let (value, at, dup) = minimizers[first];
        let (bucket, rc, minimizer_pos) = if dup {
            (DUPLICATES, false, 0)
        } else {
            let rc = (value >> 7) & 1 == 1;
            let pos = if rc { end - (at + m) } else { at - start };
            ((value % 64) as u16, rc, pos as u16)
        };
        // A run of the last window alone after a cut: its k-mer is the superkmer before's.
        if end - start >= k {
            out.push(Cut {
                position: position + start as u64,
                bases: end - start,
                bucket,
                minimizer_pos,
                flags: ((include_first as u8) << (rc as u8))
                    | ((include_last as u8) << (!rc as u8)),
                rc,
                sequence: usize::MAX,
                cuts: cut_before as u8 | (cut_after as u8) << 1,
            });
        }
        first = last + 1;
    }
}

/// What the merge keeps of a k-mer, by bucket and canonical k-mer: its count, and the flags of
/// its ignored ends.
type KmerStates = FxHashMap<(u16, u64), (u64, u8)>;

fn reverse_complement(codes: &[u8]) -> Vec<u8> {
    codes.iter().rev().map(|&code| 3 - code).collect()
}

fn kmer_value(codes: &[u8]) -> u64 {
    codes
        .iter()
        .fold(0, |value, &code| (value << 2) | code as u64)
}

/// Adds the k-mers of a superkmer of stream bases `codes`, written as its record says, with
/// multiplicity `multiplicity`, as the merge's hashmap does.
fn add_kmers(
    states: &mut KmerStates,
    bucket: u16,
    codes: &[u8],
    flags: u8,
    rc: bool,
    multiplicity: u64,
    k: usize,
) {
    let written = if rc {
        reverse_complement(codes)
    } else {
        codes.to_vec()
    };
    let last = written.len() - k;
    for idx in 0..=last {
        let kmer = &written[idx..idx + k];
        let (forward, reverse) = (kmer_value(kmer), kmer_value(&reverse_complement(kmer)));
        let is_forward = forward <= reverse;
        let begin_ignored = flags & 1 == 0 && idx == 0;
        let end_ignored = flags & 2 == 0 && idx == last;
        let mut ignored = ((begin_ignored as u8) << (!is_forward as u8))
            | ((end_ignored as u8) << (is_forward as u8));
        if ignored != 0 && forward == reverse {
            ignored = 3;
        }
        let state = states.entry((bucket, forward.min(reverse))).or_default();
        state.0 += multiplicity;
        state.1 |= ignored;
    }
}

/// A virtual stream: its bases, where its records start, and its copies, each a destination
/// `[d, d + len)` repeating `[s, s + len)`, records and all, skipped but its margins, `2k - m`
/// bases at each end.
struct Stream {
    codes: Vec<u8>,
    record_starts: BTreeSet<u64>,
    /// The positions of bytes that are not ACGT, `N`s (their codes unused): each breaks the
    /// sequence of its record, in a copy's margins too.
    breaks: BTreeSet<u64>,
    /// `(d, s, len)`: the full copies.
    copies: Vec<(u64, u64, u64)>,
    /// The period of the finder's lanes in stream bases, if parsed in lanes: see
    /// [`Stream::cut_parts`].
    lanes: Option<u64>,
}

/// Bases of random, low-complexity and repeated stretches (records cut anywhere), runs of bytes
/// that are not ACGT, and copies at most `window` back, of earlier copies too, of every length from
/// one base to the window. As the
/// copy tracker's reparse rules give them to a counting parse: margins of `2k - m` bases (see
/// [`io::simd::LzMode::copy_margin`]), with no record starting inside them, the full copy moved
/// past or before any such record start; one too short to skip a base is parsed whole.
fn synthetic(
    next: &mut impl FnMut(u64) -> u64,
    bases: usize,
    window: u64,
    k: usize,
    m: usize,
) -> Stream {
    let mut stream = Stream {
        codes: Vec::new(),
        record_starts: BTreeSet::from([0]),
        breaks: BTreeSet::new(),
        copies: Vec::new(),
        lanes: None,
    };
    let full = (2 * k - m) as u64;
    while stream.codes.len() < bases {
        let position = stream.codes.len() as u64;
        if position > 0 && next(6) == 0 {
            stream.record_starts.insert(position);
        }
        if position > 0 && next(10) == 0 {
            // Bytes that are not ACGT: their codes are never read.
            for _ in 0..1 + next(60) {
                stream.breaks.insert(stream.codes.len() as u64);
                stream.codes.push(0);
            }
            continue;
        }
        match next(10) {
            0..4 => {
                let len = 1 + next(120) as usize;
                for _ in 0..len {
                    stream.codes.push(next(4) as u8);
                }
            }
            4 => {
                // Low complexity, for superkmers of duplicated minimizers.
                let period = 1 + next(3) as usize;
                let unit: Vec<u8> = (0..period).map(|_| next(4) as u8).collect();
                for at in 0..20 + next(80) as usize {
                    stream.codes.push(unit[at % period]);
                }
            }
            _ if position >= 2 * k as u64 => {
                let longest = window.min(position);
                let len = match next(4) {
                    0 => 1 + next(3 * k as u64),
                    _ => 1 + next(longest),
                }
                .min(longest);
                // Some sources start at a record: a margin's outer end on a record start.
                let (lowest, highest) = (position - window.min(position), position - len);
                let at_record = (stream.record_starts.range(lowest..=highest)).next_back();
                let source = match (next(3), at_record) {
                    (0, Some(&start)) => start,
                    _ => position - len - next(window.min(position) - len + 1),
                };
                let back = position - source;
                for at in 0..len {
                    let code = stream.codes[(source + at) as usize];
                    stream.codes.push(code);
                }
                let inner: Vec<u64> = (stream.record_starts)
                    .range(source + 1..source + len)
                    .map(|&start| start + back)
                    .collect();
                stream.record_starts.extend(inner);
                let breaks: Vec<u64> = (stream.breaks.range(source..source + len))
                    .map(|&at| at + back)
                    .collect();
                stream.breaks.extend(breaks);
                // The margins hold no record start but at their outer ends.
                let (mut d, mut len) = (position, len);
                let inside = |from: u64, to: u64| {
                    (stream.record_starts.range(from + 1..to).next()).copied()
                };
                while len > 2 * full {
                    if let Some(start) = inside(d, d + full) {
                        (d, len) = (start, len - (start - d));
                    } else if let Some(start) = inside(d + len - full, d + len) {
                        len = start - d;
                    } else {
                        break;
                    }
                }
                if len <= 2 * full {
                    // Too short to skip a base: parsed whole.
                    continue;
                }
                stream.copies.push((d, d - back, len));
                continue;
            }
            _ => {}
        }
    }
    stream
}

impl Stream {
    /// The ends of the packets of about `packet_bases` bases each, the last at the stream's end:
    /// never inside a full copy, whose margins the parser keeps in its skip's packet (see the
    /// copy tracker's reparse rules).
    fn packet_ends(&self, packet_bases: u64) -> Vec<u64> {
        let total = self.codes.len() as u64;
        let mut ends = Vec::new();
        let mut copies = self.copies.iter().peekable();
        let mut end = 0;
        while end < total {
            end = (end + packet_bases).min(total);
            while let Some(&&(d, _, len)) = copies.peek()
                && d + len <= end
            {
                copies.next();
            }
            if let Some(&&(d, _, len)) = copies.peek()
                && d < end
            {
                end = d + len;
            }
            ends.push(end);
        }
        ends
    }

    /// The superkmers of a sequence `codes`, first base at `position` in the stream, cut in parts
    /// as the parser and the finder cut them: at the lanes' edges, every [`Self::lanes`] bases, and
    /// at the packets' cuts, `packet_ends` if given, each k-mer going to the part holding its last
    /// base, so that the parts overlap by `k - 1` bases. A superkmer that goes on from a part to
    /// the next is cut there, its ends included, at positions that depend on the stream's
    /// coordinates, not on its bases: a copy's source and destination are cut in different places.
    /// As the parser places the lanes (see `SequenceBuffer::compute_lane_starts`), no lane's edge
    /// is in the first `2 (2k - m)` bases of a sequence starting at a skip's end (`skips.0`), nor
    /// in its last as many if it ends at a skip (`skips.1`): the lane goes to the sequence's edge,
    /// where the skip cuts it anyway.
    #[allow(clippy::too_many_arguments)]
    fn cut_parts(
        &self,
        codes: &[u8],
        position: u64,
        (k, m): (usize, usize),
        packet_ends: Option<&[u64]>,
        skips: (bool, bool),
        positions: bool,
        out: &mut Vec<Cut>,
    ) {
        if self.lanes.is_none() && packet_ends.is_none() {
            return cut(codes, position, k, m, positions, out);
        }
        if codes.len() < k {
            return;
        }
        let w = k as u64 - 1;
        let (mut from, last) = (position, position + (codes.len() - k) as u64);
        let (sequence_end, guard) = (position + codes.len() as u64, 2 * (2 * k - m) as u64);
        // Whether a lane starting at `start`, its first k-mer's first base, is off the margins.
        let placed = |start: u64| {
            !(skips.0 && start < position + guard) && !(skips.1 && sequence_end - start <= guard)
        };
        // The first edge after a k-mer's last base `base`.
        let next_edge = |base: u64| {
            let lane = self.lanes.map_or(u64::MAX, |period| {
                let mut edge = (base / period + 1) * period;
                while edge - w <= last && !placed(edge - w) {
                    edge += period;
                }
                edge
            });
            let packet = packet_ends.map_or(u64::MAX, |ends| {
                (ends.get(ends.partition_point(|&end| end <= base)).copied()).unwrap_or(u64::MAX)
            });
            lane.min(packet)
        };
        loop {
            let to = (next_edge(from + w) - w).min(last + 1);
            let part = &codes[(from - position) as usize..(to - position + w) as usize];
            cut(part, from, k, m, positions, out);
            if to > last {
                return;
            }
            from = to;
        }
    }

    /// The pieces of `[from, to)` between its breaks, each as `[start, end)` in the stream.
    fn pieces(&self, from: u64, to: u64) -> Vec<(u64, u64)> {
        let mut pieces = Vec::new();
        let mut start = from;
        for &at in self.breaks.range(from..to) {
            if at > start {
                pieces.push((start, at));
            }
            start = at + 1;
        }
        if to > start {
            pieces.push((start, to));
        }
        pieces
    }

    /// The records' bases, each as `[start, end)` in the stream.
    fn records(&self) -> Vec<(u64, u64)> {
        let starts: Vec<u64> = self.record_starts.iter().copied().collect();
        (starts.iter().enumerate())
            .map(|(index, &start)| {
                let end = starts.get(index + 1).copied();
                (start, end.unwrap_or(self.codes.len() as u64))
            })
            .collect()
    }

    /// The k-mer states of a full parse.
    fn full_parse(&self, k: usize, m: usize) -> KmerStates {
        let mut states = KmerStates::default();
        let mut cuts = Vec::new();
        for (start, end) in
            (self.records().into_iter()).flat_map(|(start, end)| self.pieces(start, end))
        {
            self.cut_parts(
                &self.codes[start as usize..end as usize],
                start,
                (k, m),
                None,
                (false, false),
                false,
                &mut cuts,
            );
        }
        for cut in &cuts {
            let codes = &self.codes[cut.position as usize..cut.position as usize + cut.bases];
            add_kmers(&mut states, cut.bucket, codes, cut.flags, cut.rc, 1, k);
        }
        states
    }

    /// The superkmers of a parse skipping every copy but its margins, in packets ending at
    /// `packet_ends` if given, in stream order, the copies' destination records, and the
    /// sequences, `[start, end)` in stream bases: the parts of the records between skips and
    /// breaks, as the parser makes them, those shorter than a k-mer left out. Each superkmer gives
    /// the index of its sequence.
    fn skipping_parse(
        &self,
        k: usize,
        m: usize,
        packet_ends: Option<&[u64]>,
    ) -> (Vec<Cut>, Vec<CopyDestination>, Vec<(u64, u64)>) {
        let mut skips: Vec<(u64, u64)> = Vec::new();
        let mut destinations = Vec::new();
        let full = (2 * k - m) as u64;
        for &(d, s, len) in &self.copies {
            let (before, after) = (full, full);
            let (from, to) = (d + before, d + len - after);
            skips.push((from, to));
            destinations.push(CopyDestination {
                start_base: from,
                source_start_base: s + before,
                bases: (to - from) as u32,
                margin_before: before as u32,
                margin_after: after as u32,
            });
        }
        let mut cuts = Vec::new();
        let mut sequences = Vec::new();
        // As the parser keeps its lanes off the margins: a sequence starting at a skip's end, or
        // ending at a skip's start, whatever else starts or ends it there (a record start).
        let skip_starts: BTreeSet<u64> = skips.iter().map(|&(from, _)| from).collect();
        let skip_ends: BTreeSet<u64> = skips.iter().map(|&(_, to)| to).collect();
        let mut sequence = |from: u64, to: u64, cuts: &mut Vec<Cut>| {
            for (start, end) in self.pieces(from, to) {
                if end - start < k as u64 {
                    continue;
                }
                let first = cuts.len();
                let part = &self.codes[start as usize..end as usize];
                let skips = (skip_ends.contains(&start), skip_starts.contains(&end));
                self.cut_parts(part, start, (k, m), packet_ends, skips, true, cuts);
                for cut in &mut cuts[first..] {
                    cut.sequence = sequences.len();
                }
                sequences.push((start, end));
            }
        };
        let mut skips_left = skips.iter().peekable();
        for (start, end) in self.records() {
            // The record's parts between skips, a skip ending a sequence as a byte that is not
            // ACGT would.
            let mut from = start;
            while let Some(&&(skip_start, skip_end)) = skips_left.peek()
                && skip_start < end
            {
                if skip_start > from {
                    sequence(from, skip_start, &mut cuts);
                }
                from = from.max(skip_end);
                if skip_end > end {
                    break;
                }
                skips_left.next();
            }
            if from < end {
                sequence(from, end, &mut cuts);
            }
        }
        (cuts, destinations, sequences)
    }
}

/// A superkmer written to the stream's superkmer file, as written: its bucket, its bases
/// (reversed if it is), its include flags and its minimizer position.
#[derive(Clone, Debug)]
struct Written {
    bucket: u16,
    codes: Vec<u8>,
    flags: u8,
    minimizer_pos: u16,
}

/// The test's base codes as letters, complements of each other as `3 - code` is: the records
/// carry letters, which their packing keeps.
const LETTERS: &[u8; 4] = b"ACGT";

/// The k-mer states of `stream` skipped as [`Stream::skipping_parse`] cuts it, in packets of about
/// `packet_bases`, through a counting registry with superkmer files: each packet's superkmers are
/// given their verdicts as the bucketing does ([`HeldSuperkmerLanes`]), those its copies count
/// through their sources dropped; each one kept outside the copies' sources, the packets' source
/// ranges, goes to its bucket at once, its count its own; each other one is written to the stream's
/// superkmer file and staged, then paired with the count the stream's counts give it, through the
/// stream's pairing. Also gives how many were dropped, and how many went to their buckets.
fn counted(
    stream: &Stream,
    k: usize,
    m: usize,
    window: u64,
    packet_bases: u64,
    queue_file_chunk_packets: u64,
) -> (KmerStates, QueueStats, u64, u64) {
    static RUN: AtomicU64 = AtomicU64::new(0);
    let _memory_fs = crate::deduplicator::tests::memory_fs();
    let folder = std::env::temp_dir().join(format!(
        "ggcat-lz-counting-{}-{}",
        std::process::id(),
        RUN.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&folder).unwrap();

    let packet_ends = stream.packet_ends(packet_bases);
    let (cuts, destinations, sequences) = stream.skipping_parse(k, m, Some(&packet_ends));
    // The bases covered by the copies' sources, merged: the tightest source ranges a parser
    // gives, as every copy here is skipped, its full copy the decoder's whole copy.
    let mut sources: Vec<std::ops::Range<u64>> = Vec::new();
    let mut copy_sources: Vec<(u64, u64)> = (stream.copies.iter())
        .map(|&(_, s, len)| (s, s + len))
        .collect();
    copy_sources.sort_unstable();
    for (start, end) in copy_sources {
        match sources.last_mut() {
            Some(last) if last.end >= start => last.end = last.end.max(end),
            _ => sources.push(start..end),
        }
    }
    let mut states = KmerStates::default();
    let registry = LzStreamRegistry::new(
        CountingParams {
            k,
            m,
            first_extra_bucket: DUPLICATES as usize,
        },
        CountingFilesConfig {
            folder: folder.clone(),
        },
    )
    .with_queue_file_chunk_packets(queue_file_chunk_packets);
    // The packets cut, with their superkmer blocks, sent once all are cut, shuffled: packets
    // reach their commits in any order.
    let mut cut_packets: Vec<(CutPacket, Vec<u8>)> = Vec::new();
    let serializer = WideRecordSerializer::<NonColoredManager, typenum::U2>::new(k);
    let mut lanes = HeldSuperkmerLanes::default();
    // The superkmers written, by (packet, local index).
    let mut written: BTreeMap<(u64, u32), Written> = BTreeMap::new();
    // As the bucketing: no held superkmer is longer.
    let written_as = |cut: &Cut| {
        assert!(cut.bases <= 2 * k - m, "{cut:?}");
        let at = cut.position as usize;
        let codes = &stream.codes[at..at + cut.bases];
        let codes = if cut.rc {
            reverse_complement(codes)
        } else {
            codes.to_vec()
        };
        Written {
            bucket: cut.bucket,
            codes,
            flags: cut.flags,
            minimizer_pos: cut.minimizer_pos,
        }
    };

    let total = stream.codes.len() as u64;
    let mut cuts_left = cuts.iter().peekable();
    let mut destinations_left = destinations.iter().peekable();
    let (mut cut_at, mut packet) = (0u64, 0u64);
    let (mut dropped_in_margins, mut to_buckets) = (0u64, 0u64);
    for &end in &packet_ends {
        let mut packet_destinations = Vec::new();
        while let Some(destination) = destinations_left.next_if(|d| d.start_base < end) {
            packet_destinations.push(*destination);
        }
        // A superkmer goes with the packet the parser finishes it in, that of its last base;
        // held in one lane, in stream order, given its verdict as the bucketing does.
        // The packet's sequences, those it holds bases of, whose gaps trim the margins.
        let packet_sequences = (sequences.iter())
            .filter(|&&(from, to)| to > cut_at && from < end)
            .map(|&(from, to)| from..to);
        lanes.begin_packet(&packet_destinations, &sources, packet_sequences, k as u64);
        let packet_to_buckets = to_buckets;
        let mut kept = Vec::new();
        while let Some(cut) = cuts_left.next_if(|c| c.position + (c.bases as u64) <= end) {
            let entry = StagedSuperkmer::new(
                cut.position,
                cut.bases,
                cut.bucket,
                (cut.flags, cut.rc, cut.cuts),
            );
            let record = written_as(cut);
            match lanes.classify(0, &entry) {
                Verdict::Drop => continue,
                Verdict::Separate => {}
                Verdict::Normal => {
                    // To its bucket, as written, once.
                    let (codes, flags) = (&record.codes, record.flags);
                    add_kmers(&mut states, record.bucket, codes, flags, false, 1, k);
                    to_buckets += 1;
                    continue;
                }
            }
            let letters: Vec<u8> = (record.codes.iter())
                .map(|&code| LETTERS[code as usize])
                .collect();
            let element = CompressedReadsBucketData::new_with_multiplicity(
                &letters,
                record.flags,
                0,
                0,
                record.minimizer_pos,
            );
            lanes.stage_separate_superkmer(0, entry, 0, |out| {
                serializer.write_record_bytes(&element, out)
            });
            kept.push((cut, record));
        }
        let (staged, dropped, normal) = lanes.take_packet_staging();
        dropped_in_margins += dropped;
        assert_eq!(normal, to_buckets - packet_to_buckets, "the packet's verdicts to buckets");
        // The superkmers kept, in order, by their local index.
        assert_eq!(staged.superkmer_count() as usize, kept.len());
        for ((cut, record), (position, bases, superkmer)) in
            kept.into_iter().zip(staged.test_staged_superkmer_refs())
        {
            assert_eq!(
                (cut.position, cut.bases, cut.bucket),
                (position, bases as usize, superkmer.bucket)
            );
            written.insert((packet, superkmer.local_index), record);
        }
        // Its block written, then committed, as the bucketing does.
        let packet_cut = CutPacket::cut(
            LzPacketInfo {
                window,
                ..packet_info(1, packet, cut_at..end, false)
            },
            &staged,
            &packet_destinations,
            lanes.queue_block_builder(registry.counting_params),
        );
        cut_packets.push((packet_cut, lanes.lane_record_bytes().flatten().copied().collect()));
        lanes.clear_lanes();
        (cut_at, packet) = (end, packet + 1);
    }
    let end_marker = CutPacket {
        packet_info: LzPacketInfo {
            window,
            ..packet_info(1, packet, total..total, true)
        },
        queue_block: Default::default(),
    };
    cut_packets.push((end_marker, Vec::new()));
    // Their queue inputs, in packet order, for the replay below.
    let queue_inputs: Vec<(LzPacketInfo, PacketQueueBlock)> = (cut_packets.iter())
        .map(|(packet, _)| (packet.packet_info.clone(), packet.queue_block.clone()))
        .collect();
    let mut seed = 0x2545_f491_4f6c_dd1d ^ total;
    for at in (1..cut_packets.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        cut_packets.swap(at, (seed % (at as u64 + 1)) as usize);
    }
    for (packet, records) in cut_packets {
        registry.write_and_commit(packet, std::iter::once(records.as_slice()));
    }
    assert!(registry.has_no_open_streams());
    assert!(cuts_left.next().is_none() && destinations_left.next().is_none());
    let ended = registry.take_finished_streams();
    assert_eq!(ended.len(), 1, "the stream, once");
    let finished = ended.into_iter().next().unwrap();
    let multiplicity_sum = finished.multiplicity_sum;
    assert_eq!(finished.stream, 1);
    assert_eq!(finished.counts_given, written.len() as u64, "a count per superkmer written");

    // Each superkmer written paired with its count, as the stream's pairing pairs them.
    let mut scratch = PairingScratch::default();
    let mut paired = 0u64;
    {
        let stats = pair_stream(
            finished,
            false,
            &mut scratch,
            &serializer,
            |at, bucket, _, multiplicity, record| {
                let original = &written[&at];
                assert_eq!(bucket, original.bucket, "{at:?}");
                let header = serializer.decode_record_header(record);
                let codes: Vec<u8> = (CompressedRead::new_offset(
                    &record[header.packed_bases_start_byte..],
                    0,
                    header.base_count,
                ))
                .to_string()
                .bytes()
                .map(|letter| LETTERS.iter().position(|&l| l == letter).unwrap() as u8)
                .collect();
                let flags = header.flags;
                assert_eq!(codes, original.codes, "{at:?}");
                assert_eq!(flags, original.flags, "{at:?}");
                assert_eq!(header.minimizer_pos, original.minimizer_pos, "{at:?}");
                // The record is written: its bases and flags are in written order.
                add_kmers(&mut states, bucket, &codes, flags, false, multiplicity, k);
            },
        );
        paired += stats.superkmers_paired;
    }
    assert_eq!(paired, written.len() as u64, "every superkmer written read back once");

    // The queue inputs, replayed in packet order, give the queue the same work: the same
    // multiplicities, summed.
    let mut replay = QueueReplay::new(registry.counting_params);
    let mut times = ReplayStepTimes::default();
    for (packet_info, queue_block) in queue_inputs {
        let mut packet = CutPacket {
            packet_info,
            queue_block,
        };
        replay.commit_and_free_queue_input(&mut packet, &mut times);
    }
    assert!(replay.is_stream_ended());
    assert_eq!(replay.multiplicity_sum(), multiplicity_sum);
    let _ = std::fs::remove_dir_all(&folder);
    (states, registry.queue_totals(), dropped_in_margins, to_buckets)
}

/// The first k-mers whose states differ, for the failure message.
type Difference = ((u16, u64), Option<(u64, u8)>, Option<(u64, u8)>);
fn differences(full: &KmerStates, counted: &KmerStates) -> Vec<Difference> {
    let mut keys: Vec<(u16, u64)> = full.keys().chain(counted.keys()).copied().collect();
    keys.sort_unstable();
    keys.dedup();
    (keys.into_iter())
        .filter(|key| full.get(key) != counted.get(key))
        .take(8)
        .map(|key| (key, full.get(&key).copied(), counted.get(&key).copied()))
        .collect()
}

/// Every k-mer gets the same count and ignored flags from the counted copies as from a full
/// parse, through copies of copies (ranges crossing the edges), edges with no superkmer
/// crossing them, copies too short for their two edges to have different superkmers, copies
/// moved off the record starts in their margins, record starts inside copies, reversed superkmers, superkmers of duplicated
/// minimizers cut where their rightmost copy changes, odd and even k. With the queue files in
/// chunks of one packet, of 3 and of the whole stream; the packets in shuffled order.
#[test]
fn counted_copies_give_the_kmers_of_a_full_parse() {
    let mut totals = QueueStats::default();
    let (mut dropped_in_margins, mut to_buckets) = (0, 0);
    for (k, m, chunks) in [(11, 5), (12, 5), (15, 7)]
        .into_iter()
        .flat_map(|(k, m)| [(k, m, 1), (k, m, 3), (k, m, u64::MAX)])
    {
        for seed in 0..12 {
            let mut next = random(7000 + seed);
            let window = [400, 3000][seed as usize % 2];
            let mut stream = synthetic(&mut next, 30_000, window, k, m);
            // Lanes cutting the superkmers, off the copies' margins as the parser places them.
            stream.lanes = [None, Some(37), Some(61), Some(150)][seed as usize % 4];
            let full = stream.full_parse(k, m);
            let packet_bases = [97, 1000, 5000][seed as usize % 3];
            let (counted, stats, dropped, normal) =
                counted(&stream, k, m, window, packet_bases, chunks);
            totals.merge_from(&stats);
            (dropped_in_margins, to_buckets) = (dropped_in_margins + dropped, to_buckets + normal);
            assert!(
                full == counted,
                "k {k}, m {m}, seed {seed}, chunks of {chunks} packets: {} k-mers against {}, first differences \
                 (k-mer, full, counted): {:?}",
                full.len(),
                counted.len(),
                differences(&full, &counted)
            );
        }
    }
    // The margins' superkmers dropped (from the lanes' and the packets' cuts, and
    // the records, at different places in a copy's source and destination), and many copies.
    assert!(
        dropped_in_margins > 1000 && totals.ranges_pushed > 100,
        "{dropped_in_margins} dropped in margins, {totals:?}"
    );
    // Many kept outside the copies' sources, to their buckets.
    assert!(to_buckets > 1000, "{to_buckets} kept outside the sources");
}

/// As [`counted_copies_give_the_kmers_of_a_full_parse`], on many short streams, where rare shapes
/// come alone: copies of bytes that are not ACGT only (their sources holding no k-mer, their edges
/// closer than a k-mer once trimmed), records starting at a skip's end.
#[test]
fn counted_short_streams_give_the_kmers_of_a_full_parse() {
    for (k, m) in [(11, 5), (12, 5), (15, 7)] {
        for seed in 0..2000 {
            let mut next = random(9000 + seed);
            let window = [400, 3000][(seed / 12) as usize % 2];
            let bases = [300, 500, 2000][seed as usize % 3];
            let mut stream = synthetic(&mut next, bases, window, k, m);
            stream.lanes = [None, Some(37), Some(61), Some(150)][seed as usize % 4];
            let full = stream.full_parse(k, m);
            let packet_bases = [97, 1000][(seed / 24) as usize % 2];
            let (counted, ..) = counted(&stream, k, m, window, packet_bases, 1);
            assert!(
                full == counted,
                "k {k}, m {m}, seed {seed}: first differences (k-mer, full, counted): {:?}",
                differences(&full, &counted)
            );
        }
    }
}

/// The synthetic streams have what the test is for: many copies, and among their edges, some
/// crossed by no superkmer, and duplicated superkmers cut where their rightmost copy changes.
#[test]
fn counted_streams_have_every_shape() {
    let (k, m) = (11, 5);
    let mut next = random(7000);
    let stream = synthetic(&mut next, 30_000, 400, k, m);
    let (cuts, destinations, sequences) = stream.skipping_parse(k, m, None);
    assert!(destinations.len() > 50, "{} copies", destinations.len());
    // Duplicated superkmers cut where their rightmost copy changes, none over `2k - m`: an end
    // included inside its sequence (never reversed, so the flags are in stream order), which
    // with no lanes and no packets only such a cut makes.
    assert!(cuts.iter().all(|cut| cut.bases <= 2 * k - m), "a long superkmer");
    let dup_cut = |cut: &&Cut| {
        let (start, end) = sequences[cut.sequence];
        cut.bucket == DUPLICATES
            && ((cut.flags & 1 == 1 && cut.position > start)
                || (cut.flags & 2 == 2 && cut.position + (cut.bases as u64) < end))
    };
    assert!(cuts.iter().filter(dup_cut).count() > 10, "no duplicated superkmer cut");
    // Copies whose margins hold bytes that are not ACGT, trimmed, at either end.
    let breaks_in = |from: u64, to: u64| stream.breaks.range(from..to).next().is_some();
    let (mut starts, mut ends) = (0, 0);
    for destination in &destinations {
        let skip_end = destination.start_base + destination.bases as u64;
        let full_start = destination.start_base - destination.margin_before as u64;
        starts += breaks_in(full_start, destination.start_base) as u32;
        ends += breaks_in(skip_end, skip_end + destination.margin_after as u64) as u32;
    }
    assert!(
        starts > 3 && ends > 3,
        "{starts} start and {ends} end margins with breaks"
    );
    assert!(cuts.iter().any(|cut| cut.rc) && cuts.iter().any(|cut| !cut.rc));
}
