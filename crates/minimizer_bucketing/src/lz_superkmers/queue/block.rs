//! A packet's queue input, encoded by the thread that cuts the packet: its runs of superkmers
//! whole, as the queue holds them, and its ranges raw, in stream order (see [`PacketQueueBlock`]).
//! The queue takes a block as one push (`Queue::push_block`): it appends the block's
//! arena bytes to its own, moves the runs' slices by as much, and collapses and indexes the ranges
//! one by one, the only part that needs the queue (a range's collapse reads the elements before
//! it). A run holds superkmers of one packet with no range between, so a packet's runs need
//! nothing from the queue: they are built where the packet is cut, in parallel, and the stream's
//! commits, serial, only append them.
//!
//! [`PacketQueueBlockBuilder`] is the one encoder of runs: the queue's own pushes
//! (`Queue::push_superkmer`, `Queue::push_range`) go through one too.

use super::arena::RunArena;
use super::{
    HEAD_LAST_KMER_SPLIT_BIT, PushedSuperkmer, QueueElement, RUN_MAX_SPAN_KMERS,
    RUN_MAX_SUPERKMERS, SkippedCopy,
};

/// A packet's queue input (see the module's documentation): its elements in stream order, the
/// runs whole (their slices' offsets in `arena_bytes`) and the ranges raw (their copy's delta, not
/// collapsed), and the runs' arena bytes.
#[derive(Default, Clone, Debug)]
pub struct PacketQueueBlock {
    pub(super) elements: Vec<QueueElement>,
    pub(super) arena_bytes: Vec<u8>,
    superkmer_count: u32,
    range_count: u32,
    /// The first bases of its first and last superkmers, if any.
    superkmer_start_bases: Option<(u64, u64)>,
}

impl PacketQueueBlock {
    /// The superkmers its runs hold.
    pub fn superkmer_count(&self) -> u32 {
        self.superkmer_count
    }

    /// Its ranges (the packet's skipped copies).
    pub fn range_count(&self) -> u32 {
        self.range_count
    }

    /// The first bases of its first and last superkmers, if any.
    pub fn superkmer_start_bases(&self) -> Option<(u64, u64)> {
        self.superkmer_start_bases
    }

    /// The bytes it holds.
    pub fn byte_len(&self) -> usize {
        self.elements.len() * size_of::<QueueElement>() + self.arena_bytes.len()
    }

    /// Appends it to `out`, little endian: its superkmers, ranges, elements and arena bytes
    /// (`u32` each), whether it has superkmers (`u8`), their first and last first bases (`u64`
    /// each, if so), its elements (16 bytes each: head `u64`, kind and lengths `u32`, delta or
    /// slice offset `u32`), its arena bytes.
    pub fn append_bytes(&self, out: &mut Vec<u8>) {
        for value in [
            self.superkmer_count,
            self.range_count,
            self.elements.len() as u32,
            self.arena_bytes.len() as u32,
        ] {
            out.extend_from_slice(&value.to_le_bytes());
        }
        out.push(self.superkmer_start_bases.is_some() as u8);
        if let Some((first, last)) = self.superkmer_start_bases {
            out.extend_from_slice(&first.to_le_bytes());
            out.extend_from_slice(&last.to_le_bytes());
        }
        out.reserve(self.elements.len() * 16 + self.arena_bytes.len());
        for element in &self.elements {
            out.extend_from_slice(&element.start_split_post_delta.to_le_bytes());
            out.extend_from_slice(&element.kind_and_lengths.to_le_bytes());
            out.extend_from_slice(&element.source_delta_or_slice_start.to_le_bytes());
        }
        out.extend_from_slice(&self.arena_bytes);
    }

    /// The block [`Self::append_bytes`] wrote at the start of `bytes`, and the bytes it took.
    pub fn from_bytes(bytes: &[u8]) -> (Self, usize) {
        let mut cursor = ByteCursor { bytes, at: 0 };
        let superkmer_count = cursor.read_u32();
        let range_count = cursor.read_u32();
        let element_count = cursor.read_u32() as usize;
        let arena_len = cursor.read_u32() as usize;
        let superkmer_start_bases = (cursor.take(1)[0] != 0).then(|| {
            let first = cursor.read_u64();
            (first, cursor.read_u64())
        });
        let elements = (cursor.take(element_count * 16).chunks_exact(16))
            .map(|element| QueueElement {
                start_split_post_delta: u64::from_le_bytes(element[..8].try_into().unwrap()),
                kind_and_lengths: u32::from_le_bytes(element[8..12].try_into().unwrap()),
                source_delta_or_slice_start: u32::from_le_bytes(element[12..].try_into().unwrap()),
            })
            .collect();
        let arena_bytes = cursor.take(arena_len).to_vec();
        let block = Self {
            elements,
            arena_bytes,
            superkmer_count,
            range_count,
            superkmer_start_bases,
        };
        (block, cursor.at)
    }
}

/// Reads little-endian values in order.
pub struct ByteCursor<'a> {
    pub bytes: &'a [u8],
    pub at: usize,
}

impl<'a> ByteCursor<'a> {
    pub fn take(&mut self, len: usize) -> &'a [u8] {
        let taken = (self.bytes.get(self.at..self.at + len)).expect("a queue block cut short");
        self.at += len;
        taken
    }

    pub fn read_u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take(4).try_into().unwrap())
    }

    pub fn read_u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take(8).try_into().unwrap())
    }
}

/// The run being filled, written to its element when it closes (at a range, the block's end, or
/// the next run): one write per run, not per superkmer. Its element is pushed when it opens;
/// until it closes, the element's span, size, slice length and last edge flag are stale.
#[derive(Default, Clone)]
struct OpenRun {
    /// Its superkmers, 0 when none is open: the next superkmer opens a run.
    superkmer_count: u32,
    /// Its first superkmer's start, and the furthest end of its superkmers.
    start_kmer: u64,
    max_end_kmer: u64,
    /// Its last superkmer's half end: the next one's half start is coded from it.
    last_half_end: u64,
    /// Its slice's first byte in the arena.
    arena_slice_start: usize,
    /// Whether its last superkmer is one k-mer split at its first end.
    last_edge_split_flag: bool,
    /// Whether its last superkmer's last k-mer is split (the run's last end).
    is_last_kmer_split: bool,
    /// Its last superkmer's local index: the next one's is the one after (checked).
    last_local_index: u32,
}

/// Builds [`PacketQueueBlock`]s: superkmers and ranges pushed in stream order, then
/// [`Self::take_block`]. Keeps its buffers' capacity from one block to the next.
#[derive(Clone)]
pub struct PacketQueueBlockBuilder {
    /// The k-mers' length.
    k: u64,
    open_run: OpenRun,
    elements: Vec<QueueElement>,
    arena: RunArena,
    superkmer_count: u32,
    range_count: u32,
    superkmer_start_bases: Option<(u64, u64)>,
}

impl PacketQueueBlockBuilder {
    /// A builder of blocks of superkmers of `k`-mers and `m`-mers.
    pub fn new(k: usize, m: usize) -> Self {
        Self {
            k: k as u64,
            open_run: OpenRun::default(),
            elements: Vec::new(),
            arena: RunArena::new(k, m),
            superkmer_count: 0,
            range_count: 0,
            superkmer_start_bases: None,
        }
    }

    /// Whether nothing was pushed since the last block.
    pub fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }

    /// How many superkmers the open run holds (0 if none is open).
    pub fn open_run_superkmer_count(&self) -> u32 {
        self.open_run.superkmer_count
    }

    /// A superkmer `[position, position + bases)`, untrimmed, in stream order, taken in k-mer
    /// coordinates (`[position, position + bases - (k - 1))`, its k-mers' starts): appended to
    /// the open run if it has room left, else the first of a new run. Its split flags (its first
    /// or last k-mer not included) are kept in its half bounds in the arena, and give the run's
    /// own at its ends (its first superkmer's first, its last one's last: see
    /// [`QueueElement::half_bounds`]).
    #[inline(always)]
    pub fn push_superkmer(&mut self, superkmer: &PushedSuperkmer) {
        let start = superkmer.start_base;
        let len = superkmer.base_len as u64 - (self.k - 1);
        let (first_included, last_included) = superkmer.end_kmers_included;
        let split = (!first_included, !last_included);
        let half = (
            2 * start + split.0 as u64,
            2 * (start + len) - split.1 as u64,
        );
        let one_kmer = len == 1;
        self.superkmer_count += 1;
        self.superkmer_start_bases = Some(match self.superkmer_start_bases {
            None => (start, start),
            Some((first, _)) => (first, start),
        });
        let open = &mut self.open_run;
        // As one superkmer from the first's start to the furthest end (superkmers come by start,
        // so a later one could in principle end earlier).
        let end = (start + len).max(open.max_end_kmer);
        if open.superkmer_count > 0
            && open.superkmer_count < RUN_MAX_SUPERKMERS
            && end - open.start_kmer <= RUN_MAX_SPAN_KMERS
        {
            debug_assert_eq!(
                superkmer.local_index,
                open.last_local_index + 1,
                "a run's superkmers with locals not consecutive"
            );
            open.last_local_index = superkmer.local_index;
            if half.0 == open.last_half_end {
                // Its half start implied: its length code alone.
                self.arena.push_length_code(half.1 - half.0);
            } else {
                // A gap before it: the superkmers between went to their buckets.
                self.arena
                    .push_superkmer(Some(open.last_half_end), half, false);
            }
            open.last_edge_split_flag = one_kmer && split.0;
            open.is_last_kmer_split = split.1;
            open.superkmer_count += 1;
            open.max_end_kmer = end;
            open.last_half_end = half.1;
            return;
        }
        self.close_open_run();
        let slice_start = self.arena.byte_len();
        let written = self.arena.push_first_local_index(superkmer.local_index)
            + self.arena.push_superkmer(None, half, false);
        let edge_flags = (one_kmer && split.1, one_kmer && split.0);
        self.elements.push(
            QueueElement::new_run(start, len, slice_start, written, edge_flags)
                .with_split_flags(split),
        );
        self.open_run = OpenRun {
            superkmer_count: 1,
            start_kmer: start,
            max_end_kmer: start + len,
            last_half_end: half.1,
            arena_slice_start: slice_start,
            last_edge_split_flag: edge_flags.1,
            is_last_kmer_split: split.1,
            last_local_index: superkmer.local_index,
        };
    }

    /// A range: its copy's part between its edges (`copy.edge_bases`, see `margins.rs`), taken in
    /// k-mer coordinates (its end is the last edge minus `k - 1`), its half bounds as the margins
    /// found them (`copy.end_kmers_split`), its source `copy.source_delta` bases back, raw: the
    /// queue collapses it (see `Queue::push_block`). Nothing if its edges are closer than a
    /// k-mer: its margins trimmed to bytes that are not ACGT around a skip of such bytes, it holds
    /// no k-mer, and counts nothing.
    #[inline(always)]
    pub fn push_range(&mut self, copy: &SkippedCopy) {
        if copy.edge_bases.1 < copy.edge_bases.0 + self.k {
            return;
        }
        self.close_open_run();
        let (start, end) = (copy.edge_bases.0, copy.edge_bases.1 - (self.k - 1));
        self.elements.push(
            QueueElement::new_range(start, end - start, copy.source_delta)
                .with_split_flags(copy.end_kmers_split),
        );
        self.range_count += 1;
    }

    /// Writes the open run, if any, to its element (the last one): its span, superkmers, slice
    /// length and last edge flag. No run is open afterwards.
    #[inline(always)]
    fn close_open_run(&mut self) {
        let open = &mut self.open_run;
        if open.superkmer_count > 1 {
            let run = self.elements.last_mut().expect("the open run's element");
            run.write_closed_run(
                open.max_end_kmer - open.start_kmer,
                open.superkmer_count,
                self.arena.byte_len() - open.arena_slice_start,
                open.last_edge_split_flag,
            );
            run.start_split_post_delta = run.start_split_post_delta & !HEAD_LAST_KMER_SPLIT_BIT
                | if open.is_last_kmer_split {
                    HEAD_LAST_KMER_SPLIT_BIT
                } else {
                    0
                };
        }
        open.superkmer_count = 0;
    }

    /// The block of everything pushed since the last one, its open run closed, in buffers sized
    /// to it; the builder is empty afterwards, its buffers' capacity kept.
    pub fn take_block(&mut self) -> PacketQueueBlock {
        self.close_open_run();
        let block = PacketQueueBlock {
            elements: self.elements.as_slice().to_vec(),
            arena_bytes: self.arena.bytes().to_vec(),
            superkmer_count: self.superkmer_count,
            range_count: self.range_count,
            superkmer_start_bases: self.superkmer_start_bases,
        };
        self.elements.clear();
        self.arena.clear();
        self.superkmer_count = 0;
        self.range_count = 0;
        self.superkmer_start_bases = None;
        block
    }
}
