//! The held superkmers of the counting streams, deferred: the thread cutting a packet writes
//! each superkmer it holds straight to its stream's superkmer file (see [`super::files`]), with
//! no multiplicity, as the packet's next local index. The packet's queue input holds only their
//! coordinates, with their local index; the queue gives them their multiplicities later, to the
//! stream's count file (see [`super::counters`]), and the stream's pairing pairs the two (see
//! [`super::pairing`]).
//!
//! Every superkmer written goes to the queue whole: the margins' superkmers that a skipped copy
//! counts through its source are filtered before they are written (see [`super::margins`]).
//!
//! The queue does not keep a superkmer's packet: a packet's superkmers come one after the other
//! in the queue, and no superkmer of a packet starts on or before a base where one of an earlier
//! packet does, so the stream keeps where each packet's first superkmer pushed starts, and finds a
//! superkmer's packet by its first base. The prunes and the final sweep give the counts walking the
//! queue backwards, so a cursor walks back with them in the packets, by stream position, which no
//! prune changes.

use super::counters::{StreamCountWriter, SuperkmerMultiplicity};
use std::collections::VecDeque;
use std::path::PathBuf;

/// Where the counting streams' files go, and the packets each pairing job pairs.
#[derive(Clone, Debug)]
pub struct CountingFilesConfig {
    pub folder: PathBuf,
    pub packets_per_shard: u32,
}

/// A counting stream's deferral: its counts, and what maps the queue's superkmers to their counts'
/// names (see the module's documentation).
pub struct StreamCountRouter {
    /// `None`: the counts are dropped, only how many and their sum kept (`dropped_count_and_sum`),
    /// as the queue replay benchmark's stream writes no count file.
    count_writer: Option<StreamCountWriter>,
    dropped_count_and_sum: (u64, u64),
    /// By stream position, increasing: where each packet's first superkmer pushed starts, and the
    /// packet.
    packet_first_bases: VecDeque<(u64, u64)>,
    /// Where the walk giving counts is, in `packet_first_bases`: the entries before it start at or
    /// before the last superkmer given.
    walk_packet_cursor: usize,
    /// The first base of the last superkmer pushed.
    last_pushed_start_base: u64,
}

impl StreamCountRouter {
    /// The deferral giving its counts to `count_writer`.
    pub fn new(count_writer: StreamCountWriter) -> Self {
        Self::from_count_writer(Some(count_writer))
    }

    /// The deferral dropping its counts, keeping only how many and their sum: the queue replay
    /// benchmark's.
    pub fn new_dropping_counts() -> Self {
        Self::from_count_writer(None)
    }

    fn from_count_writer(count_writer: Option<StreamCountWriter>) -> Self {
        Self {
            count_writer,
            dropped_count_and_sum: (0, 0),
            packet_first_bases: VecDeque::new(),
            walk_packet_cursor: 0,
            last_pushed_start_base: 0,
        }
    }

    /// The superkmers of packet `packet` go to the queue, the first starting at `first_start_base`
    /// and the last at `last_start_base`. In stream order, once per packet holding any.
    #[inline]
    pub fn record_pushed_packet(
        &mut self,
        packet: u64,
        first_start_base: u64,
        last_start_base: u64,
    ) {
        // Strictly after every superkmer of the packets before, so that its first base names its
        // packet.
        debug_assert!(
            (self.packet_first_bases.back()).is_none_or(|&(_, last)| {
                last < packet && self.last_pushed_start_base < first_start_base
            }),
            "packet {packet} from {first_start_base} after {:?}, up to {}",
            self.packet_first_bases.back(),
            self.last_pushed_start_base
        );
        self.packet_first_bases
            .push_back((first_start_base, packet));
        self.last_pushed_start_base = last_start_base;
    }

    /// A prune or the final sweep starts giving counts, from the queue's last entry back.
    pub fn begin_count_walk(&mut self) {
        self.walk_packet_cursor = self.packet_first_bases.len();
    }

    /// The queue gives the superkmer starting at `start_base`, of local index `local_index` in its
    /// packet, the multiplicity `multiplicity`, walking back (starts never increase along a walk).
    #[inline]
    pub fn route_count(&mut self, start_base: u64, local_index: u32, multiplicity: u64) {
        while self.walk_packet_cursor > 0
            && self.packet_first_bases[self.walk_packet_cursor - 1].0 > start_base
        {
            self.walk_packet_cursor -= 1;
        }
        let packet = (self.walk_packet_cursor.checked_sub(1))
            .map(|at| self.packet_first_bases[at].1)
            .unwrap_or_else(|| panic!("superkmer {local_index} at {start_base} of no packet"));
        let multiplicity = u32::try_from(multiplicity).expect("a multiplicity past 4 Gi");
        match &mut self.count_writer {
            Some(counters) => {
                counters.push_count((packet, local_index), SuperkmerMultiplicity(multiplicity))
            }
            None => {
                self.dropped_count_and_sum.0 += 1;
                self.dropped_count_and_sum.1 += multiplicity as u64;
            }
        }
    }

    /// The walk is done, the queue's entries now starting at `first_queue_start_base` or after
    /// (none left if `None`): the packets of the superkmers given go.
    pub fn end_count_walk(&mut self, first_queue_start_base: Option<u64>) {
        let Some(first_start) = first_queue_start_base else {
            self.packet_first_bases.clear();
            return;
        };
        while self.packet_first_bases.len() >= 2 && self.packet_first_bases[1].0 <= first_start {
            self.packet_first_bases.pop_front();
        }
    }

    /// Writes the counts left, at the stream's end: returns the count file, if any count was
    /// given, the counts given, and their multiplicities summed.
    pub fn close_count_file(&mut self) -> (Option<PathBuf>, u64, u64) {
        let Some(counters) = &mut self.count_writer else {
            return (
                None,
                self.dropped_count_and_sum.0,
                self.dropped_count_and_sum.1,
            );
        };
        let path = counters.flush_and_close_file();
        let (given, multiplicity_sum) = counters.count_totals();
        (path, given, multiplicity_sum)
    }
}
