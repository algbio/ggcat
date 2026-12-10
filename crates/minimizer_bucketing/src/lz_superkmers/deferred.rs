//! The held superkmers of the counting streams, deferred: the thread cutting a packet writes
//! each superkmer it holds straight to its stream's superkmer file (see [`super::files`]), with
//! no multiplicity, as the packet's next local index. The packet's queue input holds only their
//! coordinates, with their local index; the queue gives them their multiplicities at the
//! stream's end, to the stream's counts, in memory (see [`super::counters`]), and the stream's pairing
//! pairs the two (see [`super::pairing`]).
//!
//! Every superkmer written goes to the queue whole: the margins' superkmers that a skipped copy
//! counts through its source are filtered before they are written (see [`super::margins`]).
//!
//! The queue does not keep a superkmer's packet: a packet's superkmers come one after the other
//! in the queue, and no superkmer of a packet starts on or before a base where one of an earlier
//! packet does, so the stream keeps where each packet's first superkmer pushed starts, and finds a
//! run's packet by its first base (a run's superkmers are all of one packet). The flush gives the
//! counts walking the queue backwards, so a cursor walks back with it in the packets: it gives
//! every superkmer of a packet before any of the packet before it, its runs from the last back,
//! so the router holds one packet's multiplicities at a time, as entries of consecutive
//! superkmers of one multiplicity (a run with no copy inside it is given as one), and hands each
//! packet to the counts whole, from the stream's last packet to its first.

use super::counters::{StreamCountWriter, StreamCounts};
use super::queue::flush::CountTarget;
use std::path::PathBuf;

/// Where the counting streams' files go.
#[derive(Clone, Debug)]
pub struct CountingFilesConfig {
    pub folder: PathBuf,
}

/// A packet whose superkmers went to the queue: where its first superkmer starts, the packet, and
/// its superkmers.
#[derive(Copy, Clone, Debug)]
struct PushedPacket {
    first_start_base: u64,
    packet: u64,
    superkmer_count: u32,
}

/// The run the flush gives: its first local index and superkmers, and the next local index to be
/// given (one past the last once given whole).
#[derive(Copy, Clone, Debug)]
struct OpenRun {
    first_local: u32,
    superkmer_count: u32,
    next_local: u32,
}

/// A counting stream's deferral: its counts, and what maps the queue's superkmers to their counts'
/// names (see the module's documentation).
pub struct StreamCountRouter {
    count_writer: StreamCountWriter,
    /// By stream position, increasing: the packets holding superkmers.
    pushed_packets: Vec<PushedPacket>,
    /// The first base of the last superkmer pushed.
    last_pushed_start_base: u64,
    /// Where the flush is, in `pushed_packets`: the packet of the run it gives (none before its
    /// first run). It only moves back.
    open: Option<usize>,
    /// The open packet's multiplicities so far, as (superkmers, multiplicity) entries from its
    /// last local index back, neighbours of one multiplicity merged; and the local index where
    /// the next run, walking back, ends: its runs tile its local indices.
    open_entries: Vec<(u32, u32)>,
    open_expected_end: u32,
    /// The run given, and its multiplicities so far, in local order, when given one by one.
    run: Option<OpenRun>,
    run_multiplicities: Vec<u32>,
    /// The packets given whole.
    closed_packets: usize,
}

impl StreamCountRouter {
    /// The deferral giving its counts to `count_writer`.
    pub fn new(count_writer: StreamCountWriter) -> Self {
        Self {
            count_writer,
            pushed_packets: Vec::new(),
            last_pushed_start_base: 0,
            open: None,
            open_entries: Vec::new(),
            open_expected_end: 0,
            run: None,
            run_multiplicities: Vec::new(),
            closed_packets: 0,
        }
    }

    /// The `superkmer_count` superkmers of packet `packet` go to the queue, the first starting at
    /// `first_start_base` and the last at `last_start_base`. In stream order, once per packet
    /// holding any.
    #[inline]
    pub fn record_pushed_packet(
        &mut self,
        packet: u64,
        first_start_base: u64,
        last_start_base: u64,
        superkmer_count: u32,
    ) {
        // Strictly after every superkmer of the packets before, so that its first base names its
        // packet.
        debug_assert!(
            (self.pushed_packets.last()).is_none_or(|last| {
                last.packet < packet && self.last_pushed_start_base < first_start_base
            }),
            "packet {packet} from {first_start_base} after {:?}, up to {}",
            self.pushed_packets.last(),
            self.last_pushed_start_base
        );
        self.pushed_packets.push(PushedPacket {
            first_start_base,
            packet,
            superkmer_count,
        });
        self.last_pushed_start_base = last_start_base;
    }

    /// `superkmers` superkmers of the open packet, before those given so far, take `multiplicity`.
    #[inline]
    fn push_entry(&mut self, superkmers: u32, multiplicity: u32) {
        match self.open_entries.last_mut() {
            Some((count, last)) if *last == multiplicity => *count += superkmers,
            _ => self.open_entries.push((superkmers, multiplicity)),
        }
    }

    /// The run given ends: every superkmer given, those given one by one to the open packet.
    fn end_run(&mut self) {
        let Some(run) = self.run.take() else {
            return;
        };
        assert_eq!(
            run.next_local,
            run.first_local + run.superkmer_count,
            "a run of {run:?} not given whole"
        );
        let multiplicities = std::mem::take(&mut self.run_multiplicities);
        for &multiplicity in multiplicities.iter().rev() {
            self.push_entry(1, multiplicity);
        }
        self.run_multiplicities = multiplicities;
        self.run_multiplicities.clear();
    }

    /// The open packet is given whole, to the counts.
    fn close_open_packet(&mut self) {
        self.end_run();
        let Some(open) = self.open else {
            return;
        };
        let PushedPacket {
            packet,
            superkmer_count,
            ..
        } = self.pushed_packets[open];
        assert_eq!(
            self.open_expected_end, 0,
            "packet {packet}: superkmers with no multiplicity at the flush's end"
        );
        self.closed_packets += 1;
        let entries = self.open_entries.iter().rev().copied();
        (self.count_writer).write_packet(packet, superkmer_count, entries);
    }

    /// The counts, at the stream's end, once the flush gave them all: the counts given, and their
    /// multiplicities summed.
    pub fn take_counts(&mut self) -> (StreamCounts, u64, u64) {
        self.close_open_packet();
        self.open = None;
        // Every packet holding superkmers was given its counts.
        assert_eq!(
            self.closed_packets,
            self.pushed_packets.len(),
            "packets holding superkmers given counts by the flush, of those pushed"
        );
        self.pushed_packets = Vec::new();
        self.open_entries = Vec::new();
        self.run_multiplicities = Vec::new();
        let (given, multiplicity_sum) = self.count_writer.count_totals();
        (self.count_writer.take_counts(), given, multiplicity_sum)
    }
}

impl CountTarget for StreamCountRouter {
    /// The run's packet: the last one whose first superkmer starts at or before the run's first.
    /// The flush gives the packets from the last back, each once, its runs from its last local
    /// index back: moving to the packet before, the open one is given whole.
    #[inline]
    fn begin_run(&mut self, start: u64, first_local_index: u32, superkmer_count: u32) {
        self.end_run();
        let mut after = self.open.map_or(self.pushed_packets.len(), |open| open + 1);
        while after > 0 && self.pushed_packets[after - 1].first_start_base > start {
            after -= 1;
        }
        let found = (after.checked_sub(1)).unwrap_or_else(|| panic!("a run at {start} of no packet"));
        if self.open != Some(found) {
            self.close_open_packet();
            self.open = Some(found);
            self.open_entries.clear();
            self.open_expected_end = self.pushed_packets[found].superkmer_count;
        }
        // Back from the packet's last superkmer, each run ending where the one after it starts.
        assert_eq!(
            first_local_index as u64 + superkmer_count as u64,
            self.open_expected_end as u64,
            "packet {}: a run of local indices from {first_local_index}, {superkmer_count} \
             superkmers, out of place",
            self.pushed_packets[found].packet
        );
        self.open_expected_end = first_local_index;
        self.run = Some(OpenRun {
            first_local: first_local_index,
            superkmer_count,
            next_local: first_local_index,
        });
    }

    /// Multiplicities are below `2^31` (see `queue::MAX_STREAM_RANGES`).
    #[inline]
    fn give_all(&mut self, multiplicity: u64) {
        debug_assert!(multiplicity < 1 << 31, "a multiplicity of {multiplicity}");
        let run = self.run.as_mut().expect("counts outside a run");
        assert_eq!(run.next_local, run.first_local, "a run given twice: {run:?}");
        run.next_local += run.superkmer_count;
        let count = run.superkmer_count;
        self.push_entry(count, multiplicity as u32);
    }

    #[inline]
    fn give(&mut self, local_index: u32, multiplicity: u64) {
        debug_assert!(multiplicity < 1 << 31, "a multiplicity of {multiplicity}");
        let run = self.run.as_mut().expect("counts outside a run");
        assert_eq!(local_index, run.next_local, "superkmer out of order in {run:?}");
        run.next_local += 1;
        self.run_multiplicities.push(multiplicity as u32);
    }
}
