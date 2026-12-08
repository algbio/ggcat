//! A counting stream's queue, as its commits drive it (see [`super::stream`]): each packet's
//! queue input, encoded where the packet was cut ([`build_queue_block`]), committed in stream
//! order. A placeholder: it checks the packets' order and marks the stream's end, and tracks no
//! copy; the stream's superkmers get their multiplicities from the pairing's placeholder (see
//! [`super::pairing`]).

use super::lanes::{PacketStaging, StagedSuperkmer};
use super::margins::CopyEdges;
use super::pairing::FinishedStreamFiles;
use super::queue::block::{PacketQueueBlock, PacketQueueBlockBuilder};
use super::queue::{PushedSuperkmer, SkippedCopy};
use super::stream::CutPacket;
use io::simd::{CopyDestination, LZ_STREAM_MAX_BASES};
use std::path::PathBuf;

/// What a stream counting its skipped copies needs to filter its margins' superkmers: the
/// k-mers' and the minimizers' lengths, and the first bucket past the minimizers' own, from which
/// the buckets (the duplicates') keep no minimizer position.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CountingParams {
    pub k: usize,
    pub m: usize,
    pub first_extra_bucket: usize,
}

/// A counting stream's queue: only the thread committing the stream holds it (see
/// [`super::stream`]).
pub struct StreamQueue {
    stream_id: u64,
    /// The packets of each pairing shard of its superkmer file.
    packets_per_shard: u32,
    /// Where the base range of the last packet committed ends.
    last_packet_end_base: u64,
    pub(super) is_ended: bool,
}

impl StreamQueue {
    /// The queue of stream `stream_id`, its superkmer file paired in shards of
    /// `packets_per_shard` packets.
    pub fn new(stream_id: u64, packets_per_shard: u32) -> Self {
        Self {
            stream_id,
            packets_per_shard,
            last_packet_end_base: 0,
            is_ended: false,
        }
    }

    /// Commits `packet`, the stream's next: its base range joins up with the last one's.
    pub fn commit_packet(&mut self, packet: &CutPacket) {
        let info = &packet.packet_info;
        assert!(!self.is_ended, "a packet after its stream's end");
        assert_eq!(
            info.base_range.start, self.last_packet_end_base,
            "packet ranges that do not join up"
        );
        // Past it, the queue elements' positions would overflow into their flags.
        assert!(
            info.base_range.end < LZ_STREAM_MAX_BASES,
            "stream {}: a counting stream past {LZ_STREAM_MAX_BASES} bases",
            self.stream_id
        );
        self.last_packet_end_base = info.base_range.end;
        self.is_ended = info.stream_end;
    }

    /// Once the stream ended: its files, its superkmer file `superkmer_file` (if it held any), for
    /// their pairing.
    pub fn take_finished_files(&mut self, superkmer_file: Option<PathBuf>) -> FinishedStreamFiles {
        assert!(self.is_ended, "files of a stream not ended");
        FinishedStreamFiles {
            stream: self.stream_id,
            superkmer_file,
            packets_per_shard: self.packets_per_shard,
        }
    }
}

/// The queue input of packet `packet`, its held superkmers and the edges of its skipped copies
/// `staging`, its skipped copies `destinations`, encoded by `builder` (see
/// [`super::queue::block`]). Each skipped copy counts the k-mers of its full copy between its
/// edges, which its margins gave (see [`super::margins`]), through the whole superkmers of its
/// source there, as a range; the destination's superkmers left from its margins count the rest.
/// In stream order: the superkmers before each copy's skip, then the copy (every whole superkmer
/// of its source, which ends before the copy's full start, is in the queue then), then those
/// after. A run of the queue names its superkmers by the first's local index and their places
/// after it: the local index of a staged superkmer is its place.
pub fn build_queue_block(
    builder: &mut PacketQueueBlockBuilder,
    packet: u64,
    staging: &PacketStaging,
    destinations: &[CopyDestination],
) -> PacketQueueBlock {
    let PacketStaging {
        superkmers: entries,
        copy_edges: edges,
    } = staging;
    debug_assert!(
        entries.is_sorted_by_key(StagedSuperkmer::stream_order_key),
        "superkmers committed out of stream order"
    );
    assert_eq!(
        edges.len(),
        destinations.len(),
        "packet {packet}: skipped copies with no edges"
    );
    let mut next = 0;
    for (local, entry) in entries.iter().enumerate() {
        while let Some(destination) = destinations.get(next)
            && destination.start_base <= entry.start_base
        {
            builder.push_range(&skipped_copy_from_edges(destination, edges[next]));
            next += 1;
        }
        builder.push_superkmer(&PushedSuperkmer {
            start_base: entry.start_base,
            base_len: entry.base_len,
            local_index: local as u32,
            end_kmers_included: entry.end_kmers_included(),
        });
    }
    for (destination, &edges) in destinations[next..].iter().zip(&edges[next..]) {
        builder.push_range(&skipped_copy_from_edges(destination, edges));
    }
    builder.take_block()
}

/// The skipped copy `destination` as the queue takes it: the part of its full copy between its
/// edges `edges`, counted through the whole superkmers of its source there.
fn skipped_copy_from_edges(destination: &CopyDestination, edges: CopyEdges) -> SkippedCopy {
    debug_assert!(
        edges.start_base() < edges.end_base(),
        "{destination:?}: edges {edges:?}"
    );
    SkippedCopy {
        edge_bases: (edges.start_base(), edges.end_base()),
        end_kmers_split: (edges.is_first_kmer_split(), edges.is_last_kmer_split()),
        source_delta: destination.start_base - destination.source_start_base,
    }
}
