//! A counted stream's queue, as its commits drive it (see [`super::stream`]): each packet
//! committed in stream order. A placeholder: it only marks the stream's end, and tracks no copy;
//! the stream's superkmers get their multiplicities from the pairing's placeholder (see
//! [`super::pairing`]).

use super::pairing::FinishedStreamFiles;
use super::stream::StagedPacket;
use std::path::PathBuf;

/// A counted stream's queue: only the thread committing the stream holds it (see
/// [`super::stream`]).
pub struct StreamQueue {
    stream_id: u64,
    /// The packets of each pairing shard of its superkmer file.
    packets_per_shard: u32,
    pub(super) is_ended: bool,
}

impl StreamQueue {
    /// The queue of stream `stream_id`, its superkmer file paired in shards of
    /// `packets_per_shard` packets.
    pub fn new(stream_id: u64, packets_per_shard: u32) -> Self {
        Self {
            stream_id,
            packets_per_shard,
            is_ended: false,
        }
    }

    /// Commits `packet`, the stream's next.
    pub fn commit_packet(&mut self, packet: &StagedPacket) {
        assert!(!self.is_ended, "a packet after its stream's end");
        self.is_ended = packet.packet_info.stream_end;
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
