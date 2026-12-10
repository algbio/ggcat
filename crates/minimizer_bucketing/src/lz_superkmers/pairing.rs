//! The pairing of a counting stream's held superkmers with their counts, once its last commit is
//! done: the compute thread that takes the finished stream (see [`super::stream`]), right after its
//! commit, reads its superkmer file (see [`super::files`]) with its counts (see
//! [`super::counters`]) and writes each superkmer to its bucket with its multiplicity.
//!
//! The counts come packet after packet, from the stream's last back: the pairing sorts the
//! file's blocks the same way, then reads the two side by side, each block's records in local
//! order with its packet's multiplicities, also in local order, so that no table of the
//! multiplicities is laid out. Each block must meet its packet's counts, as many as its
//! superkmers, and every packet counted its block: checked.

use super::counters::{StreamCounts, StreamCountsReader};
use super::files::{PacketBlockHeader, RECORD_PREFIX_LEN, RecordHeaderDecoder};
use parallel_processor::buckets::readers::binary_reader::{
    BinaryChunkReader, BinaryReaderChunk, ChunkedBinaryReaderIndex,
};
use parallel_processor::buckets::readers::lock_free_decoder::LockFreeStreamDecoder;
use parallel_processor::memory_fs::RemoveFileMode;
use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/pairing/stats.rs"]
mod stats;
pub use stats::PairingStats;
use stats::PairingDiagnostics;

mod writer;
pub(crate) use writer::ThreadPairing;

/// What a counting stream leaves for its pairing once its last commit is done: its superkmer file
/// and its counts, in memory.
pub struct FinishedStream {
    pub stream: u64,
    /// Its superkmer file, if it held any superkmer, and its counts.
    pub superkmer_file: Option<PathBuf>,
    pub counts: StreamCounts,
    /// The counts given, and their multiplicities summed.
    pub counts_given: u64,
    pub multiplicity_sum: u64,
}

/// What a compute thread's pairings reuse: a block's bytes.
#[derive(Default)]
pub struct PairingScratch {
    chunk_bytes: Vec<u8>,
}

/// Pairs the stream `finished`: gives each superkmer of its superkmer file to `emit_superkmer` as
/// (its packet and local index, bucket, second bucket, multiplicity, record bytes), read through
/// `decoder`. The superkmer file is removed once read, unless `keep_files`.
pub fn pair_stream(
    finished: FinishedStream,
    keep_files: bool,
    scratch: &mut PairingScratch,
    decoder: &dyn RecordHeaderDecoder,
    mut emit_superkmer: impl FnMut((u64, u32), u16, u8, u64, &[u8]),
) -> PairingStats {
    let FinishedStream {
        stream,
        superkmer_file,
        counts,
        counts_given,
        ..
    } = finished;
    let mut stats = PairingStats::default();
    let Some(superkmer_file) = superkmer_file else {
        assert_eq!(counts.packet_count, 0, "stream {stream}: counts with no superkmer file");
        return stats;
    };
    let remove = if keep_files {
        RemoveFileMode::Keep
    } else {
        RemoveFileMode::Remove { remove_fs: true }
    };
    let index = ChunkedBinaryReaderIndex::from_file(&superkmer_file, remove);
    // The blocks in the counts' order: by packet, from the last. The file's first block, empty,
    // has no packet.
    let mut blocks: Vec<(PacketBlockHeader, BinaryReaderChunk)> = (index.into_chunks())
        .into_iter()
        .filter_map(|block| Some((block.get_extra_data::<PacketBlockHeader>()?, block)))
        .collect();
    blocks.sort_unstable_by_key(|(header, _)| std::cmp::Reverse(header.packet));

    let bytes = &mut scratch.chunk_bytes;
    let mut reader = StreamCountsReader::new(&counts);
    for (block_header, block) in blocks {
        let PacketBlockHeader {
            packet,
            superkmer_count: count,
        } = block_header;
        let (counted_packet, counted) = (reader.next_packet()).unwrap_or_else(|| {
            panic!("stream {stream}: packet {packet}'s block, with no counts left")
        });
        // Both strictly decreasing, so a block doubled or missing, or a packet counted twice or
        // out of order, meets the counts of another packet.
        assert_eq!(
            counted_packet, packet,
            "stream {stream}: the counts of packet {counted_packet} met packet {packet}'s block"
        );
        assert_eq!(
            counted, count,
            "stream {stream}: counts of packet {packet}, of its block's superkmers"
        );
        stats.counts_read += counted as u64;

        bytes.clear();
        let mut block_reader = BinaryChunkReader::<LockFreeStreamDecoder>::new(block);
        block_reader.read_to_end(bytes).unwrap();
        let mut at = 0;
        for local in 0..count {
            let bucket = u16::from_le_bytes([bytes[at], bytes[at + 1]]);
            let second_bucket = bytes[at + 2];
            let record_start = at + RECORD_PREFIX_LEN;
            let len = decoder
                .decode_record_header(&bytes[record_start..])
                .record_byte_len;
            let record = &bytes[record_start..record_start + len];
            at = record_start + len;
            let multiplicity = reader.next_multiplicity();
            emit_superkmer(
                (packet, local),
                bucket,
                second_bucket,
                multiplicity as u64,
                record,
            );
            stats.multiplicity_sum += multiplicity as u64;
            stats.superkmers_paired += 1;
        }
        assert_eq!(
            at,
            bytes.len(),
            "stream {stream}: packet {packet}'s block holds more than {count} superkmers"
        );
    }
    reader.finish();
    assert_eq!(
        stats.superkmers_paired, counts_given,
        "stream {stream}: superkmers paired, of the counts given"
    );
    stats
}

/// What the run's pairings did, summed over the compute threads: kept with `detailed-stats` only.
#[derive(Default)]
pub struct PairingTotals {
    diagnostics: PairingDiagnostics,
}

impl PairingTotals {
    /// Counts a stream paired, of stats `stats`, started at `started` (if timed).
    pub fn record_stream_paired(&self, stats: &PairingStats, started: Option<Instant>) {
        stat!(self.diagnostics.record_stream(stats, started));
    }
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/pairing/tests.rs"]
mod tests;
