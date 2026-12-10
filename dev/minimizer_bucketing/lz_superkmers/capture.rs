//! The inputs of a counting stream's commits, as earlier builds recorded them to a file (when
//! `GGCAT_LZ_CAPTURE_QUEUE_COMMITS` asked, a setting since removed with the commits of staged
//! packets), read back for the queue replay benchmark: each packet's range,
//! window and end, its staged superkmers in stream order (the margins' superkmers its copies count
//! through their sources left out), and its skipped copies with their edges. Replayed through
//! [`super::stream::QueueReplay`], they give the stream's queue the same work: pushes, copy
//! lookups, prunes and the final sweep. Read back, each packet's queue input is encoded at once,
//! as a compute thread cutting it does (see [`super::queue::block`]): a replay's pushes time the
//! commit's part only.
//!
//! The file, `lz-queue-{stream}.bin`, is little-endian: a header (the magic, then `k`, `m` and
//! the first extra bucket, as `u64`), then each packet in commit order: its number, range start
//! and end, and window (`u64`); its end flag (`u8`); the counts of its staged superkmers and of
//! its copies (`u32`); its staged superkmers (position `u64`, bases `u32`,
//! local index `u32`, bucket `u16`, flags `u8`, reversed `u8`); its copies (number, start, source
//! start `u64`; bases, margins before and after, sequence before `u32`; edges `u64`, start and
//! end, see [`super::margins::CopyEdges`], each with its split flag in its top bit). In the
//! captures of the format before (`LZQUEUE2`), the edges' split flags are not written: read back,
//! they are taken from the staged superkmers just before and just after each copy, which the
//! margins found them from, as every superkmer kept was staged then.
//!
//! **Block captures**, written by the current builds with the `lz-queue-capture` feature when
//! `GGCAT_LZ_QUEUE_CAPTURE_DIR` names a folder (builds without it have no writer): each counting stream's queue input exactly as its queue reads it, every packet's block
//! of its chunk file (see [`super::queue_file`]), in commit order, appended as the queue takes
//! it (its lock held: one writer per stream). The file, `lz-queue-capture-{stream}.bin`, is
//! little-endian: a header (the magic [`BLOCK_CAPTURE_MAGIC`], then the queue file's block format
//! version, `k`, `m` and the first extra bucket, as `u64`), then each packet: its number and its
//! block's byte length (`u64`), and the block's bytes (range start and end, window, end flag, then
//! the queue input, see [`super::queue_file::read_queue_file_packet`]).

use super::buffer::CountingParams;
use super::lanes::{PacketStaging, StagedSuperkmer};
use super::queue::block::PacketQueueBlockBuilder;
use super::margins::CopyEdges;
use super::stream::CutPacket;
use io::simd::{CopyDestination, LzPacketInfo};
use std::path::{Path, PathBuf};

/// The magic of a block capture.
pub const BLOCK_CAPTURE_MAGIC: &[u8; 8] = b"LZQBLKS1";

/// The variable naming the block captures' folder (see the module's documentation).
#[cfg(feature = "lz-queue-capture")]
pub const CAPTURE_DIR_VAR: &str = "GGCAT_LZ_QUEUE_CAPTURE_DIR";

/// Appends packet `packet`'s block `block`, as its stream's queue read it from its chunk file, to
/// stream `stream`'s block capture in the folder [`CAPTURE_DIR_VAR`] names (see the module's
/// documentation), made with its header by the stream's first packet, 0; nothing if it names none.
#[cfg(feature = "lz-queue-capture")]
pub fn capture_queue_block(stream: u64, counting: CountingParams, packet: u64, block: &[u8]) {
    use super::queue_file::QUEUE_FILE_VERSION;
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::sync::LazyLock;
    static FOLDER: LazyLock<Option<PathBuf>> = LazyLock::new(|| {
        (std::env::var_os(CAPTURE_DIR_VAR)).filter(|folder| !folder.is_empty()).map(PathBuf::from)
    });
    let Some(folder) = FOLDER.as_deref() else {
        return;
    };
    let path = folder.join(format!("lz-queue-capture-{stream}.bin"));
    let mut bytes = Vec::with_capacity(block.len() + 56);
    if packet == 0 {
        bytes.extend_from_slice(BLOCK_CAPTURE_MAGIC);
        for value in [
            QUEUE_FILE_VERSION as u64,
            counting.k as u64,
            counting.m as u64,
            counting.first_extra_bucket as u64,
        ] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    bytes.extend_from_slice(&packet.to_le_bytes());
    bytes.extend_from_slice(&(block.len() as u64).to_le_bytes());
    bytes.extend_from_slice(block);
    // The first packet makes the file, which must not exist: a capture is of one run.
    let mut file = OpenOptions::new()
        .append(true)
        .create_new(packet == 0)
        .open(&path)
        .unwrap_or_else(|err| panic!("queue capture {}: {err}", path.display()));
    file.write_all(&bytes)
        .unwrap_or_else(|err| panic!("queue capture {}: {err}", path.display()));
}

const CAPTURE_MAGIC_V3: &[u8; 8] = b"LZQUEUE3";
/// The format before, with no split flags in the edges.
const CAPTURE_MAGIC_V2: &[u8; 8] = b"LZQUEUE2";
/// The top bit of an edge, its split flag.
const EDGE_SPLIT_FLAG_BIT: u64 = 1 << 63;
/// A stream's capture, read back whole into memory.
pub struct CapturedStream {
    pub path: PathBuf,
    pub counting: CountingParams,
    /// Its packets' commits, read back: ready to replay, the copies' edges in their staging (the
    /// stream id is not kept: 0).
    pub packets: Vec<CutPacket>,
    /// The staged superkmers and the skipped copies of all its packets.
    pub staged_superkmer_count: u64,
    pub skipped_copy_count: u64,
}

/// Reads a capture's bytes in order.
struct CaptureReader<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl CaptureReader<'_> {
    fn read_array<const N: usize>(&mut self) -> [u8; N] {
        let bytes = (self.bytes.get(self.cursor..self.cursor + N))
            .expect("a queue capture cut short")
            .try_into()
            .unwrap();
        self.cursor += N;
        bytes
    }
    fn read_u64(&mut self) -> u64 {
        u64::from_le_bytes(self.read_array())
    }
    fn read_u32(&mut self) -> u32 {
        u32::from_le_bytes(self.read_array())
    }
    fn read_u16(&mut self) -> u16 {
        u16::from_le_bytes(self.read_array())
    }
    fn read_u8(&mut self) -> u8 {
        self.read_array::<1>()[0]
    }
    fn read_copy_destination(&mut self) -> CopyDestination {
        // The copy's number and its `before_sequence`, skipped: see `append_copy_record`.
        self.read_u64();
        let (start_base, source_start_base) = (self.read_u64(), self.read_u64());
        let copy = CopyDestination {
            start_base,
            source_start_base,
            bases: self.read_u32(),
            margin_before: self.read_u32(),
            margin_after: self.read_u32(),
        };
        self.read_u32();
        copy
    }
}

impl CapturedStream {
    /// Reads the capture at `path`, its packets staged again as their commits staged them.
    pub fn read(path: &Path) -> Self {
        let bytes = std::fs::read(path)
            .unwrap_or_else(|error| panic!("the queue capture {}: {error}", path.display()));
        let mut reader = CaptureReader {
            bytes: &bytes,
            cursor: 0,
        };
        let magic = reader.read_array::<8>();
        assert!(
            [CAPTURE_MAGIC_V3, CAPTURE_MAGIC_V2].contains(&&magic),
            "{} is no queue capture",
            path.display()
        );
        let flags_written = &magic == CAPTURE_MAGIC_V3;
        let counting = CountingParams {
            k: reader.read_u64() as usize,
            m: reader.read_u64() as usize,
            first_extra_bucket: reader.read_u64() as usize,
        };
        let (mut packets, mut staged_superkmer_count, mut destinations_total) = (Vec::new(), 0, 0);
        let mut builder = PacketQueueBlockBuilder::new(counting.k, counting.m);
        while reader.cursor < bytes.len() {
            let (packet, start, end, window) = (
                reader.read_u64(),
                reader.read_u64(),
                reader.read_u64(),
                reader.read_u64(),
            );
            let stream_end = reader.read_u8() != 0;
            let (entries, copies) = (reader.read_u32(), reader.read_u32());
            let mut staged = PacketStaging::default();
            // The staged superkmers' first bases and ends, for the copies' split flags.
            let mut pieces = Vec::with_capacity(entries as usize);
            for _ in 0..entries {
                let position = reader.read_u64();
                let bases = reader.read_u32();
                pieces.push((position, position + bases as u64));
                // The local index: the entry's place.
                let _local = reader.read_u32();
                let bucket = reader.read_u16();
                let (flags, rc) = (reader.read_u8(), reader.read_u8() != 0);
                staged.push_superkmer(StagedSuperkmer::new(
                    position,
                    bases as usize,
                    bucket,
                    (flags, rc, 0),
                ));
            }
            let mut destinations = Vec::with_capacity(copies as usize);
            let k = counting.k as u64;
            for _ in 0..copies {
                let copy = reader.read_copy_destination();
                let (start, end) = (reader.read_u64(), reader.read_u64());
                let edges = if flags_written {
                    let (split_first, split_last) = (
                        start & EDGE_SPLIT_FLAG_BIT != 0,
                        end & EDGE_SPLIT_FLAG_BIT != 0,
                    );
                    CopyEdges::new(
                        start & !EDGE_SPLIT_FLAG_BIT,
                        end & !EDGE_SPLIT_FLAG_BIT,
                        split_first,
                        split_last,
                    )
                } else {
                    // Pushed before the first superkmer at or after its skip.
                    let at = pieces.partition_point(|&(position, _)| position < copy.start_base);
                    CopyEdges::new(
                        start,
                        end,
                        at > 0 && pieces[at - 1].1 >= start + k,
                        pieces.get(at).is_some_and(|&(position, _)| position + k <= end),
                    )
                };
                destinations.push(copy);
                staged.copy_edges_mut().push(edges);
            }
            staged_superkmer_count += entries as u64;
            destinations_total += copies as u64;
            packets.push(CutPacket::cut(
                LzPacketInfo {
                    stream: 0,
                    packet,
                    base_range: start..end,
                    stream_end,
                    window,
                    cut: None,
                    feedback: None,
                    arena_charge: 0,
                },
                &staged,
                &destinations,
                &mut builder,
            ));
        }
        Self {
            path: path.to_path_buf(),
            counting,
            packets,
            staged_superkmer_count,
            skipped_copy_count: destinations_total,
        }
    }
}
