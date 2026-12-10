use super::super::counters::StreamCountWriter;
use super::super::files::{SuperkmerFileWriter, append_superkmer_record};
use super::*;
use crate::deduplicator::WideRecordSerializer;
use colors::non_colored::NonColoredManager;
use io::compressed_read::CompressedRead;
use io::concurrent::temp_reads::creads_utils::CompressedReadsBucketData;
use rustc_hash::FxHashMap;
use std::path::Path;

const K: usize = 31;
type Serializer = WideRecordSerializer<NonColoredManager, typenum::U2>;

fn folder(name: &str) -> PathBuf {
    let folder =
        std::env::temp_dir().join(format!("ggcat-lz-pairing-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// A superkmer of the test stream: its bases, flags, bucket, second bucket and minimizer
/// position, from its packet and local index.
struct Superkmer {
    bases: Vec<u8>,
    flags: u8,
    bucket: u16,
    second_bucket: u8,
    minimizer_pos: u16,
}

fn superkmer(packet: u64, local: u32) -> Superkmer {
    let seed = packet as usize * 131 + local as usize;
    // Long enough for any cut of the test to leave a k-mer, as every cut does.
    let len = K + 5 + seed % 40;
    Superkmer {
        bases: (0..len)
            .map(|at| b"ACGT"[(at * 13 + seed * 5 + at / 3) % 4])
            .collect(),
        flags: (seed % 4) as u8,
        bucket: (seed % 5) as u16,
        second_bucket: (seed % 7) as u8,
        minimizer_pos: (seed % 9) as u16,
    }
}

/// How many superkmers packet `packet` holds: some none.
fn held(packet: u64) -> u32 {
    (packet * 7 % 5) as u32
}

/// The count of a superkmer: a multiplicity.
fn count(packet: u64, local: u32) -> u32 {
    let mix = packet as u32 * 31 + local;
    mix % 97 + 1
}

/// What a paired superkmer is written as: its bases, flags and minimizer position, its bucket
/// and second bucket, and its multiplicity.
type Written = (String, u8, u16, u16, u8, u64);

/// Writes `packets` packets of the test stream, their blocks in a scattered order and their counts
/// as the flush gives them (from the last packet back), but for packet `uncounted`: the stream,
/// finished.
fn write_stream(folder: &Path, packets: u64, uncounted: Option<u64>) -> FinishedStream {
    let serializer = Serializer::new(K);
    let file = SuperkmerFileWriter::new(folder, 3);
    for i in 0..packets {
        let packet = i * 37 % packets;
        // In pieces, as the lanes hold them: a block of several writes, some empty.
        let mut pieces = vec![Vec::new(); 3];
        for local in 0..held(packet) {
            let superkmer = superkmer(packet, local);
            let element = CompressedReadsBucketData::new_with_multiplicity(
                &superkmer.bases,
                superkmer.flags,
                superkmer.second_bucket,
                0,
                superkmer.minimizer_pos,
            );
            let piece = &mut pieces[(local as usize * 2 / 3).min(2)];
            append_superkmer_record(piece, superkmer.bucket, superkmer.second_bucket, |out| {
                serializer.write_record_bytes(&element, out)
            });
        }
        file.write_packet_block(packet, held(packet), pieces.iter().map(Vec::as_slice));
    }
    let mut counters = StreamCountWriter::new();
    let counted = |packet| held(packet) > 0 && Some(packet) != uncounted;
    for packet in (0..packets).rev().filter(|&packet| counted(packet)) {
        // One entry per superkmer, or one for the packet's first two when equal.
        let mut entries: Vec<(u32, u32)> = (0..held(packet)).map(|local| (1, count(packet, local))).collect();
        if entries.len() >= 2 && entries[0].1 == entries[1].1 {
            entries[1].0 = 2;
            entries.remove(0);
        }
        counters.write_packet(packet, held(packet), entries.into_iter());
    }
    let (counts_given, multiplicity_sum) = counters.count_totals();
    FinishedStream {
        stream: 3,
        superkmer_file: file.close_file(),
        counts: counters.take_counts(),
        counts_given,
        multiplicity_sum,
    }
}

/// What the test stream's superkmers should be written as.
fn expected(packets: u64) -> FxHashMap<(u64, u32), Written> {
    let mut expected = FxHashMap::default();
    for packet in 0..packets {
        for local in 0..held(packet) {
            let superkmer = superkmer(packet, local);
            let multiplicity = count(packet, local);
            let (bases, flags, minimizer_pos) = (
                superkmer.bases.clone(),
                superkmer.flags,
                superkmer.minimizer_pos,
            );
            expected.insert(
                (packet, local),
                (
                    String::from_utf8(bases).unwrap(),
                    flags,
                    minimizer_pos,
                    superkmer.bucket,
                    superkmer.second_bucket,
                    multiplicity as u64,
                ),
            );
        }
    }
    expected
}

/// Pairs the stream `finished`: what each superkmer was written as; `expected_at` says whether
/// a superkmer, by packet and local index, should be.
fn pair_all(
    finished: FinishedStream,
    expected_at: impl Fn((u64, u32)) -> bool,
) -> (Vec<Written>, PairingStats) {
    let serializer = Serializer::new(K);
    let mut scratch = PairingScratch::default();
    let mut written = Vec::new();
    assert_eq!(finished.stream, 3);
    let stats = pair_stream(
        finished,
        false,
        &mut scratch,
        &serializer,
        |at, bucket, second, multiplicity, record| {
            assert!(expected_at(at), "{at:?} paired, deleted or never written");
            let header = serializer.decode_record_header(record);
            assert_eq!(header.record_byte_len, record.len());
            let bases = CompressedRead::new_offset(
                &record[header.packed_bases_start_byte..],
                0,
                header.base_count,
            );
            written.push((
                bases.to_string(),
                header.flags,
                header.minimizer_pos,
                bucket,
                second,
                multiplicity,
            ));
        },
    );
    (written, stats)
}

/// Every superkmer written is paired once, by its packet's block and its place in it, whatever
/// order the blocks came in, with its multiplicity.
#[test]
fn a_stream_pairs_each_superkmer_once() {
    let _guard = crate::deduplicator::tests::memory_fs();
    let folder = folder("stream");
    let packets = 200;
    let finished = write_stream(&folder, packets, None);
    let (counts_given, multiplicity_sum) = (finished.counts_given, finished.multiplicity_sum);
    let expected = expected(packets);
    let (written, stats) = pair_all(finished, |at| expected.contains_key(&at));

    let mut want: Vec<Written> = expected.values().cloned().collect();
    let mut got = written;
    want.sort();
    got.sort();
    assert_eq!(got, want);
    assert_eq!(stats.superkmers_paired, counts_given);
    assert_eq!(stats.counts_read, counts_given);
    assert_eq!(stats.multiplicity_sum, multiplicity_sum);
    assert_eq!(want.len() as u64, counts_given, "written");
    let _ = std::fs::remove_dir_all(&folder);
}

/// A stream that held nothing has no superkmer file, and pairs nothing.
#[test]
fn a_stream_holding_nothing_pairs_nothing() {
    let finished = FinishedStream {
        stream: 3,
        superkmer_file: None,
        counts: Default::default(),
        counts_given: 0,
        multiplicity_sum: 0,
    };
    let (written, stats) = pair_all(finished, |_| false);
    assert!(written.is_empty());
    assert_eq!(stats.superkmers_paired, 0);
}

/// A block whose packet has no counts meets the counts of another packet: refused.
#[test]
#[should_panic(expected = "met packet")]
fn a_block_with_no_counts_is_refused() {
    let _guard = crate::deduplicator::tests::memory_fs();
    let folder = folder("uncounted");
    let packets = 50;
    let uncounted = (10..packets).find(|&packet| held(packet) > 0 && held(packet - 1) > 0);
    let finished = write_stream(&folder, packets, uncounted);
    pair_all(finished, |_| true);
}
