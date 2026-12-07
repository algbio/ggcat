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

/// What a paired superkmer is written as: its bases, flags and minimizer position, its bucket
/// and second bucket, and its multiplicity.
type Written = (String, u8, u16, u16, u8, u64);

/// Writes `packets` packets of the test stream, their blocks in a scattered order, with shards of
/// `shard_packets` packets: the stream's file.
fn write_stream(folder: &Path, packets: u64, shard_packets: u32) -> FinishedStreamFiles {
    let serializer = Serializer::new(K);
    let file = SuperkmerFileWriter::new(folder, 3, shard_packets);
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
    FinishedStreamFiles {
        stream: 3,
        superkmer_file: file.close_file(),
        packets_per_shard: shard_packets,
    }
}

/// What the test stream's superkmers should be written as.
fn expected(packets: u64) -> FxHashMap<(u64, u32), Written> {
    let mut expected = FxHashMap::default();
    for packet in 0..packets {
        for local in 0..held(packet) {
            let superkmer = superkmer(packet, local);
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
                    PLACEHOLDER_MULTIPLICITY,
                ),
            );
        }
    }
    expected
}

/// Pairs every job of `files`: what each superkmer was written as; `expected_at` says whether
/// a superkmer, by packet and local index, should be.
fn pair_all(
    files: &FinishedStreamFiles,
    expected_at: impl Fn((u64, u32)) -> bool,
) -> (Vec<Written>, PairingJobStats, usize) {
    let serializer = Serializer::new(K);
    let mut scratch = PairingScratch::default();
    let mut written = Vec::new();
    let mut total = PairingJobStats::default();
    let jobs = split_into_pairing_jobs(files, false);
    let job_count = jobs.len();
    for job in jobs {
        assert_eq!(job.stream, 3);
        let stats = pair_shard(
            job,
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
        total.superkmers_paired += stats.superkmers_paired;
        total.multiplicity_sum += stats.multiplicity_sum;
    }
    (written, total, job_count)
}

/// Every superkmer written is paired once, by its packet's block and its place in it, whatever
/// order the blocks came in, with the placeholder multiplicity; one job per shard holding any
/// packet.
#[test]
fn shards_pair_each_superkmer_once() {
    let _guard = crate::deduplicator::tests::memory_fs();
    let folder = folder("shards");
    let packets = 200;
    let files = write_stream(&folder, packets, 16);
    let expected = expected(packets);
    let (written, stats, jobs) = pair_all(&files, |at| expected.contains_key(&at));
    assert_eq!(jobs, 13);

    let mut want: Vec<Written> = expected.values().cloned().collect();
    let mut got = written;
    want.sort();
    got.sort();
    assert_eq!(got, want);
    assert_eq!(stats.superkmers_paired, want.len() as u64);
    assert_eq!(
        stats.multiplicity_sum,
        want.len() as u64 * PLACEHOLDER_MULTIPLICITY
    );
    let _ = std::fs::remove_dir_all(&folder);
}

/// A stream that held nothing has no file and no job.
#[test]
fn a_stream_holding_nothing_has_no_job() {
    let files = FinishedStreamFiles {
        stream: 3,
        superkmer_file: None,
        packets_per_shard: 16,
    };
    assert!(split_into_pairing_jobs(&files, false).is_empty());
}
