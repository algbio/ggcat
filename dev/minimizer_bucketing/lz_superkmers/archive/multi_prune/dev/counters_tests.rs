use super::*;
use parallel_processor::buckets::readers::binary_reader::ChunkedBinaryReaderIndex;
use parallel_processor::memory_fs::RemoveFileMode;
use rustc_hash::FxHashMap;
use std::sync::atomic::{AtomicU64, Ordering};

fn folder() -> PathBuf {
    static RUN: AtomicU64 = AtomicU64::new(0);
    let folder = std::env::temp_dir().join(format!(
        "ggcat-lz-counters-{}-{}",
        std::process::id(),
        RUN.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// Every pair of the count file at `path`, by (packet, local index), with the sections read.
fn read_back(
    path: &Path,
) -> (
    FxHashMap<(u64, u32), SuperkmerMultiplicity>,
    Vec<CountSectionHeader>,
) {
    let mut pairs = FxHashMap::default();
    let mut sections = Vec::new();
    let mut bytes = Vec::new();
    let index = ChunkedBinaryReaderIndex::from_file(path, RemoveFileMode::Remove { remove_fs: true });
    let format: CountFileFormat = index.get_data_format_info();
    for block in index.into_chunks() {
        let Some(section) = block.get_extra_data::<CountSectionHeader>() else {
            continue;
        };
        sections.push(section);
        let shard_packets = format.packets_per_shard;
        decode_count_section(
            block,
            section,
            shard_packets,
            &mut bytes,
            |offset, local, count| {
                let packet = (section.shard * shard_packets + offset) as u64;
                assert!(
                    pairs.insert((packet, local), count).is_none(),
                    "{packet}, {local} of {section:?} counted twice"
                );
            },
        );
    }
    (pairs, sections)
}

/// The count of (packet, local) in the scattered stream of the tests: a multiplicity, some
/// large.
fn scattered_count(packet: u64, local: u32) -> SuperkmerMultiplicity {
    let mix = packet as u32 * 31 + local;
    match mix % 11 {
        0 => SuperkmerMultiplicity(1 << 20 | mix),
        _ => SuperkmerMultiplicity(mix % 97 + 1),
    }
}

/// `count` superkmers: three per packet, scattered over the packets.
fn scattered(count: u64) -> impl Iterator<Item = (u64, u32)> {
    let scatter = move |i: u64| i * 7919 % count;
    (0..count).map(move |i| (scatter(i) / 3, (scatter(i) % 3) as u32))
}

/// A batch is written one section per shard it holds, sorted if it holds more than one, as it
/// comes if one, backwards included; each pair read back once, with its count, special or not.
#[test]
fn counts_come_back_by_shard() {
    let _guard = crate::deduplicator::tests::memory_fs();
    let folder = folder();

    // Three superkmers in each of 3,000 packets, scattered over three shards.
    let mut counters = StreamCountWriter::new(&folder, 7, 1024).with_counts_per_write(2048);
    let count = 9000;
    for (packet, local) in scattered(count) {
        counters.push_count((packet, local), scattered_count(packet, local));
    }
    let path = counters.flush_and_close_file().expect("a count file");
    assert_eq!(counters.count_totals().0, count);
    let (pairs, sections) = read_back(&path);
    assert_eq!(pairs.len(), count as usize);
    for (packet, local) in scattered(count) {
        assert_eq!(
            pairs[&(packet, local)],
            scattered_count(packet, local),
            "packet {packet}, local {local}"
        );
    }
    // A full buffer of scattered packets spans the three shards: a section per shard.
    assert!(sections.len() > 3 && sections.iter().all(|section| section.shard <= 2));

    // Five superkmers in each of 1,000 packets, backwards, one shard: two full batches and the
    // rest.
    let mut counters = StreamCountWriter::new(&folder, 8, 1024).with_counts_per_write(2048);
    for packet in (0..1000u64).rev() {
        for local in (0..5u32).rev() {
            counters.push_count(
                (packet, local),
                SuperkmerMultiplicity(1 + (packet as u32 + local) % 3),
            );
        }
    }
    let (pairs, sections) = read_back(&counters.flush_and_close_file().expect("a count file"));
    for packet in 0..1000u64 {
        for local in 0..5u32 {
            let count = SuperkmerMultiplicity(1 + (packet as u32 + local) % 3);
            assert_eq!(pairs[&(packet, local)], count);
        }
    }
    let of_8: Vec<u32> = sections.iter().map(|section| section.pair_count).collect();
    assert_eq!(of_8, [2048, 2048, 904]);
    let _ = std::fs::remove_dir_all(&folder);
}

/// Small shards: a batch of consecutive packets, backwards, crossing shard edges, gives one
/// section per shard it reaches; a stream given no count has no count file.
#[test]
fn small_shards_split_each_batch() {
    let _guard = crate::deduplicator::tests::memory_fs();
    let folder = folder();
    let mut counters = StreamCountWriter::new(&folder, 4, 128).with_counts_per_write(1000);
    let mut expected = FxHashMap::default();
    // 4,000 pairs over packets 0..2,000, 16 shards, backwards as the queue gives them.
    for packet in (0..2000u64).rev() {
        for local in (0..2u32).rev() {
            let count = scattered_count(packet, local);
            counters.push_count((packet, local), count);
            expected.insert((packet, local), count);
        }
    }
    let (pairs, sections) = read_back(&counters.flush_and_close_file().expect("a count file"));
    assert_eq!(pairs, expected);
    // Four batches of 500 packets each, from the last: 1,999-1,500 reaches shards 11-15,
    // 1,499-1,000 shards 7-11, 999-500 shards 3-7, 499-0 shards 0-3.
    assert_eq!(sections.len(), 5 + 5 + 5 + 4, "{sections:?}");
    for section in &sections {
        assert!(section.shard < 16);
    }

    let mut nothing = StreamCountWriter::new(&folder, 5, 128);
    assert!(nothing.flush_and_close_file().is_none());
    let _ = std::fs::remove_dir_all(&folder);
}
