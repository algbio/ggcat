use super::*;
use colors::non_colored::NonColoredManager;
use hashbrown::HashMap;
use hashes::cn_seqhash::u128::CanonicalSeqHashFactory;
use io::compressed_read::CompressedRead;

#[cfg(feature = "support_kmer_counters")]
fn build_abundance(first: u64, sum: u64, last: u64) -> SequenceAbundanceType {
    SequenceAbundanceType { first, sum, last }
}

#[test]
fn test_rc_rotation() {
    let k = 31;
    let mut stream = Vec::with_capacity(10000);
    let circular_unitig1 = b"CCTGCATCAGCTAGTATGCATCAGCTACGCCATCGATCGCTAGCATCGCGCCGCATCCTCCGCGCCCGGGTACACCTGCATCAGCTAGTATGCATCAGCTACGC";
    CompressedRead::compress_from_plain(circular_unitig1, |b| stream.extend_from_slice(b));
    println!("STREAM: {:?}", stream);

    let circular_unitig2 = b"ACCCATATTCTGACGGGCTATCGCCCTACGATAAATACCCGGGCGCGGAGGATGCGGCGCGATGCTTCATCTGACGCTCACACCCATATTCTGACGGGCTATCGCCCTACG";
    let stream_start = stream.len();
    CompressedRead::compress_from_plain(circular_unitig2, |b| stream.extend_from_slice(b));
    let circular_unitig1 =
        CompressedRead::new_from_compressed(&stream[..stream_start], circular_unitig1.len());
    let circular_unitig2 =
        CompressedRead::new_from_compressed(&stream[stream_start..], circular_unitig2.len());

    let mut hashmap = HashMap::new();
    let unitigs_hashmap = DashMap::new();

    unitigs_hashmap.insert(
        0,
        (
            CompressedReadIndipendent::from_read_inplace(&circular_unitig1, &stream),
            NonColoredManager,
            SequenceAbundanceType::default(),
        ),
    );
    unitigs_hashmap.insert(
        1,
        (
            CompressedReadIndipendent::from_read_inplace(&circular_unitig2, &stream),
            NonColoredManager,
            SequenceAbundanceType::default(),
        ),
    );

    let mut unitigs = CircularUnionFind::new(1000);
    let overlap_hash_config = CanonicalSeqHashFactory::hash_config(k - 1);

    let u1_index = unitigs.add_unitig(circular_unitig1.bases_count() - (k - 1));
    let u2_index = unitigs.add_unitig(circular_unitig2.bases_count() - (k - 1));

    println!("First sequence: {}", circular_unitig1.to_string());
    for (offset, hash) in CanonicalSeqHashFactory::new(circular_unitig1, overlap_hash_config)
        .iter()
        .enumerate()
    {
        hashmap.insert(hash.to_unextendable(), offset);
    }

    println!("Second sequence: {}", circular_unitig2.to_string());
    for (offset, hash) in CanonicalSeqHashFactory::new(circular_unitig2, overlap_hash_config)
        .iter()
        .enumerate()
    {
        if let Some(offset1) = hashmap.get(&hash.to_unextendable()) {
            let offset2 = offset;
            println!("Found match: {} - {}", offset1, offset2);

            let result = unitigs.union(u1_index, u2_index, *offset1, offset2, true);

            println!(
                "Joined unitig {} => {}",
                result,
                unitigs.mappings[result]
                    .debug_to_string::<CanonicalSeqHashFactory, NonColoredManager>(
                        k,
                        &stream,
                        &unitigs_hashmap
                    )
            );

            break;
        }
    }
}

#[cfg(feature = "support_kmer_counters")]
#[test]
fn rotated_circular_unitig_counts_split_abundance_once() {
    let k = 5;
    let mut stream = Vec::new();
    let sequence = b"AACCGGTTAAC";
    CompressedRead::compress_from_plain(sequence, |b| stream.extend_from_slice(b));
    let read = CompressedRead::new_from_compressed(&stream, sequence.len());

    let unitigs_hashmap = DashMap::new();
    unitigs_hashmap.insert(
        0,
        (
            CompressedReadIndipendent::from_read_inplace(&read, &stream),
            NonColoredManager,
            build_abundance(3, 21, 7),
        ),
    );

    let mut circular_unitig = CircularUnitig::new();
    circular_unitig.base_children.push(CircularUnitigPart {
        orig_index: 0,
        start_pos: 0,
        length: sequence.len() - (k - 1),
        rc: false,
    });

    circular_unitig.rotate_with_rc(0, 3, false);
    assert_eq!(
        circular_unitig
            .base_children
            .iter()
            .filter(|part| part.orig_index == 0)
            .count(),
        2
    );

    let mut writer = AlignedDynamicCompressedRead::new();
    let dummy_buffer =
        color_types::PartialUnitigsColorStructure::<NonColoredManager>::new_temp_buffer();
    let mut colors_buffer =
        color_types::PartialUnitigsColorStructure::<NonColoredManager>::new_temp_buffer();
    let mut abundance = SequenceAbundanceType::default();

    circular_unitig.write_packed::<CanonicalSeqHashFactory, NonColoredManager>(
        &stream,
        &unitigs_hashmap,
        &mut writer,
        &dummy_buffer,
        &mut colors_buffer,
        k,
        true,
        &mut abundance,
    );

    assert_eq!(abundance.sum, 21);
}
