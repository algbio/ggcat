use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use colors::non_colored::NonColoredManager;
use io::{
    compressed_read::CompressedReadIndipendent,
    concurrent::temp_reads::extra_data::SequenceExtraDataTempBufferManagement,
    concurrent_filewriter::ConcurrentFileWriter,
};

use super::IndirectSequencesJoiner;
#[cfg(feature = "support_kmer_counters")]
use io::partial_unitigs_extra_data::SequenceAbundance;
use io::partial_unitigs_extra_data::{PartialUnitigExtraData, PartialUnitigMode};

fn inline_extra_with_multiplicity(multiplicity: u64) -> PartialUnitigExtraData<NonColoredManager> {
    PartialUnitigExtraData {
        colors: NonColoredManager,
        mode: PartialUnitigMode::Inline,
        #[cfg(feature = "support_kmer_counters")]
        counters: SequenceAbundance {
            first: multiplicity,
            sum: multiplicity,
            last: multiplicity,
        },
    }
}

fn inline_extra() -> PartialUnitigExtraData<NonColoredManager> {
    inline_extra_with_multiplicity(1)
}

fn new_temp_path(prefix: &str) -> PathBuf {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time should be after unix epoch")
        .as_nanos();
    std::env::temp_dir().join(format!("{prefix}_{}_{}.bin", std::process::id(), now))
}

fn append_plain(
    joiner: &mut IndirectSequencesJoiner<NonColoredManager>,
    seq: &str,
    overlap: usize,
    is_rc: bool,
) {
    let mut storage = Vec::new();
    let read = CompressedReadIndipendent::from_plain(seq.as_bytes(), &mut storage);
    let extra = inline_extra();
    let extra_buffer = <PartialUnitigExtraData<NonColoredManager>>::new_temp_buffer();
    joiner.append_sequence(
        read.as_reference(&storage),
        &extra,
        overlap,
        is_rc,
        &extra_buffer,
        None,
    );
}

#[cfg(feature = "support_kmer_counters")]
fn append_plain_with_multiplicity(
    joiner: &mut IndirectSequencesJoiner<NonColoredManager>,
    seq: &str,
    overlap: usize,
    is_rc: bool,
    multiplicity: u64,
) {
    let mut storage = Vec::new();
    let read = CompressedReadIndipendent::from_plain(seq.as_bytes(), &mut storage);
    let mut extra = inline_extra_with_multiplicity(multiplicity);
    extra.counters.sum = multiplicity * (seq.len() - joiner.k + 1) as u64;
    let extra_buffer = <PartialUnitigExtraData<NonColoredManager>>::new_temp_buffer();
    joiner.append_sequence(
        read.as_reference(&storage),
        &extra,
        overlap,
        is_rc,
        &extra_buffer,
        None,
    );
}

#[test]
fn inline_join_various_lengths_forward() {
    let k = 5;
    let cases = [
        ("AAACCCCTA", "CCCTAT", "AAACCCCTAT"),
        ("GATTACAGT", "ACAGTTTGGGA", "GATTACAGTTTGGGA"),
        ("TGCATGCATGCA", "ATGCATTT", "TGCATGCATGCATTT"),
    ];

    for (left, right, expected) in cases {
        let temp_path = new_temp_path("joiner_inline_forward");
        let writer = ConcurrentFileWriter::create(&temp_path).unwrap();
        let mut joiner = IndirectSequencesJoiner::<NonColoredManager>::new(k, writer.clone());

        append_plain(&mut joiner, left, 0, false);
        append_plain(&mut joiner, right, k, false);

        let joined = joiner.get_sequence();

        assert_eq!(joined.sequence.to_string(), expected);
        assert!(matches!(joined.extra.mode, PartialUnitigMode::Inline));
        assert!(joined.extra_buffer.1.is_empty());
        assert_eq!(writer.file().metadata().unwrap().len(), 0);

        fs::remove_file(&temp_path).unwrap();
    }
}

#[test]
fn inline_join_reverse_complement() {
    let k = 4;
    let temp_path = new_temp_path("joiner_inline_rc");
    let writer = ConcurrentFileWriter::create(&temp_path).unwrap();
    let mut joiner = IndirectSequencesJoiner::<NonColoredManager>::new(k, writer.clone());

    // Right sequence shares one k-mer with left only when used in reverse complement.
    append_plain(&mut joiner, "AACCTTTT", 0, false);
    append_plain(&mut joiner, "CGTAAAAA", k, true);

    let joined = joiner.get_sequence();

    assert_eq!(joined.sequence.to_string(), "AACCTTTTTACG");
    assert!(matches!(joined.extra.mode, PartialUnitigMode::Inline));
    assert!(joined.extra_buffer.1.is_empty());
    assert_eq!(writer.file().metadata().unwrap().len(), 0);

    fs::remove_file(&temp_path).unwrap();
}

#[cfg(feature = "support_kmer_counters")]
#[test]
fn abundance_keeps_all_kmers_for_k_minus_one_overlap() {
    let k = 5;
    let temp_path = new_temp_path("joiner_abundance_k_minus_one_overlap");
    let writer = ConcurrentFileWriter::create(&temp_path).unwrap();
    let mut joiner = IndirectSequencesJoiner::<NonColoredManager>::new(k, writer.clone());

    append_plain_with_multiplicity(&mut joiner, "AACCTGGA", 0, false, 2);
    append_plain_with_multiplicity(&mut joiner, "TGGAACCC", k - 1, false, 5);

    let joined = joiner.get_sequence();

    assert_eq!(joined.sequence.to_string(), "AACCTGGAACCC");
    assert_eq!(joined.extra.counters.first, 2);
    assert_eq!(joined.extra.counters.last, 5);
    assert_eq!(joined.extra.counters.sum, 28);

    fs::remove_file(&temp_path).unwrap();
}

#[cfg(feature = "support_kmer_counters")]
#[test]
fn abundance_drops_one_kmer_for_exact_k_overlap() {
    let k = 5;
    let temp_path = new_temp_path("joiner_abundance_k_overlap");
    let writer = ConcurrentFileWriter::create(&temp_path).unwrap();
    let mut joiner = IndirectSequencesJoiner::<NonColoredManager>::new(k, writer.clone());

    append_plain_with_multiplicity(&mut joiner, "AAACCCCTA", 0, false, 2);
    append_plain_with_multiplicity(&mut joiner, "CCCTAT", k, false, 5);

    let joined = joiner.get_sequence();

    assert_eq!(joined.sequence.to_string(), "AAACCCCTAT");
    assert_eq!(joined.extra.counters.first, 2);
    assert_eq!(joined.extra.counters.last, 5);
    assert_eq!(joined.extra.counters.sum, 15);

    fs::remove_file(&temp_path).unwrap();
}

/// A cycle joined from two pieces, each starting with the k-mer the other ends with, holds its
/// closing k-mer at both ends: dropping it leaves every k-mer of the cycle counted once.
#[cfg(feature = "support_kmer_counters")]
#[test]
fn a_closed_cycle_counts_its_closing_kmer_once() {
    let k = 5;
    let temp_path = new_temp_path("joiner_abundance_cycle");
    let writer = ConcurrentFileWriter::create(&temp_path).unwrap();
    let mut joiner = IndirectSequencesJoiner::<NonColoredManager>::new(k, writer.clone());

    // The cycle ACGTTGCA: k-mers ACGTT CGTTG GTTGC TTGCA TGCAA GCAAC CAACG AACGT, the first
    // piece holding the first five with count 3, the second the last four, sharing TGCAA
    // with the first and ending with ACGTT, the closing k-mer, with count 3 as well.
    append_plain_with_multiplicity(&mut joiner, "ACGTTGCAA", 0, false, 3);
    append_plain_with_multiplicity(&mut joiner, "TGCAACGTT", k, false, 3);
    let joined = joiner.get_sequence();
    assert_eq!(joined.sequence.to_string(), "ACGTTGCAACGTT");
    // 9 k-mer occurrences, the closing one twice.
    assert_eq!(joined.extra.counters.sum, 27);

    let mut extra = joined.extra.clone();
    let mut colors_buffer = <PartialUnitigExtraData<NonColoredManager>>::new_temp_buffer();
    super::drop_closing_kmer::<NonColoredManager>(&mut extra, &mut colors_buffer.0);
    // 8 k-mers, 3 each.
    assert_eq!(extra.counters.sum, 24);

    fs::remove_file(&temp_path).unwrap();
}
