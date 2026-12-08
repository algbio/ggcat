//! The k-mer counts of circular unitigs (`KC:i`, with `--features kmer-counters`): each input
//! record is a cycle written `multiplicity` times around, closed by its next `k - 1` bases, so
//! that each of its k-mers occurs exactly `multiplicity` times. Each must come out as one
//! circular unitig counting each k-mer once: the cycles of random bases have k-mers in many
//! buckets, and are closed by the joining phase; the short tandem repeat's are all in the
//! duplicates bucket, and are closed by the merge.

#![cfg(feature = "kmer-counters")]

use ggcat_api::{ExtraElaboration, GGCATConfig, GGCATInstance, GeneralSequenceBlockData};
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;

const K: usize = 31;

fn random(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound.max(1)
    }
}

fn reverse_complement(bases: &[u8]) -> Vec<u8> {
    (bases.iter().rev())
        .map(|&base| match base {
            b'A' => b'T',
            b'C' => b'G',
            b'G' => b'C',
            _ => b'A',
        })
        .collect()
}

/// The canonical k-mers of `cycle`, read around it.
fn cycle_kmers(cycle: &[u8]) -> Vec<Vec<u8>> {
    let around: Vec<u8> = (cycle.iter().chain(cycle.iter().cycle().take(K - 1)))
        .copied()
        .collect();
    (around.windows(K))
        .map(|kmer| kmer.to_vec().min(reverse_complement(kmer)))
        .collect()
}

#[test]
fn circular_unitigs_count_each_kmer_once() {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("circular_counters");
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let instance = GGCATInstance::create(GGCATConfig {
        temp_dir: Some(directory.join("temp")),
        memory: 1.0,
        prefer_memory: true,
        total_threads_count: 4,
        intermediate_compression_level: None,
        stats_file: None,
        messages_callback: Some(|_, _| {}),
    })
    .unwrap();

    // Each cycle and how many times around it is written.
    let mut next = random(17);
    let mut cycles: Vec<(Vec<u8>, u64)> = [(60, 2), (200, 2), (200, 3), (1000, 2), (3000, 4)]
        .into_iter()
        .map(|(len, times)| {
            let cycle = (0..len).map(|_| b"ACGT"[next(4) as usize]).collect();
            (cycle, times)
        })
        .collect();
    // A tandem repeat of period 9, whose k-mers' minimizers are all duplicated.
    cycles.push((b"AGCGCCTGC".to_vec(), 2));

    let input = directory.join("cycles.fa");
    let mut fasta = Vec::new();
    for (index, (cycle, times)) in cycles.iter().enumerate() {
        writeln!(fasta, ">cycle_{index}").unwrap();
        for _ in 0..*times {
            fasta.extend_from_slice(cycle);
        }
        // Its first k - 1 bases, around it if it is shorter.
        fasta.extend(cycle.iter().cycle().take(K - 1));
        fasta.push(b'\n');
    }
    std::fs::write(&input, fasta).unwrap();

    let output = directory.join("unitigs.fa");
    instance
        .build_graph(
            vec![GeneralSequenceBlockData::FILE((input, None))],
            output.clone(),
            None,
            K,
            4,
            false,
            None,
            false,
            2,
            ExtraElaboration::None,
            None,
        )
        .unwrap();

    // Each unitig's length and KC:i, by each of its canonical k-mers.
    let text = std::fs::read_to_string(&output).unwrap();
    let mut by_kmer = HashMap::new();
    let mut lines = text.lines();
    while let Some(header) = lines.next() {
        let bases = lines.next().unwrap().as_bytes();
        let count: u64 = (header.split_whitespace())
            .find_map(|field| field.strip_prefix("KC:i:"))
            .expect("a unitig without KC:i")
            .parse()
            .unwrap();
        for kmer in bases.windows(K) {
            by_kmer.insert(
                kmer.to_vec().min(reverse_complement(kmer)),
                (header.to_string(), bases.len(), count),
            );
        }
    }
    for (index, (cycle, times)) in cycles.iter().enumerate() {
        let kmers = cycle_kmers(cycle);
        let unitig = &by_kmer[&kmers[0]];
        assert!(
            kmers.iter().all(|kmer| by_kmer.get(kmer) == Some(unitig)),
            "cycle {index}: its k-mers in more than one unitig"
        );
        assert_eq!(
            (unitig.1, unitig.2),
            (cycle.len() + K - 1, cycle.len() as u64 * times),
            "cycle {index} of {} bases, {times} times around: {}",
            cycle.len(),
            unitig.0
        );
    }
    std::fs::remove_dir_all(&directory).unwrap();
}
