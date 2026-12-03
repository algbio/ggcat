use super::*;
use std::collections::HashSet;
use std::io::Write;

/// The settings of the reader with k-mers of 31 bases, which keep no headers, so no header
/// marks.
fn settings(lz_mode: LzMode) -> ParserSettings {
    ParserSettings {
        keep_ident: false,
        copyback_size: None,
        min_seqlen: 1,
        record_indices: false,
        bases_capacity: DEFAULT_BASES_CAPACITY,
        ident_capacity: DEFAULT_IDENT_CAPACITY,
        lz_mode,
        copybacks_min_len: 16,
        copy_margin: lz_mode.copy_margin(31, 15),
    }
}

fn copybacks() -> CopybacksSettings {
    CopybacksSettings {
        min_len: 16,
        hard_min_len: 8,
        min_compression_ratio: 0.0,
        accepts_file: is_fasta,
    }
}

/// `count` near-identical genomes of `len` bases, wrapped at 80 columns: long copies a
/// genome apart, across records and lines.
fn genomes(seed: u64, count: usize, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let base: Vec<u8> = (0..len).map(|_| b"ACGT"[next(4) as usize]).collect();
    let mut fasta = Vec::new();
    for genome in 0..count {
        fasta.extend_from_slice(format!(">genome_{seed}_{genome}\n").as_bytes());
        let sequence: Vec<u8> = (base.iter())
            .map(|&base| {
                if next(500) == 0 {
                    b"ACGTN"[next(5) as usize]
                } else {
                    base
                }
            })
            .collect();
        for line in sequence.chunks(80) {
            fasta.extend_from_slice(line);
            fasta.push(b'\n');
        }
    }
    fasta
}

/// `genomes` with long runs of `A` and of `N` in their sequences, which LZ matches
/// overlapping their own output repeat: lz_copyback drops them, as their offset is shorter
/// than its threshold.
fn genomes_with_runs(seed: u64, count: usize, len: usize) -> Vec<u8> {
    let mut fasta = Vec::new();
    for (index, line) in genomes(seed, count, len)
        .split_inclusive(|&byte| byte == b'\n')
        .enumerate()
    {
        fasta.extend_from_slice(line);
        if index % 50 == 25 && !line.starts_with(b">") {
            let run = if index % 100 == 25 { b'A' } else { b'N' };
            fasta.extend(std::iter::repeat_n(run, 3000 + 7 * index));
            fasta.push(b'\n');
        }
    }
    fasta
}

/// FASTQ reads cut out of `fasta`'s sequence lines.
fn reads(fasta: &[u8]) -> Vec<u8> {
    let mut fastq = Vec::new();
    for (index, line) in fasta.split(|&byte| byte == b'\n').enumerate() {
        if line.len() == 80 {
            fastq.extend_from_slice(format!("@read_{index}\n").as_bytes());
            fastq.extend_from_slice(line);
            fastq.extend_from_slice(b"\n+\n");
            fastq.extend_from_slice(&[b'I'; 80]);
            fastq.push(b'\n');
        }
    }
    fastq
}

fn xz(data: &[u8]) -> Vec<u8> {
    let mut encoder = liblzma::write::XzEncoder::new(Vec::new(), 6);
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn tar(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in members {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        builder.append_data(&mut header, name, *data).unwrap();
    }
    builder.into_inner().unwrap()
}

/// Every buffer `reader` hands out for `path`, in LZ mode `lz_mode`: its sequences, headers
/// and packed bases.
fn buffers(
    reader: &mut SimdSequencesReader,
    path: &Path,
    lz_mode: LzMode,
) -> Vec<(Vec<SequenceDescription>, Vec<u8>, Vec<u8>)> {
    let mut buffers = Vec::new();
    reader.process_file_extended(
        path,
        &settings(lz_mode),
        |buffer| {
            buffers.push((
                buffer.descriptions().to_vec(),
                buffer.ident().to_vec(),
                buffer.bases().to_vec(),
            ));
            buffer
        },
        false,
    );
    buffers
}

/// The k-mers of `k` bases of the sequences of `buffers`, each as its bases' codes.
fn kmers(buffers: &[(Vec<SequenceDescription>, Vec<u8>, Vec<u8>)], k: usize) -> HashSet<Vec<u8>> {
    let mut kmers = HashSet::new();
    for (descriptions, _, bases) in buffers {
        for description in descriptions {
            let start = description.bases_start;
            let codes: Vec<u8> = (start..start + description.bases_len)
                .map(|base| (bases[base / 4] >> (2 * (base % 4))) & 3)
                .collect();
            kmers.extend(codes.windows(k).map(<[u8]>::to_vec));
        }
    }
    kmers
}

fn directory(test: &str) -> std::path::PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-simd-copybacks-{test}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

/// With copybacks the 31-mers are the same, and fewer bases are read: the copies of the FASTA
/// files are skipped, those of the FASTQ files not at all.
#[test]
fn copies_are_skipped_in_fasta_only() {
    let directory = directory("follow");
    let (a, c) = (genomes(1, 6, 20_000), genomes(2, 4, 30_000));
    let b = reads(&genomes(3, 3, 20_000));
    let d = genomes_with_runs(4, 4, 20_000);
    let inputs = [
        ("a.fa.xz", xz(&a), true),
        ("a.fa.gz", gzip(&a), true),
        ("d.fa.xz", xz(&d), true),
        ("b.fq.xz", xz(&b), false),
        (
            "abc.tar.xz",
            xz(&tar(&[("a.fa", &a), ("b.fq", &b), ("c.fa", &c)])),
            true,
        ),
    ];
    for (name, encoded, has_fasta) in inputs {
        let path = directory.join(name);
        std::fs::write(&path, encoded).unwrap();
        let plain = buffers(&mut SimdSequencesReader::new(), &path, LzMode::Off);
        let mut reader = SimdSequencesReader::with_copybacks(copybacks());
        let skipped = buffers(&mut reader, &path, LzMode::SkipOnly);
        assert!(
            kmers(&skipped, 31) == kmers(&plain, 31),
            "{name}: the 31-mers differ"
        );
        // The copies' skips leave fewer bases to read, in FASTA only.
        let bases_of = |buffers: &[(Vec<SequenceDescription>, Vec<u8>, Vec<u8>)]| -> usize {
            (buffers.iter())
                .flat_map(|(descriptions, ..)| descriptions)
                .map(|description| description.bases_len)
                .sum()
        };
        let (read, all) = (bases_of(&skipped), bases_of(&plain));
        assert_eq!(read < all, has_fasta, "{name}: {read} of {all} bases read");
    }
    std::fs::remove_dir_all(directory).unwrap();
}
