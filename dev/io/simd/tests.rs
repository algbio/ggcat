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

/// Records of one line each, two of them repeated in turn, with a base changed here and
/// there: the LZ copies run across their headers, and break inside their sequences.
fn repeated_records(seed: u64, count: usize, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let bases: Vec<Vec<u8>> = (0..2)
        .map(|_| (0..len).map(|_| b"ACGT"[next(4) as usize]).collect())
        .collect();
    let mut fasta = Vec::new();
    for record in 0..count {
        fasta.extend_from_slice(format!(">kind_{}\n", record % 2).as_bytes());
        let mut sequence = bases[record % 2].clone();
        if next(3) == 0 {
            sequence[next(len as u64) as usize] = b'N';
        }
        fasta.extend_from_slice(&sequence);
        fasta.push(b'\n');
    }
    fasta
}

/// A packet as the tests keep it.
struct Packet {
    lz: Option<LzPacketInfo>,
    /// Each sequence: its stream base, if any, and its bases' codes.
    sequences: Vec<(Option<u64>, Vec<u8>)>,
    destinations: Vec<CopyDestination>,
}

/// The settings of the pipeline with k-mers of 31 bases: sequences split with a copyback of
/// 30 bases, those shorter than 31 left out, and small buffers, for many hand-overs.
fn split_settings(lz_mode: LzMode) -> ParserSettings {
    ParserSettings {
        copyback_size: Some(30),
        min_seqlen: 31,
        bases_capacity: 4096,
        ..settings(lz_mode)
    }
}

/// Every packet `reader` hands out for `path`, with `settings`.
fn packets(
    reader: &mut SimdSequencesReader,
    path: &Path,
    settings: &ParserSettings,
) -> Vec<Packet> {
    let mut packets = Vec::new();
    reader.process_file_extended(
        path,
        settings,
        |buffer| {
            let bases = buffer.bases();
            let stream_bases = buffer.stream_bases();
            packets.push(Packet {
                lz: buffer.lz_packet().cloned(),
                sequences: (buffer.descriptions().iter().enumerate())
                    .map(|(index, description)| {
                        let start = description.bases_start;
                        let codes = (start..start + description.bases_len)
                            .map(|base| (bases[base / 4] >> (2 * (base % 4))) & 3)
                            .collect();
                        (stream_bases.get(index).copied(), codes)
                    })
                    .collect(),
                destinations: buffer.copy_destinations().to_vec(),
            });
            buffer
        },
        false,
    );
    packets
}

/// The bases of a FASTA text's sequence lines, which the base coordinates count.
fn base_string(fasta: &[u8]) -> Vec<u8> {
    (fasta.split(|&byte| byte == b'\n'))
        .filter(|line| !line.starts_with(b">"))
        .flatten()
        .copied()
        .collect()
}

/// Checks the packets of one stream, whose base string is `text`: they are numbered in order,
/// tile its bases and end with one marker; each sequence holds the stream's bases at its
/// coordinate; each skipped copy's record lies in its packet's range, margins included, its
/// margins `margin` or none, and its full copy repeats its full source. Returns the records seen.
fn check_stream(packets: &[&Packet], text: &[u8], margin: usize, at: &str) -> u64 {
    let mut destinations = 0;
    let mut range_end = 0;
    for (index, packet) in packets.iter().enumerate() {
        let lz = packet.lz.as_ref().unwrap();
        let at = format!("{at}, packet {index} {lz:?}");
        assert_eq!(lz.packet, index as u64, "{at}: numbered out of order");
        assert_eq!(
            lz.base_range.start, range_end,
            "{at}: the ranges do not join"
        );
        range_end = lz.base_range.end;
        assert_eq!(
            lz.stream_end,
            index + 1 == packets.len(),
            "{at}: the marker"
        );
        for (sequence, (start, codes)) in packet.sequences.iter().enumerate() {
            let start = start.expect("a tracked sequence with no stream base") as usize;
            let end = start + codes.len();
            assert!(end as u64 <= lz.base_range.end, "{at}, sequence {sequence}");
            assert!(
                (text[start..end].iter().map(|&byte| (byte >> 1) & 3)).eq(codes.iter().copied()),
                "{at}, sequence {sequence}: other bases at {start}"
            );
        }
        for destination in &packet.destinations {
            let at = format!("{at}, {destination:?}");
            let (before, after) = (
                destination.margin_before as usize,
                destination.margin_after as usize,
            );
            assert!(
                [0, margin].contains(&before) && [0, margin].contains(&after),
                "{at}: the margins"
            );
            let start = destination.start_base as usize;
            let source = destination.source_start_base as usize;
            let bases = destination.bases as usize;
            assert!(
                (start - before) as u64 >= lz.base_range.start
                    && (start + bases + after) as u64 <= lz.base_range.end,
                "{at}: the full copy out of its packet"
            );
            assert!(
                text[start - before..start + bases + after]
                    == text[source - before..source + bases + after],
                "{at}: the full copy"
            );
            destinations += 1;
        }
    }
    assert_eq!(range_end, text.len() as u64, "{at}: the tiling's end");
    destinations
}

/// The packets of FASTA streams with counted copies, read with the pipeline's split settings:
/// each stream's packets are checked by [`check_stream`]; a FASTQ member between two FASTA
/// members of one stream gets no packet info, and the FASTA member after it is stamped again;
/// two compressed members of a tar are two streams. Skipping only, no packet is stamped. The
/// 31-mers are those of a read with LZ off, whose buffers carry no packet info and no records.
#[test]
fn counted_streams_come_in_packets_with_exact_copy_records() {
    let directory = directory("packets");
    let (a, c) = (genomes(1, 6, 20_000), genomes(2, 4, 30_000));
    let b = reads(&genomes(3, 3, 20_000));
    let d = genomes_with_runs(4, 4, 20_000);
    let e = repeated_records(5, 60, 3_000);
    let concat = |parts: &[&[u8]]| parts.concat();
    // Each input, and the base strings of its streams, in order.
    let inputs: Vec<(&str, Vec<u8>, Vec<Vec<u8>>)> = vec![
        ("a.fa.xz", xz(&a), vec![base_string(&a)]),
        ("d.fa.xz", xz(&d), vec![base_string(&d)]),
        ("e.fa.xz", xz(&e), vec![base_string(&e)]),
        (
            "abce.tar.xz",
            xz(&tar(&[
                ("a.fa", &a),
                ("b.fq", &b),
                ("c.fa", &c),
                ("e.fa", &e),
            ])),
            vec![concat(&[
                &base_string(&a),
                &base_string(&c),
                &base_string(&e),
            ])],
        ),
        (
            "two.tar",
            tar(&[
                ("c.fa.xz", &xz(&c)),
                ("b.fq.xz", &xz(&b)),
                ("e.fa.xz", &xz(&e)),
            ]),
            vec![base_string(&c), base_string(&e)],
        ),
    ];
    let mut destinations = 0;
    for (name, encoded, texts) in inputs {
        let path = directory.join(name);
        std::fs::write(&path, encoded).unwrap();
        let plain = packets(
            &mut SimdSequencesReader::new(),
            &path,
            &split_settings(LzMode::Off),
        );
        for packet in &plain {
            assert!(packet.lz.is_none(), "{name}: packet info with LZ off");
            assert!(packet.sequences.iter().all(|(start, _)| start.is_none()));
            assert!(packet.destinations.is_empty());
        }
        for lz_mode in [LzMode::SkipOnly, LzMode::SkipAndCount] {
            let name = format!("{name}, {lz_mode:?}");
            let mut reader = SimdSequencesReader::with_copybacks(copybacks());
            let tracked = packets(&mut reader, &path, &split_settings(lz_mode));
            let counted = lz_mode == LzMode::SkipAndCount;
            // Counted, the FASTQ member's packets, and only they, are not stamped.
            let unstamped = tracked.iter().filter(|packet| packet.lz.is_none()).count();
            let has_fastq = name.starts_with("abce.tar.xz") || name.starts_with("two.tar");
            if !counted {
                assert_eq!(unstamped, tracked.len(), "{name}: stamped, skipping only");
            } else {
                assert_eq!(unstamped > 0, has_fastq, "{name}");
                let mut streams: Vec<u64> = (tracked.iter())
                    .filter_map(|packet| packet.lz.as_ref().map(|lz| lz.stream))
                    .collect();
                streams.dedup();
                assert!(streams.is_sorted(), "{name}: streams interleaved");
                assert_eq!(streams.len(), texts.len(), "{name}: the streams");
                for (stream, text) in streams.iter().zip(&texts) {
                    let at = format!("{name}, stream {stream}");
                    let stream_packets: Vec<&Packet> = (tracked.iter())
                        .filter(|packet| packet.lz.as_ref().is_some_and(|lz| lz.stream == *stream))
                        .collect();
                    let margin = split_settings(lz_mode).copy_margin as usize;
                    destinations += check_stream(&stream_packets, text, margin, &at);
                }
            }
            let kmers = |packets: &[Packet]| -> HashSet<Vec<u8>> {
                (packets.iter())
                    .flat_map(|packet| &packet.sequences)
                    .flat_map(|(_, codes)| codes.windows(31).map(<[u8]>::to_vec))
                    .collect()
            };
            assert!(
                kmers(&tracked) == kmers(&plain),
                "{name}: the 31-mers differ"
            );
        }
    }
    assert!(destinations > 1000, "{destinations} copies skipped");
    std::fs::remove_dir_all(directory).unwrap();
}
