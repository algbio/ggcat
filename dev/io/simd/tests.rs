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
        packet_lane_count: 0,
        lz_stream_limits: crate::simd::LzStreamLimits::unlimited(),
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
    /// Each sequence: its first base in the buffer, and its length.
    bounds: Vec<(usize, usize)>,
    destinations: Vec<CopyDestination>,
    lane_starts: Vec<usize>,
    sources: Vec<std::ops::Range<u64>>,
    input_bases: u64,
}

/// The input bases the buffers of `packets` count, in all.
fn input_bases(packets: &[Packet]) -> u64 {
    packets.iter().map(|packet| packet.input_bases).sum()
}

/// The bases of the reads of a FASTQ text: the bytes of its sequence lines.
fn fastq_bases(fastq: &[u8]) -> u64 {
    (fastq.split(|&byte| byte == b'\n'))
        .skip(1)
        .step_by(4)
        .map(|line| line.len() as u64)
        .sum()
}

/// The lanes of the SIMD finder, as the split settings place them on counted packets.
const LANES: usize = 8;

/// The settings of the pipeline with k-mers of 31 bases: sequences split with a copyback of
/// 30 bases, those shorter than 31 left out, and small buffers, for many hand-overs.
fn split_settings(lz_mode: LzMode) -> ParserSettings {
    ParserSettings {
        copyback_size: Some(30),
        min_seqlen: 31,
        bases_capacity: 4096,
        packet_lane_count: LANES,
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
                bounds: (buffer.descriptions().iter())
                    .map(|description| (description.bases_start, description.bases_len))
                    .collect(),
                destinations: buffer.copy_destinations().to_vec(),
                lane_starts: buffer.lane_starts_in_buffer().to_vec(),
                sources: buffer.source_base_ranges().to_vec(),
                input_bases: buffer.input_bases(),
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

/// Checks the lanes a counted packet places (see `SequenceBuffer::lane_starts_in_buffer`): one per
/// lane, the first at its first sequence, never decreasing, each one at the even split or moved off
/// the margins: never inside the first `2 margin` bases of a sequence starting at a skip with a
/// margin after it, nor inside the last `2 margin` of one ending at a skip with a margin before it.
/// Returns how many were moved off a margin.
fn check_lanes(packet: &Packet, margin: usize, at: &str) -> usize {
    let (bounds, starts) = (&packet.bounds, &packet.lane_starts);
    let (Some(&(first, _)), Some(&(last, last_len))) = (bounds.first(), bounds.last()) else {
        assert!(starts.is_empty(), "{at}: lanes with no sequence");
        return 0;
    };
    let end = last + last_len;
    assert_eq!(starts.len(), LANES, "{at}: lane starts {starts:?}");
    assert_eq!(starts[0], first, "{at}: lane starts {starts:?}");
    assert!(starts.is_sorted(), "{at}: lane starts {starts:?}");
    let (stride, guard) = ((end - first).div_ceil(LANES), 2 * margin);
    // The copy whose margin's guard holds base `base`, strictly inside a sequence.
    let in_guard = |base: usize| -> Option<&CopyDestination> {
        let index = (bounds.iter()).position(|&(from, len)| from < base && base < from + len)?;
        let (from, len) = bounds[index];
        let stream_first = packet.sequences[index].0.unwrap();
        let offset = base - from;
        (packet.destinations.iter()).find(|copy| {
            (copy.margin_before > 0
                && copy.start_base == stream_first + len as u64
                && len - offset <= guard)
                || (copy.margin_after > 0
                    && copy.start_base + copy.bases as u64 == stream_first
                    && offset < guard)
        })
    };
    let mut moved = 0;
    for (lane, &start) in starts.iter().enumerate().skip(1) {
        let ideal = (first + lane * stride).min(end);
        // Across a margin's guard at most.
        assert!(
            start.abs_diff(ideal) <= guard || start == starts[lane - 1],
            "{at}: lane {lane} at {start}, from {ideal}"
        );
        if let Some(copy) = in_guard(start) {
            panic!("{at}: lane {lane} at {start}, by the margin of {copy:?}");
        }
        moved += in_guard(ideal).is_some() as usize;
    }
    moved
}

/// Checks the source ranges of a stream's packets (see `SequenceBuffer::source_base_ranges`): each
/// packet's in order, not overlapping, never touching; and the full source of each skipped copy,
/// as far as it overlaps the bases of a packet's sequences, inside one range of that packet (the
/// superkmers a copy counts through lie there). Returns the bases the ranges cover over the
/// packets' sequences and those of the stream.
fn check_sources(packets: &[&Packet], at: &str) -> (u64, u64) {
    let mut covered = 0;
    let mut sequence_bases = 0;
    for (index, packet) in packets.iter().enumerate() {
        let at = format!("{at}, packet {index}");
        for pair in packet.sources.windows(2) {
            assert!(pair[0].end < pair[1].start, "{at}: source ranges {pair:?}");
        }
        assert!(
            packet.sources.iter().all(|range| range.start < range.end),
            "{at}: an empty source range"
        );
        for (start, codes) in &packet.sequences {
            let (start, end) = (start.unwrap(), start.unwrap() + codes.len() as u64);
            sequence_bases += end - start;
            covered += (packet.sources.iter())
                .map(|range| range.end.min(end).saturating_sub(range.start.max(start)))
                .sum::<u64>();
        }
    }
    for packet in packets {
        for copy in &packet.destinations {
            let source = copy.source_start_base - copy.margin_before as u64
                ..copy.source_start_base + (copy.bases + copy.margin_after) as u64;
            for (index, holder) in packets.iter().enumerate() {
                for (start, codes) in &holder.sequences {
                    let (start, end) = (start.unwrap(), start.unwrap() + codes.len() as u64);
                    let (from, to) = (source.start.max(start), source.end.min(end));
                    if from >= to {
                        continue;
                    }
                    assert!(
                        (holder.sources.iter()).any(|range| range.start <= from && to <= range.end),
                        "{at}: the source {source:?} of {copy:?}, over [{from}, {to}) in packet \
                         {index}, not inside one of its source ranges {:?}",
                        holder.sources
                    );
                }
            }
        }
    }
    (covered, sequence_bases)
}

/// Checks the packets of one stream, whose base string is `text`: they are numbered in order,
/// tile its bases and end with one marker; each sequence holds the stream's bases at its
/// coordinate; each skipped copy's record lies in its packet's range, margins included, its
/// margins `margin` or none, and its full copy repeats its full source; its lanes are placed off
/// the margins ([`check_lanes`]). Returns the records seen and the lanes moved.
fn check_stream(packets: &[&Packet], text: &[u8], margin: usize, at: &str) -> (u64, usize) {
    let (mut destinations, mut moved) = (0, 0);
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
        moved += check_lanes(packet, margin, &at);
    }
    assert_eq!(range_end, text.len() as u64, "{at}: the tiling's end");
    (destinations, moved)
}

/// The packets of FASTA streams with counted copies, read with the pipeline's split settings:
/// each stream's packets are checked by [`check_stream`]; a FASTQ member between two FASTA
/// members of one stream gets no packet info, and the FASTA member after it is stamped again;
/// two compressed members of a tar are two streams, and each packet places its lanes off the
/// copies' margins. Skipping only, no packet is stamped. The
/// 31-mers are those of a read with LZ off, whose buffers carry no packet info and no records.
/// In every mode the buffers count each base of the input once, the N runs, the sequences left
/// out, the skipped copies and the FASTQ reads included.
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
    let (mut destinations, mut lanes_moved) = (0, 0);
    let (mut sources_covered, mut sources_bases) = (0, 0);
    for (name, encoded, texts) in inputs {
        let path = directory.join(name);
        std::fs::write(&path, encoded).unwrap();
        let plain = packets(
            &mut SimdSequencesReader::new(),
            &path,
            &split_settings(LzMode::Off),
        );
        let with_fastq = ["abce.tar.xz", "two.tar"].contains(&name);
        let bases = texts.iter().map(|text| text.len() as u64).sum::<u64>()
            + with_fastq as u64 * fastq_bases(&b);
        assert_eq!(input_bases(&plain), bases, "{name}: the input bases, LZ off");
        for packet in &plain {
            assert!(packet.sources.is_empty(), "{name}: source ranges with LZ off");
            assert!(packet.lz.is_none(), "{name}: packet info with LZ off");
            assert!(packet.sequences.iter().all(|(start, _)| start.is_none()));
            assert!(packet.destinations.is_empty());
        }
        for lz_mode in [LzMode::SkipOnly, LzMode::SkipAndCount] {
            let name = format!("{name}, {lz_mode:?}");
            let mut reader = SimdSequencesReader::with_copybacks(copybacks());
            let tracked = packets(&mut reader, &path, &split_settings(lz_mode));
            assert_eq!(input_bases(&tracked), bases, "{name}: the input bases");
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
                    let (records, moved) = check_stream(&stream_packets, text, margin, &at);
                    (destinations, lanes_moved) = (destinations + records, lanes_moved + moved);
                    let (covered, bases) = check_sources(&stream_packets, &at);
                    (sources_covered, sources_bases) =
                        (sources_covered + covered, sources_bases + bases);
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
    assert!(lanes_moved > 20, "{lanes_moved} lanes moved off the margins");
    // Neither nothing nor everything: the copies' sources cover part of the sequences.
    assert!(
        sources_covered > 0 && sources_covered < sources_bases,
        "source ranges over {sources_covered} of {sources_bases} bases"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// The counting streams of one decoder stream, after cuts: each one's packets, in order, its
/// base 0 as a base of the decoder stream, and the floor its copies' sources start at or past,
/// in its own coordinates (0 for the first).
struct CountingStream<'a> {
    packets: Vec<&'a Packet>,
    origin: u64,
    floor: u64,
    cut: Option<StreamCut>,
}

/// The stamped packets of an input, grouped by decoder stream, each into its counting streams,
/// in order: a packet numbered 0 with no cut starts a decoder stream, one with a cut a counting
/// stream continuing the one it names.
fn decoder_streams(packets: &[Packet]) -> Vec<Vec<CountingStream<'_>>> {
    let mut decoders: Vec<Vec<CountingStream>> = Vec::new();
    let mut ids: Vec<u64> = Vec::new();
    for packet in packets {
        let Some(lz) = &packet.lz else { continue };
        if lz.packet == 0 {
            let (origin, floor) = match &lz.cut {
                None => {
                    decoders.push(Vec::new());
                    (0, 0)
                }
                Some(cut) => {
                    let decoder = decoders.last().expect("a cut before any stream");
                    let previous = decoder.last().unwrap();
                    assert_eq!(
                        *ids.last().unwrap(),
                        cut.previous_stream,
                        "{lz:?}: the chain"
                    );
                    let front = previous.origin
                        + previous
                            .packets
                            .last()
                            .unwrap()
                            .lz
                            .as_ref()
                            .unwrap()
                            .base_range
                            .end;
                    (cut.origin_base, front - cut.origin_base)
                }
            };
            decoders.last_mut().unwrap().push(CountingStream {
                packets: Vec::new(),
                origin,
                floor,
                cut: lz.cut,
            });
            ids.push(lz.stream);
        } else {
            assert!(lz.cut.is_none(), "{lz:?}: a cut on a packet past the first");
            assert_eq!(
                *ids.last().unwrap(),
                lz.stream,
                "{lz:?}: streams interleaved"
            );
        }
        decoders
            .last_mut()
            .unwrap()
            .last_mut()
            .unwrap()
            .packets
            .push(packet);
    }
    decoders
}

/// The inputs of [`counted_streams_come_in_packets_with_exact_copy_records`], fewer: each with the
/// base strings of its decoder streams.
/// Each input also with its bases, the FASTQ reads' included.
fn cut_inputs() -> Vec<(&'static str, Vec<u8>, Vec<Vec<u8>>, u64)> {
    let (a, c) = (genomes(1, 6, 20_000), genomes(2, 4, 30_000));
    let b = reads(&genomes(3, 3, 20_000));
    let e = repeated_records(5, 60, 3_000);
    let bases = |fasta: &[&[u8]], fastq: &[u8]| -> u64 {
        let fasta = fasta.iter().map(|text| base_string(text).len() as u64);
        fasta.sum::<u64>() + fastq_bases(fastq)
    };
    vec![
        ("a.fa.xz", xz(&a), vec![base_string(&a)], bases(&[&a], b"")),
        ("e.fa.xz", xz(&e), vec![base_string(&e)], bases(&[&e], b"")),
        (
            "abce.tar.xz",
            xz(&tar(&[
                ("a.fa", &a),
                ("b.fq", &b),
                ("c.fa", &c),
                ("e.fa", &e),
            ])),
            vec![[base_string(&a), base_string(&c), base_string(&e)].concat()],
            bases(&[&a, &c, &e], &b),
        ),
        (
            "two.tar",
            tar(&[
                ("c.fa.xz", &xz(&c)),
                ("b.fq.xz", &xz(&b)),
                ("e.fa.xz", &xz(&e)),
            ]),
            vec![base_string(&c), base_string(&e)],
            bases(&[&c, &e], &b),
        ),
    ]
}

/// Decoder streams cut into counting streams by each limit: each counting stream's packets pass
/// [`check_stream`] and [`check_sources`] over its own bases, from its base 0; no skipped copy
/// takes its full source from before its floor (the front where it was cut); a counting stream
/// holds packets besides its marker; a hard limit bounds each one's span up to one skip and one
/// buffer; all the 31-mers are those of a read with LZ off; and the buffers count each base of
/// the input once, those cuts carry over included.
#[test]
fn cut_counting_streams_keep_their_kmers_and_their_sources() {
    let directory = directory("cuts");
    let none = LzStreamCounts::UNLIMITED;
    let soft = |soft| LzStreamLimits {
        soft,
        ..LzStreamLimits::unlimited()
    };
    let hard = |hard| LzStreamLimits {
        hard,
        ..LzStreamLimits::unlimited()
    };
    let limits = [
        (
            "parsed bases",
            soft(LzStreamCounts {
                parsed_bases: 5_000,
                ..none
            }),
        ),
        (
            "copies",
            soft(LzStreamCounts {
                copies: 40,
                ..none
            }),
        ),
        (
            "span",
            hard(LzStreamCounts {
                span_bases: 50_000,
                ..none
            }),
        ),
        (
            "soft span",
            soft(LzStreamCounts {
                span_bases: 50_000,
                ..none
            }),
        ),
        // With no thread encoding the packets, the queue's feedback is the parser's own: the
        // arena's bound the worst case of the bases parsed, the elements the copies.
        (
            "hard arena bound",
            hard(LzStreamCounts {
                arena_bound: 5_000 * LZ_ARENA_BYTES_PER_PARSED_BASE,
                ..none
            }),
        ),
        (
            "queue elements",
            soft(LzStreamCounts {
                queue_elements: 40,
                ..none
            }),
        ),
        (
            "hard copies",
            hard(LzStreamCounts {
                copies: 40,
                ..none
            }),
        ),
        // A few windows' worth: copies across the cuts are trimmed, not only parsed.
        (
            "wide",
            soft(LzStreamCounts {
                parsed_bases: 60_000,
                ..none
            }),
        ),
        // The copies limit, guarded by a window's span: the inputs are shorter than their
        // window, so no soft cut. A hard limit cuts there all the same.
        (
            "guarded",
            LzStreamLimits {
                soft_min_windows: 1,
                ..soft(LzStreamCounts {
                    copies: 40,
                    ..none
                })
            },
        ),
        (
            "guarded hard",
            LzStreamLimits {
                soft_min_windows: 1,
                ..hard(LzStreamCounts {
                    copies: 40,
                    ..none
                })
            },
        ),
    ];
    let margin = split_settings(LzMode::SkipAndCount).copy_margin as usize;
    let max_packet_bases = split_settings(LzMode::SkipAndCount).max_packet_bases().unwrap();
    let (mut cuts, mut hard_cuts, mut carried, mut destinations) = (0, 0, 0, 0);
    let mut guarded_soft_cuts = 0;
    let mut hard_cuts_by_limit = std::collections::HashMap::<&str, usize>::new();
    for (name, encoded, texts, bases) in cut_inputs() {
        let path = directory.join(name);
        std::fs::write(&path, encoded).unwrap();
        let plain = packets(
            &mut SimdSequencesReader::new(),
            &path,
            &split_settings(LzMode::Off),
        );
        for (limit_name, limits) in limits {
            let at = format!("{name}, {limit_name}");
            let settings = ParserSettings {
                lz_stream_limits: limits,
                ..split_settings(LzMode::SkipAndCount)
            };
            let mut reader = SimdSequencesReader::with_copybacks(copybacks());
            let tracked = packets(&mut reader, &path, &settings);
            assert_eq!(input_bases(&tracked), bases, "{at}: the input bases");
            let decoders = decoder_streams(&tracked);
            assert_eq!(decoders.len(), texts.len(), "{at}: the decoder streams");
            for (decoder, text) in decoders.iter().zip(&texts) {
                for (index, stream) in decoder.iter().enumerate() {
                    let at = format!("{at}, counting stream {index} {:?}", stream.cut);
                    assert!(stream.packets.len() > 1, "{at}: only a marker");
                    let marker = stream.packets.last().unwrap().lz.as_ref().unwrap();
                    let end = stream.origin + marker.base_range.end;
                    let own_text = &text[stream.origin as usize..end as usize];
                    let (records, _) = check_stream(&stream.packets, own_text, margin, &at);
                    check_sources(&stream.packets, &at);
                    destinations += records;
                    let mut longest_skip = 0;
                    for packet in &stream.packets {
                        for copy in &packet.destinations {
                            let source = copy.source_start_base - copy.margin_before as u64;
                            assert!(source >= stream.floor, "{at}: {copy:?} before the floor");
                            longest_skip = longest_skip.max(copy.bases as u64);
                        }
                    }
                    // One feedback for the counting stream's packets, each charged its bases.
                    let feedback = &marker.feedback;
                    assert!(feedback.is_some(), "{at}: no feedback");
                    for packet in &stream.packets {
                        let lz = packet.lz.as_ref().unwrap();
                        assert!(lz.feedback == *feedback, "{at}: another stream's feedback");
                        let bases: usize = packet.sequences.iter().map(|(_, c)| c.len()).sum();
                        let charge = bases as u64 * LZ_ARENA_BYTES_PER_PARSED_BASE;
                        assert_eq!(lz.arena_charge, charge, "{at}: packet {}", lz.packet);
                    }
                    if let Some(next) = decoder.get(index + 1) {
                        let next_marker = next.packets.last().unwrap().lz.as_ref().unwrap();
                        assert!(next_marker.feedback != *feedback, "{at}: feedback shared");
                    }
                    if index + 1 < decoder.len() {
                        let span = marker.base_range.end;
                        if decoder[index + 1].cut.unwrap().reason == CutReason::Soft {
                            let guard = limits.soft_min_windows * marker.window;
                            assert!(span >= guard, "{at}: a soft cut at {span}, before {guard}");
                            guarded_soft_cuts += (limits.soft_min_windows > 0) as usize;
                        }
                        // Past a hard threshold by the slack at most.
                        let late = LZ_STREAM_CUT_SLACK_PACKETS;
                        let bound = (limits.hard.span_bases)
                            .saturating_add(late * max_packet_bases + longest_skip);
                        assert!(span < bound, "{at}: spans {span}");
                        let copies: usize =
                            stream.packets.iter().map(|p| p.destinations.len()).sum();
                        let bound = (limits.hard.copies)
                            .saturating_add(late * MAX_PACKET_DESTINATIONS as u64);
                        assert!((copies as u64) < bound, "{at}: {copies} copies");
                        let parsed: usize = (stream.packets.iter())
                            .flat_map(|packet| &packet.sequences)
                            .map(|(_, codes)| codes.len())
                            .sum();
                        let bound = (limits.hard.parsed_bases)
                            .saturating_add(late * max_packet_bases);
                        assert!((parsed as u64) < bound, "{at}: {parsed} parsed bases");
                        let charged = parsed as u64 * LZ_ARENA_BYTES_PER_PARSED_BASE;
                        let bound = (limits.hard.arena_bound)
                            .saturating_add(late * max_packet_bases * LZ_ARENA_BYTES_PER_PARSED_BASE);
                        assert!(charged < bound, "{at}: {charged} arena bytes charged");
                    }
                    if let Some(cut) = stream.cut {
                        cuts += 1;
                        hard_cuts += (cut.reason == CutReason::Hard) as usize;
                        *hard_cuts_by_limit.entry(limit_name).or_default() +=
                            (cut.reason == CutReason::Hard) as usize;
                        let first = stream.packets[0].sequences.first();
                        carried +=
                            first.is_some_and(|(start, _)| start.unwrap() < stream.floor) as usize;
                    }
                }
                assert_eq!(
                    decoder
                        .last()
                        .unwrap()
                        .packets
                        .last()
                        .unwrap()
                        .lz
                        .as_ref()
                        .unwrap()
                        .stream_end,
                    true
                );
            }
            let kmers = |packets: &[Packet]| -> HashSet<Vec<u8>> {
                (packets.iter())
                    .flat_map(|packet| &packet.sequences)
                    .flat_map(|(_, codes)| codes.windows(31).map(<[u8]>::to_vec))
                    .collect()
            };
            assert!(kmers(&tracked) == kmers(&plain), "{at}: the 31-mers differ");
        }
    }
    assert!(cuts > 30, "{cuts} cuts");
    assert!(hard_cuts > 5, "{hard_cuts} hard cuts");
    for limit in ["span", "hard arena bound", "hard copies", "guarded hard"] {
        let cuts = hard_cuts_by_limit.get(limit).copied().unwrap_or(0);
        assert!(cuts > 0, "{limit}: {cuts} hard cuts");
    }
    assert_eq!(guarded_soft_cuts, 0, "soft cuts within a window");
    assert!(
        carried > 5,
        "{carried} cuts with a split record's bases carried"
    );
    assert!(destinations > 1000, "{destinations} copies skipped");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy whose source the floor of a cut splits far from its start: its front, parsed, longer
/// than a buffer takes, so that its skip's region could not be kept in one packet. The skip is
/// cancelled and the copy parsed whole, no copy record in it (kept, its region would be handed
/// over inside, as debug builds assert); the packets pass [`check_stream`] and
/// [`check_sources`], and the 31-mers are those with LZ off.
#[test]
fn a_copy_trimmed_by_the_floor_past_a_buffer_is_parsed_whole() {
    let directory = directory("long-trim");
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut random_bases = |len: usize| -> Vec<u8> {
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                b"ACGT"[(state % 4) as usize]
            })
            .collect()
    };
    // 40,000 bases, 2,000 new ones, then the first record again (a copy 42,000 bases back): the
    // cut at 30,000 parsed bases falls inside the first record, the source of the third, about
    // 32,000 bases from its start: 8,000 bytes of a 4,096-byte buffer. Then 2,000 new bases,
    // copied twice right after: skipped, their sources past the floor.
    let (long, short, last) = (
        random_bases(40_000),
        random_bases(2_000),
        random_bases(2_000),
    );
    let mut fasta = Vec::new();
    for (index, record) in [&long, &short, &long, &last, &last, &last]
        .iter()
        .enumerate()
    {
        fasta.extend_from_slice(format!(">record_{index}\n").as_bytes());
        for line in record.chunks(80) {
            fasta.extend_from_slice(line);
            fasta.push(b'\n');
        }
    }
    let path = directory.join("long-trim.fa.xz");
    std::fs::write(&path, xz(&fasta)).unwrap();
    let text = base_string(&fasta);
    let margin = split_settings(LzMode::SkipAndCount).copy_margin as usize;
    let plain = packets(
        &mut SimdSequencesReader::new(),
        &path,
        &split_settings(LzMode::Off),
    );
    let settings = ParserSettings {
        lz_stream_limits: LzStreamLimits {
            soft: LzStreamCounts {
                parsed_bases: 30_000,
                ..LzStreamCounts::UNLIMITED
            },
            ..LzStreamLimits::unlimited()
        },
        ..split_settings(LzMode::SkipAndCount)
    };
    let mut reader = SimdSequencesReader::with_copybacks(copybacks());
    let tracked = packets(&mut reader, &path, &settings);
    let decoders = decoder_streams(&tracked);
    assert_eq!(decoders.len(), 1, "the decoder streams");
    let (mut cuts, mut destinations) = (0, 0);
    for (index, stream) in decoders[0].iter().enumerate() {
        let at = format!("counting stream {index} {:?}", stream.cut);
        let marker = stream.packets.last().unwrap().lz.as_ref().unwrap();
        let end = stream.origin + marker.base_range.end;
        let own_text = &text[stream.origin as usize..end as usize];
        let (records, _) = check_stream(&stream.packets, own_text, margin, &at);
        check_sources(&stream.packets, &at);
        destinations += records;
        for packet in &stream.packets {
            for copy in &packet.destinations {
                let source = copy.source_start_base - copy.margin_before as u64;
                assert!(source >= stream.floor, "{at}: {copy:?} before the floor");
                let start = stream.origin + copy.start_base;
                assert!(
                    !(42_000..82_000).contains(&start),
                    "{at}: {copy:?} skipped in the third record"
                );
            }
        }
        cuts += stream.cut.is_some() as usize;
    }
    assert!(cuts > 0, "no cut");
    // The later copies, of sources past the floor, are still skipped.
    assert!(destinations > 0, "no copy skipped");
    let kmers = |packets: &[Packet]| -> HashSet<Vec<u8>> {
        (packets.iter())
            .flat_map(|packet| &packet.sequences)
            .flat_map(|(_, codes)| codes.windows(31).map(<[u8]>::to_vec))
            .collect()
    };
    assert!(kmers(&tracked) == kmers(&plain), "the 31-mers differ");
    std::fs::remove_dir_all(directory).unwrap();
}
