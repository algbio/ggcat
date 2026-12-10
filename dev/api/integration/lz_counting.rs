//! Skipping the LZ copies of xz-compressed FASTA changes no unitig and no k-mer count: each
//! synthetic collection is built with the copies skipped (counted, for a cutoff above 1 or with
//! k-mer counters) and with `DEBUG_LZ_OFF` set, and the two graphs must hold the same unitigs,
//! compared canonically, with the same summed k-mer counts (`KC:i`) when the counters are
//! built in (`--features kmer-counters`). The log must show the mode chosen and copies skipped,
//! so that the test cannot pass by not skipping. With counted copies, the decoder streams are
//! also cut into counting streams by small soft limits, which must change nothing either, and the
//! log must show the cuts.

use ggcat_api::debug::{
    DEBUG_LZ_STREAM_SOFT_MIN_WINDOWS, DEBUG_LZ_STREAM_SOFT_PARSED_BASES,
    DEBUG_LZ_STREAM_SOFT_QUEUE_ELEMENTS,
};
use ggcat_api::{ExtraElaboration, GGCATConfig, GGCATInstance, GeneralSequenceBlockData};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::Ordering;

/// The messages of the build running.
static LOG: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn random(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound.max(1)
    }
}

/// Random bases with low-complexity runs, which give superkmers of duplicated minimizers.
fn genome(next: &mut impl FnMut(u64) -> u64, len: usize) -> Vec<u8> {
    let mut bases = Vec::with_capacity(len);
    while bases.len() < len {
        if next(40) == 0 {
            let unit: Vec<u8> = (0..1 + next(3))
                .map(|_| b"ACGT"[next(4) as usize])
                .collect();
            for at in 0..50 + next(250) as usize {
                bases.push(unit[at % unit.len()]);
            }
        } else {
            bases.push(b"ACGT"[next(4) as usize]);
        }
    }
    bases.truncate(len);
    bases
}

/// A variant of `genome`: about one change in `rate` bases, a substitution, an insertion or a
/// deletion.
fn variant(next: &mut impl FnMut(u64) -> u64, genome: &[u8], rate: u64) -> Vec<u8> {
    let mut bases = Vec::with_capacity(genome.len() + genome.len() / 100);
    for &base in genome {
        match (next(rate), next(3)) {
            (0, 0) => bases.push(b"ACGT"[next(4) as usize]),
            (0, 1) => bases.extend([base, b"ACGT"[next(4) as usize]]),
            (0, _) => {}
            _ => bases.push(base),
        }
    }
    bases
}

/// `bases` as a FASTA file of `contigs` records, cut at the same fractions in every variant,
/// each named alike, wrapped at `width` columns, or on one line for 0.
fn fasta(bases: &[u8], contigs: usize, width: usize) -> Vec<u8> {
    let mut data = Vec::new();
    for contig in 0..contigs {
        let (from, to) = (
            bases.len() * contig / contigs,
            bases.len() * (contig + 1) / contigs,
        );
        writeln!(data, ">contig_{contig} of a variant").unwrap();
        let sequence = &bases[from..to];
        let width = if width == 0 { sequence.len() } else { width };
        for line in sequence.chunks(width) {
            data.extend_from_slice(line);
            data.push(b'\n');
        }
    }
    data
}

fn xz(data: &[u8]) -> Vec<u8> {
    let mut encoder = liblzma::write::XzEncoder::new(Vec::new(), 6);
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn tar(members: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in members {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        builder.append_data(&mut header, name, &data[..]).unwrap();
    }
    builder.into_inner().unwrap()
}

/// A collection of the variants of one genome, written to `directory`: an xz tar archive of
/// `members` of them, as the ATB archives hold genomes, and two more as xz FASTA files of their
/// own, wrapped at the widths `widths` gives in turn. Returns the input files.
fn collection(
    directory: &Path,
    name: &str,
    seed: u64,
    members: usize,
    widths: &[usize],
) -> Vec<PathBuf> {
    let mut next = random(seed);
    let base = genome(&mut next, 60_000);
    let mut files: Vec<(String, Vec<u8>)> = (0..members + 2)
        .map(|index| {
            let bases = variant(&mut next, &base, 300);
            let width = widths[index % widths.len()];
            (format!("variant_{index}.fa"), fasta(&bases, 4, width))
        })
        .collect();
    let singles = files.split_off(members);
    let mut inputs = vec![directory.join(format!("{name}.tar.xz"))];
    std::fs::write(&inputs[0], xz(&tar(&files))).unwrap();
    for (member, data) in singles {
        let path = directory.join(format!("{name}_{member}.xz"));
        std::fs::write(&path, xz(&data)).unwrap();
        inputs.push(path);
    }
    inputs
}

fn reverse_complement(bases: &[u8]) -> Vec<u8> {
    (bases.iter().rev())
        .map(|&base| match base {
            b'A' => b'T',
            b'C' => b'G',
            b'G' => b'C',
            b'T' => b'A',
            other => other,
        })
        .collect()
}

/// The least rotation of `bases`: comparisons stop early, and cycles are short.
fn least_rotation(bases: &[u8]) -> Vec<u8> {
    let doubled: Vec<u8> = bases.iter().chain(bases).copied().collect();
    let n = bases.len();
    (0..n)
        .map(|at| &doubled[at..at + n])
        .min()
        .unwrap()
        .to_vec()
}

/// A unitig's key whatever its strand: the smaller of it and its reverse complement; for one
/// whose ends overlap by `k - 1` bases, which can be a cycle starting anywhere, the smallest
/// rotation of its cycle on either strand.
fn canonical(bases: &[u8], k: usize) -> Vec<u8> {
    let overlap = k - 1;
    if bases.len() > overlap && bases[..overlap] == bases[bases.len() - overlap..] {
        let cycle = &bases[..bases.len() - overlap];
        least_rotation(cycle).min(least_rotation(&reverse_complement(cycle)))
    } else {
        bases.to_vec().min(reverse_complement(bases))
    }
}

/// Each unitig of the FASTA file `path`, by its canonical key, with its `KC:i` field, if any.
fn unitigs(path: &Path, k: usize) -> HashMap<Vec<u8>, Option<u64>> {
    let text = std::fs::read(path).unwrap();
    let mut unitigs = HashMap::new();
    let mut lines = text.split(|&byte| byte == b'\n').peekable();
    while let Some(header) = lines.next() {
        if header.is_empty() {
            continue;
        }
        assert_eq!(header[0], b'>', "a unitig without its header");
        let mut bases = Vec::new();
        while let Some(line) = lines.next_if(|line| line.first() != Some(&b'>')) {
            bases.extend_from_slice(line);
        }
        let header = std::str::from_utf8(header).unwrap();
        let count = (header.split_whitespace())
            .find_map(|field| field.strip_prefix("KC:i:"))
            .map(|count| count.parse().unwrap());
        let previous = unitigs.insert(canonical(&bases, k), count);
        assert!(
            previous.is_none(),
            "{}: a unitig output twice",
            path.display()
        );
    }
    unitigs
}

/// Builds the graph of `inputs` into `output`, with the copies used as ggcat chooses, or not at
/// all with `lz_off`, and returns its log.
#[allow(clippy::too_many_arguments)]
fn build(
    instance: &GGCATInstance,
    inputs: &[PathBuf],
    output: PathBuf,
    k: usize,
    min_multiplicity: usize,
    lz_off: bool,
) -> Vec<String> {
    ggcat_api::debug::DEBUG_LZ_OFF.store(lz_off, Ordering::Relaxed);
    LOG.lock().unwrap().clear();
    let inputs = (inputs.iter())
        .map(|path| GeneralSequenceBlockData::FILE((path.clone(), None)))
        .collect();
    instance
        .build_graph(
            inputs,
            output,
            None,
            k,
            4,
            false,
            None,
            false,
            min_multiplicity,
            ExtraElaboration::None,
            None,
        )
        .unwrap();
    std::mem::take(&mut *LOG.lock().unwrap())
}

/// The LZ mode a build's log names, and the skipped copies its packets recorded.
fn lz_mode_and_destinations(log: &[String]) -> (String, u64) {
    let mode = (log.iter())
        .find_map(|line| line.strip_prefix("LZ mode: "))
        .expect("no LZ mode in the log")
        .to_string();
    // "LZ copies: 123 destination records"
    let destinations = (log.iter())
        .find_map(|line| {
            let (count, _) = line
                .strip_prefix("LZ copies: ")?
                .split_once(" destination records")?;
            count.parse().ok()
        })
        .unwrap_or(0);
    (mode, destinations)
}

/// The counting streams continuing ones cut by a limit, as a build's log counts them.
fn streams_continuing_cuts(log: &[String]) -> u64 {
    // "LZ copies: 123 destination records, 4 streams continuing cut ones"
    (log.iter())
        .find_map(|line| {
            let (_, rest) = line.strip_prefix("LZ copies: ")?.split_once(", ")?;
            rest.strip_suffix(" streams continuing cut ones")?
                .parse()
                .ok()
        })
        .unwrap_or(0)
}

/// The unitigs of the graphs in `off` and `lz` are the same, with the same `KC:i` counts, if any.
fn assert_same_unitigs(at: &str, off: &Path, lz: &Path, k: usize) {
    let (off, lz) = (unitigs(off, k), unitigs(lz, k));
    let only_off: Vec<_> = off.keys().filter(|key| !lz.contains_key(*key)).collect();
    let only_lz: Vec<_> = lz.keys().filter(|key| !off.contains_key(*key)).collect();
    let counted_apart: Vec<_> = (off.iter())
        .filter(|(key, count)| lz.get(*key).is_some_and(|other| other != *count))
        .map(|(key, count)| (key.len(), count, lz[key]))
        .take(5)
        .collect();
    assert!(
        only_off.is_empty() && only_lz.is_empty() && counted_apart.is_empty(),
        "{at}: {} unitigs, {} only without skips, {} only with them; counts apart \
         (length, without, with): {counted_apart:?}",
        off.len(),
        only_off.len(),
        only_lz.len()
    );
    assert!(off.len() > 10, "{at}: {} unitigs", off.len());
    if cfg!(feature = "kmer-counters") {
        assert!(off.values().all(Option::is_some), "{at}: no KC:i field");
    }
}

#[test]
fn skipped_copies_change_no_unitig_and_no_count() {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("lz_counting");
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let instance = GGCATInstance::create(GGCATConfig {
        temp_dir: Some(directory.join("temp")),
        memory: 2.0,
        prefer_memory: true,
        total_threads_count: 4,
        intermediate_compression_level: None,
        stats_file: None,
        messages_callback: Some(|_, message| LOG.lock().unwrap().push(message.to_string())),
    })
    .unwrap();
    let counters = cfg!(feature = "kmer-counters");
    // The copies skipped and the streams cut are logged by `detailed-stats` builds only: the
    // others check the graphs alone.
    let logged = cfg!(feature = "detailed-stats");
    let collections = [
        ("wrapped", collection(&directory, "wrapped", 1, 10, &[60])),
        ("one-line", collection(&directory, "one-line", 2, 8, &[0])),
        ("mixed", collection(&directory, "mixed", 3, 8, &[60, 80, 0])),
    ];
    for (name, inputs) in &collections {
        for k in [31, 32] {
            for min_multiplicity in [1, 2, 3] {
                let at = format!("{name}, k {k}, -s {min_multiplicity}");
                let output =
                    |what: &str| directory.join(format!("{name}_{k}_{min_multiplicity}_{what}.fa"));
                let off_log = build(instance, inputs, output("off"), k, min_multiplicity, true);
                assert_eq!(
                    lz_mode_and_destinations(&off_log),
                    ("Off".to_string(), 0),
                    "{at}"
                );
                let log = build(instance, inputs, output("lz"), k, min_multiplicity, false);
                let (mode, destinations) = lz_mode_and_destinations(&log);
                let expected = if counters || min_multiplicity > 1 {
                    "SkipAndCount"
                } else {
                    "SkipOnly"
                };
                assert_eq!(mode, expected, "{at}");
                // Only counted copies come in packets, whose records the bucketing counts.
                if logged && expected == "SkipAndCount" {
                    assert!(destinations > 100, "{at}: {destinations} copies skipped");
                }

                assert_same_unitigs(&at, &output("off"), &output("lz"), k);
                assert_eq!(streams_continuing_cuts(&log), 0, "{at}: cuts with no limit");
                if expected != "SkipAndCount" || k != 31 {
                    continue;
                }
                // Small enough to cut each decoder stream several times.
                let limits = [
                    ("parsed", &DEBUG_LZ_STREAM_SOFT_PARSED_BASES, 30_000),
                    ("elements", &DEBUG_LZ_STREAM_SOFT_QUEUE_ELEMENTS, 60),
                ];
                for (limit, override_value, value) in limits {
                    let at = format!("{at}, soft {limit} limit {value}");
                    let path = output(&format!("cut_{limit}"));
                    // Far below a window: no span guard.
                    override_value.store(value, Ordering::Relaxed);
                    DEBUG_LZ_STREAM_SOFT_MIN_WINDOWS.store(0, Ordering::Relaxed);
                    let log = build(instance, inputs, path.clone(), k, min_multiplicity, false);
                    override_value.store(0, Ordering::Relaxed);
                    DEBUG_LZ_STREAM_SOFT_MIN_WINDOWS.store(u64::MAX, Ordering::Relaxed);
                    let (mode, destinations) = lz_mode_and_destinations(&log);
                    assert_eq!(mode, expected, "{at}");
                    if logged {
                        // Fewer than uncut: each cut drops the copies with sources before it.
                        assert!(destinations > 50, "{at}: {destinations} copies skipped");
                        let cuts = streams_continuing_cuts(&log);
                        assert!(cuts >= 2, "{at}: {cuts} cuts");
                    }
                    assert_same_unitigs(&at, &output("off"), &path, k);
                }
            }
        }
    }
    std::fs::remove_dir_all(&directory).unwrap();
}
