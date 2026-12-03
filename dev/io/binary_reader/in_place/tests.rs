use super::super::Copyback;
use super::super::tests::{archive, copybacks_settings, encoded, readers, sample};
use super::*;

/// [`OffsetBase::New`] as the recorded files keep it: its window left out, see [`without_window`].
const NEW: OffsetBase = OffsetBase::New { window: 0 };

/// `base` with the window of a [`OffsetBase::New`] left out, for comparisons.
fn without_window(base: OffsetBase) -> OffsetBase {
    match base {
        OffsetBase::New { .. } => NEW,
        base => base,
    }
}

/// The bytes an [`InPlace`] handed out, and the blocks it copied into its side buffer.
#[derive(Default)]
pub(super) struct Probe {
    pub(super) served: usize,
    pub(super) copied: usize,
}

impl Probe {
    pub(super) fn add_copied(&mut self, blocks: usize) {
        self.copied += blocks;
    }

    pub(super) fn add_served(&mut self, bytes: usize) {
        self.served += bytes;
    }
}

/// DNA with repeats: stretches copied from earlier on, at all kinds of distances.
fn repetitive(len: usize) -> Vec<u8> {
    let mut data = sample(len);
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % bound as u64) as usize
    };
    let mut destination = 1000;
    while destination + 3000 < len {
        let count = 100 + next(2900);
        let source = next(destination);
        data.copy_within(source..source + count, destination);
        destination += count + next(2000);
    }
    data
}

/// Bytes no codec can compress.
fn random_bytes(len: usize) -> Vec<u8> {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 56) as u8
        })
        .collect()
}

/// The bytes split into pieces of `lengths`, as a ring holds them, handed out by
/// [`emit_blocks`] from offset 1000: the bytes come back whole, in whole blocks but the last,
/// and only the blocks a split between pieces falls into are copied.
#[test]
fn only_the_blocks_split_between_pieces_are_copied() {
    let data = sample(4096);
    for lengths in [
        &[64, 64][..],
        &[128, 64, 256],
        &[1, 63, 64],
        &[65, 63],
        &[100, 28, 130, 2, 1, 1, 62, 200],
        &[3, 2, 1],
        &[30],
        &[130, 7],
        &[64, 10],
        &[70, 70, 70],
        &[1; 200],
    ] {
        let total: usize = lengths.iter().sum();
        let mut pieces = Vec::new();
        let (mut start, mut splits) = (0, Vec::new());
        for &len in lengths {
            pieces.push(&data[start..start + len]);
            start += len;
            if start % CHUNK_BLOCK != 0 && start < total {
                splits.push(start / CHUNK_BLOCK);
            }
        }
        splits.dedup();

        let mut side = [0; CHUNK_BLOCK];
        let side_address = side.as_ptr() as usize;
        let mut chunks = Vec::new();
        let copied = emit_blocks(pieces.into_iter(), 1000, &mut side, |chunk, offset| {
            chunks.push((chunk.as_ptr() as usize, offset, chunk.to_vec()))
        });

        let joined: Vec<u8> = chunks
            .iter()
            .flat_map(|(_, _, chunk)| chunk.clone())
            .collect();
        assert!(joined == data[..total], "{lengths:?}: the bytes differ");
        let mut next_offset = 1000;
        for (index, (address, offset, chunk)) in chunks.iter().enumerate() {
            assert_eq!(
                *offset, next_offset,
                "{lengths:?}: chunk {index} is not next"
            );
            next_offset += chunk.len() as u64;
            assert!(!chunk.is_empty());
            if index + 1 < chunks.len() {
                assert_eq!(chunk.len() % CHUNK_BLOCK, 0, "{lengths:?}: chunk {index}");
            }
            let in_data =
                (data.as_ptr() as usize..data.as_ptr() as usize + total).contains(address);
            assert!(in_data || *address == side_address, "{lengths:?}");
        }
        let from_side = chunks
            .iter()
            .filter(|(address, ..)| *address == side_address);
        assert_eq!(from_side.count(), copied, "{lengths:?}");
        assert_eq!(
            copied,
            splits.len(),
            "{lengths:?}: not only the split blocks copied"
        );
    }
}

/// A stream with copybacks as a whole: its decoded bytes and every copyback in it, as
/// lz_copyback's decoder for the codec of `name` finds them in `data` compressed.
fn stream(name: &str, data: &[u8]) -> (Vec<u8>, Vec<Copyback>) {
    let compressed = encoded(name, data);
    let codec = codec_of(Path::new(name));
    let chunk = 1 << 16;
    let settings = copybacks_settings();
    let mut decoder = in_place_decoder(
        codec,
        compressed.as_slice(),
        chunk,
        Tracking::On,
        settings.hard_min_len,
    )
    .unwrap();
    decoder.set_copybacks_min_len(settings.min_len);
    let mut decoded = Vec::new();
    loop {
        let position = decoded.len() as u64;
        let end = decoder.decode_to(position + chunk as u64).unwrap();
        if end == position {
            break;
        }
        decoded.extend(decoder.bytes(position..end).flatten());
    }
    assert!(decoded == data);
    (decoded, decoder.peek_copybacks().drain(..).collect())
}

/// The chains of `copybacks`, in stream order: maximal runs with the same offset, each
/// starting where the one before ends, as one copyback each, which can be longer than its
/// offset. The queue holds the matches of one repeat in pieces of at most `offset` bytes.
fn chains(copybacks: &[Copyback]) -> Vec<Copyback> {
    let mut chains: Vec<Copyback> = Vec::new();
    for &copyback in copybacks {
        match chains.last_mut() {
            Some(last)
                if last.offset == copyback.offset
                    && last.destination + last.len as u64 == copyback.destination =>
            {
                last.len += copyback.len
            }
            _ => chains.push(copyback),
        }
    }
    chains
}

/// Reads `path` with `reader`, checking each chunk with copybacks against `streams`, the
/// streams with copybacks it holds, in the order of their first files, each with its
/// copybacks as a queue taken out only at the end holds them: the chunk is the bytes at its
/// offset, and the copybacks, taken out of the queue at each chunk as a consumer does and
/// merged with the matches that continue them, up to their offset, are pieces of the chains
/// of the stream's, `min_len <= len <= offset`; one can run past the end of its chain by
/// less than `min_len`, where the stream's lost a tail that never reached `min_len`. Once a
/// chunk is handed out, every copyback landing in it or after it has come, as far as its
/// source is in the chunk or before it, but for a tail shorter than `min_len` at the end of
/// its chain, which the rest of a copyback taken out never reached. Returns each file's name,
/// base and bytes.
fn read_checked(
    reader: &mut GenericBinaryReader,
    path: &Path,
    streams: &[(Vec<u8>, Vec<Copyback>)],
) -> Vec<(String, OffsetBase, Vec<u8>)> {
    let min_len = reader.copybacks.map_or(1, |settings| settings.min_len) as u64;
    // The farthest a copyback of each stream reaches back, and its chains.
    let windows: Vec<u64> = (streams.iter())
        .map(|(_, all)| {
            all.iter()
                .map(|copyback| copyback.offset as u64)
                .max()
                .unwrap_or(0)
        })
        .collect();
    let stream_chains: Vec<Vec<Copyback>> = streams.iter().map(|(_, all)| chains(all)).collect();
    let end_of = |copyback: &Copyback| copyback.destination + copyback.len as u64;
    let mut files: Vec<(String, OffsetBase, Vec<u8>)> = Vec::new();
    let mut current = None;
    // The copybacks of the stream taken out so far, merged.
    let mut taken: Vec<Copyback> = Vec::new();
    // The stream's window as announced so far: 0 at its start until a header declares it (an xz
    // block's, a zstd frame's), which comes before the bytes it decodes.
    let mut announced = 0;
    reader
        .read_file(path, |event| match event {
            BinaryEvent::FilePath { name, base, .. } => {
                if let OffsetBase::New { window } = base {
                    current = Some(current.map_or(0, |index| index + 1));
                    taken.clear();
                    announced = window;
                }
                files.push((name.unwrap().to_owned(), without_window(base), Vec::new()));
            }
            BinaryEvent::WindowGrown { window } => {
                assert!(window > announced, "a window announced that did not grow");
                announced = window;
            }
            BinaryEvent::Chunk(chunk) => files.last_mut().unwrap().2.extend_from_slice(chunk),
            BinaryEvent::ChunkWithCopybacks {
                chunk,
                offset,
                copybacks,
                ..
            } => {
                let stream = current.expect("a chunk with copybacks first");
                assert!(announced > 0, "a chunk with copybacks before its window");
                let (bytes, all) = &streams[stream];
                let chains = &stream_chains[stream];
                let start = offset as usize;
                assert!(
                    &bytes[start..start + chunk.len()] == chunk,
                    "not at {offset}"
                );
                // The last one taken can grow.
                let new = taken.len().saturating_sub(1);
                for copyback in copybacks.drain(..) {
                    match taken.last_mut() {
                        Some(last)
                            if last.offset == copyback.offset
                                && end_of(last) == copyback.destination
                                && last.len + copyback.len <= copyback.offset =>
                        {
                            last.len += copyback.len;
                        }
                        _ => taken.push(copyback),
                    }
                }
                // The chain holding the destination at `position`, if any.
                let chain_at = |position: u64| {
                    let at = chains.partition_point(|chain| end_of(chain) <= position);
                    chains.get(at).filter(|chain| chain.destination <= position)
                };
                for copyback in &taken[new..] {
                    assert!(
                        min_len <= copyback.len as u64 && copyback.len <= copyback.offset,
                        "{copyback:?} is not between {min_len} bytes and its offset"
                    );
                    assert!(
                        chain_at(copyback.destination).is_some_and(|chain| {
                            chain.offset == copyback.offset
                                && end_of(copyback) < end_of(chain) + min_len
                        }),
                        "{copyback:?} is not a piece of a chain found"
                    );
                }
                let end = offset + chunk.len() as u64;
                let first = all.partition_point(|found| found.destination < offset);
                let ahead = (all[first..].iter())
                    .take_while(|found| found.destination < end + windows[stream]);
                for found in ahead.filter(|found| found.source() < end) {
                    // The destinations of its source bytes in the chunk, covered from the
                    // first on by the copybacks taken.
                    let shift = found.offset as u64;
                    let from = found.source().max(offset) + shift;
                    let to = (found.source() + found.len as u64).min(end) + shift;
                    let mut covered = from;
                    while covered < to {
                        let at = taken.partition_point(|copyback| end_of(copyback) <= covered);
                        match taken.get(at) {
                            Some(copyback)
                                if copyback.destination <= covered
                                    && copyback.offset == found.offset =>
                            {
                                covered = end_of(copyback)
                            }
                            _ => break,
                        }
                    }
                    let chain = chain_at(found.destination).unwrap();
                    assert!(
                        covered >= to || end_of(chain) - covered < min_len,
                        "{found:?}, copying bytes of the chunk at {offset}, is not known \
                         past {covered}"
                    );
                }
                files.last_mut().unwrap().2.extend_from_slice(chunk);
            }
        })
        .unwrap();
    files
}

fn directory(test: &str) -> std::path::PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-binary-reader-in-place-{test}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

#[test]
fn chunks_come_with_every_copyback_copying_them() {
    let directory = directory("files");
    let data = repetitive(600_000);
    for buffer_size in [None, Some(4096)] {
        // One reader for all the files: each gets the windows back from the one before.
        let mut reader = GenericBinaryReader::new(buffer_size, Some(copybacks_settings()));
        for name in ["a.fa.gz", "a.fa.lz4", "a.fa.xz", "a.fa.zst"] {
            let path = directory.join(name);
            std::fs::write(&path, encoded(name, &data)).unwrap();
            let files = read_checked(&mut reader, &path, &[stream(name, &data)]);
            let path = path.to_str().unwrap().to_owned();
            assert!(files == [(path, NEW, data.clone())], "{name}");

            // Only the blocks split where the ring wraps around are copied.
            let in_place = &mut reader.in_place;
            let (served, copied) = (in_place.probe.served, in_place.probe.copied);
            assert_eq!(served, data.len(), "{name}");
            assert!(
                copied * CHUNK_BLOCK * 100 <= served,
                "{name}: {copied} blocks copied out of {served} bytes"
            );
            (in_place.probe.served, in_place.probe.copied) = (0, 0);
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn members_of_a_compressed_archive_share_its_stream() {
    let directory = directory("compressed-archive");
    let (a, c, d, e) = (
        repetitive(100_000),
        repetitive(30_000),
        repetitive(40_000),
        repetitive(50_000),
    );
    let b = sample(20_000);
    let inner = archive(&[("c.fa".into(), c.clone()), ("d.fa".into(), d.clone())]);
    let tar = archive(&[
        ("a.fa".into(), a.clone()),
        ("b.fa.gz".into(), encoded("b.fa.gz", &b)),
        ("inner.tar".into(), inner),
        ("e.fa".into(), e.clone()),
    ]);
    for extension in ["tar.gz", "tar.lz4", "tar.xz", "tzst"] {
        let name = format!("input.{extension}");
        let path = directory.join(&name);
        std::fs::write(&path, encoded(&name, &tar)).unwrap();
        for buffer_size in [None, Some(4096)] {
            let mut reader = GenericBinaryReader::new(buffer_size, Some(copybacks_settings()));
            let files = read_checked(&mut reader, &path, &[stream(&name, &tar)]);
            let member = |member: &str, base, data: &Vec<u8>| {
                (format!("{}:{member}", path.display()), base, data.clone())
            };
            // The bytes of a compressed member are not the archive's.
            let expected = [
                member("a.fa", NEW, &a),
                member("b.fa.gz", OffsetBase::None, &b),
                member("inner.tar:c.fa", OffsetBase::Continued, &c),
                member("inner.tar:d.fa", OffsetBase::Continued, &d),
                member("e.fa", OffsetBase::Continued, &e),
            ];
            assert!(files == expected, "{extension}");
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn compressed_members_of_other_archives_start_streams_of_their_own() {
    let directory = directory("uncompressed-archive");
    let data: Vec<Vec<u8>> = (0..10)
        .map(|index| repetitive(20_000 + index * 7_000))
        .collect();
    let inner = archive(&[
        ("p.fa".into(), data[5].clone()),
        ("q.fa".into(), data[6].clone()),
        ("r.fa.gz".into(), encoded("r.fa.gz", &data[7])),
    ]);
    let other = archive(&[
        ("s.fa.zst".into(), encoded("s.fa.zst", &data[8])),
        ("t.fa".into(), data[9].clone()),
    ]);
    let tar = archive(&[
        ("x.fa.xz".into(), encoded("x.fa.xz", &data[0])),
        ("y.fa.zst".into(), encoded("y.fa.zst", &data[1])),
        ("z.fa".into(), data[2].clone()),
        ("w.fa.lz4".into(), encoded("w.fa.lz4", &data[3])),
        ("v.fa.gz".into(), encoded("v.fa.gz", &data[4])),
        ("inner.tar.xz".into(), encoded("inner.tar.xz", &inner)),
        // Without LZ matches, so without a stream with copybacks to its name.
        ("other.tar.bz2".into(), encoded("other.tar.bz2", &other)),
    ]);
    let path = directory.join("input.tar");
    std::fs::write(&path, &tar).unwrap();
    let streams = [
        stream("x.fa.xz", &data[0]),
        stream("y.fa.zst", &data[1]),
        stream("w.fa.lz4", &data[3]),
        stream("v.fa.gz", &data[4]),
        stream("inner.tar.xz", &inner),
        stream("s.fa.zst", &data[8]),
    ];
    let member = |member: &str, base, index: usize| {
        (
            format!("{}:{member}", path.display()),
            base,
            data[index].clone(),
        )
    };
    let expected = [
        member("x.fa.xz", NEW, 0),
        member("y.fa.zst", NEW, 1),
        member("z.fa", OffsetBase::None, 2),
        member("w.fa.lz4", NEW, 3),
        member("v.fa.gz", NEW, 4),
        member("inner.tar.xz:p.fa", NEW, 5),
        member("inner.tar.xz:q.fa", OffsetBase::Continued, 6),
        member("inner.tar.xz:r.fa.gz", OffsetBase::None, 7),
        member("other.tar.bz2:s.fa.zst", NEW, 8),
        member("other.tar.bz2:t.fa", OffsetBase::None, 9),
    ];
    for buffer_size in [None, Some(4096)] {
        let mut reader = GenericBinaryReader::new(buffer_size, Some(copybacks_settings()));
        let files = read_checked(&mut reader, &path, &streams);
        assert!(files == expected);
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// A decoding error comes after the bytes decoded before it.
#[test]
fn the_bytes_before_an_error_are_handed_out() {
    let directory = directory("error");
    let data = repetitive(600_000);
    for name in ["a.fa.gz", "a.fa.lz4", "a.fa.xz", "a.fa.zst"] {
        let mut compressed = encoded(name, &data);
        compressed.truncate(compressed.len() * 3 / 4);
        let path = directory.join(name);
        std::fs::write(&path, compressed).unwrap();
        for buffer_size in [None, Some(4096)] {
            for mut reader in readers(buffer_size) {
                let mut bytes = Vec::new();
                let result = reader.read_file(&path, |event| match event {
                    BinaryEvent::Chunk(chunk) | BinaryEvent::ChunkWithCopybacks { chunk, .. } => {
                        bytes.extend_from_slice(chunk)
                    }
                    BinaryEvent::FilePath { .. } | BinaryEvent::WindowGrown { .. } => {}
                });
                assert!(result.is_err(), "{name}: the truncation went unnoticed");
                assert!(!bytes.is_empty() && data.starts_with(&bytes), "{name}");
            }
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// A file that the settings rule out gets no copybacks: a stream of its own records none,
/// and a member of a stream with them comes with none, the copybacks landing in it dropped
/// by the reader as it passes them, while the next members' go on.
#[test]
fn files_ruled_out_get_no_copybacks() {
    let directory = directory("ruled-out");
    let (a, b, c) = (repetitive(60_000), repetitive(40_000), repetitive(50_000));
    let settings = CopybacksSettings {
        accepts_file: |path| !path.to_string_lossy().contains(".fq"),
        ..copybacks_settings()
    };

    let path = directory.join("b.fq.gz");
    std::fs::write(&path, encoded("b.fq.gz", &b)).unwrap();
    let mut reader = GenericBinaryReader::new(Some(4096), Some(settings));
    let files = read_checked(&mut reader, &path, &[]);
    let name = path.to_str().unwrap().to_owned();
    assert!(files == [(name, OffsetBase::None, b.clone())]);

    let tar = archive(&[
        ("a.fa".into(), a.clone()),
        ("b.fq".into(), b.clone()),
        ("c.fa".into(), c.clone()),
    ]);
    let path = directory.join("input.tar.xz");
    std::fs::write(&path, encoded("input.tar.xz", &tar)).unwrap();
    for buffer_size in [None, Some(4096)] {
        let mut reader = GenericBinaryReader::new(buffer_size, Some(settings));
        let files = read_checked(&mut reader, &path, &[stream("input.tar.xz", &tar)]);
        let member = |member: &str, base, data: &Vec<u8>| {
            (format!("{}:{member}", path.display()), base, data.clone())
        };
        let expected = [
            member("a.fa", NEW, &a),
            member("b.fq", OffsetBase::None, &b),
            member("c.fa", OffsetBase::Continued, &c),
        ];
        assert!(files == expected);
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// The ratio comes from the metadata of a file of its own where it records the decoded size
/// (xz always, gzip here), and is measured on the bytes decoded before the first chunk
/// otherwise (zstd and lz4 without content sizes, the members of an archive).
#[test]
fn files_that_compress_too_little_get_no_copybacks() {
    let directory = directory("ratio");
    let incompressible = random_bytes(300_000);
    // A short period, which even the fastest gzip finds.
    let compressible = b"GATTACA\n".repeat(75_000);
    let settings = CopybacksSettings {
        min_compression_ratio: 3.0,
        ..copybacks_settings()
    };
    let mut members = Vec::new();
    let mut expected = Vec::new();
    for extension in ["gz", "lz4", "xz", "zst"] {
        for (kind, data, base) in [
            ("incompressible", &incompressible, OffsetBase::None),
            ("compressible", &compressible, NEW),
        ] {
            let name = format!("{kind}.fa.{extension}");
            let path = directory.join(&name);
            std::fs::write(&path, encoded(&name, data)).unwrap();
            let mut reader = GenericBinaryReader::new(Some(4096), Some(settings));
            let streams = [stream(&name, data)];
            let files = read_checked(&mut reader, &path, &streams);
            let path = path.to_str().unwrap().to_owned();
            assert!(files == [(path, base, data.clone())], "{name}");

            members.push((name.clone(), encoded(&name, data)));
            expected.push((name, base, data.clone()));
        }
    }

    let path = directory.join("input.tar");
    std::fs::write(&path, archive(&members)).unwrap();
    let streams: Vec<_> = (expected.iter())
        .filter(|(_, base, _)| *base == NEW)
        .map(|(name, _, data)| stream(name, data))
        .collect();
    let mut reader = GenericBinaryReader::new(Some(4096), Some(settings));
    let files = read_checked(&mut reader, &path, &streams);
    for (name, _, _) in &mut expected {
        *name = format!("{}:{name}", path.display());
    }
    assert!(files == expected);
    std::fs::remove_dir_all(directory).unwrap();
}
