use super::*;
use std::io::Write;

/// Pseudo-random DNA lines, compressible like real inputs.
pub(super) fn sample(len: usize) -> Vec<u8> {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    (0..len)
        .map(|index| {
            if index % 81 == 80 {
                return b'\n';
            }
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            b"ACGT"[(state & 3) as usize]
        })
        .collect()
}

/// Returns a few bytes per read, in irregular amounts.
struct Trickle<'a> {
    data: &'a [u8],
    step: usize,
}

impl Read for Trickle<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.step = (self.step * 7 + 3) % 5003 + 1;
        let count = self.step.min(buffer.len()).min(self.data.len());
        buffer[..count].copy_from_slice(&self.data[..count]);
        self.data = &self.data[count..];
        Ok(count)
    }
}

/// The events a reader handed out.
#[derive(Default)]
pub(super) struct Recorded {
    events: usize,
    /// Each file path, with the number of events before it.
    pub(super) file_paths: Vec<(Option<String>, usize)>,
    /// The offset base of each file path.
    pub(super) bases: Vec<OffsetBase>,
    /// Each chunk with its address.
    pub(super) chunks: Vec<(usize, Vec<u8>)>,
    /// The offset of each chunk, if it came with copybacks.
    pub(super) offsets: Vec<Option<u64>>,
}

impl Recorded {
    pub(super) fn event(&mut self, event: BinaryEvent<'_>) {
        match event {
            BinaryEvent::FilePath { name, base, .. } => {
                self.file_paths.push((name.map(str::to_owned), self.events));
                self.bases.push(base);
            }
            BinaryEvent::Chunk(chunk) => self.chunk(chunk, None),
            BinaryEvent::ChunkWithCopybacks { chunk, offset, .. } => {
                self.chunk(chunk, Some(offset))
            }
            BinaryEvent::WindowGrown { .. } => {}
        }
        self.events += 1;
    }

    fn chunk(&mut self, chunk: &[u8], offset: Option<u64>) {
        self.chunks.push((chunk.as_ptr() as usize, chunk.to_vec()));
        self.offsets.push(offset);
    }
}

fn recorder(recorded: &mut Recorded) -> impl FnMut(BinaryEvent<'_>) + '_ {
    |event| recorded.event(event)
}

/// Copybacks for every file that can have them.
pub(super) fn copybacks_settings() -> CopybacksSettings {
    CopybacksSettings {
        min_len: 16,
        hard_min_len: 8,
        min_compression_ratio: 0.0,
        accepts_file: |_| true,
    }
}

/// A reader without copybacks, and one with them for every LZ-compressed file: both must
/// hand out the same bytes.
pub(super) fn readers(buffer_size: Option<usize>) -> [GenericBinaryReader; 2] {
    [
        GenericBinaryReader::new(buffer_size, None),
        GenericBinaryReader::new(buffer_size, Some(copybacks_settings())),
    ]
}

fn check(
    recorded: &Recorded,
    expected: &[u8],
    buffer_size: Option<usize>,
    file_path: Option<&str>,
) {
    // Exactly one file path, before everything else.
    assert_eq!(recorded.file_paths, [(file_path.map(str::to_owned), 0)]);

    let chunks = &recorded.chunks;
    assert!(chunks.iter().all(|(_, chunk)| !chunk.is_empty()));
    let joined: Vec<u8> = chunks.iter().flat_map(|(_, chunk)| chunk.clone()).collect();
    assert!(joined == expected, "the bytes differ from the input");

    // Offsets exactly for a file with copybacks, one chunk right after the other.
    let mut next_offset = None;
    for ((_, chunk), &offset) in chunks.iter().zip(&recorded.offsets) {
        assert_eq!(offset.is_some(), recorded.bases[0] != OffsetBase::None);
        if let (Some(offset), Some(next_offset)) = (offset, next_offset) {
            assert_eq!(
                offset, next_offset,
                "the chunks are not one after the other"
            );
        }
        next_offset = offset.map(|offset| offset + chunk.len() as u64);
    }

    // At most a buffer size, whole blocks but the last: the chunks of the inputs decoded in
    // place are where the decoder left them, at any address.
    let Some(size) = buffer_size else {
        return;
    };
    for (index, (_, chunk)) in chunks.iter().enumerate() {
        assert!(chunk.len() <= size, "chunk {index} is longer than {size}");
        if index + 1 < chunks.len() {
            assert_eq!(
                chunk.len() % CHUNK_BLOCK,
                0,
                "chunk {index} is not whole blocks"
            );
        }
    }
}

/// As [`check`], for an input that is not decoded in place: with a buffer size, every chunk
/// but the last is exactly that many bytes, and all of them are aligned to it.
fn check_exact(
    recorded: &Recorded,
    expected: &[u8],
    buffer_size: Option<usize>,
    file_path: Option<&str>,
) {
    check(recorded, expected, buffer_size, file_path);
    let Some(size) = buffer_size else {
        return;
    };
    let chunks = &recorded.chunks;
    for (index, (address, chunk)) in chunks.iter().enumerate() {
        assert_eq!(address % size, 0, "chunk {index} is not aligned to {size}");
        if index + 1 < chunks.len() {
            assert_eq!(chunk.len(), size, "chunk {index} is not whole");
        }
    }
}

#[test]
fn streams_split_into_exact_aligned_chunks() {
    for size in [64, 4096, 1 << 20, 2 * DEFAULT_OUTPUT_BUFFER_SIZE] {
        let mut reader = GenericBinaryReader::new(Some(size), None);
        for len in [
            0,
            1,
            size - 1,
            size,
            size + 1,
            2 * DEFAULT_OUTPUT_BUFFER_SIZE + 4099,
        ] {
            let data = sample(len);
            let mut recorded = Recorded::default();
            let mut stream = Trickle {
                data: &data,
                step: len,
            };
            reader
                .read_stream(&mut stream, recorder(&mut recorded))
                .unwrap();
            check_exact(&recorded, &data, Some(size), None);
        }
    }
}

#[test]
fn streams_pass_through_without_buffer_size() {
    let data = sample(DEFAULT_OUTPUT_BUFFER_SIZE + 12345);
    let mut recorded = Recorded::default();
    let mut stream = Trickle {
        data: &data,
        step: 0,
    };
    GenericBinaryReader::new(None, None)
        .read_stream(&mut stream, recorder(&mut recorded))
        .unwrap();
    check(&recorded, &data, None, None);
    // Each read goes out on its own, as it came.
    assert!(recorded.chunks.len() > data.len() / 5003);
}

#[test]
#[should_panic(expected = "power of two")]
fn buffer_size_must_be_a_power_of_two() {
    GenericBinaryReader::new(Some(3000), None);
}

/// Hands `data` over in windows of irregular sizes, alternately pushed from its own memory
/// and written in place.
struct Windows {
    data: Vec<u8>,
    bounds: Vec<(usize, usize)>,
}

impl BinaryDecoder for Windows {
    fn decode(&mut self, output: &mut impl DecodedOutput) -> Result<()> {
        for (index, &(start, end)) in self.bounds.iter().enumerate() {
            if index % 2 == 0 {
                output.push(&self.data[start..end]);
                continue;
            }
            let mut written = start;
            while written < end {
                let space = output.free_space();
                let count = space.len().min(end - written);
                space[..count].copy_from_slice(&self.data[written..written + count]);
                output.commit(count);
                written += count;
            }
        }
        Ok(())
    }
}

#[test]
fn pushed_and_written_output_come_in_stream_order() {
    let data = sample(2 * DEFAULT_OUTPUT_BUFFER_SIZE + 777);
    let mut bounds = Vec::new();
    let (mut start, mut step) = (0, 1);
    while start < data.len() {
        step = (step * 31 + 7) % 300_000 + 1;
        let end = (start + step).min(data.len());
        bounds.push((start, end));
        start = end;
    }
    let mut decoder = Windows {
        data: data.clone(),
        bounds,
    };

    for buffer_size in [None, Some(64), Some(1 << 16)] {
        let mut recorded = Recorded::default();
        GenericBinaryReader::new(buffer_size, None)
            .read_decoder(&mut decoder, recorder(&mut recorded))
            .unwrap();
        check_exact(&recorded, &data, buffer_size, None);
    }
}

pub(super) fn compress(data: &[u8], extension: &str) -> Vec<u8> {
    match extension {
        "gz" => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        }
        "lz4" => {
            let mut encoder = lz4::EncoderBuilder::new().build(Vec::new()).unwrap();
            encoder.write_all(data).unwrap();
            let (bytes, result) = encoder.finish();
            result.unwrap();
            bytes
        }
        "bz2" => {
            let mut encoder = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        }
        "xz" => {
            let mut encoder = liblzma::write::XzEncoder::new(Vec::new(), 1);
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        }
        "zst" | "zstd" => zstd::stream::encode_all(data, 1).unwrap(),
        "fa" => data.to_vec(),
        _ => unreachable!(),
    }
}

#[test]
fn files_decode_every_codec() {
    let directory =
        std::env::temp_dir().join(format!("ggcat-binary-reader-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let data = sample(DEFAULT_OUTPUT_BUFFER_SIZE + 54321);
    for extension in ["gz", "lz4", "bz2", "xz", "zst", "zstd", "fa"] {
        let path = directory.join(format!("input.{extension}"));
        std::fs::write(&path, compress(&data, extension)).unwrap();
        for buffer_size in [None, Some(4096), Some(DEFAULT_OUTPUT_BUFFER_SIZE)] {
            for mut reader in readers(buffer_size) {
                let mut recorded = Recorded::default();
                reader.read_file(&path, recorder(&mut recorded)).unwrap();
                if matches!(extension, "bz2" | "fa") {
                    check_exact(&recorded, &data, buffer_size, path.to_str());
                } else {
                    check(&recorded, &data, buffer_size, path.to_str());
                }
            }
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn archives_are_recognized_by_name() {
    for name in [
        "x.tar",
        "x.tar.gz",
        "dir/x.tar.xz",
        "x.fa.tar.zst",
        "x.tar.zstd",
        "x.tgz",
        "x.taz",
        "x.tbz",
        "x.tbz2",
        "x.tb2",
        "x.tz2",
        "x.txz",
        "x.tzst",
        "x.tlz4",
    ] {
        assert!(is_archive(Path::new(name)), "{name}");
    }
    for name in ["x.fa", "x.fa.gz", "tar", "x.tar.fa", "x.gz", "x.tgz.fa"] {
        assert!(!is_archive(Path::new(name)), "{name}");
    }
}

#[test]
fn a_member_is_split_from_its_archive_at_the_first_archive_name() {
    let split = |name: &str| split_archive_member(Path::new(name));
    let member =
        |archive: &str, member: &str| Some((PathBuf::from(archive), Some(PathBuf::from(member))));
    assert_eq!(
        split("/d/x.tar.gz:dir/a.fa"),
        member("/d/x.tar.gz", "dir/a.fa")
    );
    // The colons of the directories before it are not splits.
    assert_eq!(split("/d/a:b/x.tgz:a.fa"), member("/d/a:b/x.tgz", "a.fa"));
    // Those of nested archives stay in the member, as the reader names it.
    assert_eq!(
        split("x.tar:in.tar.xz:a.fa"),
        member("x.tar", "in.tar.xz:a.fa")
    );
    assert_eq!(split("x.tar:"), member("x.tar", ""));
    assert_eq!(
        split("/d/x.tar.zst"),
        Some((PathBuf::from("/d/x.tar.zst"), None))
    );
    assert_eq!(split("/d/x.fa"), None);
    assert_eq!(split("/d/a:b/x.fa.gz"), None);
}

#[test]
fn a_members_name_has_a_prefix_for_each_archive_it_is_nested_in() {
    let prefixes = |name| archive_prefixes(name).collect::<Vec<_>>();
    assert_eq!(
        prefixes("/d/x.tar:dir/in.tgz:a:b/deep.tar.xz:c.fa"),
        [
            "/d/x.tar",
            "/d/x.tar:dir/in.tgz",
            "/d/x.tar:dir/in.tgz:a:b/deep.tar.xz"
        ]
    );
    assert_eq!(prefixes("in.tgz:a.fa"), ["in.tgz"]);
    assert!(prefixes("/d/a:b/x.fa").is_empty());
    assert!(prefixes("/d/x.tar").is_empty());
}

/// The decoders in place, fed a few bytes per read: two streams back to back, as
/// concatenated files are, but for lz4, whose decoder stops after its first frame.
#[test]
fn in_place_decoders_read_from_small_reads() {
    let first = sample(DEFAULT_OUTPUT_BUFFER_SIZE + 999);
    let second = sample(70_000);
    let expected = [first.as_slice(), &second].concat();
    for extension in ["gz", "lz4", "xz", "zst"] {
        let compressed = match extension {
            "lz4" => compress(&expected, extension),
            _ => [compress(&first, extension), compress(&second, extension)].concat(),
        };
        let name = format!("input.fa.{extension}");
        for buffer_size in [None, Some(4096)] {
            for mut reader in readers(buffer_size) {
                let mut recorded = Recorded::default();
                let source = Trickle {
                    data: &compressed,
                    step: 0,
                };
                let may_track = reader.copybacks.is_some();
                let mut callback = recorder(&mut recorded);
                reader
                    .read_input(&name, Path::new(&name), source, may_track, &mut callback)
                    .unwrap();
                drop(callback);
                check(&recorded, &expected, buffer_size, Some(&name));
            }
        }
    }
}

/// `data` split in two and each half compressed on its own, back to back, as concatenating
/// two compressed files, or pbzip2, produces.
fn concatenated(data: &[u8], extension: &str) -> Vec<u8> {
    let (first, second) = data.split_at(data.len() / 2);
    [compress(first, extension), compress(second, extension)].concat()
}

#[test]
fn concatenated_streams_are_read_to_the_end() {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-binary-reader-concatenated-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let data = sample(DEFAULT_OUTPUT_BUFFER_SIZE + 54321);
    let member = sample(100_000);
    for extension in ["gz", "bz2", "xz", "zst"] {
        let path = directory.join(format!("input.fa.{extension}"));
        std::fs::write(&path, concatenated(&data, extension)).unwrap();
        for mut reader in readers(None) {
            let mut recorded = Recorded::default();
            reader.read_file(&path, recorder(&mut recorded)).unwrap();
            check(&recorded, &data, None, path.to_str());
        }

        // Both the archive and its member made of two streams.
        let name = format!("a.fa.{extension}");
        let tar = archive(&[(name.clone(), concatenated(&member, extension))]);
        let path = directory.join(format!("input.tar.{extension}"));
        std::fs::write(&path, concatenated(&tar, extension)).unwrap();
        for mut reader in readers(None) {
            let mut files = Vec::new();
            reader.read_file(&path, file_recorder(&mut files)).unwrap();
            assert_eq!(files.len(), 1, "{extension}");
            let name = format!("{}:{name}", path.display());
            check(&files[0], &member, None, Some(&name));
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// What follows the tar end marker is read too, so a damaged end of the compressed stream
/// is found: here a wrong gzip checksum, and a broken xz stream footer.
#[test]
fn the_end_of_an_archive_is_checked() {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-binary-reader-archive-end-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let tar = archive(&[("a.fa".into(), sample(100_000))]);
    // How far from the end the damaged byte is: the first byte of gzip's CRC-32, the
    // last of xz's footer magic.
    for (extension, from_end) in [("gz", 8), ("xz", 1)] {
        let mut compressed = compress(&tar, extension);
        let at = compressed.len() - from_end;
        compressed[at] ^= 0xff;
        let path = directory.join(format!("input.tar.{extension}"));
        std::fs::write(&path, compressed).unwrap();
        for mut reader in readers(None) {
            let result = reader.read_file(&path, |_| {});
            assert!(result.is_err(), "{extension}: the damage went unnoticed");
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// An lz4 input that stops inside its frame is an error, for a file of its own and for an
/// archive member alike.
#[test]
fn truncated_lz4_is_an_error() {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-binary-reader-truncated-lz4-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let mut truncated = compress(&sample(200_000), "lz4");
    truncated.truncate(truncated.len() - 100);

    let path = directory.join("input.fa.lz4");
    std::fs::write(&path, &truncated).unwrap();
    for mut reader in readers(None) {
        let result = reader.read_file(&path, |_| {});
        assert!(result.is_err(), "a truncated file went unnoticed");
    }

    let path = directory.join("input.tar");
    std::fs::write(&path, archive(&[("a.fa.lz4".into(), truncated)])).unwrap();
    for mut reader in readers(None) {
        let result = reader.read_file(&path, |_| {});
        assert!(result.is_err(), "a truncated member went unnoticed");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// `data` compressed as the extension of `name` says.
pub(super) fn encoded(name: &str, data: &[u8]) -> Vec<u8> {
    let extension = match codec_of(Path::new(name)) {
        Codec::Gzip => "gz",
        Codec::Lz4 => "lz4",
        Codec::Bzip2 => "bz2",
        Codec::Xz => "xz",
        Codec::Zstd => "zst",
        Codec::Plain => return data.to_vec(),
    };
    compress(data, extension)
}

/// A tar archive of `members`, with a directory and a symbolic link around them.
pub(super) fn archive(members: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    let mut directory = tar::Header::new_gnu();
    directory.set_entry_type(EntryType::Directory);
    directory.set_size(0);
    directory.set_mode(0o755);
    builder
        .append_data(&mut directory, "dir/", std::io::empty())
        .unwrap();
    for (path, data) in members {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        builder
            .append_data(&mut header, path, data.as_slice())
            .unwrap();
    }
    let mut link = tar::Header::new_gnu();
    link.set_entry_type(EntryType::Symlink);
    link.set_size(0);
    link.set_mode(0o777);
    builder.append_link(&mut link, "link.fa", "a.fa").unwrap();
    builder.into_inner().unwrap()
}

/// Records the events of each file apart, starting a new record at each file path.
pub(super) fn file_recorder(files: &mut Vec<Recorded>) -> impl FnMut(BinaryEvent<'_>) + '_ {
    |event| {
        if matches!(event, BinaryEvent::FilePath { .. }) {
            files.push(Recorded::default());
        }
        let recorded = files.last_mut().expect("an event before any file path");
        recorded.event(event);
    }
}

#[test]
fn archives_are_read_member_by_member() {
    let inner: Vec<(String, Vec<u8>)> = vec![
        ("g.fa".into(), sample(20_000)),
        ("h.fa.gz".into(), sample(10_000)),
    ];
    let mut members: Vec<(String, Vec<u8>)> = vec![
        ("a.fa".into(), sample(100_000)),
        ("dir/b.fq.gz".into(), sample(3 << 20)),
        ("c.fa.xz".into(), sample(50_000)),
        ("d.fa.zst".into(), sample(60_000)),
        ("e.fa.lz4".into(), sample(70_000)),
        ("f.fa.bz2".into(), sample(80_000)),
        ("empty.fa".into(), Vec::new()),
        // Longer than a tar header holds, so stored as a GNU long name.
        (
            format!("{}/long.fa", "nested-directory".repeat(8)),
            sample(1000),
        ),
    ];
    let encode = |members: &[(String, Vec<u8>)]| -> Vec<(String, Vec<u8>)> {
        members
            .iter()
            .map(|(name, data)| (name.clone(), encoded(name, data)))
            .collect()
    };
    let mut stored = encode(&members);
    stored.push((
        "inner.tgz".into(),
        encoded("inner.tgz", &archive(&encode(&inner))),
    ));
    stored.push(("readme.txt".into(), b"not a sequence\n".to_vec()));
    let tar = archive(&stored);

    // The archives have no file path, their members are named after them.
    members.extend(
        inner
            .into_iter()
            .map(|(name, data)| (format!("inner.tgz:{name}"), data)),
    );
    members.push(("readme.txt".into(), b"not a sequence\n".to_vec()));

    let directory = std::env::temp_dir().join(format!(
        "ggcat-binary-reader-archives-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    for extension in [
        "tar", "tar.gz", "tgz", "taz", "tar.xz", "txz", "tar.zst", "tzst", "tar.lz4", "tlz4",
        "tar.bz2", "tbz", "tbz2", "tb2", "tz2",
    ] {
        let path = directory.join(format!("input.{extension}"));
        std::fs::write(&path, encoded(path.to_str().unwrap(), &tar)).unwrap();
        for buffer_size in [None, Some(4096)] {
            for mut reader in readers(buffer_size) {
                let mut files = Vec::new();
                reader.read_file(&path, file_recorder(&mut files)).unwrap();
                assert_eq!(files.len(), members.len(), "{extension}");
                for (recorded, (name, data)) in files.iter().zip(&members) {
                    let name = format!("{}:{name}", path.display());
                    check(recorded, data, buffer_size, Some(&name));
                }
            }
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}
