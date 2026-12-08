use super::*;
use crate::simd::{DEFAULT_BASES_CAPACITY, DEFAULT_IDENT_CAPACITY, LzMode};

/// A tar archive of `files`, each a name and its content.
fn archive(files: &[(&str, &str)]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, name, data.as_bytes())
            .unwrap();
    }
    builder.into_inner().unwrap()
}

/// The names `file_info` gets, with the information it is given, when it gives the n-th
/// file the colour `10 * n`; and each buffer's sequences, with their colour.
fn read(block: &(PathBuf, Option<u32>)) -> (Vec<(String, SequenceInfo)>, Vec<(usize, u32)>) {
    let settings = ParserSettings {
        keep_ident: false,
        copyback_size: None,
        min_seqlen: 1,
        record_indices: false,
        bases_capacity: DEFAULT_BASES_CAPACITY,
        ident_capacity: DEFAULT_IDENT_CAPACITY,
        lz_mode: LzMode::Off,
        copybacks_min_len: 0,
        copy_margin: 0,
        packet_lane_count: 0,
        lz_stream_limits: crate::simd::LzStreamLimits::hard_only(),
    };
    let (mut files, mut buffers) = (Vec::new(), Vec::new());
    FileSequencesStream::new().read_block(
        block,
        &settings,
        |name, info| {
            files.push((name.to_owned(), info));
            SequenceInfo {
                color: Some(10 * files.len() as u32),
            }
        },
        |buffer, info| {
            buffers.push((buffer.descriptions().len(), info.color.unwrap()));
            SequenceBuffer::new()
        },
    );
    (files, buffers)
}

#[test]
fn each_file_read_gets_the_information_given_for_its_name() {
    let directory = std::env::temp_dir().join(format!("ggcat-file-stream-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let block_info = SequenceInfo { color: Some(7) };

    let path = directory.join("input.tar");
    let members = [
        ("a.fa", ">a\nACGTACGTAC\n>b\nGGGGCCCCAA\n"),
        ("notes.txt", "not sequences\n"),
        ("dir/b.fq", "@c\nTTTTAAAACC\n+\nIIIIIIIIII\n"),
    ];
    std::fs::write(&path, archive(&members)).unwrap();
    let (files, buffers) = read(&(path.clone(), Some(7)));
    // The members that are not sequences are not named.
    let name = |member| format!("{}:{member}", path.display());
    assert_eq!(
        files,
        [(name("a.fa"), block_info), (name("dir/b.fq"), block_info)]
    );
    assert_eq!(buffers, [(2, 10), (1, 20)]);

    let path = directory.join("input.fa");
    std::fs::write(&path, ">a\nACGTACGTAC\n").unwrap();
    let (files, buffers) = read(&(path.clone(), Some(7)));
    assert_eq!(files, [(path.display().to_string(), block_info)]);
    assert_eq!(buffers, [(1, 10)]);
    std::fs::remove_dir_all(directory).unwrap();
}
