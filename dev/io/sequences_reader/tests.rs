use super::*;
use std::io::Write;

const FASTA: &[u8] = b">r1 desc\r\nACGTacgt\r\nNNXY\r\n>r2\nGGGG\nCC";
const FASTQ: &[u8] = b"@q1\nACGTN\n+\nIIIII\n@q2 x\nacgt\n+q2 x\nIIII\n";

fn records(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(ident, seq)| (ident.to_string(), seq.to_string()))
        .collect()
}

/// The records parsed from `path`, as (ident, sequence).
fn parse(path: &Path) -> Vec<(String, String)> {
    let mut parsed = Vec::new();
    SequencesReader::new().process_file_extended(
        path,
        |sequence| {
            parsed.push((
                String::from_utf8_lossy(sequence.ident_data).into_owned(),
                String::from_utf8_lossy(sequence.seq).into_owned(),
            ))
        },
        None,
        true,
        false,
    );
    parsed
}

fn fasta_records() -> Vec<(String, String)> {
    records(&[(">r1 desc", "ACGTACGTNNNN"), (">r2", "GGGGCC")])
}

fn fastq_records() -> Vec<(String, String)> {
    records(&[("@q1", "ACGTN"), ("@q2 x", "ACGT")])
}

#[test]
fn files_and_archive_members_get_their_own_parser() {
    let directory =
        std::env::temp_dir().join(format!("ggcat-sequences-reader-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();

    let fasta = directory.join("a.fa");
    std::fs::write(&fasta, FASTA).unwrap();
    assert_eq!(parse(&fasta), fasta_records());
    let fastq = directory.join("b.fq");
    std::fs::write(&fastq, FASTQ).unwrap();
    assert_eq!(parse(&fastq), fastq_records());

    // A line longer than a chunk, so it reaches the parser in parts.
    let long = vec![b'A'; 5 << 20];
    let long_fasta = [&b">long\n"[..], &long, b"\n"].concat();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(FASTQ).unwrap();
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in [
        ("a.fa", FASTA.to_vec()),
        ("dir/b.fq.gz", gzip.finish().unwrap()),
        ("readme.txt", b"not sequences\n".to_vec()),
        ("long.fa", long_fasta),
        ("c.fq", FASTQ.to_vec()),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        builder.append_data(&mut header, name, &data[..]).unwrap();
    }
    let archive = directory.join("input.tar");
    std::fs::write(&archive, builder.into_inner().unwrap()).unwrap();

    let mut expected = fasta_records();
    expected.extend(fastq_records());
    expected.push((">long".into(), String::from_utf8(long).unwrap()));
    expected.extend(fastq_records());
    assert!(parse(&archive) == expected);

    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn fasta_comment_lines_are_skipped_wherever_a_line_starts() {
    let directory = std::env::temp_dir().join(format!(
        "ggcat-sequences-reader-comments-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();

    // Before the first header, after a header, between sequence lines, between records, and
    // at the end without a line feed.
    let fasta = directory.join("comments.fa");
    std::fs::write(
        &fasta,
        b";first\n>r1 a\n;after the header\nACGT\n;inside\nGGCC\n>r2\nAAAA\n;between\n>r3\nCC\n;last",
    )
    .unwrap();
    let expected = records(&[(">r1 a", "ACGTGGCC"), (">r2", "AAAA"), (">r3", "CC")]);
    assert_eq!(parse(&fasta), expected);

    // A comment longer than a chunk, so it reaches the parser in parts.
    let comment = [&b";"[..], &vec![b'x'; 5 << 20]].concat();
    let long = directory.join("long.fa");
    std::fs::write(
        &long,
        [&b">r1\nACGT\n"[..], &comment, b"\nGG\n>r2\nTT\n"].concat(),
    )
    .unwrap();
    assert_eq!(parse(&long), records(&[(">r1", "ACGTGG"), (">r2", "TT")]));

    std::fs::remove_dir_all(directory).unwrap();
}
