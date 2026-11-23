use super::*;

/// The lines of a file of `chunks`, as `process_lines` hands its chunks over: each line
/// joined across the chunks it was split between.
fn lines(chunks: &[&[u8]]) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = Vec::new();
    let mut after_carriage_return = false;
    for &chunk in chunks {
        let chunk_lines = ChunkLines {
            chunk,
            end_of_file: false,
            after_carriage_return,
        };
        chunk_lines.for_each(|part, partial, _| {
            line.extend_from_slice(part);
            if !partial {
                lines.push(String::from_utf8(std::mem::take(&mut line)).unwrap());
            }
        });
        after_carriage_return = chunk.last() == Some(&b'\r');
    }
    if !line.is_empty() {
        lines.push(String::from_utf8(line).unwrap());
    }
    lines
}

/// A line ends at a `\r`, and at a `\n` not right after one: `\n\r`, `\r\r\n` and `\r\n\n`
/// are two line ends, an empty line between them.
#[test]
fn carriage_returns_and_line_feeds_end_lines() {
    let cases: [(&[u8], &[&str]); 7] = [
        (b"a\rb\n", &["a", "b"]),
        (b"a\r\nb\n", &["a", "b"]),
        (b"a\n\rb\n", &["a", "", "b"]),
        (b"a\r\r\nb\n", &["a", "", "b"]),
        (b"a\r\n\nb\n", &["a", "", "b"]),
        (b"a\rb", &["a", "b"]),
        (b"\r\r", &["", ""]),
    ];
    for (input, expected) in cases {
        assert_eq!(lines(&[input]), expected, "{}", input.escape_ascii());
    }
}

/// A `\r` that ends a chunk ends its line, which is not partial: a `\n` that starts the next
/// chunk is the rest of a `\r\n` split between them, and adds no line.
#[test]
fn a_carriage_return_ending_a_chunk_ends_its_line() {
    let mut parts = Vec::new();
    ChunkLines {
        chunk: b"ab\r",
        end_of_file: false,
        after_carriage_return: false,
    }
    .for_each(|line, partial, _| parts.push((line.to_vec(), partial)));
    assert_eq!(parts, [(b"ab".to_vec(), false)]);
    assert!(!LinesReader::ends_mid_line(b"ab\r"));
    assert!(!LinesReader::ends_mid_line(b"ab\n"));
    assert!(LinesReader::ends_mid_line(b"a\rb"));
    let cases: [(&[&[u8]], &[&str]); 6] = [
        (&[b"a\r", b"b\n"], &["a", "b"]),
        (&[b"a\r", b"\nb\n"], &["a", "b"]),
        (&[b"a\r", b"\n\nb\n"], &["a", "", "b"]),
        (&[b"a\r", b"\rb\n"], &["a", "", "b"]),
        (&[b"a", b"\r", b"\n", b"b\n"], &["a", "b"]),
        (&[b"a\n", b"\nb\n"], &["a", "", "b"]),
    ];
    for (chunks, expected) in cases {
        assert_eq!(lines(chunks), expected, "{chunks:?}");
    }
}

#[test]
fn every_file_is_finished_before_the_next_starts() {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in [("a.txt", &b"one\ntwo"[..]), ("b.txt", b"three\r\n")] {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        builder.append_data(&mut header, name, data).unwrap();
    }
    let directory = std::env::temp_dir().join(format!("ggcat-lines-reader-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("input.tar");
    std::fs::write(&path, builder.into_inner().unwrap()).unwrap();

    let mut events = Vec::new();
    let events_cell = std::cell::RefCell::new(&mut events);
    LinesReader::new().process_lines(
        &path,
        |name| {
            let name = name.unwrap().to_owned();
            events_cell.borrow_mut().push(format!("new {name}"));
            name
        },
        |name, lines| {
            lines.for_each(|line, partial, finished| {
                let line = String::from_utf8_lossy(line);
                events_cell
                    .borrow_mut()
                    .push(format!("{name}: {line:?} {partial} {finished}"));
            })
        },
        false,
    );
    std::fs::remove_dir_all(directory).unwrap();

    let a = format!("{}:a.txt", path.display());
    let b = format!("{}:b.txt", path.display());
    assert_eq!(
        events,
        [
            format!("new {a}"),
            format!("{a}: \"one\" false false"),
            format!("{a}: \"two\" true false"),
            format!("{a}: \"\" false true"),
            format!("new {b}"),
            format!("{b}: \"three\" false false"),
            format!("{b}: \"\" false true"),
        ]
    );
}
