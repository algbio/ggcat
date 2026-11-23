use super::*;
use io::sequences_stream::SequenceInfo;
use io::sequences_stream::general::DynamicSequencesStream;
use std::sync::Arc;
use utils::dna_sequence::DnaSequence;

impl ColorAssigner {
    /// The names of all the colours so far, by their index, as [`Self::file_color`] gave them,
    /// those of the ranges that no member got empty.
    fn color_names(&self) -> Vec<String> {
        self.named.lock().names.clone()
    }
}

fn file(path: &str, color: Option<ColorIndexType>) -> GeneralSequenceBlockData {
    GeneralSequenceBlockData::FILE((PathBuf::from(path), color))
}

/// The paths and colours of the files to read.
fn files(blocks: &[GeneralSequenceBlockData]) -> Vec<(&str, Option<ColorIndexType>)> {
    blocks
        .iter()
        .map(|block| match block {
            GeneralSequenceBlockData::FILE((path, color)) => (path.to_str().unwrap(), *color),
            GeneralSequenceBlockData::Dynamic(_) => ("dynamic", None),
        })
        .collect()
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// The colours that have a name, and how many colours there are, unnamed ones included.
fn named(assigner: &ColorAssigner) -> (Vec<(usize, String)>, usize) {
    let all = assigner.color_names();
    let named = all.iter().cloned().enumerate();
    (
        named.filter(|(_, name)| !name.is_empty()).collect(),
        all.len(),
    )
}

fn indexed(names: &[(usize, &str)]) -> Vec<(usize, String)> {
    names
        .iter()
        .map(|(color, name)| (*color, name.to_string()))
        .collect()
}

#[test]
fn files_take_the_input_order_and_members_new_colors_as_they_are_read() {
    let blocks = vec![
        file("a.fa", None),
        file("d/x.tar", None),
        file("b.fq.gz", None),
    ];
    let (assigner, to_read) = ColorAssigner::new(blocks, &[]).unwrap();
    assert_eq!(
        files(&to_read),
        [("a.fa", Some(0)), ("d/x.tar", None), ("b.fq.gz", Some(1))]
    );
    assert_eq!(assigner.file_color(0, "a.fa"), 0);
    // The members' colours come from a range of 2048, from a multiple of 2048, the rest of
    // it unnamed.
    assert_eq!(assigner.file_color(1, "d/x.tar:m.fa"), 2048);
    assert_eq!(assigner.file_color(1, "d/x.tar:dir/n.fq"), 2049);
    // A member of the same name again: the same colour.
    assert_eq!(assigner.file_color(1, "d/x.tar:m.fa"), 2048);
    assert_eq!(assigner.file_color(2, "b.fq.gz"), 1);
    assert_eq!(
        named(&assigner),
        (
            indexed(&[
                (0, "a.fa"),
                (1, "b.fq.gz"),
                (2048, "d/x.tar:m.fa"),
                (2049, "d/x.tar:dir/n.fq")
            ]),
            2 * 2048
        )
    );
    // Packed: no colour without a name.
    let (remap, packed) = assigner.packed_colors();
    let remap = remap.unwrap();
    assert_eq!(
        packed,
        names(&["a.fa", "b.fq.gz", "d/x.tar:m.fa", "d/x.tar:dir/n.fq"])
    );
    assert_eq!(
        [0, 1, 2048, 2049].map(|color| remap.map(color)),
        [0, 1, 2, 3]
    );
    assert!(assigner.assigns_while_reading());
    assert!(assigner.unmatched_mappings().is_empty());
}

#[test]
fn a_list_maps_archives_and_members_and_the_other_members_get_their_own() {
    let blocks = vec![
        file("d/x.tar.gz", Some(0)),
        file("d/x.tar.gz:s/a.fa", Some(1)),
        file("d/l.fa", Some(2)),
        file("d/y.tar:b.fa", Some(1)),
        file("d/x.tar.gz:missing.fa", Some(2)),
        file("d/y.tar:dir//c.fa", Some(0)),
    ];
    let list = names(&["all", "special", "loose"]);
    let (assigner, to_read) = ColorAssigner::new(blocks, &list).unwrap();
    // Each archive once, where it is first named.
    assert_eq!(
        files(&to_read),
        [("d/x.tar.gz", None), ("d/l.fa", Some(2)), ("d/y.tar", None)]
    );
    assert_eq!(assigner.file_color(0, "d/x.tar.gz:s/a.fa"), 1);
    assert_eq!(assigner.file_color(0, "d/x.tar.gz:other.fa"), 0);
    assert_eq!(assigner.file_color(1, "d/l.fa"), 2);
    assert_eq!(assigner.file_color(2, "d/y.tar:b.fa"), 1);
    // Member paths are compared by their components.
    assert_eq!(assigner.file_color(2, "d/y.tar:dir/c.fa"), 0);
    assert_eq!(assigner.file_color(2, "d/y.tar:e.fa"), 2048);
    assert_eq!(
        named(&assigner),
        (
            indexed(&[
                (0, "all"),
                (1, "special"),
                (2, "loose"),
                (2048, "d/y.tar:e.fa")
            ]),
            2 * 2048
        )
    );
    let (remap, packed) = assigner.packed_colors();
    assert_eq!(packed, names(&["all", "special", "loose", "d/y.tar:e.fa"]));
    assert_eq!(remap.unwrap().map(2048), 3);
    assert_eq!(assigner.unmatched_mappings(), ["d/x.tar.gz:missing.fa"]);
    assert!(assigner.assigns_while_reading());
}

#[test]
fn a_member_takes_the_mapping_of_the_innermost_archive_it_is_nested_in() {
    let blocks = vec![
        file("d/x.tar", Some(0)),
        file("d/x.tar:in.tgz", Some(1)),
        file("d/x.tar:in.tgz:a:b/deep.tar.xz", Some(2)),
        file("d/x.tar:in.tgz:a:b/deep.tar.xz:own.fa", Some(3)),
        file("d/x.tar:never.tar", Some(3)),
        file("d/y.tar:dir//in.tar:own.fa", Some(1)),
        file("d/y.tar:dir/in.tar", Some(2)),
    ];
    let list = names(&["outer", "inner", "deep", "own"]);
    let (assigner, to_read) = ColorAssigner::new(blocks, &list).unwrap();
    assert_eq!(files(&to_read), [("d/x.tar", None), ("d/y.tar", None)]);
    assert_eq!(assigner.file_color(0, "d/x.tar:a.fa"), 0);
    assert_eq!(assigner.file_color(0, "d/x.tar:in.tgz:b.fa"), 1);
    assert_eq!(
        assigner.file_color(0, "d/x.tar:in.tgz:a:b/deep.tar.xz:c.fa"),
        2
    );
    assert_eq!(
        assigner.file_color(0, "d/x.tar:in.tgz:a:b/deep.tar.xz:own.fa"),
        3
    );
    // A directory's colon ends no archive: `a` is not one.
    assert_eq!(assigner.file_color(0, "d/x.tar:in.tgz:a:c.fa"), 1);
    // With no colour for the outer archive, its other members get their own.
    assert_eq!(assigner.file_color(1, "d/y.tar:dir/in.tar:own.fa"), 1);
    assert_eq!(assigner.file_color(1, "d/y.tar:dir/in.tar:b.fa"), 2);
    assert_eq!(assigner.file_color(1, "d/y.tar:c.fa"), 2048);
    assert_eq!(assigner.unmatched_mappings(), ["d/x.tar:never.tar"]);
    let (remap, packed) = assigner.packed_colors();
    assert_eq!(
        packed,
        names(&["outer", "inner", "deep", "own", "d/y.tar:c.fa"])
    );
    assert_eq!(remap.unwrap().map(2048), 4);
}

#[test]
fn an_archive_or_member_mapped_two_colors_is_an_error() {
    let new = |blocks| ColorAssigner::new(blocks, &[]).map(|(_, to_read)| to_read.len());
    assert!(new(vec![file("x.tar", Some(0)), file("x.tar", Some(1))]).is_err());
    assert!(
        new(vec![
            file("x.tar:a.fa", Some(0)),
            file("x.tar:a.fa", Some(1))
        ])
        .is_err()
    );
    assert!(new(vec![file("x.tar:", Some(0))]).is_err());
    // The same colour twice is the same mapping.
    assert_eq!(
        new(vec![file("x.tar", Some(0)), file("x.tar", Some(0))]).unwrap(),
        1
    );
    let (assigner, _) = ColorAssigner::new(
        vec![file("x.tar", Some(0)), file("x.tar:a.fa", Some(1))],
        &[],
    )
    .unwrap();
    assert!(!assigner.assigns_while_reading());
}

struct NoRecords;

impl DynamicSequencesStream for NoRecords {
    fn read_block(
        &self,
        _block: usize,
        _copy_ident_data: bool,
        _partial_read_copyback: Option<usize>,
        _callback: &mut dyn FnMut(DnaSequence<'_, &[u8]>, SequenceInfo),
    ) {
    }

    fn estimated_base_count(&self, _block: usize) -> u64 {
        0
    }
}

#[test]
fn with_names_given_colorless_files_and_streams_take_their_index() {
    let blocks = vec![
        file("a.fa", None),
        file("x.tar", None),
        GeneralSequenceBlockData::Dynamic((Arc::new(NoRecords), 0)),
        file("b.fa", None),
    ];
    let given = names(&["n0", "n1", "n2", "n3"]);
    let (assigner, to_read) = ColorAssigner::new(blocks, &given).unwrap();
    assert_eq!(
        files(&to_read),
        [
            ("a.fa", Some(0)),
            ("x.tar", None),
            ("dynamic", None),
            ("b.fa", Some(3))
        ]
    );
    assert_eq!(assigner.input_color(2), 2);
    assert_eq!(assigner.file_color(1, "x.tar:m.fa"), 2048);
    let (remap, packed) = assigner.packed_colors();
    assert_eq!(packed, names(&["n0", "n1", "n2", "n3", "x.tar:m.fa"]));
    assert_eq!(remap.unwrap().map(2048), 4);
}

#[test]
fn the_ranges_are_as_large_as_the_bound_allows_from_8_to_2048() {
    assert_eq!(prealloc_count(0, 1), 2048);
    assert_eq!(prealloc_count(100_000, 1000), 2048);
    // 2^18 archives: 2048 colours each would reach 2^29 exactly.
    assert_eq!(prealloc_count(0, 1 << 18), 1024);
    // One archive fewer leaves room for 2048 colours decided, not one more.
    assert_eq!(prealloc_count(2047, (1 << 18) - 1), 2048);
    assert_eq!(prealloc_count(2048, (1 << 18) - 1), 1024);
    // At least 8, even past the bound.
    assert_eq!(prealloc_count(0, 1 << 26), 8);
    assert_eq!(prealloc_count((1 << 29) - 1, 1), 8);
    assert_eq!(prealloc_count(0, 0), 2048);
}

/// `a.fa`, then the archives `x.tar` and `y.tar`, read with their members interleaved:
/// x's first 2048 and one more, y's three, in `x_first` order or y's first.
fn read_interleaved(x_first: bool) -> ColorAssigner {
    let blocks = vec![file("a.fa", None), file("x.tar", None), file("y.tar", None)];
    let (assigner, _) = ColorAssigner::new(blocks, &[]).unwrap();
    let mut x = vec!["x.tar:m0.fa".to_string(), "x.tar:m1.fa".to_string()];
    // A nested archive's members are the outer archive's.
    x.push("x.tar:in.tgz:a.fa".to_string());
    x.extend((3..2048).map(|member| format!("x.tar:m{member}.fa")));
    x.push("x.tar:last.fa".to_string());
    let y = ["y.tar:n0.fa", "y.tar:n1.fa", "y.tar:n2.fa"];
    let (mut x, mut y) = (x.iter(), y.iter());
    loop {
        let (first, second) = match x_first {
            true => (
                x.next().map(|name| (1, name.as_str())),
                y.next().map(|name| (2, *name)),
            ),
            false => (
                y.next().map(|name| (2, *name)),
                x.next().map(|name| (1, name.as_str())),
            ),
        };
        if first.is_none() && second.is_none() {
            break;
        }
        for (input, name) in first.into_iter().chain(second) {
            assigner.file_color(input, name);
        }
    }
    assigner
}

#[test]
fn each_archive_gives_its_members_consecutive_colors_range_after_range() {
    let assigner = read_interleaved(true);
    let color = |input, name| assigner.file_color(input, name);
    // x's first range, after a's block, then y's, then x's second.
    assert_eq!(color(1, "x.tar:m0.fa"), 2048);
    assert_eq!(color(2, "y.tar:n0.fa"), 2 * 2048);
    assert_eq!(color(1, "x.tar:m1.fa"), 2049);
    assert_eq!(color(1, "x.tar:in.tgz:a.fa"), 2050);
    assert_eq!(color(1, "x.tar:m2047.fa"), 2 * 2048 - 1);
    assert_eq!(color(2, "y.tar:n2.fa"), 2 * 2048 + 2);
    assert_eq!(color(1, "x.tar:last.fa"), 3 * 2048);
    let names = assigner.color_names();
    assert_eq!(names.len(), 4 * 2048);
    assert!(names[1..2048].iter().all(String::is_empty));
    assert!(names[2 * 2048 + 3..3 * 2048].iter().all(String::is_empty));
    assert!(names[3 * 2048 + 1..].iter().all(String::is_empty));
}

#[test]
fn packed_colors_follow_the_inputs_with_no_gap_whatever_order_they_are_read_in() {
    let x_first = read_interleaved(true);
    let y_first = read_interleaved(false);
    let (remap, packed) = x_first.packed_colors();
    let remap = remap.unwrap();
    // a, then x's 2049 members in order, then y's 3.
    assert_eq!(packed.len(), 1 + 2049 + 3);
    assert_eq!(packed[0], "a.fa");
    assert_eq!(packed[3], "x.tar:in.tgz:a.fa");
    assert_eq!(packed[2049], "x.tar:last.fa");
    assert_eq!(
        packed[2050..],
        names(&["y.tar:n0.fa", "y.tar:n1.fa", "y.tar:n2.fa"])
    );
    let (other_remap, other_packed) = y_first.packed_colors();
    let other_remap = other_remap.unwrap();
    assert_eq!(packed, other_packed);
    for (packed_color, name) in packed.iter().enumerate().skip(1) {
        let input = if name.starts_with("x.tar") { 1 } else { 2 };
        let color = x_first.file_color(input, name);
        let other_color = y_first.file_color(input, name);
        assert_eq!(remap.map(color) as usize, packed_color, "{name}");
        assert_eq!(
            other_remap.map(other_color) as usize,
            packed_color,
            "{name}"
        );
    }
}

#[test]
fn remapped_runs_are_cut_at_the_blocks_and_canonical() {
    let assigner = read_interleaved(true);
    let remap = assigner.packed_colors().0.unwrap();
    // a; x's m2047 and y's n0, consecutive before the remap only; x's last.
    let runs = [
        ColorRun::new(0, 1),
        ColorRun::new(2 * 2048 - 1, 2),
        ColorRun::new(3 * 2048, 1),
    ];
    let mut out = Vec::new();
    // a stays; m2047, last and n0 become 2048, 2049 and 2050: one run.
    assert_eq!(
        remap.map_runs(&runs, &mut out),
        [ColorRun::new(0, 1), ColorRun::new(2048, 3)]
    );
    // y's n0 and n1 alone: one run both before and after.
    assert_eq!(
        remap.map_runs(&[ColorRun::new(2 * 2048, 2)], &mut out),
        [ColorRun::new(2050, 2)]
    );
}

#[test]
fn with_no_archive_read_nothing_is_remapped() {
    let blocks = vec![file("a.fa", None), file("b.fa", None)];
    let (assigner, _) = ColorAssigner::new(blocks, &[]).unwrap();
    assert_eq!(assigner.packed_colors(), (None, names(&["a.fa", "b.fa"])));
}
