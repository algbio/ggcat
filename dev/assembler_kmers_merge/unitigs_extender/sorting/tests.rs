use io::compressed_read::CompressedReadIndipendent;

use super::*;

#[test]
#[cfg(feature = "support_kmer_counters")]
fn linked_supertigs_preserve_kmer_abundance() {
    use colors::non_colored::NonColoredManager;
    use std::sync::Arc;

    let mut storage = Vec::new();
    // Each segment has constant abundance and overlaps its neighbor
    // by k - 1 bases: AAC (2), ACG (7), CGTT (5 per k-mer).
    let mut extender = SortingExtender::<NonColoredManager>::default();
    let sequence = CompressedReadIndipendent::from_plain(b"AACGTT", &mut storage);
    extender.supertigs = vec![
        Supertig {
            read: sequence.sub_slice(0..3),
            color: NonColoredManager,
            multiplicity: 2,
            next: 1,
            flags: 0,
        },
        Supertig {
            read: sequence.sub_slice(1..4),
            color: NonColoredManager,
            multiplicity: 7,
            next: 2,
            flags: IS_LINKED,
        },
        Supertig {
            read: sequence.sub_slice(2..6),
            color: NonColoredManager,
            multiplicity: 5,
            next: usize::MAX,
            flags: IS_LINKED,
        },
    ];
    let mut colors_data = UnitigExtensionColorsData::<NonColoredManager> {
        colors_global_table: Arc::new(()),
        unitigs_temp_colors: NonColoredManager,
        pending_color_set: Default::default(),
        temp_color_buffer: ((), Vec::new()),
    };
    let mut output = Vec::new();
    extender.process_reads::<hashes::default::MNHFactory, false, false>(
        &mut colors_data,
        &mut [],
        &(),
        &storage,
        3,
        2,
        |_, read, _, _, abundance| output.push((read.to_string(), abundance)),
    );
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].0, "AACGTT");
    assert_eq!(output[0].1.first, 2);
    assert_eq!(output[0].1.last, 5);
    assert_eq!(output[0].1.sum, 19);
}

fn create_read(read: &[u8], mpos: u16, storage: &mut Vec<u8>) -> DeserializedReadIndependent<()> {
    DeserializedReadIndependent {
        read: CompressedReadIndipendent::from_plain(read, storage),
        minimizer_pos: mpos,
        multiplicity: 1,
        ..Default::default()
    }
}

#[test]
fn test_sorting() {
    let mut storage = vec![];

    let mut reads = vec![
        create_read(b"TAAGTTCCAATTTCAGACCATCTCTTTGTGAATAAGTTCCAATTTCAGACCATCTCTTTGTGAATAAGTTCCAATTTCAGACCATCTCTTTGTGAA", 0, &mut storage),
        create_read(b"TAAGTTCCAATTTCAGACCATCTCTTTGTGAATAAGTTCCAATTTCAGACCATCTCTTTGTGAATAAGTTCCAATTCCAAACTCTTTGTGAATGCA", 0, &mut storage),
    ];

    reads.sort_unstable_by(|a, b| unsafe {
        println!(
            "Comparing {} with {} result: {:?}",
            a.read
                .as_reference(&storage)
                .sub_slice(a.minimizer_pos as usize..a.read.bases_count())
                .to_string(),
            b.read
                .as_reference(&storage)
                .sub_slice(b.minimizer_pos as usize..b.read.bases_count())
                .to_string(),
            a.read
                .get_centered_suffix_difference(
                    &b.read,
                    &storage,
                    a.minimizer_pos as usize,
                    b.minimizer_pos as usize,
                )
                .1
                .reverse()
        );

        a.read
            .get_centered_suffix_difference(
                &b.read,
                &storage,
                a.minimizer_pos as usize,
                b.minimizer_pos as usize,
            )
            .1
            .reverse()
    });

    println!("DEBUG NOW!!!!");
    for i in 0..1 {
        let a = &reads[i];
        let b = &reads[i + 1];
        println!(
            "A: {}",
            a.read
                .as_reference(&storage)
                .sub_slice(a.minimizer_pos as usize..a.read.bases_count())
                .to_string()
        );
        println!(
            "B: {}",
            b.read
                .as_reference(&storage)
                .sub_slice(b.minimizer_pos as usize..b.read.bases_count())
                .to_string()
        );
        println!("Compare at indes: {}", i);
        let res = unsafe {
            a.read
                .get_centered_suffix_difference(
                    &b.read,
                    &storage,
                    a.minimizer_pos as usize,
                    b.minimizer_pos as usize,
                )
                .1
                .reverse()
        };
        println!("Sorting result: {:?}", res);
    }

    let mut correct_reads = reads.clone();

    correct_reads.sort_unstable_by(|a, b| unsafe {
        let a = a
            .read
            .as_reference(&storage)
            .sub_slice(a.minimizer_pos as usize..a.read.bases_count())
            .to_string();
        let b = b
            .read
            .as_reference(&storage)
            .sub_slice(b.minimizer_pos as usize..b.read.bases_count())
            .to_string();
        a.cmp(&b).reverse()
    });

    println!("Sorted reads:");
    for (idx, read) in reads.iter().enumerate() {
        println!(
            "suffix: \t{}  {}: {} (minimizer_pos: {}, multiplicity: {})",
            read.read
                .as_reference(&storage)
                .sub_slice(read.minimizer_pos as usize..read.read.bases_count())
                .to_string(),
            idx,
            read.read.as_reference(&storage).to_string(),
            read.minimizer_pos,
            read.multiplicity,
        );
    }

    println!("Correct reads:");
    for (idx, read) in correct_reads.iter().enumerate() {
        println!(
            "suffix: \t{}  {}: {} (minimizer_pos: {}, multiplicity: {})",
            read.read
                .as_reference(&storage)
                .sub_slice(read.minimizer_pos as usize..read.read.bases_count())
                .to_string(),
            idx,
            read.read.as_reference(&storage).to_string(),
            read.minimizer_pos,
            read.multiplicity,
        );
    }

    // assert_eq!(reads.len(), 17);
}
