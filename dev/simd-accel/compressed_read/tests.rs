use super::*;

/// Packs `codes` four per byte.
fn packed(codes: &[u8]) -> Vec<u8> {
    codes
        .chunks(4)
        .map(|chunk| {
            (chunk.iter().enumerate()).fold(0, |byte, (index, code)| byte | code << (2 * index))
        })
        .collect()
}

#[test]
fn prints_its_bases() {
    // T G C A G T A C
    let data = packed(&[2, 3, 1, 0, 3, 2, 0, 1]);
    assert_eq!(
        format!("{:?}", SimdCompressedRead::new(&data, 0, 8)),
        "TGCAGTAC"
    );
    assert_eq!(
        format!("{:?}", SimdCompressedRead::new(&data, 1, 6)),
        "GCAGTA"
    );
    assert_eq!(format!("{:?}", SimdCompressedRead::new(&data, 3, 0)), "");
}

#[test]
#[should_panic(expected = "overflow")]
fn rejects_bases_past_the_data() {
    let data = packed(&[0; 8]);
    SimdCompressedRead::new(&data, 1, 8);
}
