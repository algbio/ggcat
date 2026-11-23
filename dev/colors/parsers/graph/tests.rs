use crate::colors_manager::{
    MinimizerBucketingSeqColorData, MinimizerBucketingSeqColorDataIterable,
};
use crate::managers::multiple::UnitigsSerializerTempBuffer;
use crate::parsers::graph::MinBkMultipleColors;
use crate::parsers::{SequenceIdent, SingleSequenceInfo};
use config::ColorIndexType;
use io::concurrent::temp_reads::extra_data::SequenceExtraData;
use std::io::Cursor;

#[test]
fn graph_multiple_colors_structure() {
    let input_colors = "C:1:12 C:2:1 C:3:3 C:4:23 C:5:7 C:6:24";

    let mut extra_buffer = UnitigsSerializerTempBuffer { colors: vec![] };

    let colors = MinBkMultipleColors::create(
        SingleSequenceInfo {
            static_color: 0,
            sequence_ident: SequenceIdent::FASTA(input_colors.as_bytes()),
        },
        &mut extra_buffer,
    );

    let colors_count = colors.debug_count();
    assert_eq!(colors_count, 70);

    for start in 12..=70 {
        for end in (start + 1)..=70 {
            let subset = colors.get_subslice(start..end, false);
            assert_eq!(subset.debug_count(), end - start);

            let mut encoded_buffer = Vec::new();
            let mut cursor = Cursor::new(&mut encoded_buffer);

            subset.encode_extended(&extra_buffer, &mut cursor, 0, false, 0);

            let mut decoded_extra_buffer = UnitigsSerializerTempBuffer { colors: vec![] };

            let decoded = MinBkMultipleColors::decode_extended(
                &mut decoded_extra_buffer,
                &mut Cursor::new(encoded_buffer),
            )
            .unwrap();

            assert_eq!(
                decoded.debug_count(),
                end - start,
                "start: {}, end: {}",
                start,
                end
            );

            let original = <MinBkMultipleColors as MinimizerBucketingSeqColorDataIterable<
                '_,
                ColorIndexType,
            >>::get_iterator(&subset, &extra_buffer)
            .collect::<Vec<_>>();
            let decoded = <MinBkMultipleColors as MinimizerBucketingSeqColorDataIterable<
                '_,
                ColorIndexType,
            >>::get_iterator(&decoded, &decoded_extra_buffer)
            .collect::<Vec<_>>();

            assert_eq!(original, decoded);
        }
    }
}
