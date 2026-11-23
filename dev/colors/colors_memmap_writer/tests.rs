use super::*;
use crate::{
    DefaultColorsSerializer, colors_manager::ColorMapReader,
    storage::deserializer::ColorsDeserializer,
};

/// Equal sets must get the same id, and the stored color map must give
/// each id its colors back.
#[test]
fn equal_sets_get_one_id_and_round_trip_through_the_color_map() {
    let path = std::env::temp_dir().join(format!("color-ids-{}.colors.dat", std::process::id()));
    let names: Vec<_> = (0..16).map(|i| format!("color_{i}")).collect();
    let writer =
        ColorsMemMapWriter::<DefaultColorsSerializer>::new(&path, &names, None, 1, false).unwrap();
    let id = writer.get_id(&[ColorRun::new(0, 8)]);
    assert_eq!(writer.get_id(&[ColorRun::new(0, 8)]), id);
    let other = writer.get_id(&[ColorRun::new(9, 4)]);
    assert_ne!(id, other);
    drop(writer);

    let mut reader = ColorsDeserializer::<DefaultColorsSerializer>::new(&path, true).unwrap();
    assert_eq!(reader.colors_subsets_count(), 2);
    let mut colors = Vec::new();
    reader.get_color_mappings(id, &mut colors);
    assert_eq!(colors, [0, 1, 2, 3, 4, 5, 6, 7]);
    reader.get_color_mappings(other, &mut colors);
    assert_eq!(colors, [9, 10, 11, 12]);
    drop(reader);
    std::fs::remove_file(path).unwrap();
}

/// With a remap, sets are told apart by their colors before it, and written after it.
#[test]
fn sets_are_written_remapped() {
    let path = std::env::temp_dir().join(format!(
        "color-ids-remapped-{}.colors.dat",
        std::process::id()
    ));
    let names: Vec<_> = (0..12).map(|i| format!("color_{i}")).collect();
    // Blocks of four: the first stays, the second goes up four, the third down four.
    let remap = ColorRemap::from_parts(2, vec![0, 4, 4u32.wrapping_neg()]);
    let writer =
        ColorsMemMapWriter::<DefaultColorsSerializer>::new(&path, &names, Some(remap), 1, false)
            .unwrap();
    // 5, 6, 7 and 8 are consecutive before the remap, not after: 9, 10, 11 and 4.
    let set = [ColorRun::new(1, 1), ColorRun::new(5, 4)];
    let id = writer.get_id(&set);
    assert_eq!(writer.get_id(&set), id);
    let other = writer.get_id(&[ColorRun::new(8, 1)]);
    assert_ne!(id, other);
    drop(writer);

    let mut reader = ColorsDeserializer::<DefaultColorsSerializer>::new(&path, true).unwrap();
    assert_eq!(reader.colors_subsets_count(), 2);
    let mut colors = Vec::new();
    reader.get_color_mappings(id, &mut colors);
    assert_eq!(colors, [1, 4, 9, 10, 11]);
    reader.get_color_mappings(other, &mut colors);
    assert_eq!(colors, [4]);
    drop(reader);
    std::fs::remove_file(path).unwrap();
}

/// A color map without a single set, as an input with no sequences leaves, can be opened,
/// and asking it for a set is a bounds error rather than a decode of whatever follows.
#[test]
fn a_color_map_without_sets_opens() {
    let path =
        std::env::temp_dir().join(format!("color-ids-empty-{}.colors.dat", std::process::id()));
    let names: Vec<_> = (0..4).map(|i| format!("color_{i}")).collect();
    drop(
        ColorsMemMapWriter::<DefaultColorsSerializer>::new(&path, &names, None, 1, false).unwrap(),
    );

    let mut reader = ColorsDeserializer::<DefaultColorsSerializer>::new(&path, true).unwrap();
    assert_eq!(reader.colors_subsets_count(), 0);
    let out_of_bounds = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        reader.get_color_mappings(0, &mut Vec::new())
    }));
    assert!(out_of_bounds.is_err());
    drop(reader);
    std::fs::remove_file(path).unwrap();
}
