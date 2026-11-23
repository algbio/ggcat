use crate::colors_manager::ColorsMergeManager;

use super::{KmerSerializedColor, MultipleColorsManager, UnitigsSerializerTempBuffer};

fn run_remove(range: std::ops::Range<usize>, runs: &[(u32, usize)]) -> Vec<(u32, usize)> {
    let mut buffer = UnitigsSerializerTempBuffer {
        colors: runs
            .iter()
            .map(|(color, counter)| KmerSerializedColor {
                color: *color,
                counter: *counter as _,
            })
            .collect(),
    };

    MultipleColorsManager::remove_colors_range(&mut buffer, range);

    buffer
        .colors
        .into_iter()
        .map(|run| (run.color, run.counter as usize))
        .collect()
}

#[test]
fn remove_colors_range_uses_half_open_offsets() {
    assert_eq!(
        run_remove(2..5, &[(1, 2), (2, 3), (3, 2)]),
        vec![(1, 2), (3, 2)]
    );
}

#[test]
fn remove_colors_range_merges_adjacent_runs_after_splice() {
    assert_eq!(run_remove(2..4, &[(1, 2), (2, 2), (1, 3)]), vec![(1, 5)]);
}

#[test]
fn remove_colors_range_leaves_buffer_unchanged_for_empty_range() {
    assert_eq!(
        run_remove(3..3, &[(1, 2), (2, 2), (3, 1)]),
        vec![(1, 2), (2, 2), (3, 1)]
    );
}

#[test]
fn remove_colors_range_preserves_both_sides_when_splitting_one_run() {
    assert_eq!(run_remove(2..4, &[(1, 6)]), vec![(1, 4)]);
}
