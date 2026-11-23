use super::ColorIndexSerializer;
use crate::bucket_colors::{ColorRun, runs_from_colors};
use config::ColorIndexType;
use io::varint::{BufVarintSource, ReadVarintSource, SliceVarintSource, encode_varint};
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::io::{BufReader, Write};

fn runs_of(colors: &[ColorIndexType]) -> Vec<ColorRun> {
    let mut runs = Vec::new();
    runs_from_colors(colors, &mut runs);
    runs
}

/// The encoder exactly as it was before it was driven by runs: one pass over
/// the colors, discovering equal differences with a two-element look-ahead.
/// Kept only here, as the reference the run-driven encoder is held to. The
/// color map is a persistent format, so "equivalent" is not enough -- the
/// bytes have to match.
fn serialize_colors_from_colors(writer: &mut impl Write, colors: &[ColorIndexType]) {
    encode_varint(|b| writer.write_all(b), (colors[0] as u64) + 2).unwrap();

    let mut last_color = colors[0];

    let mut encode_2order = false;
    let mut encode_2order_value = 0;
    let mut encode_2order_count = 0;

    for i in 1..colors.len() {
        let current_diff = colors[i] - last_color;

        let mut flush_2ndorder = false;

        if i + 1 < colors.len() {
            let next_diff = colors[i + 1] - colors[i];

            if current_diff == next_diff {
                if !encode_2order {
                    if i + 2 < colors.len() && (colors[i + 2] - colors[i + 1] == current_diff) {
                        encode_varint(|b| writer.write_all(b), 1).unwrap();
                        encode_2order_count = 2;
                        encode_2order = true;
                        encode_2order_value = current_diff;
                    }
                } else {
                    encode_2order_count += 1;
                }
            } else if encode_2order {
                flush_2ndorder = true;
            }
        } else if encode_2order {
            flush_2ndorder = true;
        }

        if flush_2ndorder {
            encode_varint(|b| writer.write_all(b), encode_2order_value as u64).unwrap();
            encode_varint(|b| writer.write_all(b), encode_2order_count).unwrap();
            encode_2order = false;
        } else if !encode_2order {
            encode_varint(|b| writer.write_all(b), (current_diff + 1) as u64).unwrap();
        }

        last_color = colors[i];
    }
    encode_varint(|b| writer.write_all(b), 0).unwrap();
}

/// Every source has to decode the same subset. The buffered one is checked
/// at capacities that cut the buffer mid-varint, so its byte fallback is
/// exercised as well as its word path.
fn color_subset_encoding(colors: &[ColorIndexType]) {
    let mut buffer = Vec::new();

    ColorIndexSerializer::serialize_colors(&mut buffer, &runs_of(colors));

    let mut reference = Vec::new();
    serialize_colors_from_colors(&mut reference, colors);
    assert_eq!(buffer, reference, "{colors:?}");

    let mut des_colors = Vec::new();
    let mut source = SliceVarintSource::new(&buffer);
    ColorIndexSerializer::deserialize_colors(&mut source, &mut des_colors);
    assert_eq!(colors, des_colors.as_slice());
    assert_eq!(source.position(), buffer.len());

    for capacity in [1, 3, 8, 64] {
        let mut buffered = BufReader::with_capacity(capacity, buffer.as_slice());
        let mut source = BufVarintSource::new(&mut buffered);
        let mut des_colors = Vec::new();
        ColorIndexSerializer::deserialize_colors(&mut source, &mut des_colors);
        assert_eq!(colors, des_colors.as_slice(), "at capacity {capacity}");
    }

    let mut stream = buffer.as_slice();
    let mut source = ReadVarintSource::new(&mut stream);
    let mut des_colors = Vec::new();
    ColorIndexSerializer::deserialize_colors(&mut source, &mut des_colors);
    assert_eq!(colors, des_colors.as_slice());
}

#[test]
fn colors_subset_encoding_test() {
    color_subset_encoding(&[0, 1, 2, 3, 4, 5, 6, 7]);

    color_subset_encoding(&[0]);
    color_subset_encoding(&[1]);

    color_subset_encoding(&[1, 2, 5, 10, 15, 30, 45]);

    color_subset_encoding(&[1, 100, 200, 300, 400, 800]);

    color_subset_encoding(&[
        3, 6, 9, 12, 70, 71, 72, 73, 74, 88, 95, 100, 105, 110, 198, 384,
    ]);
}

/// The shapes where reading runs instead of colors could diverge: equal gaps
/// spanning several one-color runs, runs at exactly the two and three
/// element thresholds of the second-order escape, a run adjoining a stretch
/// of equal gaps, and the top of the color space.
#[test]
fn run_driven_encoding_matches_the_reference_on_the_awkward_shapes() {
    let cases: Vec<Vec<ColorIndexType>> = vec![
        // Equal gaps across one-color runs: a second-order stretch that a
        // run-driven encoder only sees by joining consecutive gaps.
        vec![0, 5, 10, 15, 20],
        vec![0, 5, 10],
        vec![0, 5, 10, 15, 16, 17, 18],
        // A run, then equal gaps, then another run.
        vec![0, 1, 2, 3, 10, 20, 30, 40, 41, 42, 43, 44],
        // Runs at each threshold.
        vec![0, 1],
        vec![0, 1, 2],
        vec![0, 1, 2, 3],
        vec![0, 1, 2, 3, 100, 101],
        // Gaps equal to a run's interior difference must not join it.
        vec![0, 1, 2, 3, 4, 5, 6],
        // Alternating, so no stretch ever reaches three.
        vec![0, 2, 5, 7, 10, 12],
        // The top of the space. A set spanning it from zero is left out on
        // purpose: the persistent format writes differences biased by one as
        // `ColorIndexType`, so a difference of the whole space has never
        // been expressible in it. Color identifiers are handed out densely
        // from zero, so no difference can reach that far.
        vec![u32::MAX],
        vec![u32::MAX - 1, u32::MAX],
        vec![u32::MAX - 3, u32::MAX - 2, u32::MAX - 1, u32::MAX],
    ];
    for colors in cases {
        color_subset_encoding(&colors);
    }
}

/// Randomized sets over the same mix of consecutive and sparse colors the
/// bucket codec is exercised with. The color map is persistent, so this is
/// the check that the format did not move.
#[test]
fn run_driven_encoding_matches_the_reference_on_random_sets() {
    let mut rng = StdRng::seed_from_u64(0x0c01_0125);
    for _ in 0..5000 {
        let mut colors = vec![rng.gen_range(0..1000u32)];
        for _ in 0..rng.gen_range(0..200) {
            // A mix heavy enough in unit gaps to build long runs, and in
            // repeated gaps to build second-order stretches out of them.
            let gap = match rng.gen_range(0..10) {
                0..=5 => 1,
                6 | 7 => 3,
                8 => rng.gen_range(2..10),
                _ => rng.gen_range(2..100000),
            };
            colors.push(colors.last().unwrap() + gap);
        }
        color_subset_encoding(&colors);
    }
}

/// A run of any length is one iteration rather than one per color, so a
/// million consecutive colors must encode without ever touching one.
#[test]
fn a_long_run_encodes_from_its_two_endpoints() {
    let mut buffer = Vec::new();
    ColorIndexSerializer::serialize_colors(&mut buffer, &[ColorRun::new(0, 1_000_000)]);

    let colors: Vec<ColorIndexType> = (0..1_000_000).collect();
    let mut reference = Vec::new();
    serialize_colors_from_colors(&mut reference, &colors);
    assert_eq!(buffer, reference);

    let mut decoded = Vec::new();
    let mut source = SliceVarintSource::new(&buffer);
    ColorIndexSerializer::deserialize_colors(&mut source, &mut decoded);
    assert_eq!(decoded, colors);
}
