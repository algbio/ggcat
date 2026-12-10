use super::*;

#[test]
fn pair_round_trip() {
    let deltas = [
        0,
        1,
        -1,
        7,
        -7,
        (1 << 22) - 1,
        -(1 << 22),
        MULTIPLICITY_DELTA_MAX,
        -MULTIPLICITY_DELTA_MAX,
    ];
    let refcounts = [
        0,
        1,
        -1,
        64,
        -64,
        65,
        REFCOUNT_DELTA_MAX,
        -REFCOUNT_DELTA_MAX,
    ];
    for &d in &deltas {
        for &r in &refcounts {
            let pair = PackedDeltaPair::try_pack(d, r).unwrap();
            assert_eq!((pair.multiplicity_delta(), pair.refcount_delta()), (d, r));
            assert_eq!(PackedDeltaPair::from_bits(pair.to_bits()), pair);
            assert_eq!(pair.counter_slot_addend() as i64, d + (r << 24));
            assert_eq!(pair.is_zero(), d == 0 && r == 0);
        }
    }
    assert!(PackedDeltaPair::try_pack(MULTIPLICITY_DELTA_MAX + 1, 0).is_none());
    assert!(PackedDeltaPair::try_pack(-MULTIPLICITY_DELTA_MAX - 1, 0).is_none());
    assert!(
        PackedDeltaPair::try_pack(0, 128).is_none() && PackedDeltaPair::try_pack(0, -128).is_none()
    );
    assert!(
        PackedDeltaPair::is_small((1 << 22) - 1, 64)
            && PackedDeltaPair::is_small(-(1 << 22) + 1, -64)
    );
    assert!(!PackedDeltaPair::is_small(1 << 22, 0) && !PackedDeltaPair::is_small(0, 65));
}

#[test]
fn pair_split() {
    for (d, r) in [(0, 0), (5, -1), (5 * (1 << 23) + 7, -300), (-(1 << 30), 1000)] {
        let parts: Vec<PackedDeltaPair> = split_into_packed_pairs(d, r).collect();
        let sum = parts.iter().fold((0, 0), |(a, b), p| {
            (a + p.multiplicity_delta(), b + p.refcount_delta())
        });
        assert_eq!(sum, (d, r));
        assert!(parts.iter().all(|p| !p.is_zero()));
        if PackedDeltaPair::can_pack(d, r) {
            assert!(parts.len() <= 1);
        }
    }
}
