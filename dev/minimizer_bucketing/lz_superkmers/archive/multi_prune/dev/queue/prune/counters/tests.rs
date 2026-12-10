use super::*;

fn fields(c: &WindowElementCounters, element: usize) -> (i64, i32, i64, i32) {
    (
        c.own_multiplicity(element),
        c.own_refcount(element),
        c.source_start_multiplicity(element),
        c.source_start_refcount(element),
    )
}

/// Every field read back as set, alone and next to the others, at its narrow limits.
#[test]
fn fields_round_trip() {
    let mut c = WindowElementCounters::default();
    c.reset_for_elements(0, 4);
    assert_eq!(fields(&c, 0), (0, 0, 0, 0));
    for m in [
        0,
        1,
        -1,
        NARROW_MULTIPLICITY_MAX,
        NARROW_MULTIPLICITY_MIN,
        12345,
        -54321,
    ] {
        for r in [0, 1, -1, 127, -128, 5] {
            c.set_own_pair(1, m, r);
            c.set_source_start_pair(1, -m, -r.max(-127));
            assert_eq!(fields(&c, 1), (m, r, -m, -r.max(-127)));
            assert_eq!(fields(&c, 0), (0, 0, 0, 0));
            assert_eq!(fields(&c, 2), (0, 0, 0, 0));
        }
    }
    assert_eq!(c.spill_count, 0);
}

#[test]
fn spilled_and_carried() {
    let mut c = WindowElementCounters::default();
    c.reset_for_elements(10, 20);
    c.set_own_pair(12, 5, 1);
    c.set_source_start_pair(12, -7, -1);
    // Past the narrow fields: moved to the map, the other fields kept.
    c.set_own_pair(12, 5 + NARROW_MULTIPLICITY_MAX, 1);
    assert_eq!(fields(&c, 12), (5 + NARROW_MULTIPLICITY_MAX, 1, -7, -1));
    c.set_source_start_pair(13, 0, 3);
    c.set_own_pair(13, 0, 128);
    assert_eq!(fields(&c, 13), (0, 128, 0, 3));
    c.set_source_start_pair(12, -1 << 40, -1);
    assert_eq!(c.source_start_multiplicity(12), -1 << 40);
    assert_eq!(c.spill_count, 2);
    // The fast path refused on a spilled element, the map updated.
    c.add_request(12, Request::try_from_deltas(2, 1).unwrap(), true);
    assert_eq!(
        fields(&c, 12),
        (7 + NARROW_MULTIPLICITY_MAX, 2, (-1 << 40) - 2, -2)
    );
    assert_eq!(c.slow_update_count, 1);
    // The first element (10) spilled, then a reset to the window below: carried as its last.
    c.set_own_pair(10, 1 << 30, -4);
    c.set_own_pair(11, 3, 0);
    c.reset_for_elements(5, 11);
    assert_eq!((c.own_multiplicity(10), c.own_refcount(10)), (1 << 30, -4));
    assert_eq!(fields(&c, 9), (0, 0, 0, 0));
    assert_eq!(c.capacity_bytes_and_spilled_count().1, 1);
    // A narrow first carried too, and the map cleared.
    c.set_own_pair(5, -3, 0);
    c.set_source_start_pair(5, 0, 2);
    c.reset_for_elements(2, 6);
    assert_eq!(fields(&c, 5), (-3, 0, 0, 2));
    assert_eq!(c.capacity_bytes_and_spilled_count().1, 0);
}

/// `apply` against plain integers, and the pair getters against the field ones, from random
/// values (many near the narrow limits and the fast check's), with random deltas (small, near
/// `2^22`, large: split into pairs as a caller does; refcounts small, near 64, large; either
/// may be 0) and `start`.
#[test]
fn apply_random() {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let multiplicities = [
        0,
        1,
        -1,
        (1 << 22) - 1,
        1 << 22,
        -(1 << 22),
        -(1 << 22) - 1,
        NARROW_MULTIPLICITY_MAX,
        NARROW_MULTIPLICITY_MAX - 1,
        NARROW_MULTIPLICITY_MIN,
        NARROW_MULTIPLICITY_MIN + 1,
    ];
    let refcounts = [0, 1, -1, 63, 64, -64, -65, 126, 127, -127, -128];
    let deltas = [1, 2, 100, (1 << 22) - 1, 1 << 22, (1 << 22) + 1, 1 << 23, 1 << 30];
    let elements = 8usize;
    let (mut fast, mut c) = (0u64, WindowElementCounters::default());
    for round in 0..2000 {
        // Disjoint windows: nothing carried from the round before.
        let base = 2 * elements * round;
        c.reset_for_elements(base, base + elements);
        let mut model = vec![(0i64, 0i32, 0i64, 0i32); elements];
        for (element, entry) in model.iter_mut().enumerate() {
            if next() % 4 == 0 {
                continue;
            }
            let mut pick = |values: &[i64]| values[(next() % values.len() as u64) as usize];
            let (m, s) = (pick(&multiplicities), pick(&multiplicities));
            let (r, t) = (pick(&refcounts), pick(&refcounts));
            *entry = (m, r as i32, s, t as i32);
            if next() % 2 == 0 {
                // Off the listed values, by a little.
                let mut jitter = |v: i64| {
                    (v + (next() % 9) as i64 - 4)
                        .clamp(NARROW_MULTIPLICITY_MIN, NARROW_MULTIPLICITY_MAX)
                };
                (entry.0, entry.2) = (jitter(entry.0), jitter(entry.2));
            }
            c.set_own_pair(base + element, entry.0, entry.1);
            c.set_source_start_pair(base + element, entry.2, entry.3);
        }
        for _ in 0..50 {
            let element = (next() % elements as u64) as usize;
            let size = match next() % 4 {
                0 => deltas[(next() % deltas.len() as u64) as usize],
                _ => 1 + (next() % 5) as i64,
            };
            let delta = match next() % 8 {
                0 => 0,
                n if n % 2 == 0 => size,
                _ => -size,
            };
            let refcount_size = match next() % 8 {
                0 => [63, 64, 65, 200][(next() % 4) as usize],
                1 if delta != 0 => 0,
                _ => 1 + (next() % 3) as i64,
            };
            let refcount = if next() % 2 == 0 { refcount_size } else { -refcount_size };
            let start = next() % 2 == 0;
            // As a caller does: requests of the parts fitting a pair.
            for part in pair::split_into_packed_pairs(delta, refcount) {
                let small =
                    PackedDeltaPair::is_small(part.multiplicity_delta(), part.refcount_delta());
                let slow = c.slow_update_count;
                let touch = part.refcount_delta() != 0;
                c.add_request(
                    base + element,
                    Request::from_pair(part, small, touch),
                    start,
                );
                fast += (c.slow_update_count == slow) as u64;
            }
            let pairs = c.own_and_source_start_pairs(base + element);
            let (m, r, sm, sr) = fields(&c, base + element);
            assert_eq!(pairs, ((m, r as i64), (sm, sr as i64)));
            assert_eq!(c.own_pair(base + element), pairs.0);
            let entry = &mut model[element];
            (entry.0, entry.1) = (entry.0 + delta, entry.1 + refcount as i32);
            if start {
                (entry.2, entry.3) = (entry.2 - delta, entry.3 - refcount as i32);
            }
            for (e, &expected) in model.iter().enumerate() {
                assert_eq!(fields(&c, base + e), expected, "round {round}, element {e}");
            }
        }
    }
    // Both paths taken, and elements moved to the map.
    assert!(
        fast > 10_000 && c.slow_update_count > 1000,
        "fast {fast}, slow {}",
        c.slow_update_count
    );
    assert!(c.spill_count > 0);
}
