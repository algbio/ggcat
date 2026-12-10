use super::*;

#[test]
fn request_fields() {
    for (d, r) in [(1, 0), (-1, 1), (0, -1), ((1 << 22) - 1, 64), (1 << 22, 0), (-(1 << 23) + 1, -127)] {
        for offset in [0, 1, 12345, (1 << HALF_IN_WINDOW_BITS) - 1] {
            let request = Request::try_from_deltas(d, r)
                .unwrap()
                .with_half_in_window(offset);
            assert_eq!(request.half_in_window(), offset);
            assert_eq!(
                (
                    request.delta_pair().multiplicity_delta(),
                    request.delta_pair().refcount_delta()
                ),
                (d, r)
            );
            assert_eq!(request.is_small(), PackedDeltaPair::is_small(d, r));
            assert_eq!(request.marks_touched(), r != 0);
            assert!(request.or_marks_touched(true).marks_touched());
            assert_eq!(
                request.or_marks_touched(true).delta_pair(),
                request.delta_pair()
            );
            assert_eq!(request.counter_slot_addend() as i64, d + (r << 24));
            let moved = request.with_half_in_window(offset ^ 1);
            assert_eq!(
                (moved.half_in_window(), moved.delta_pair()),
                (offset ^ 1, request.delta_pair())
            );
            assert!(
                request.has_same_half_in_window(
                    Request::try_from_deltas(3, 3)
                        .unwrap()
                        .with_half_in_window(offset)
                )
            );
            assert!(!request.has_same_half_in_window(moved));
        }
    }
    assert!(
        Request::try_from_deltas(1 << 23, 0).is_none()
            && Request::try_from_deltas(0, 128).is_none()
    );
}
