use super::*;

#[test]
fn request_fields() {
    let max = i32::MAX as i64;
    for d in [1, -1, 7, (1 << 30) - 1, -(1 << 30), 1 << 30, max, -max, i32::MIN as i64] {
        for offset in [0, 1, 12345, u32::MAX as u64] {
            let request = Request::from_delta(d).with_half_in_window(offset);
            assert_eq!((request.half_in_window as u64, request.delta as i64), (offset, d));
            let moved = request.with_half_in_window(offset ^ 1);
            assert_eq!((moved.half_in_window as u64, moved.delta as i64), (offset ^ 1, d));
        }
    }
}
