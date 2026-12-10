use super::*;

/// A run's entries come back by `q` descending, collapsed: the drained ones (ascending
/// arrival), flagged ones anywhere, and those carried from the window above.
#[test]
fn collect_orders_and_collapses() {
    let mut lists = RunInsideRequests::default();
    lists.reset_for_elements(10, 20);
    // Window above: element 10 (the carried one) gets 40 and 50 drained.
    lists.push_entry(10, 40, 1, false);
    lists.push_entry(10, 50, 2, false);
    lists.push_entry(12, 7, 5, false);
    // Window below: slots 5..11, element 10 the last one, carried.
    lists.reset_for_elements(5, 11);
    assert!(!lists.has_entries(6));
    lists.push_entry(10, 4, 10, false);
    lists.push_entry(10, 9, 20, false);
    lists.push_entry(10, 9, 1, false);
    lists.push_entry(10, 45, 100, true);
    lists.push_entry(10, 2, 1000, true);
    lists.push_entry(10, 40, 3, true);
    let (mut out, mut extra) = (Vec::new(), Vec::new());
    lists.collect_run_entries_descending(10, &mut out, &mut extra);
    assert_eq!(out, vec![(50, 2), (45, 100), (40, 4), (9, 21), (4, 10), (2, 1000)]);
    // The table: kept at places 9 and 3, read back in walk order, shifted by the removed.
    let mut table = KeptRunInsideRequests::default();
    table.begin_prune();
    table.keep_entries(9, &out);
    table.keep_entries(3, &[(8, -1)]);
    table.finish_prune(2);
    table.begin_prune();
    assert!(!table.has_previous_entries(8) && table.has_previous_entries(7));
    let mut list = vec![(45, 1), (1, 1)];
    table.drain_previous_entries_into(7, &mut list);
    assert_eq!(list, vec![(50, 2), (45, 101), (40, 4), (9, 21), (4, 10), (2, 1000), (1, 1)]);
    assert!(table.has_previous_entries(1));
    let mut list = Vec::new();
    table.drain_previous_entries_into(1, &mut list);
    assert_eq!(list, vec![(8, -1)]);
    table.finish_prune(0);
    assert_eq!(table.entry_count(), 0);
}
