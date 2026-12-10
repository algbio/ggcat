//! Requests landing strictly inside runs, kept by position so that a dropped run's superkmers get
//! their own multiplicities (the run's slot takes such a request whole: for the elements below
//! the run only).
//!
//! - [`RunInsideRequests`], one prune's capture: an entry per lookup landing strictly inside a run
//!   (its half-unit boundary `q` from the run's start, its multiplicity delta), linked into its
//!   run's list (heads per window slot, as the counters'). Drained requests are looked up in
//!   ascending order, so a run's unflagged entries come newest first in descending `q`; the
//!   others (sent locally, passed on through a range in the window, carried from the window
//!   above) are flagged and inserted into place when the run is read.
//! - [`KeptRunInsideRequests`], persistent: the collapsed entries of the kept runs, by place, in
//!   walk order, for the prunes after (a request is sent once: its position must outlive the
//!   prune).

pub const NO_ENTRY: u32 = u32::MAX;
/// A flagged entry: out of the drain's order.
const OUT_OF_ORDER_FLAG: u16 = 1 << 15;

#[derive(Copy, Clone)]
struct InsideEntry {
    next_entry: u32,
    multiplicity_delta: i32,
    /// `half_in_run_flagged` from the run's start (half units, < 2^13), and the flag.
    half_in_run_flagged: u16,
}

/// One prune's entries, see the module's documentation.
#[derive(Default)]
pub struct RunInsideRequests {
    /// The absolute index of the first slot (as the counters').
    first_element: usize,
    list_heads: Vec<u32>,
    entries: Vec<InsideEntry>,
    carried_entries: Vec<InsideEntry>,
}

impl RunInsideRequests {
    pub fn clear(&mut self) {
        self.first_element = 0;
        self.list_heads.clear();
        self.entries.clear();
    }

    /// For the elements `[first_element, past_element)`, as
    /// `WindowElementCounters::reset_for_elements`: the element held in the first slot, if one of
    /// them, keeps its entries, flagged (they lie above the ones the new window's drain brings).
    pub fn reset_for_elements(&mut self, first_element: usize, past_element: usize) {
        let carried = self.first_element;
        self.carried_entries.clear();
        if let Some(&head) = self.list_heads.first()
            && (first_element..past_element).contains(&carried)
        {
            let mut at = head;
            while at != NO_ENTRY {
                let entry = self.entries[at as usize];
                self.carried_entries.push(entry);
                at = entry.next_entry;
            }
        }
        self.first_element = first_element;
        self.list_heads.clear();
        self.list_heads
            .resize(past_element - first_element, NO_ENTRY);
        self.entries.clear();
        for i in 0..self.carried_entries.len() {
            let entry = self.carried_entries[i];
            self.push_entry(
                carried,
                entry.half_in_run_flagged,
                entry.multiplicity_delta,
                true,
            );
        }
    }

    /// An entry for the run `run_element`: `half_in_run` from its start, `multiplicity_delta`,
    /// `is_out_of_drain_order` if out of the drain's order.
    #[inline(always)]
    pub fn push_entry(
        &mut self,
        run_element: usize,
        half_in_run: u16,
        multiplicity_delta: i32,
        is_out_of_drain_order: bool,
    ) {
        debug_assert!(
            half_in_run & !OUT_OF_ORDER_FLAG < 1 << 13,
            "q {half_in_run} past a run's span"
        );
        let slot = run_element - self.first_element;
        let at = self.entries.len() as u32;
        let q = half_in_run
            | if is_out_of_drain_order {
                OUT_OF_ORDER_FLAG
            } else {
                0
            };
        self.entries.push(InsideEntry {
            next_entry: self.list_heads[slot],
            multiplicity_delta,
            half_in_run_flagged: q,
        });
        self.list_heads[slot] = at;
    }

    #[inline(always)]
    pub fn has_entries(&self, run_element: usize) -> bool {
        self.list_heads[run_element - self.first_element] != NO_ENTRY
    }

    /// The run's entries into `out` (cleared), by `q` descending, equal ones summed: the drain's
    /// in their order, the flagged ones inserted.
    pub fn collect_run_entries_descending(
        &self,
        run_element: usize,
        out: &mut Vec<(u16, i64)>,
        flagged_scratch: &mut Vec<(u16, i64)>,
    ) {
        out.clear();
        flagged_scratch.clear();
        let mut at = self.list_heads[run_element - self.first_element];
        while at != NO_ENTRY {
            let entry = self.entries[at as usize];
            at = entry.next_entry;
            if entry.half_in_run_flagged & OUT_OF_ORDER_FLAG != 0 {
                flagged_scratch.push((
                    entry.half_in_run_flagged & !OUT_OF_ORDER_FLAG,
                    entry.multiplicity_delta as i64,
                ));
                continue;
            }
            match out.last_mut() {
                Some(last) if last.0 == entry.half_in_run_flagged => {
                    last.1 += entry.multiplicity_delta as i64
                }
                _ => {
                    debug_assert!(
                        out.last()
                            .is_none_or(|last| last.0 > entry.half_in_run_flagged),
                        "drained entries out of order"
                    );
                    out.push((entry.half_in_run_flagged, entry.multiplicity_delta as i64));
                }
            }
        }
        for &(q, delta) in flagged_scratch.iter() {
            insert_descending_merged(out, q, delta);
        }
    }
}

/// Adds `(half_in_run, multiplicity_delta)` into `list` (by `half_in_run` descending, collapsed).
#[inline(always)]
fn insert_descending_merged(list: &mut Vec<(u16, i64)>, half_in_run: u16, multiplicity_delta: i64) {
    let at = list
        .iter()
        .position(|&(p, _)| p <= half_in_run)
        .unwrap_or(list.len());
    if at < list.len() && list[at].0 == half_in_run {
        list[at].1 += multiplicity_delta;
    } else {
        list.insert(at, (half_in_run, multiplicity_delta));
    }
}

#[derive(Copy, Clone)]
struct KeptInsideEntry {
    element_index: u32,
    half_in_run: u16,
    multiplicity_delta: i64,
}

/// The kept runs' entries, see the module's documentation.
#[derive(Default)]
pub struct KeptRunInsideRequests {
    previous_entries: Vec<KeptInsideEntry>,
    previous_cursor: usize,
    next_entries: Vec<KeptInsideEntry>,
    /// Most entries held.
    pub peak_entries: usize,
}

impl KeptRunInsideRequests {
    pub fn begin_prune(&mut self) {
        self.previous_cursor = 0;
        self.next_entries.clear();
    }

    /// Whether the run at `element_index` (walked in descending order) has entries from earlier
    /// prunes.
    #[inline(always)]
    pub fn has_previous_entries(&self, element_index: usize) -> bool {
        debug_assert!(
            self.previous_entries
                .get(self.previous_cursor)
                .is_none_or(|k| k.element_index as usize <= element_index),
            "a kept run's entries passed"
        );
        self.previous_entries
            .get(self.previous_cursor)
            .is_some_and(|k| k.element_index as usize == element_index)
    }

    /// Merges the entries of the run at `element_index` into `list` (by `q` descending, collapsed).
    pub fn drain_previous_entries_into(
        &mut self,
        element_index: usize,
        list: &mut Vec<(u16, i64)>,
    ) {
        while let Some(&kept) = self.previous_entries.get(self.previous_cursor)
            && kept.element_index as usize == element_index
        {
            insert_descending_merged(list, kept.half_in_run, kept.multiplicity_delta);
            self.previous_cursor += 1;
        }
    }

    /// The entries of a run kept at `element_index` (descending: walk order).
    pub fn keep_entries(&mut self, element_index: usize, list: &[(u16, i64)]) {
        for &(q, delta) in list {
            if delta != 0 {
                self.next_entries.push(KeptInsideEntry {
                    element_index: element_index as u32,
                    half_in_run: q,
                    multiplicity_delta: delta,
                });
            }
        }
    }

    /// Ends the prune: `removed_element_count` elements dropped before the kept ones.
    pub fn finish_prune(&mut self, removed_element_count: usize) {
        debug_assert_eq!(
            self.previous_cursor,
            self.previous_entries.len(),
            "kept runs' entries not read"
        );
        for kept in &mut self.next_entries {
            kept.element_index -= removed_element_count as u32;
        }
        std::mem::swap(&mut self.previous_entries, &mut self.next_entries);
        self.next_entries.clear();
        self.peak_entries = self.peak_entries.max(self.previous_entries.len());
    }

    pub fn entry_count(&self) -> usize {
        self.previous_entries.len()
    }
}

#[cfg(test)]
#[path = "../../../../../../dev/minimizer_bucketing/lz_superkmers/queue/prune/inside/tests.rs"]
mod tests;
