use super::*;

fn copy(destination: u64, offset: u32, len: u32) -> Copyback {
    Copyback {
        destination,
        offset,
        len,
    }
}

#[test]
fn taken_copies_give_their_source_and_the_held_one_its_start_once() {
    let mut sources = SourceEventRecorder::new();
    let (a, b) = (copy(600, 500, 50), copy(900, 300, 40));
    sources.handle_crossing_copy(Some(&a));
    sources.push_copy(&a);
    sources.set_crossing_copy_start(Some(&b), 512);
    assert_eq!(
        sources.events,
        [SourceEvent::Complete(100, 150), SourceEvent::HeldStart(600)]
    );
    // Held across a chunk, then taken as it grew: its end only.
    sources.events.clear();
    sources.handle_crossing_copy(Some(&b));
    sources.set_crossing_copy_start(Some(&b), 1024);
    assert!(sources.events.is_empty());
    let grown = copy(900, 300, 120);
    sources.handle_crossing_copy(Some(&grown));
    sources.push_copy(&grown);
    sources.set_crossing_copy_start(None, 1536);
    assert_eq!(sources.events, [SourceEvent::HeldEnd(720)]);
}

#[test]
fn a_held_copy_dropped_unseen_ends_at_its_destination() {
    let mut sources = SourceEventRecorder::new();
    let held = copy(700, 400, 30);
    sources.handle_crossing_copy(Some(&held));
    sources.set_crossing_copy_start(Some(&held), 512);
    let next = copy(2000, 100, 20);
    sources.handle_crossing_copy(Some(&next));
    sources.push_copy(&next);
    sources.set_crossing_copy_start(None, 2048);
    assert_eq!(
        sources.events,
        [
            SourceEvent::HeldStart(300),
            SourceEvent::HeldEnd(700),
            SourceEvent::Complete(1900, 1920)
        ]
    );
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "seen only after its source was parsed")]
fn a_copy_seen_after_its_source_was_parsed_panics() {
    let mut sources = SourceEventRecorder::new();
    sources.handle_crossing_copy(None);
    sources.set_crossing_copy_start(None, 512);
    let late = copy(900, 500, 40);
    sources.handle_crossing_copy(Some(&late));
    sources.push_copy(&late);
}

/// Ranges with the whole sources `sources`, `[start, end)` stream offsets each.
fn ranges_with(sources: &[(u64, u64)]) -> SourceRangeBuilder {
    let mut ranges = SourceRangeBuilder::new();
    let mut whole: Vec<SourceEvent> = (sources.iter())
        .map(|&(start, end)| SourceEvent::Complete(start, end))
        .collect();
    ranges.push_source_events(&mut whole);
    ranges
}

fn cut(ranges: &mut SourceRangeBuilder, front: u64, carry_from: u64) -> Vec<Range<u64>> {
    let mut out = Vec::new();
    ranges.emit_packet_ranges(front, carry_from, &mut out);
    out
}

#[test]
fn events_in_lines_take_their_bases_and_between_lines_the_next_one() {
    // Line A at offset 10, bases [0, 50); a header from 60; line B at offset 80, bases
    // [50, 100); line C at offset 150, bases [100, 200).
    let mut ranges = ranges_with(&[(20, 30), (65, 90), (100, 200)]);
    ranges.start_line(10, 0);
    ranges.end_line(60, 50);
    ranges.start_line(80, 50);
    // Cut in the middle of line B, 20 of its bases parsed: the source starting at its byte 100,
    // its base 70, is not parsed yet.
    assert_eq!(cut(&mut ranges, 70, 65), [10..20, 50..60]);
    ranges.end_line(130, 100);
    // Open at the cut, carried over from the copyback's start.
    assert_eq!(cut(&mut ranges, 100, 95), [70..100]);
    ranges.start_line(150, 100);
    ranges.end_line(250, 200);
    assert_eq!(cut(&mut ranges, 200, 200), [95..150]);
}

#[test]
fn closed_ranges_over_the_carried_bases_are_repeated() {
    let mut ranges = ranges_with(&[(10, 40), (50, 55)]);
    ranges.start_line(0, 0);
    ranges.end_line(100, 100);
    assert_eq!(cut(&mut ranges, 100, 30), [10..40, 50..55]);
    // A record split there: the next packet repeats the bases from 30.
    assert_eq!(cut(&mut ranges, 100, 100), [30..40, 50..55]);
    assert_eq!(cut(&mut ranges, 100, 100), []);
}

#[test]
fn touching_and_overlapping_sources_make_one_range() {
    let mut ranges = ranges_with(&[(10, 20), (20, 30), (25, 40), (60, 70)]);
    ranges.start_line(0, 0);
    ranges.end_line(100, 100);
    assert_eq!(cut(&mut ranges, 100, 100), [10..40, 60..70]);
}

#[test]
fn events_in_a_skip_take_its_first_base_or_the_one_past_its_last() {
    // A line from 0; a skip of the bytes [40, 140), the bases [40, 120); the line goes on.
    let mut ranges = ranges_with(&[(30, 100), (110, 130), (120, 150), (160, 170)]);
    ranges.start_line(0, 0);
    ranges.advance_over_skip(40, 140, 40, 120);
    ranges.end_line(200, 180);
    // [30, 100) ends inside: at 120. [110, 130) starts and ends inside: at [40, 120), within
    // the first. [120, 150) ends past it: at 130. [160, 170) at [140, 150).
    assert_eq!(cut(&mut ranges, 180, 180), [30..130, 140..150]);
}

#[test]
fn a_late_end_is_taken_where_the_parser_is() {
    let mut ranges = ranges_with(&[]);
    ranges.push_source_events(&mut vec![SourceEvent::HeldStart(10)]);
    ranges.start_line(0, 0);
    ranges.end_line(100, 100);
    // The end, recorded only now, lies behind the bytes passed.
    ranges.push_source_events(&mut vec![SourceEvent::HeldEnd(50)]);
    ranges.start_line(110, 100);
    ranges.end_line(200, 190);
    assert_eq!(cut(&mut ranges, 190, 190), [10..100]);
}

#[test]
fn a_cut_between_lines_takes_nothing_past_the_line_ended() {
    let mut ranges = ranges_with(&[(70, 90)]);
    ranges.start_line(0, 0);
    ranges.end_line(50, 50);
    // Between lines: the source in the header waits for the next line, at base 50.
    assert_eq!(cut(&mut ranges, 50, 50), []);
    ranges.start_line(100, 50);
    ranges.end_line(150, 100);
    assert_eq!(cut(&mut ranges, 100, 100), []);
    // Starting in the header [50, 100), at base 50; ending in line B, at its base 70.
    let mut ranges = ranges_with(&[(70, 120)]);
    ranges.start_line(0, 0);
    ranges.end_line(50, 50);
    ranges.start_line(100, 50);
    ranges.end_line(150, 100);
    assert_eq!(cut(&mut ranges, 100, 100), [50..70]);
}

#[test]
fn an_input_ending_in_a_line_takes_its_events_up_to_its_end() {
    let mut ranges = ranges_with(&[(20, 40), (45, 300)]);
    ranges.start_line(10, 0);
    // The input ends after 40 bases, with no line end.
    ranges.end_input(40);
    // The next input's first line, past its own header.
    ranges.start_line(200, 40);
    ranges.end_line(400, 240);
    assert_eq!(cut(&mut ranges, 240, 240), [10..30, 35..140]);
}

#[test]
fn a_held_source_ending_before_the_parser_reaches_it_is_a_whole_one() {
    let mut ranges = ranges_with(&[(10, 20)]);
    ranges.push_source_events(&mut vec![SourceEvent::HeldStart(150)]);
    ranges.start_line(0, 0);
    ranges.end_line(100, 100);
    ranges.push_source_events(&mut vec![
        SourceEvent::HeldEnd(170),
        SourceEvent::HeldStart(400),
    ]);
    ranges.start_line(100, 100);
    ranges.end_line(300, 300);
    // The second held source, still open, covers the next line from its start to the cut.
    ranges.start_line(300, 300);
    ranges.end_line(500, 500);
    assert_eq!(cut(&mut ranges, 500, 500), [10..20, 150..170, 400..500]);
}

/// A small xorshift, for the random sources below.
fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn random_sources_over_many_buckets_give_their_union() {
    let bucket = 1u64 << PENDING_BUCKET_SHIFT;
    for seed in 1..200u64 {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let total = 20 * bucket;
        let mut ranges = SourceRangeBuilder::new();
        let mut all = Vec::new();
        // One line from offset 0: a base a byte. The parser goes in steps; each step, before its
        // bytes are parsed, brings sources starting at or past them, some far ahead.
        ranges.start_line(0, 0);
        let mut front = 0;
        while front < total {
            let mut batch = Vec::new();
            for _ in 0..next_random(&mut state) % 8 {
                let ahead = match next_random(&mut state) % 4 {
                    0 => next_random(&mut state) % (4 * bucket),
                    _ => next_random(&mut state) % 512,
                };
                let start = (front + ahead).min(total - 1);
                let end = (start + 1 + next_random(&mut state) % 2048).min(total);
                all.push((start, end));
                batch.push(SourceEvent::Complete(start, end));
            }
            ranges.push_source_events(&mut batch);
            front = (front + 1 + next_random(&mut state) % 3000).min(total);
            ranges.advance_sweep_to_front(front);
        }
        ranges.end_line(total, total);
        all.sort();
        let mut union: Vec<Range<u64>> = Vec::new();
        for (start, end) in all {
            match union.last_mut() {
                Some(last) if start <= last.end => last.end = last.end.max(end),
                _ => union.push(start..end),
            }
        }
        assert_eq!(cut(&mut ranges, total, total), union, "seed {seed}");
    }
}

#[test]
fn a_source_starting_in_bytes_skipped_past_starts_where_the_parser_is() {
    // A skip of the bytes [40, 5_000_000), past the chunk whose copies came last: the next
    // chunk's sources can start in it, behind the parser.
    let mut ranges = ranges_with(&[]);
    ranges.start_line(0, 0);
    ranges.advance_over_skip(40, 5_000_000, 40, 120);
    ranges.push_source_events(&mut vec![
        SourceEvent::Complete(1000, 2000),
        SourceEvent::Complete(3000, 5_000_050),
        SourceEvent::HeldStart(4000),
    ]);
    ranges.end_line(5_000_100, 220);
    // Within the skip only: nothing. Past its end: from the skip's last base on; the held one
    // from there to the line's end.
    assert_eq!(cut(&mut ranges, 220, 220), [120..220]);
}

/// A cut in the middle of a line, rebased to base 65: the ranges after it are those of the same
/// parse not cut, less 65, a held copy's source over the cut included.
#[test]
fn rebased_ranges_are_the_ranges_less_the_origin() {
    let sources = [(20, 30), (65, 90), (100, 200), (260, 300)];
    let (mut whole, mut rebased) = (ranges_with(&sources), ranges_with(&sources));
    for ranges in [&mut whole, &mut rebased] {
        // Line A at offset 10, bases [0, 50); a header; line B at offset 80, from base 50.
        ranges.start_line(10, 0);
        ranges.end_line(60, 50);
        ranges.start_line(80, 50);
    }
    // The cut at base 70, offset 100, the next counting stream from base 65.
    assert_eq!(cut(&mut whole, 70, 65), cut(&mut rebased, 70, 65));
    assert_eq!(rebased.swept_offset(), 100);
    rebased.rebase(65, 70);
    rebased.debug_check_rebased(5);
    let less = |ranges: Vec<Range<u64>>| -> Vec<Range<u64>> {
        ranges
            .into_iter()
            .map(|r| r.start - 65..r.end - 65)
            .collect()
    };
    let mut held = vec![SourceEvent::HeldStart(110)];
    whole.push_source_events(&mut held.clone());
    rebased.push_source_events(&mut held);
    whole.end_line(130, 100);
    rebased.end_line(130, 35);
    assert_eq!(less(cut(&mut whole, 100, 95)), cut(&mut rebased, 35, 30));
    let mut end = vec![SourceEvent::HeldEnd(240)];
    whole.push_source_events(&mut end.clone());
    rebased.push_source_events(&mut end);
    whole.start_line(150, 100);
    rebased.start_line(150, 35);
    whole.end_line(350, 300);
    rebased.end_line(350, 235);
    assert_eq!(less(cut(&mut whole, 300, 300)), cut(&mut rebased, 235, 235));
}

/// A rebase far into a stream keeps the pending sources by stream offset, near the parser: a
/// source pushed after it takes a bucket or two, not one per 64 KiB from offset 0.
#[test]
fn a_rebase_far_into_the_stream_keeps_the_buckets_near_the_parser() {
    let far = 1 << 40;
    let mut ranges = SourceRangeBuilder::new();
    ranges.start_line(far, 0);
    ranges.end_line(far + 1000, 1000);
    cut(&mut ranges, 1000, 990);
    ranges.rebase(990, 1000);
    let mut source = vec![SourceEvent::Complete(far + 1100, far + 1200)];
    ranges.push_source_events(&mut source);
    assert!(ranges.pending_by_start_bucket.len() <= 2);
    ranges.start_line(far + 1050, 10);
    ranges.end_line(far + 1300, 260);
    assert_eq!(cut(&mut ranges, 260, 260), [60..160]);
}
