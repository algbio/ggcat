use super::*;

/// A superkmer held by a lane: its first base, its length, and the lane.
type Held = (u64, usize, usize);

/// Gives `superkmers` their verdicts in the order given, in a packet with no copy, each record
/// the superkmer's first base (8 bytes), its bucket its length, then finishes the packet: its
/// records, lane after lane, and its staging.
fn cut(lanes: &mut HeldSuperkmerLanes, superkmers: &[Held]) -> (Vec<u8>, PacketStaging) {
    lanes.begin_packet(&[], &[0..u64::MAX], std::iter::empty(), 31);
    for &(position, bases, lane) in superkmers {
        let entry = StagedSuperkmer::new(position, bases, bases as u16, (0b11, false, 0));
        assert_eq!(lanes.classify(lane, &entry), Verdict::Separate);
        lanes.stage_separate_superkmer(lane, entry, lane as u8, |out| {
            out.extend_from_slice(&position.to_le_bytes())
        });
    }
    let (staged, dropped, normal) = lanes.take_packet_staging();
    assert_eq!((dropped, normal), (0, 0));
    let records = lanes.lane_record_bytes().flatten().copied().collect();
    lanes.clear_lanes();
    (records, staged)
}

/// The records of `held`: (bucket, second bucket, first base), in order.
fn records(held: &[u8]) -> Vec<(u16, u8, u64)> {
    (held.chunks_exact(11))
        .map(|record| {
            (
                u16::from_le_bytes([record[0], record[1]]),
                record[2],
                u64::from_le_bytes(record[3..11].try_into().unwrap()),
            )
        })
        .collect()
}

/// Lanes holding stretches of a packet one after the other, their superkmers found
/// interleaved, each lane's in order (a single-k-mer superkmer, then a longer one from the same
/// base, as at a part's start): lane after lane, the records and the staging are in stream order,
/// and each staged superkmer's local index is its record's place.
#[test]
fn lanes_are_in_stream_order() {
    let k = 31;
    // Lane `l` holds bases from 1000 l: superkmers every 20 bases, overlapping by k.
    let mut by_lane: Vec<Vec<Held>> = (0..SIMD_LANES)
        .map(|lane| {
            let base = 1000 * lane as u64;
            let mut superkmers = vec![(base, k, lane), (base, k + 7, lane)];
            superkmers.extend((1..30).map(|i| (base + 20 * i, k + 9, lane)));
            superkmers
        })
        .collect();
    // Found interleaved: one of each lane in turn, some lanes empty.
    by_lane[3].clear();
    let mut found = Vec::new();
    for i in 0..31 {
        for lane in &by_lane {
            if let Some(&held) = lane.get(i) {
                found.push(held);
            }
        }
    }
    let expected: Vec<Held> = by_lane.concat();
    let mut lanes = HeldSuperkmerLanes::default();
    for packet in 0..2 {
        let (held, staged) = cut(&mut lanes, &found);
        assert_eq!(
            staged.superkmer_count() as usize,
            expected.len(),
            "packet {packet}"
        );
        let records = records(&held);
        let staged = staged.test_staged_superkmer_refs();
        assert_eq!(records.len(), expected.len());
        assert_eq!(staged.len(), expected.len());
        for (local, (&(position, bases, lane), (record, entry))) in
            expected.iter().zip(records.iter().zip(&staged)).enumerate()
        {
            assert_eq!(
                *record,
                (bases as u16, lane as u8, position),
                "record {local}"
            );
            let (staged_position, staged_bases, superkmer) = *entry;
            assert_eq!((staged_position, staged_bases as usize), (position, bases));
            assert_eq!(superkmer.local_index, local as u32);
            assert_eq!(superkmer.bucket, bases as u16);
        }
    }
}

/// A lane's superkmer starting before the previous lane's last one: not stream order, which the
/// packet's end refuses in debug builds.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "held superkmers out of stream order")]
fn lanes_out_of_order_are_refused() {
    let mut lanes = HeldSuperkmerLanes::default();
    cut(&mut lanes, &[(100, 31, 0), (200, 31, 0), (150, 31, 1)]);
}
