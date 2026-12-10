use super::*;

/// Every packet of `counts`, in the order written, with its multiplicities.
fn read_back(counts: &StreamCounts) -> Vec<(u64, Vec<u32>)> {
    let mut packets = Vec::new();
    let mut reader = StreamCountsReader::new(counts);
    while let Some((packet, count)) = reader.next_packet() {
        packets.push((packet, (0..count).map(|_| reader.next_multiplicity()).collect()));
    }
    reader.finish();
    packets
}

/// The multiplicities of packet `packet` in the tests: a few superkmers, some multiplicities
/// large, some repeated by their neighbours.
fn multiplicities(packet: u64) -> Vec<u32> {
    (0..1 + packet as u32 % 9)
        .map(|local| {
            let mix = packet as u32 * 31 + local / 3;
            match mix % 11 {
                0 => 1 << 20 | mix,
                1 => u32::MAX >> 1,
                _ => mix % 97 + 1,
            }
        })
        .collect()
}

/// `values` as (superkmers, multiplicity) entries: neighbours of one multiplicity merged, unless
/// `single`.
fn entries(values: &[u32], single: bool) -> Vec<(u32, u32)> {
    let mut entries: Vec<(u32, u32)> = Vec::new();
    for &value in values {
        match entries.last_mut() {
            Some((count, last)) if *last == value && !single => *count += 1,
            _ => entries.push((1, value)),
        }
    }
    entries
}

/// Writes `values` as packet `packet`'s, merged entries for even packets.
fn write(counters: &mut StreamCountWriter, packet: u64, values: &[u32]) {
    let entries = entries(values, packet % 2 == 1);
    counters.write_packet(packet, values.len() as u32, entries.into_iter());
}

/// Packets written as the flush gives them, from the last back, as entries merged or not: each
/// read back whole, in the order written, with its multiplicities; the totals summed.
#[test]
fn packets_come_back_whole() {
    let mut counters = StreamCountWriter::new();
    let written: Vec<(u64, Vec<u32>)> =
        (0..3000).rev().map(|packet| (packet, multiplicities(packet))).collect();
    for (packet, values) in &written {
        write(&mut counters, *packet, values);
    }
    let given: u64 = written.iter().map(|(_, values)| values.len() as u64).sum();
    let sum: u64 = written.iter().flat_map(|(_, values)| values).map(|&m| m as u64).sum();
    assert_eq!(counters.count_totals(), (given, sum));
    let counts = counters.take_counts();
    assert_eq!(counts.packet_count, 3000);
    assert_eq!(read_back(&counts), written);
    // Of merged entries: fewer than one entry per superkmer.
    let singles: usize = written.iter().map(|(_, values)| entries(values, true).len()).sum();
    let merged: usize = written.iter().map(|(_, values)| entries(values, false).len()).sum();
    assert!(merged < singles * 3 / 4, "{merged} entries merged of {singles}");

    let none = StreamCountWriter::new().take_counts();
    assert_eq!(none.packet_count, 0);
    assert!(read_back(&none).is_empty());
}

/// A packet after one it does not come before is refused.
#[test]
#[should_panic(expected = "after packet")]
fn packets_must_go_back() {
    let mut counters = StreamCountWriter::new();
    write(&mut counters, 5, &[1]);
    write(&mut counters, 5, &[1]);
}

/// Counts cut short, holding more packets than they say, or not read as their packets say, are
/// refused.
#[test]
fn damaged_counts_are_refused() {
    let mut counters = StreamCountWriter::new();
    write(&mut counters, 3, &[5, 5, 7]);
    let counts = counters.take_counts();
    // Read whole, or only the packet's superkmers given, then finished.
    let decode_reading = |counts: StreamCounts, superkmers: Option<u32>| {
        std::panic::catch_unwind(move || {
            let mut reader = StreamCountsReader::new(&counts);
            while let Some((_, count)) = reader.next_packet() {
                for _ in 0..superkmers.unwrap_or(count) {
                    reader.next_multiplicity();
                }
            }
            reader.finish();
        })
        .is_err()
    };
    let decode = |counts: StreamCounts| decode_reading(counts, None);
    assert!(decode_reading(counts.clone(), Some(2)), "a packet not read whole");
    assert!(decode_reading(counts.clone(), Some(4)), "a packet read past its superkmers");
    assert!(!decode(counts.clone()));
    let mut cut = counts.clone();
    cut.bytes.pop();
    assert!(decode(cut));
    let mut miscounted = counts;
    miscounted.packet_count = 2;
    assert!(decode(miscounted));
}
