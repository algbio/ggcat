use super::*;

/// Random runs (implied and stepped half starts, superkmers of one k-mer split at either or both
/// ends, long ones) round-trip through the arena, narrow and wide.
#[test]
fn runs_round_trip() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % n
    };
    for (k, m) in [(31usize, 12usize), (300, 12)] {
        let mut arena = RunArena::new(k, m);
        // Lengths in k-mers: `k - m + 1` at most.
        let longest = (k - m + 1) as u64;
        let mut runs = Vec::new();
        for _ in 0..2000 {
            let offset = arena.byte_len() as u32;
            let first = next(1 << 30);
            // Local indices of every varint length, up to 5 bytes.
            let bound = [1 << 7, 1 << 14, 1 << 21, 1 << 28, 1 << 31][next(5) as usize];
            let local = next(bound) as u32;
            arena.push_first_local_index(local);
            let mut members: Vec<RunMember> = Vec::new();
            for index in 0..1 + next(64) as u8 {
                let len = if next(4) == 0 { 1 } else { 1 + next(longest) };
                // Contiguous in half units with the one before (sharing its split k-mer, or at a
                // cut end), or past a gap.
                let previous_end = members.last().map(|member| member.half_bounds().1);
                let (start, split_first) = match previous_end {
                    None => (first, next(2) == 0),
                    Some(end) if next(5) == 0 => {
                        let half_start = end + 1 + next(200);
                        (half_start / 2, half_start & 1 == 1)
                    }
                    Some(end) => (end / 2, end & 1 == 1),
                };
                let split_last = next(2) == 0;
                let member = RunMember {
                    start_kmer: start,
                    kmer_len: len,
                    local_index: local + index as u32,
                    is_first_kmer_split: split_first,
                    is_last_kmer_split: split_last,
                };
                let (half_start, half_end) = member.half_bounds();
                if previous_end == Some(half_start) && next(2) == 0 {
                    arena.push_length_code(half_end - half_start);
                } else {
                    arena.push_superkmer(previous_end, (half_start, half_end));
                }
                members.push(member);
            }
            runs.push((offset, members));
        }
        for (offset, members) in &runs {
            let half_start = members[0].half_bounds().0;
            let decoded: Vec<RunMember> = arena
                .run_members(*offset, members.len(), half_start)
                .collect();
            assert_eq!(&decoded, members, "k {k}");
        }
    }
}
