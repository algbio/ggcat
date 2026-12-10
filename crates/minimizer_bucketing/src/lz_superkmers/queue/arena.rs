//! The superkmers of the queue's runs, in one byte arena: each run's slice, in run order.
//!
//! Positions and lengths are in k-mer coordinates (see the queue's module): a superkmer
//! `[start, end)` holds the k-mers starting in it, `end - start` of them (its bases minus `k - 1`).
//! The codes hold its half-k-mer bounds `[2 start + a, 2 end - b)`, `a` (`b`) 1 when its first
//! (last) k-mer is split: the bounds' parities are its split flags, and its start and end come back
//! as `half_start / 2` and `(half_end + 1) / 2`, for every superkmer, one k-mer split at both ends
//! included (an empty half range).
//!
//! A run is consecutive superkmers of one packet with no range between, held by one queue
//! element. Its slice starts with its first superkmer's local index in its packet, a LEB128
//! varint (1 to 5 bytes): a packet's locals are `0, 1, 2, ...` in stream order, so a superkmer's
//! is the run's first plus its place in the run (see [`RunMember::local_index`]). Then one code per
//! superkmer, in stream order:
//! - a length code: the superkmer's half length, `half_end - half_start`. Its half start is
//!   implied: the previous superkmer's half end (the run's first's, the run's half start, which
//!   its element keeps). In half units, neighbours with nothing between are contiguous: two
//!   sharing a split k-mer hold one half of it each, two at a cut end share no k-mer, and a
//!   superkmer of one k-mer and a longer one from its first base hold one half each.
//! - a gap: the escape code (255 in one byte), then a `u32` step from the previous superkmer's
//!   half end (the superkmers between went to their buckets, kept outside every source range),
//!   then the length code.
//!
//! Codes are one byte when a superkmer's half length is at most 254 (`2 (k - m + 1)` at most, a
//! superkmer being `2k - m` bases at most), else two (little endian); the escape code is the top
//! one of each. The queue keeps its superkmers whole: none is cut or removed from a run once
//! pushed.

/// The most bytes a superkmer takes in the arena: its run's first local index (5), if it is a
/// run's only superkmer, then an escape code (2), a step (4) and a length code (2).
pub const MAX_BYTES_PER_SUPERKMER: u64 = 5 + 2 + 4 + 2;

/// A superkmer of a run, decoded.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct RunMember {
    pub start_kmer: u64,
    pub kmer_len: u64,
    /// Its local index in its packet: the run's first's plus its place in the run.
    pub local_index: u32,
    /// Whether its first (last) k-mer is split: held half by the superkmer before (after) it.
    pub is_first_kmer_split: bool,
    pub is_last_kmer_split: bool,
}

impl RunMember {
    pub fn end_kmer(&self) -> u64 {
        self.start_kmer + self.kmer_len
    }

    /// Its half-k-mer bounds (see the module's documentation).
    pub fn half_bounds(&self) -> (u64, u64) {
        (
            2 * self.start_kmer + self.is_first_kmer_split as u64,
            2 * self.end_kmer() - self.is_last_kmer_split as u64,
        )
    }
}

/// See the module's documentation.
#[derive(Clone)]
pub struct RunArena {
    bytes: Vec<u8>,
    /// Whether codes are two bytes.
    has_two_byte_codes: bool,
}

impl RunArena {
    /// Empty, as [`Self::new`] of `k` and `m` (its codes' width theirs), capacity kept.
    pub fn clear_for(&mut self, k: usize, m: usize) {
        let mut bytes = std::mem::take(&mut self.bytes);
        bytes.clear();
        *self = Self { bytes, ..Self::new(k, m) };
    }

    /// The bytes its buffer reserves.
    pub fn capacity_bytes(&self) -> usize {
        self.bytes.capacity()
    }

    /// An empty arena for superkmers of `k`-mers and `m`-mers, in k-mer coordinates.
    pub fn new(k: usize, m: usize) -> Self {
        Self {
            bytes: Vec::new(),
            // Length codes stay below the one-byte escape code.
            has_two_byte_codes: 2 * (k.saturating_sub(m) + 1) >= u8::MAX as usize,
        }
    }

    /// The escape code: the largest code of the width.
    #[inline(always)]
    fn escape_code(&self) -> u16 {
        if self.has_two_byte_codes {
            u16::MAX
        } else {
            u8::MAX as u16
        }
    }

    /// Its bytes.
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }

    pub fn byte_capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Its bytes, every slice in order.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Empties it, its capacity kept.
    pub fn clear(&mut self) {
        self.bytes.clear();
    }

    /// Appends `slices`, the bytes of whole slices of an arena of the same codes (a
    /// [`super::block::PacketQueueBlock`]'s): returns the offset they start at, by which their
    /// runs' offsets move.
    pub fn append_bytes(&mut self, slices: &[u8]) -> usize {
        let offset = self.bytes.len();
        self.bytes.extend_from_slice(slices);
        offset
    }

    /// Opens a run's slice at the arena's end: its first superkmer's local index `local_index`, as
    /// a LEB128 varint. Returns the bytes written; [`Self::push_superkmer`] (with no previous
    /// superkmer) follows.
    #[inline(always)]
    pub fn push_first_local_index(&mut self, mut local_index: u32) -> usize {
        let before = self.bytes.len();
        while local_index >= 0x80 {
            self.bytes.push(local_index as u8 | 0x80);
            local_index >>= 7;
        }
        self.bytes.push(local_index as u8);
        self.bytes.len() - before
    }

    #[inline(always)]
    fn push_code(&mut self, code: u16) {
        if self.has_two_byte_codes {
            self.bytes.extend_from_slice(&code.to_le_bytes());
        } else {
            self.bytes.push(code as u8);
        }
    }

    /// [`Self::push_superkmer`]'s common case: a superkmer of half length `half_len` whose half
    /// start is implied (the previous one's half end in its run): its length code alone.
    #[inline(always)]
    pub fn push_length_code(&mut self, half_len: u64) {
        debug_assert!(half_len < self.escape_code() as u64);
        self.push_code(half_len as u16);
    }

    /// Appends to the slice at the arena's end the superkmer of half bounds `[half_start,
    /// half_end)`; `previous`, the half end of the superkmer before it in its run, if any (none: it
    /// opens a new slice, at the run's half start). Returns the bytes written.
    #[inline(always)]
    pub fn push_superkmer(
        &mut self,
        previous_half_end: Option<u64>,
        half_bounds: (u64, u64),
    ) -> usize {
        let (half_start, half_end) = half_bounds;
        let before = self.bytes.len();
        // Superkmers are at most `2k - m` bases: the codes fit by construction (see `new`).
        debug_assert!(half_end >= half_start, "a superkmer ending before it starts");
        let code = half_end - half_start;
        let escape = self.escape_code();
        debug_assert!(
            code < escape as u64,
            "a superkmer of half length {code}, too long for its codes"
        );
        let step = match previous_half_end {
            None => None,
            Some(previous_end) => {
                debug_assert!(half_start >= previous_end, "superkmers overlapping in half units");
                (half_start != previous_end).then(|| {
                    u32::try_from(half_start - previous_end).expect("a run's gap past 4 Gi halves")
                })
            }
        };
        if let Some(step) = step {
            self.push_code(escape);
            self.bytes.extend_from_slice(&step.to_le_bytes());
        }
        self.push_code(code as u16);
        self.bytes.len() - before
    }

    /// The first local index of the slice at `slice_start` (its run's first superkmer's; the
    /// others' follow, one each), and the byte after it, where the codes start.
    #[inline(always)]
    pub fn first_local_index(&self, slice_start: u32) -> (u32, usize) {
        let (mut at, mut first_local, mut shift) = (slice_start as usize, 0u32, 0);
        loop {
            let byte = self.bytes[at];
            at += 1;
            first_local |= ((byte & 0x7f) as u32) << shift;
            if byte & 0x80 == 0 {
                return (first_local, at);
            }
            shift += 7;
        }
    }

    /// The `code_count` codes of the slice at `slice_start`, whose first superkmer starts at half
    /// position `run_half_start`: its superkmers.
    pub fn run_members(
        &self,
        slice_start: u32,
        code_count: usize,
        run_half_start: u64,
    ) -> RunMembers<'_> {
        let (first_local, at) = self.first_local_index(slice_start);
        RunMembers {
            arena: self,
            next_byte: at,
            codes_left: code_count,
            next_local_index: first_local,
            previous_half_end: run_half_start,
        }
    }
}

/// See [`RunArena::run_members`].
pub struct RunMembers<'a> {
    arena: &'a RunArena,
    next_byte: usize,
    codes_left: usize,
    /// The local index of the next superkmer: the run's first's, plus one per superkmer.
    next_local_index: u32,
    /// The previous superkmer's half end; before the first, the run's half start (its first
    /// superkmer has no step: it starts there).
    previous_half_end: u64,
}

impl RunMembers<'_> {
    #[inline(always)]
    fn read_code(&mut self) -> u16 {
        let bytes = &self.arena.bytes;
        if self.arena.has_two_byte_codes {
            let code = u16::from_le_bytes([bytes[self.next_byte], bytes[self.next_byte + 1]]);
            self.next_byte += 2;
            code
        } else {
            self.next_byte += 1;
            bytes[self.next_byte - 1] as u16
        }
    }
}

impl Iterator for RunMembers<'_> {
    type Item = RunMember;

    #[inline(always)]
    fn next(&mut self) -> Option<RunMember> {
        if self.codes_left == 0 {
            return None;
        }
        self.codes_left -= 1;
        let local_index = self.next_local_index;
        self.next_local_index += 1;
        let mut code = self.read_code();
        let mut step = 0;
        if code == self.arena.escape_code() {
            let bytes = &self.arena.bytes[self.next_byte..self.next_byte + 4];
            step = u32::from_le_bytes(bytes.try_into().unwrap()) as u64;
            self.next_byte += 4;
            code = self.read_code();
        }
        let half_start = self.previous_half_end + step;
        let half_end = half_start + code as u64;
        self.previous_half_end = half_end;
        let (start, end) = (half_start / 2, (half_end + 1) / 2);
        Some(RunMember {
            start_kmer: start,
            kmer_len: end - start,
            local_index,
            is_first_kmer_split: half_start & 1 != 0,
            is_last_kmer_split: half_end & 1 != 0,
        })
    }
}

#[cfg(test)]
#[path = "../../../../../dev/minimizer_bucketing/lz_superkmers/queue/arena/tests.rs"]
mod tests;
