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
//! is the run's first plus its place in the run. Then one code per
//! superkmer, in stream order:
//! - a length code: the superkmer's half length, `half_end - half_start`. Its half start is
//!   implied: the previous superkmer's half end (the run's first's, the run's half start, which
//!   its element keeps). In half units, neighbours with nothing between are contiguous: two
//!   sharing a split k-mer hold one half of it each, two at a cut end share no k-mer, and a
//!   superkmer of one k-mer and a longer one from its first base hold one half each.
//! - the escape code (253 in one byte), then a flags byte, then a `u32` step from the previous
//!   superkmer's half end if [`ESCAPE_FLAG_STEP`] (a gap: the superkmers between went to their
//!   buckets, kept outside every source range), then the length code. [`ESCAPE_FLAG_CROPPED`]: a
//!   superkmer its commit cut, whose count needs the cut.
//! - the deleted code (255 in one byte): a superkmer its commit dropped, between two kept ones.
//!
//! Codes are one byte when a superkmer's half length is at most 252 (`2 (k - m + 1)` at most, a
//! superkmer being `2k - m` bases at most), else two (little endian); the escape and deleted codes
//! are the top ones of each. This queue pushes superkmers untrimmed and drops none:
//! `ESCAPE_FLAG_CROPPED` and the deleted code are not written yet.

/// The flags after an escape: a half start not implied, its step follows; a superkmer its commit
/// cut.
const ESCAPE_FLAG_STEP: u8 = 1;
const ESCAPE_FLAG_CROPPED: u8 = 2;

/// The escape code, from the top of a code's width (the deleted code is the top one).
const ESCAPE_CODE_BELOW_MAX: u16 = 2;

/// See the module's documentation.
#[derive(Clone)]
pub struct RunArena {
    bytes: Vec<u8>,
    /// Whether codes are two bytes.
    has_two_byte_codes: bool,
}

impl RunArena {
    /// An empty arena for superkmers of `k`-mers and `m`-mers, in k-mer coordinates.
    pub fn new(k: usize, m: usize) -> Self {
        Self {
            bytes: Vec::new(),
            has_two_byte_codes: 2 * (k.saturating_sub(m) + 1)
                > (u8::MAX as u16 - ESCAPE_CODE_BELOW_MAX - 1) as usize,
        }
    }

    /// The largest code of the width: the escape and deleted codes are counted from it.
    #[inline(always)]
    fn max_code(&self) -> u16 {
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

    /// Its bytes, every slice in order.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Empties it, its capacity kept.
    pub fn clear(&mut self) {
        self.bytes.clear();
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
    /// start is implied (the previous one's half end in its run), not cropped: its length code
    /// alone.
    #[inline(always)]
    pub fn push_length_code(&mut self, half_len: u64) {
        debug_assert!(half_len < (self.max_code() - ESCAPE_CODE_BELOW_MAX) as u64);
        self.push_code(half_len as u16);
    }

    /// Appends to the slice at the arena's end the superkmer of half bounds `[half_start,
    /// half_end)`, `cropped` if its commit cut it; `previous`, the half end of the superkmer before
    /// it in its run, if any (none: it opens a new slice, at the run's half start). Returns the
    /// bytes written.
    #[inline(always)]
    pub fn push_superkmer(
        &mut self,
        previous_half_end: Option<u64>,
        half_bounds: (u64, u64),
        is_cropped: bool,
    ) -> usize {
        let (half_start, half_end) = half_bounds;
        let before = self.bytes.len();
        // Superkmers are at most `2k - m` bases: the codes fit by construction (see `new`).
        debug_assert!(half_end >= half_start, "a superkmer ending before it starts");
        let code = half_end - half_start;
        let escape = self.max_code() - ESCAPE_CODE_BELOW_MAX;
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
        if step.is_some() || is_cropped {
            self.push_code(escape);
            let flags = if step.is_some() { ESCAPE_FLAG_STEP } else { 0 }
                | if is_cropped { ESCAPE_FLAG_CROPPED } else { 0 };
            self.bytes.push(flags);
            if let Some(step) = step {
                self.bytes.extend_from_slice(&step.to_le_bytes());
            }
        }
        self.push_code(code as u16);
        self.bytes.len() - before
    }
}
