//! The multiplicities a counting stream's queue gives its held superkmers, kept in memory from the
//! stream's end until its pairing, right after (see [`super::pairing`]).
//!
//! A superkmer is named by the packet it was cut from and its local index, its place among the
//! superkmers the packet held, in the order they were cut (see [`super::files`]). Every
//! superkmer a packet holds is written to the stream's superkmer file, so the local indices of a
//! packet are `0..n`, and each gets exactly one multiplicity, at least 1: the queue holds exactly
//! one entry of it (ranges only reference superkmers), and flushes once, at the stream's end.
//!
//! The flush gives every superkmer of a packet before any of the packet before it (see
//! [`super::deferred`]): the counts take the packets whole, each its multiplicities in local
//! order, from the stream's last packet back to its first, so no count names its superkmer. They
//! are one buffer of bytes, [`StreamCounts`], its packets `[varint: packet][varint: superkmers
//! n]` then its multiplicities in local order, as entries `[varint: superkmers][varint:
//! multiplicity]` of consecutive superkmers of one multiplicity, as many as add up to `n` (most
//! runs of the queue take one entry: see [`super::deferred`]).

use io::varint::{decode_varint, encode_varint_to_vec};

/// A stream's counts, encoded (see the module's documentation).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamCounts {
    pub packet_count: u64,
    pub bytes: Vec<u8>,
}

/// A counting stream's counts: see the module's documentation.
#[derive(Default)]
pub struct StreamCountWriter {
    counts: StreamCounts,
    /// The last packet written, which the next must come before.
    last_packet: Option<u64>,
    /// The counts given and their multiplicities, summed.
    counts_given: u64,
    multiplicity_sum: u64,
}

impl StreamCountWriter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Gives packet `packet`'s `superkmers` superkmers their multiplicities, `entries` of
    /// (superkmers, multiplicity) in local order, adding up to `superkmers`: after the packets
    /// after it, every multiplicity at least 1.
    pub fn write_packet(
        &mut self,
        packet: u64,
        superkmers: u32,
        entries: impl Iterator<Item = (u32, u32)>,
    ) {
        assert!(
            self.last_packet.is_none_or(|last| packet < last),
            "packet {packet} after packet {:?}",
            self.last_packet
        );
        self.last_packet = Some(packet);
        self.counts.packet_count += 1;
        let bytes = &mut self.counts.bytes;
        encode_varint_to_vec(bytes, packet);
        encode_varint_to_vec(bytes, superkmers as u64);
        let mut covered = 0u32;
        for (count, multiplicity) in entries {
            debug_assert!(count > 0 && multiplicity > 0, "an entry ({count}, {multiplicity})");
            encode_varint_to_vec(bytes, count as u64);
            encode_varint_to_vec(bytes, multiplicity as u64);
            covered += count;
            self.multiplicity_sum += count as u64 * multiplicity as u64;
        }
        assert_eq!(covered, superkmers, "packet {packet}: entries of its superkmers");
        self.counts_given += superkmers as u64;
    }

    /// The counts given, at the stream's end.
    pub fn take_counts(&mut self) -> StreamCounts {
        self.counts.bytes.shrink_to_fit();
        std::mem::take(&mut self.counts)
    }

    /// The counts given so far, and their multiplicities summed.
    pub fn count_totals(&self) -> (u64, u64) {
        (self.counts_given, self.multiplicity_sum)
    }
}

/// Reads a stream's counts in the order written: packet after packet, each its superkmers'
/// multiplicities one by one, in local order (see the module's documentation).
pub struct StreamCountsReader<'a> {
    counts: &'a StreamCounts,
    at: usize,
    packets: u64,
    /// The superkmers of the packet read left, and of its entry read, of multiplicity
    /// `entry_multiplicity`.
    packet_left: u32,
    entry_left: u32,
    entry_multiplicity: u32,
}

impl<'a> StreamCountsReader<'a> {
    pub fn new(counts: &'a StreamCounts) -> Self {
        Self {
            counts,
            at: 0,
            packets: 0,
            packet_left: 0,
            entry_left: 0,
            entry_multiplicity: 0,
        }
    }

    #[inline]
    fn varint(&mut self) -> Option<u64> {
        let (bytes, at) = (&self.counts.bytes, &mut self.at);
        decode_varint(|| {
            let byte = bytes.get(*at).copied();
            *at += 1;
            byte
        })
    }

    #[inline]
    fn varint_in_packet(&mut self) -> u64 {
        self.varint().expect("a packet's counts cut short")
    }

    /// The next packet and its superkmers, once the packet before was read whole; `None` past the
    /// last.
    pub fn next_packet(&mut self) -> Option<(u64, u32)> {
        assert_eq!(self.packet_left, 0, "a packet's counts not read whole");
        let packet = self.varint()?;
        let superkmers = self.varint_in_packet();
        self.packets += 1;
        self.packet_left = superkmers as u32;
        Some((packet, superkmers as u32))
    }

    /// The multiplicity of the packet's next superkmer.
    #[inline]
    pub fn next_multiplicity(&mut self) -> u32 {
        assert!(self.packet_left > 0, "a packet's counts read past its superkmers");
        if self.entry_left == 0 {
            let count = self.varint_in_packet();
            let multiplicity = self.varint_in_packet();
            assert!(
                (1..=self.packet_left as u64).contains(&count)
                    && (1..1 << 32).contains(&multiplicity),
                "an entry ({count}, {multiplicity}), {} superkmers left in its packet",
                self.packet_left
            );
            self.entry_left = count as u32;
            self.entry_multiplicity = multiplicity as u32;
        }
        self.entry_left -= 1;
        self.packet_left -= 1;
        self.entry_multiplicity
    }

    /// Once every packet was read: checks that none is left, and that the counts held as many as
    /// they say.
    pub fn finish(mut self) {
        let left = self.next_packet();
        assert!(left.is_none(), "counts of packet {left:?}, with no superkmers to pair");
        assert_eq!(
            self.packets, self.counts.packet_count,
            "packets read, of the counts' packets"
        );
    }
}

#[cfg(test)]
#[path = "../../../../dev/minimizer_bucketing/lz_superkmers/counters/tests.rs"]
mod tests;
