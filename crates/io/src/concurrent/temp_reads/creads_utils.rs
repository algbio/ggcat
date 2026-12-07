use crate::compressed_read::{CompressedRead, CompressedReadIndipendent};
use crate::varint::{
    BufVarintSource, VARINT_FLAGS_MAX_SIZE, VARINT_MAX_SIZE, VarintSource, decode_varint_flags,
    encode_varint_to_vec,
};
use bincode::{Decode, Encode};
use byteorder::ReadBytesExt;
use config::{BucketIndexType, HASH_MAX_OVERREAD, MultiplicityCounterType};
use hashes::HashableSequence;
use parallel_processor::buckets::bucket_writer::BucketItemSerializer;
use std::io::BufRead;
use std::marker::PhantomData;

use super::extra_data::SequenceExtraDataConsecutiveCompression;

pub enum ReadData<'a> {
    Plain(&'a [u8]),
    Packed(CompressedRead<'a>),
    PlainRc(&'a [u8]),
    #[allow(dead_code)]
    PackedRc(CompressedRead<'a>),
}

impl<'a> ReadData<'a> {
    #[inline(always)]
    pub fn reverse_complement(self, complement: bool) -> Self {
        if complement {
            match self {
                ReadData::Plain(items) => ReadData::PlainRc(items),
                ReadData::Packed(compressed_read) => ReadData::PackedRc(compressed_read),
                ReadData::PlainRc(items) => ReadData::Plain(items),
                ReadData::PackedRc(compressed_read) => ReadData::Packed(compressed_read),
            }
        } else {
            self
        }
    }

    pub fn bases_count(&self) -> usize {
        match self {
            ReadData::Plain(items) | ReadData::PlainRc(items) => items.len(),
            ReadData::Packed(compressed_read) | ReadData::PackedRc(compressed_read) => {
                compressed_read.bases_count()
            }
        }
    }
}

pub trait ToReadData<'a>: HashableSequence {
    fn to_read_data(self) -> ReadData<'a>;
    fn debug_to_string(&self) -> String;
    fn into_bases_iter(&self) -> impl ExactSizeIterator<Item = u8>;
}

impl<'a> ToReadData<'a> for &'a [u8] {
    #[inline(always)]
    fn to_read_data(self) -> ReadData<'a> {
        ReadData::Plain(self)
    }
    fn debug_to_string(&self) -> String {
        std::str::from_utf8(self).unwrap().to_string()
    }

    fn into_bases_iter(&self) -> impl ExactSizeIterator<Item = u8> {
        self.iter().copied()
    }
}

impl<'a> ToReadData<'a> for CompressedRead<'a> {
    #[inline(always)]
    fn to_read_data(self) -> ReadData<'a> {
        ReadData::Packed(self)
    }

    fn debug_to_string(&self) -> String {
        self.to_string()
    }

    fn into_bases_iter(&self) -> impl ExactSizeIterator<Item = u8> {
        self.as_bases_iter()
    }
}

pub struct CompressedReadsBucketData<'a> {
    pub read: ReadData<'a>,
    pub multiplicity: MultiplicityCounterType,
    pub minimizer_pos: u16,
    pub extra_bucket: u8,
    pub flags: u8,
}

impl<'a> CompressedReadsBucketData<'a> {
    #[inline(always)]
    pub fn new<R: ToReadData<'a>>(
        read: R,
        flags: u8,
        extra_bucket: u8,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: read.to_read_data(),
            extra_bucket,
            multiplicity: 1,
            minimizer_pos,
            flags,
        }
    }

    #[inline(always)]
    pub fn new_plain_opt_rc(
        read: &'a [u8],
        flags: u8,
        extra_bucket: u8,
        rc: bool,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: if rc {
                ReadData::PlainRc(read)
            } else {
                ReadData::Plain(read)
            },
            extra_bucket,
            flags,
            multiplicity: 1,
            minimizer_pos,
        }
    }

    #[inline(always)]
    pub fn new_packed_opt_rc(
        read: CompressedRead<'a>,
        flags: u8,
        extra_bucket: u8,
        rc: bool,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: if rc {
                ReadData::PackedRc(read)
            } else {
                ReadData::Packed(read)
            },
            extra_bucket,
            flags,
            multiplicity: 1,
            minimizer_pos,
        }
    }

    #[inline(always)]
    pub fn new_packed_with_multiplicity_opt_rc(
        read: CompressedRead<'a>,
        flags: u8,
        extra_bucket: u8,
        rc: bool,
        multiplicity: MultiplicityCounterType,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: if rc {
                ReadData::PackedRc(read)
            } else {
                ReadData::Packed(read)
            },
            extra_bucket,
            flags,
            multiplicity,
            minimizer_pos,
        }
    }

    #[inline(always)]
    pub fn new_with_multiplicity(
        read: &'a [u8],
        flags: u8,
        extra_bucket: u8,
        multiplicity: MultiplicityCounterType,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: ReadData::Plain(read),
            extra_bucket,
            flags,
            multiplicity,
            minimizer_pos,
        }
    }

    #[inline(always)]
    pub fn new_packed(
        read: CompressedRead<'a>,
        flags: u8,
        extra_bucket: u8,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: ReadData::Packed(read),
            flags,
            extra_bucket,
            multiplicity: 1,
            minimizer_pos,
        }
    }

    #[inline(always)]
    pub fn new_packed_with_multiplicity(
        read: CompressedRead<'a>,
        flags: u8,
        extra_bucket: u8,
        multiplicity: MultiplicityCounterType,
        minimizer_pos: u16,
    ) -> Self {
        Self {
            read: ReadData::Packed(read),
            flags,
            extra_bucket,
            multiplicity,
            minimizer_pos,
        }
    }
}

pub struct NoSecondBucket;
pub struct WithSecondBucket;

pub trait BucketModeOption {
    const ENABLED: bool;
}
impl BucketModeOption for NoSecondBucket {
    const ENABLED: bool = false;
}
impl BucketModeOption for WithSecondBucket {
    const ENABLED: bool = true;
}

pub struct BucketModeFromBoolean<const ENABLED: bool>;
impl<const ENABLED: bool> BucketModeOption for BucketModeFromBoolean<ENABLED> {
    const ENABLED: bool = ENABLED;
}

pub struct NoMultiplicity;
pub struct WithMultiplicity;

pub struct WithFixedMultiplicity;

pub trait MultiplicityModeOption {
    const ENABLED: bool;
    const FIXED_SIZE: bool;
}
impl MultiplicityModeOption for NoMultiplicity {
    const ENABLED: bool = false;
    const FIXED_SIZE: bool = true;
}
impl MultiplicityModeOption for WithMultiplicity {
    const ENABLED: bool = true;
    const FIXED_SIZE: bool = false;
}

impl MultiplicityModeOption for WithFixedMultiplicity {
    const ENABLED: bool = true;
    const FIXED_SIZE: bool = true;
}

pub struct NoMinimizerPosition;
pub struct AssemblerMinimizerPosition;

pub trait MinimizerModeOption {
    const ENABLED: bool;
}
impl MinimizerModeOption for NoMinimizerPosition {
    const ENABLED: bool = false;
}
impl MinimizerModeOption for AssemblerMinimizerPosition {
    const ENABLED: bool = true;
}

pub trait AlignModeOption {
    const ENABLED: bool;
    // Minimum space required for overflow
    const OVERREAD_MIN: usize;
}

pub struct NoAlignment;
pub struct NoAlignmentWithOverflow;
pub struct AlignToMinimizerByteBoundary;
impl AlignModeOption for NoAlignment {
    const ENABLED: bool = false;
    const OVERREAD_MIN: usize = 0;
}
impl AlignModeOption for NoAlignmentWithOverflow {
    const ENABLED: bool = false;
    const OVERREAD_MIN: usize = HASH_MAX_OVERREAD;
}
impl AlignModeOption for AlignToMinimizerByteBoundary {
    const ENABLED: bool = true;
    const OVERREAD_MIN: usize = HASH_MAX_OVERREAD;
}

pub struct MultiplicityModeFromBoolean<const ENABLED: bool>;
impl<const ENABLED: bool> MultiplicityModeOption for MultiplicityModeFromBoolean<ENABLED> {
    const ENABLED: bool = ENABLED;
    const FIXED_SIZE: bool = false;
}

pub struct CompressedReadsBucketDataSerializer<
    E: SequenceExtraDataConsecutiveCompression,
    BucketMode: BucketModeOption,
    MultiplicityMode: MultiplicityModeOption,
    MinimizerMode: MinimizerModeOption,
    FlagsCount: typenum::Unsigned,
    AlignMode: AlignModeOption = NoAlignment,
> {
    min_size: usize,
    last_data: E::LastData,
    min_size_log: u8,
    _phantom: PhantomData<(
        BucketMode,
        MultiplicityMode,
        MinimizerMode,
        FlagsCount,
        AlignMode,
    )>,
}

impl<
    E: SequenceExtraDataConsecutiveCompression,
    BucketMode: BucketModeOption,
    MultiplicityMode: MultiplicityModeOption,
    MinimizerMode: MinimizerModeOption,
    FlagsCount: typenum::Unsigned,
    AlignMode: AlignModeOption,
>
    CompressedReadsBucketDataSerializer<
        E,
        BucketMode,
        MultiplicityMode,
        MinimizerMode,
        FlagsCount,
        AlignMode,
    >
{
    /// The bytes [`BucketItemSerializer::write_to`] writes for `element` after its second bucket
    /// and its multiplicity, before its extra data: its length varint, with its minimizer
    /// position and its flags, then its packed bases, reverse-complemented if it is. A record of
    /// them, kept, is written again by [`Self::write_superkmer_from_record`] without encoding it.
    #[inline(always)]
    pub fn write_record_bytes(&self, element: &CompressedReadsBucketData<'_>, out: &mut Vec<u8>) {
        let is_rc = matches!(element.read, ReadData::PlainRc(_))
            || matches!(element.read, ReadData::PackedRc(_));

        match element.read {
            ReadData::Plain(read) | ReadData::PlainRc(read) => {
                CompressedRead::from_plain_write_directly_to_buffer_with_flags::<
                    MinimizerMode,
                    FlagsCount,
                >(
                    read,
                    out,
                    self.min_size,
                    element.minimizer_pos,
                    self.min_size_log,
                    element.flags,
                    is_rc,
                );
            }
            ReadData::Packed(read) | ReadData::PackedRc(read) => {
                CompressedRead::encode_length::<MinimizerMode, FlagsCount>(
                    out,
                    read.size,
                    self.min_size,
                    element.minimizer_pos,
                    self.min_size_log,
                    element.flags,
                );

                if is_rc {
                    read.copy_to_buffer_rc(out);
                } else {
                    read.copy_to_buffer(out);
                }
            }
        }
    }

    /// The most bytes [`BucketItemSerializer::write_to`] writes for a superkmer of `base_count`
    /// bases with the extra data `extra`: what [`BucketItemSerializer::get_size`] gives, and
    /// what [`Self::write_superkmer_from_record`] writes at most.
    #[inline(always)]
    pub fn max_serialized_size(base_count: usize, extra: &E) -> usize {
        base_count.div_ceil(4)
            + extra.max_size()
            + VARINT_FLAGS_MAX_SIZE
            + if BucketMode::ENABLED { 1 } else { 0 }
            + if MinimizerMode::ENABLED {
                VARINT_FLAGS_MAX_SIZE * 2
            } else {
                0
            }
            + if MultiplicityMode::ENABLED {
                VARINT_MAX_SIZE
            } else {
                0
            }
    }

    /// The bytes of the record bytes [`Self::write_record_bytes`] wrote at the start of `record`,
    /// the bases they hold, and their flags.
    #[inline(always)]
    pub fn decode_record_len_bases_flags(&self, record: &[u8]) -> (usize, usize, u8) {
        let mut at = 0;
        let (encoded, flags) = decode_varint_flags::<_, FlagsCount>(|| {
            let byte = record.get(at).copied();
            at += 1;
            byte
        })
        .expect("record bytes cut short in their length");
        let size = if MinimizerMode::ENABLED {
            (encoded >> self.min_size_log) as usize + self.min_size
        } else {
            encoded as usize + self.min_size
        };
        (at + size.div_ceil(4), size, flags)
    }

    /// The parts of the record bytes [`Self::write_record_bytes`] wrote at the start of `record`:
    /// see [`RecordHeader`].
    #[inline(always)]
    pub fn decode_record_header(&self, record: &[u8]) -> RecordHeader {
        let mut at = 0;
        let (encoded, flags) = decode_varint_flags::<_, FlagsCount>(|| {
            let byte = record.get(at).copied();
            at += 1;
            byte
        })
        .expect("record bytes cut short in their length");
        let (bases, minimizer_pos) = if MinimizerMode::ENABLED {
            (
                (encoded >> self.min_size_log) as usize + self.min_size,
                (encoded & ((1 << self.min_size_log) - 1)) as u16,
            )
        } else {
            (encoded as usize + self.min_size, 0)
        };
        RecordHeader {
            record_byte_len: at + bases.div_ceil(4),
            base_count: bases,
            flags,
            minimizer_pos,
            packed_bases_start_byte: at,
        }
    }

    /// Writes to `out` what [`BucketItemSerializer::write_to`] writes for a superkmer of
    /// second bucket `second_bucket` and multiplicity `multiplicity` whose record bytes are
    /// `record`, with the extra data `extra_data`: the record bytes copied, not encoded again.
    /// The extra data is written as for a superkmer not reversed: only for one whose encoding
    /// ignores the orientation, as an uncoloured one's does.
    #[inline(always)]
    pub fn write_superkmer_from_record(
        &mut self,
        second_bucket: u8,
        multiplicity: u64,
        record: &[u8],
        extra_data: &E,
        extra_data_buffer: &E::TempBuffer,
        out: &mut Vec<u8>,
    ) {
        if BucketMode::ENABLED {
            out.push(second_bucket);
        }
        if MultiplicityMode::ENABLED {
            encode_varint_to_vec(out, multiplicity);
        }
        let (_, bases, flags) = self.decode_record_len_bases_flags(record);
        out.extend_from_slice(record);
        extra_data.encode_to_vec_extended(
            extra_data_buffer,
            out,
            self.last_data,
            bases,
            false,
            flags,
        );
        self.last_data = extra_data.obtain_last_data(self.last_data, false);
    }
}

/// What the record bytes of a superkmer say of it, see
/// [`CompressedReadsBucketDataSerializer::decode_record_header`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordHeader {
    /// The bytes of the record bytes.
    pub record_byte_len: usize,
    /// Its bases, packed from `packed_bases_start_byte`.
    pub base_count: usize,
    pub flags: u8,
    /// Its minimizer position, 0 in a format with none.
    pub minimizer_pos: u16,
    pub packed_bases_start_byte: usize,
}

#[derive(Encode, Decode, Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadsCheckpointData {
    pub target_subbucket: BucketIndexType,
    pub sequences_count: usize,
}

pub struct DeserializedRead<'a, E> {
    pub read: CompressedRead<'a>,
    pub extra: E,
    pub multiplicity: MultiplicityCounterType,
    pub minimizer_pos: u16,
    pub flags: u8,
    pub second_bucket: u8,
}

#[derive(Copy, Clone, Default)]
pub struct DeserializedReadIndependent<E> {
    pub read: CompressedReadIndipendent,
    pub extra: E,
    pub multiplicity: MultiplicityCounterType,
    pub minimizer_pos: u16,
    pub flags: u8,
    pub second_bucket: u8,
}

impl<
    'a,
    E: SequenceExtraDataConsecutiveCompression,
    BucketMode: BucketModeOption,
    MultiplicityMode: MultiplicityModeOption,
    MinimizerMode: MinimizerModeOption,
    FlagsCount: typenum::Unsigned,
    AlignMode: AlignModeOption,
> BucketItemSerializer
    for CompressedReadsBucketDataSerializer<
        E,
        BucketMode,
        MultiplicityMode,
        MinimizerMode,
        FlagsCount,
        AlignMode,
    >
{
    type InputElementType<'b> = CompressedReadsBucketData<'b>;
    type ExtraData = E;
    type ReadBuffer = Vec<u8>;
    type ExtraDataBuffer = E::TempBuffer;
    type ReadType<'b> = DeserializedRead<'b, E>;
    type InitData = usize;

    type CheckpointData = ReadsCheckpointData;

    fn clear_buffer(buffer: &mut Self::ReadBuffer) {
        buffer.clear();
    }

    #[inline(always)]
    fn new(min_size: Self::InitData) -> Self {
        Self {
            min_size,
            min_size_log: min_size.next_power_of_two().ilog2() as u8,
            last_data: Default::default(),
            _phantom: PhantomData,
        }
    }

    #[inline(always)]
    fn reset(&mut self) {
        self.last_data = Default::default();
    }

    #[inline(always)]
    fn write_to(
        &mut self,
        element: &Self::InputElementType<'_>,
        bucket: &mut Vec<u8>,
        extra_data: &Self::ExtraData,
        extra_data_buffer: &Self::ExtraDataBuffer,
    ) {
        if BucketMode::ENABLED {
            bucket.push(element.extra_bucket);
        }

        if MultiplicityMode::ENABLED {
            encode_varint_to_vec(bucket, element.multiplicity as u64);
        }

        let is_rc = matches!(element.read, ReadData::PlainRc(_))
            || matches!(element.read, ReadData::PackedRc(_));

        match element.read {
            ReadData::Plain(read) | ReadData::PlainRc(read) => {
                CompressedRead::from_plain_write_directly_to_buffer_with_flags::<
                    MinimizerMode,
                    FlagsCount,
                >(
                    read,
                    bucket,
                    self.min_size,
                    element.minimizer_pos,
                    self.min_size_log,
                    element.flags,
                    is_rc,
                );
            }
            ReadData::Packed(read) | ReadData::PackedRc(read) => {
                CompressedRead::encode_length::<MinimizerMode, FlagsCount>(
                    bucket,
                    read.size,
                    self.min_size,
                    element.minimizer_pos,
                    self.min_size_log,
                    element.flags,
                );

                if is_rc {
                    read.copy_to_buffer_rc(bucket);
                } else {
                    read.copy_to_buffer(bucket);
                }
            }
        }

        extra_data.encode_to_vec_extended(
            extra_data_buffer,
            bucket,
            self.last_data,
            element.read.bases_count(),
            is_rc,
            element.flags,
        );
        self.last_data = extra_data.obtain_last_data(self.last_data, is_rc);
    }

    #[inline]
    fn read_from<'b, S: BufRead>(
        &mut self,
        mut stream: S,
        read_buffer: &'b mut Self::ReadBuffer,
        extra_read_buffer: &mut Self::ExtraDataBuffer,
    ) -> Option<Self::ReadType<'b>> {
        let second_bucket = if BucketMode::ENABLED {
            stream.read_u8().ok()?
        } else {
            0
        };

        let multiplicity = if MultiplicityMode::ENABLED {
            BufVarintSource::new(&mut stream).next_varint()?
        } else {
            1
        };

        let (read, minimizer_pos, flags) =
            CompressedRead::read_from_stream::<_, MinimizerMode, FlagsCount, AlignMode>(
                read_buffer,
                &mut stream,
                self.min_size,
                self.min_size_log,
            )?;

        let extra = E::decode_extended(extra_read_buffer, &mut stream, self.last_data, flags)?;
        self.last_data = extra.obtain_last_data(self.last_data, false);

        Some(DeserializedRead {
            read,
            extra,
            multiplicity: multiplicity as MultiplicityCounterType,
            flags,
            second_bucket,

            minimizer_pos,
        })
    }

    #[inline(always)]
    fn get_size(&self, element: &Self::InputElementType<'_>, extra: &Self::ExtraData) -> usize {
        let bases_count = match element.read {
            ReadData::Plain(read) | ReadData::PlainRc(read) => read.len(),
            ReadData::Packed(read) | ReadData::PackedRc(read) => read.size,
        };

        ((bases_count + 3) / 4)
            + extra.max_size()
            + VARINT_FLAGS_MAX_SIZE
            + if BucketMode::ENABLED { 1 } else { 0 }
            + if MinimizerMode::ENABLED {
                VARINT_FLAGS_MAX_SIZE * 2
            } else {
                0
            }
            + if MultiplicityMode::ENABLED {
                VARINT_MAX_SIZE
            } else {
                0
            }
    }
}
pub mod helpers {

    use std::sync::Arc;

    use parallel_processor::buckets::readers::{
        binary_reader::BinaryReaderChunk,
        typed_binary_reader::{AsyncReaderThread, TypedStreamReader},
    };

    use crate::concurrent::temp_reads::{
        creads_utils::{AlignModeOption, MultiplicityModeOption},
        extra_data::SequenceExtraDataConsecutiveCompression,
    };

    use super::{
        BucketModeOption, CompressedReadsBucketDataSerializer, DeserializedRead,
        MinimizerModeOption,
    };

    pub fn helper_read_bucket<
        E: SequenceExtraDataConsecutiveCompression,
        BucketMode: BucketModeOption,
        MultiplicityMode: MultiplicityModeOption,
        MinimizerMode: MinimizerModeOption,
        FlagsCount: typenum::Unsigned,
        AlignMode: AlignModeOption,
    >(
        chunks: Vec<BinaryReaderChunk>,
        reader_thread: Option<Arc<AsyncReaderThread>>,
        mut data_callback: impl FnMut(DeserializedRead<E>, &mut E::TempBuffer),
        k: usize,
    ) {
        if chunks.len() == 0 {
            return;
        }

        TypedStreamReader::get_items::<
            CompressedReadsBucketDataSerializer<
                E,
                BucketMode,
                MultiplicityMode,
                MinimizerMode,
                FlagsCount,
                AlignMode,
            >,
        >(reader_thread, k, chunks, true, |item, extra_buffer| {
            data_callback(item, extra_buffer);
            E::clear_temp_buffer(extra_buffer);
        });
    }
}

#[cfg(test)]
#[path = "../../../../../dev/io/concurrent/temp_reads/creads_utils/tests.rs"]
mod tests;
