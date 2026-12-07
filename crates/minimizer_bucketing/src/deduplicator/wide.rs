//! The held superkmers of the streams with LZ copies, written as wide records with their
//! multiplicity. They never go through a deduplicator's store: they are written as they are,
//! already folded, to their bucket's output through a buffer of their own
//! ([`WideOutputBuffer`]), whether the bucket folds or stands down. The deduplicator's narrow
//! intake would drop their multiplicities.

use super::double_buffer::DoubleBuffer;
use super::formats::{DedupExtraData, OutputFormat, SingleOf};
use super::output::DedupOutput;
use config::DEFAULT_PER_CPU_BUFFER_SIZE;
use io::concurrent::temp_reads::creads_utils::{CompressedReadsBucketData, RecordHeader};
use io::concurrent::temp_reads::extra_data::{SequenceExtraDataConsecutiveCompression, TempBuffer};
use parallel_processor::buckets::ChunkingStatus;
use parallel_processor::buckets::bucket_writer::BucketItemSerializer;
use parking_lot::Mutex;
use std::sync::OnceLock;

/// The record bytes of the held superkmers' bucket records, for a counting stream's superkmer
/// file and its pairing: see [`crate::lz_superkmers::RecordHeaderDecoder`].
pub struct WideRecordSerializer<MultipleData: DedupExtraData, FlagsCount: typenum::Unsigned> {
    record_format: OutputFormat<MultipleData, FlagsCount>,
}

impl<MultipleData: DedupExtraData, FlagsCount: typenum::Unsigned>
    WideRecordSerializer<MultipleData, FlagsCount>
{
    /// The serializer of superkmers of `k`-mers.
    pub fn new(k: usize) -> Self {
        Self {
            record_format: OutputFormat::new(k),
        }
    }

    /// Appends the record bytes of `element` to `out`.
    #[inline(always)]
    pub fn write_record_bytes(&self, element: &CompressedReadsBucketData<'_>, out: &mut Vec<u8>) {
        self.record_format.write_record_bytes(element, out);
    }
}

impl<MultipleData: DedupExtraData, FlagsCount: typenum::Unsigned + Send + Sync>
    crate::lz_superkmers::RecordHeaderDecoder for WideRecordSerializer<MultipleData, FlagsCount>
{
    fn decode_record_header(&self, record: &[u8]) -> RecordHeader {
        self.record_format.decode_record_header(record)
    }
}

/// A bucketing thread's builder of wide records, in the format a deduplicator's drains write:
/// the combinable colours and the multiplicity. Each record is built in one reused buffer, for
/// [`super::BoundedDeduplicator::add_wide_record`].
pub struct WideRecordEncoder<MultipleData: DedupExtraData, FlagsCount: typenum::Unsigned> {
    /// Never reset: its delta state is zero-sized, asserted in `new`.
    record_format: OutputFormat<MultipleData, FlagsCount>,
    /// The record last built.
    record: Vec<u8>,
    /// The colours of the record being built, lifted to the combinable type.
    lifted_colors: TempBuffer<MultipleData>,
}

impl<MultipleData: DedupExtraData, FlagsCount: typenum::Unsigned>
    WideRecordEncoder<MultipleData, FlagsCount>
{
    /// The encoder of superkmers of `k`-mers.
    pub fn new(k: usize) -> Self {
        assert!(
            MultipleData::ALLOW_COMBINE,
            "wide records need an extra data type that can be combined"
        );
        assert!(
            size_of::<<MultipleData as SequenceExtraDataConsecutiveCompression>::LastData>() == 0,
            "a stateful LastData needs checkpoint-paired format resets"
        );
        Self {
            record_format: OutputFormat::new(k),
            record: Vec::new(),
            lifted_colors: MultipleData::new_temp_buffer(),
        }
    }

    /// The wide record of a superkmer kept as record bytes `record` (see `write_record_bytes` of
    /// [`io::concurrent::temp_reads::creads_utils::CompressedReadsBucketDataSerializer`]), of
    /// second bucket `second_bucket` and multiplicity `multiplicity`, with its colours `colors`
    /// (from `colors_buffer`): the record bytes copied, not encoded again. Only for colours whose
    /// encoding ignores the orientation, as uncoloured ones.
    pub fn encode(
        &mut self,
        (second_bucket, multiplicity, record): (u8, u64, &[u8]),
        colors: SingleOf<MultipleData>,
        colors_buffer: &TempBuffer<SingleOf<MultipleData>>,
    ) -> &[u8] {
        let Self {
            record_format: format,
            record: out,
            lifted_colors: lifted,
        } = self;
        MultipleData::clear_temp_buffer(lifted);
        // A single entry is its canonical set: no preparation to serialize it.
        let (extra, lifted) = MultipleData::from_single_entry(lifted, colors, colors_buffer);
        out.clear();
        format.write_superkmer_from_record(second_bucket, multiplicity, record, &extra, lifted, out);
        out
    }
}

/// A deduplicator's buffer of the wide records it writes as they are (see
/// [`super::BoundedDeduplicator::add_wide_record`]): two slots of `DEFAULT_PER_CPU_BUFFER_SIZE`
/// that take appends from any number of threads without a lock (see [`DoubleBuffer`]), each
/// written to the output whole once full.
pub(super) struct WideOutputBuffer {
    /// Made on the first record: the querier's and the dumper's bucketing never write one.
    slots: OnceLock<DoubleBuffer>,
    /// Held while a full slot is retired and written, which is what makes its check and its
    /// epoch bump one step (see [`DoubleBuffer::seal`]). Never held with the deduplicator's state
    /// lock, so a seal never waits behind a walk.
    seal_lock: Mutex<()>,
}

impl WideOutputBuffer {
    pub(super) fn new() -> Self {
        Self {
            slots: OnceLock::new(),
            seal_lock: Mutex::new(()),
        }
    }

    /// Appends the encoded record `record`, writing a full slot to `output` first if it does not
    /// fit: returns whether a write started a new chunk.
    pub(super) fn append(&self, record: &[u8], output: &impl DedupOutput) -> ChunkingStatus {
        let slots = self
            .slots
            .get_or_init(|| DoubleBuffer::new(DEFAULT_PER_CPU_BUFFER_SIZE.as_bytes() as usize));
        if record.len() > slots.slot_capacity() {
            // No slot could ever take it: it goes out on its own.
            return output.write_records(record);
        }
        let mut status = ChunkingStatus::SameChunk;
        while let Err(full_epoch) = slots.try_append(record) {
            let _seal = self.seal_lock.lock();
            slots.seal(full_epoch, |data| {
                if let ChunkingStatus::NewChunk = output.write_records(data) {
                    status = ChunkingStatus::NewChunk;
                }
            });
        }
        status
    }

    /// Writes what both slots hold to `output`. Every appender must have been joined first.
    pub(super) fn flush(&self, output: &impl DedupOutput) {
        if let Some(slots) = self.slots.get() {
            slots.seal_both(|data| {
                output.write_records(data);
            });
        }
    }
}
