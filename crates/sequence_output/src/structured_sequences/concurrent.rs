use colors::colors_manager::{ColorsManager, color_types::PartialUnitigsColorStructure};
use hashes::HashableSequence;

use io::{
    compressed_read::{CompressedRead, CompressedReadIndipendent},
    concurrent::temp_reads::extra_data::{SequenceExtraDataTempBufferManagement, TempBuffer},
    concurrent_filewriter::ConcurrentFileWriter,
    ident_writer::IdentSequenceWriter,
    partial_unitigs_extra_data::PartialUnitigExtraData,
};

use crate::structured_sequences::{StructuredSequenceBackend, StructuredSequenceWriter};
use std::sync::Arc;

pub struct FastaWriterConcurrentBuffer<
    'a,
    CX: ColorsManager,
    LinksInfo: IdentSequenceWriter,
    Backend: StructuredSequenceBackend<CX, LinksInfo>,
> {
    target: &'a StructuredSequenceWriter<CX, LinksInfo, Backend>,
    sequences: Vec<(
        CompressedReadIndipendent,
        PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>,
        LinksInfo,
    )>,
    seq_buf: Vec<u8>,
    extra_buffers: (
        TempBuffer<PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>>,
        LinksInfo::TempBuffer,
    ),
    temp_buffer: Backend::SequenceTempBuffer,
    current_index: Option<u64>,
    auto_flush: bool,
    /// The bytes of bases `seq_buf` holds before an auto flush: not its capacity, which the
    /// reads' spare room can grow.
    max_size: usize,
}

impl<
    'a,
    CX: ColorsManager,
    LinksInfo: IdentSequenceWriter,
    Backend: StructuredSequenceBackend<CX, LinksInfo>,
> FastaWriterConcurrentBuffer<'a, CX, LinksInfo, Backend>
{
    pub fn new(
        target: &'a StructuredSequenceWriter<CX, LinksInfo, Backend>,
        max_size: usize,
        auto_flush: bool,
        k: usize,
    ) -> Self {
        Self {
            target,
            sequences: Vec::with_capacity(max_size / 128),
            seq_buf: Vec::with_capacity(max_size),
            extra_buffers: (
                PartialUnitigExtraData::<PartialUnitigsColorStructure<CX>>::new_temp_buffer(),
                LinksInfo::new_temp_buffer(),
            ),
            temp_buffer: Backend::alloc_temp_buffer(k),
            current_index: None,
            auto_flush,
            max_size,
        }
    }

    pub fn flush(&mut self, indirect_file: Option<&ConcurrentFileWriter>) -> u64 {
        if self.sequences.len() == 0 {
            return 0;
        }

        let first_read_index = self.target.write_sequences(
            &mut self.temp_buffer,
            self.current_index.map(|c| c - self.sequences.len() as u64),
            self.sequences
                .drain(..)
                .map(|(slice, extra, link)| (slice.as_reference(&self.seq_buf), extra, link)),
            &self.extra_buffers,
            indirect_file,
        );

        PartialUnitigExtraData::<PartialUnitigsColorStructure<CX>>::clear_temp_buffer(
            &mut self.extra_buffers.0,
        );
        LinksInfo::clear_temp_buffer(&mut self.extra_buffers.1);
        self.seq_buf.clear();

        first_read_index
    }

    #[inline(always)]
    fn will_overflow(vec: &Vec<u8>, len: usize, max_size: usize) -> bool {
        vec.len() > 0 && (vec.len() + len > max_size)
    }

    pub fn add_read(
        &mut self,
        sequence: CompressedRead,
        sequence_index: Option<u64>,
        extra_data: PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>,
        extra_buffer: &TempBuffer<PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>>,
        links: LinksInfo,
        links_extra_buffer: &LinksInfo::TempBuffer,
        indirect_file: Option<&ConcurrentFileWriter>,
    ) -> Option<u64> {
        let mut result = None;
        let mut different_index = false;

        if let Some(sequence_index) = sequence_index {
            if Some(sequence_index) != self.current_index {
                result = Some(self.flush(indirect_file));
                self.current_index = Some(sequence_index);
                different_index = true;
            }
        }

        if !different_index
            && self.auto_flush
            && Self::will_overflow(
                &self.seq_buf,
                sequence.bases_count().div_ceil(4),
                self.max_size,
            )
        {
            result = Some(self.flush(indirect_file));
        }

        let extra_data =
            PartialUnitigExtraData::<PartialUnitigsColorStructure<CX>>::copy_extra_from(
                extra_data,
                &extra_buffer,
                &mut self.extra_buffers.0,
            );
        let links =
            LinksInfo::copy_extra_from(links, &links_extra_buffer, &mut self.extra_buffers.1);

        let sequence = CompressedReadIndipendent::from_read::<false>(&sequence, &mut self.seq_buf);
        self.sequences.push((sequence, extra_data, links));

        if let Some(current_index) = &mut self.current_index {
            *current_index += 1;
        }

        result
    }

    pub fn finalize(mut self, indirect_file: Option<&ConcurrentFileWriter>) -> u64 {
        self.flush(indirect_file)
    }
}

impl<
    'a,
    CX: ColorsManager,
    LinksInfo: IdentSequenceWriter,
    Backend: StructuredSequenceBackend<CX, LinksInfo>,
> Drop for FastaWriterConcurrentBuffer<'a, CX, LinksInfo, Backend>
{
    fn drop(&mut self) {
        assert_eq!(self.sequences.len(), 0);
    }
}

/// A [`StructuredSequenceWriter`] with its backend erased: code that only fills its buffers is
/// compiled once for all the output formats instead of once per format.
pub trait DynSequenceWriter<CX: ColorsManager, LinksInfo: IdentSequenceWriter = ()>:
    Send + Sync
{
    /// A [`FastaWriterConcurrentBuffer`] writing to this writer, see [`FastaWriterConcurrentBuffer::new`]
    fn new_buffer(
        &self,
        max_size: usize,
        auto_flush: bool,
        k: usize,
    ) -> Box<dyn DynConcurrentBuffer<CX, LinksInfo> + '_>;

    /// See [`StructuredSequenceWriter::finalize`]; `self` must be the last reference to the writer
    fn finalize(self: Arc<Self>);
}

/// The buffer of a [`DynSequenceWriter`], with the methods of [`FastaWriterConcurrentBuffer`]
pub trait DynConcurrentBuffer<CX: ColorsManager, LinksInfo: IdentSequenceWriter = ()> {
    fn add_read(
        &mut self,
        sequence: CompressedRead,
        sequence_index: Option<u64>,
        extra_data: PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>,
        extra_buffer: &TempBuffer<PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>>,
        links: LinksInfo,
        links_extra_buffer: &LinksInfo::TempBuffer,
        indirect_file: Option<&ConcurrentFileWriter>,
    ) -> Option<u64>;

    fn finalize(self: Box<Self>, indirect_file: Option<&ConcurrentFileWriter>) -> u64;
}

impl<
    CX: ColorsManager,
    LinksInfo: IdentSequenceWriter,
    Backend: StructuredSequenceBackend<CX, LinksInfo>,
> DynSequenceWriter<CX, LinksInfo> for StructuredSequenceWriter<CX, LinksInfo, Backend>
{
    fn new_buffer(
        &self,
        max_size: usize,
        auto_flush: bool,
        k: usize,
    ) -> Box<dyn DynConcurrentBuffer<CX, LinksInfo> + '_> {
        Box::new(FastaWriterConcurrentBuffer::new(
            self, max_size, auto_flush, k,
        ))
    }

    fn finalize(self: Arc<Self>) {
        Arc::try_unwrap(self).map_err(|_| ()).unwrap().finalize();
    }
}

impl<
    'a,
    CX: ColorsManager,
    LinksInfo: IdentSequenceWriter,
    Backend: StructuredSequenceBackend<CX, LinksInfo>,
> DynConcurrentBuffer<CX, LinksInfo> for FastaWriterConcurrentBuffer<'a, CX, LinksInfo, Backend>
{
    fn add_read(
        &mut self,
        sequence: CompressedRead,
        sequence_index: Option<u64>,
        extra_data: PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>,
        extra_buffer: &TempBuffer<PartialUnitigExtraData<PartialUnitigsColorStructure<CX>>>,
        links: LinksInfo,
        links_extra_buffer: &LinksInfo::TempBuffer,
        indirect_file: Option<&ConcurrentFileWriter>,
    ) -> Option<u64> {
        FastaWriterConcurrentBuffer::add_read(
            self,
            sequence,
            sequence_index,
            extra_data,
            extra_buffer,
            links,
            links_extra_buffer,
            indirect_file,
        )
    }

    fn finalize(self: Box<Self>, indirect_file: Option<&ConcurrentFileWriter>) -> u64 {
        FastaWriterConcurrentBuffer::finalize(*self, indirect_file)
    }
}
