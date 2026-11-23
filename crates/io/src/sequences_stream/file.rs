use ggcat_logging::UnrecoverableErrorLogging;

use crate::sequences_stream::{GenericSequencesStream, SequenceInfo};
use crate::simd::{ParserSettings, SequenceBuffer, SimdSequencesReader};
use std::cell::Cell;
use std::path::PathBuf;

pub struct FileSequencesStream {
    sequences_reader: SimdSequencesReader,
}

impl FileSequencesStream {
    /// The decoded size of `file`, from its compression metadata (see [`crate::input_size`]).
    pub fn estimated_bases_count(file: &PathBuf) -> anyhow::Result<u64> {
        crate::input_size::estimate(file)
            .log_unrecoverable_error_with_data("Error while estimating input size", file.display())
    }
}

impl GenericSequencesStream for FileSequencesStream {
    type SequenceBlockData = (PathBuf, Option<u32>);

    fn new() -> Self {
        Self {
            // The LZ mode comes with each block's parser settings.
            sequences_reader: SimdSequencesReader::new(),
        }
    }

    fn read_block(
        &mut self,
        block: &Self::SequenceBlockData,
        settings: &ParserSettings,
        mut file_info: impl FnMut(&str, SequenceInfo) -> SequenceInfo,
        mut callback: impl FnMut(SequenceBuffer, SequenceInfo) -> SequenceBuffer,
    ) -> u64 {
        let block_info = SequenceInfo { color: block.1 };
        // That of the file being read: each file's buffers are handed over before the next one
        // starts.
        let info = Cell::new(block_info);
        self.sequences_reader.process_file_with_names(
            &block.0,
            settings,
            |name| info.set(file_info(name, block_info)),
            |buffer| callback(buffer, info.get()),
            false,
        )
    }
}

#[cfg(test)]
#[path = "../../../../dev/io/sequences_stream/file/tests.rs"]
mod tests;
