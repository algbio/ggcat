//! Sequences read with the SIMD parser of `simd-accel`, from files and archives as
//! [`SequencesReader`](crate::sequences_reader::SequencesReader) reads them.

use crate::binary_reader::{
    BinaryEvent, CHUNK_BLOCK, CopybacksSettings, GenericBinaryReader, OffsetBase, is_archive,
};

use simd_accel::copyback_tracker::CopybackTracker;
use simd_accel::masks::MaskKernel;
use simd_accel::sequence_buffer::next_lz_stream_id;
use simd_accel::sequence_parser::BLOCK_SIZE;
use std::path::Path;
use utils::dna_sequence::DnaSequencesFileType;

/// Logs, with the statistics on, how the cuts of the decoder stream `parser` and `tracker` are
/// in (see [`LzStreamLimits`]) went: before its end marker.
fn log_lz_stream_cuts(parser: &SequenceParser, tracker: &CopybackTracker) {
    if !ggcat_logging::STATS {
        return;
    }
    let [soft, hard] = parser.lz_stream_cuts();
    if soft + hard > 0 {
        let floor = tracker.floor_stats();
        ggcat_logging::info!(
            "LZ decoder stream cut {soft} times (soft) and {hard} (hard): {} copies not \
             skipped, {} trimmed, {} destination bytes parsed instead",
            floor.copies_not_skipped,
            floor.copies_trimmed,
            floor.bytes_parsed
        );
    }
}

/// What the reader hands out, from `simd-accel`: its sequences turn into io's `CompressedRead`
/// with `.into()`.
pub use simd_accel::sequence_buffer::{
    CopyDestination, CutReason, LZ_ARENA_BYTES_PER_PARSED_BASE, LZ_STREAM_CUT_SLACK_PACKETS,
    LZ_STREAM_MAX_BASES, LzPacketInfo, LzStreamCounts, LzStreamFeedback, LzStreamLimits,
    SequenceBuffer, SequenceDescription, StreamCut,
};
/// How each source's parser is set up; also the parser's own defaults.
pub use simd_accel::sequence_parser::{
    DEFAULT_BASES_CAPACITY, DEFAULT_IDENT_CAPACITY, LzMode, MAX_PACKET_DESTINATIONS,
    ParserSettings, SequenceParser,
};

/// How much the parser gets at once: a whole number of its blocks, as it requires of every
/// slice but an input's last, and many of them, so that the kernel it runs costs a branch per
/// chunk rather than per block.
const CHUNK_SIZE: usize = 64 * 1024;
const _: () = assert!(CHUNK_SIZE.is_multiple_of(BLOCK_SIZE));
// The reader cuts its chunks at whole blocks of its own, which must be whole parser blocks.
const _: () = assert!(CHUNK_BLOCK.is_multiple_of(BLOCK_SIZE));

/// Whether the SIMD reader follows the LZ copies of the file at `path`: a FASTA file, by its
/// name. The others get no copybacks, see [`CopybacksSettings::accepts_file`].
pub fn is_fasta(path: &Path) -> bool {
    path.to_str().and_then(DnaSequencesFileType::from_name) == Some(DnaSequencesFileType::FASTA)
}

pub struct SimdSequencesReader {
    /// Hands the input out in chunks of at most [`CHUNK_SIZE`] bytes, each a whole number of
    /// blocks, only the last one of each file shorter.
    reader: GenericBinaryReader,
    /// The kernel every parser runs, chosen once for this CPU.
    kernel: MaskKernel,
    /// The copybacks of an input whose [`LzMode`] uses its LZ copies.
    copybacks_settings: CopybacksSettings,
    /// The LZ copies of the stream being read, with copybacks.
    tracker: CopybackTracker,
}

/// The copybacks the pipeline reads its inputs with, when its [`LzMode`] uses them: those of
/// the FASTA files ([`is_fasta`]), of the hard threshold and compression ratio `config` sets.
/// Its `min_len` is a placeholder: each input gets its own, from its
/// [`ParserSettings::copybacks_min_len`].
pub fn pipeline_copybacks_settings() -> CopybacksSettings {
    CopybacksSettings {
        min_len: 1,
        hard_min_len: *config::COPYBACKS_HARD_MIN_LEN,
        min_compression_ratio: *config::COPYBACKS_MIN_COMPRESSION_RATIO,
        accepts_file: is_fasta,
    }
}

impl SimdSequencesReader {
    /// A reader of the sequences of its inputs, which uses their LZ copies as each input's
    /// [`ParserSettings::lz_mode`] says, with [`pipeline_copybacks_settings`]. With
    /// [`LzMode::SkipOnly`] or [`LzMode::SkipAndCount`] it follows the sources of the copies of
    /// their FASTA files as it parses them (see [`CopybackTracker`]); any other file's copybacks
    /// are only dropped as the reader gets past them, so that their queue does not grow.
    pub fn new() -> Self {
        Self::with_copybacks(pipeline_copybacks_settings())
    }

    /// As [`Self::new`], with `copybacks` when the mode uses them. The reader follows the copies
    /// of FASTA files only, so their [`CopybacksSettings::accepts_file`] is ignored: it is
    /// [`is_fasta`].
    pub fn with_copybacks(copybacks: CopybacksSettings) -> Self {
        Self {
            reader: GenericBinaryReader::new(Some(CHUNK_SIZE), None),
            kernel: MaskKernel::detect(),
            copybacks_settings: CopybacksSettings {
                accepts_file: is_fasta,
                ..copybacks
            },
            tracker: CopybackTracker::new(),
        }
    }

    /// The kernel the parsers run.
    pub fn kernel(&self) -> MaskKernel {
        self.kernel
    }

    /// As [`SequencesReader::process_file_extended`], with the bases packed and handed to
    /// `func` a [`SequenceBuffer`] at a time, by value: `func` gives back a buffer for the
    /// parser to fill later, a new one or one it is done with. The source gets a parser of
    /// `settings`, which every file, or every member of an archive, is fed to a chunk at a time,
    /// after a reset to its format. Each file's last buffer is handed over at its end; a
    /// copyback splits the sequences too long for a buffer, as the line reader's does. The
    /// sequences hold only ACGT bases, split at the other bytes, and those shorter than
    /// `min_seqlen` are left out. Returns how many records the source held, as
    /// [`SequenceParser::records`] counts them: the record indices, if asked for, go on across
    /// the members of an archive.
    ///
    /// With [`LzMode::SkipOnly`] or [`LzMode::SkipAndCount`], the parser skips the copies of the
    /// FASTA files it can. With [`LzMode::SkipAndCount`], the buffers of those files are the
    /// packets of their stream ([`SequenceBuffer::lz_packet`]): with their sequences' base
    /// coordinates and the records of their skipped copies, handed over in stream order, each
    /// stream ending with an empty marker packet. The sequences after a skip have no header,
    /// and the count of records is not exact.
    ///
    /// [`SequencesReader::process_file_extended`]: crate::sequences_reader::SequencesReader::process_file_extended
    pub fn process_file_extended<F: FnMut(SequenceBuffer) -> SequenceBuffer>(
        &mut self,
        source: impl AsRef<Path>,
        settings: &ParserSettings,
        func: F,
        remove_file: bool,
    ) -> u64 {
        self.process_file_with_names(source, settings, |_| {}, func, remove_file)
    }

    /// As [`Self::process_file_extended`], calling `on_file` with the name of each file it reads
    /// sequences from as it starts, before any buffer of its sequences: the source itself, or
    /// each member of the archive it is that holds FASTA or FASTQ, named `archive:member` as
    /// [`BinaryEvent::FilePath`] names it. Each buffer `func` gets holds the sequences of the
    /// file named last only.
    pub fn process_file_with_names<F: FnMut(SequenceBuffer) -> SequenceBuffer>(
        &mut self,
        source: impl AsRef<Path>,
        settings: &ParserSettings,
        mut on_file: impl FnMut(&str),
        mut func: F,
        remove_file: bool,
    ) -> u64 {
        let source = source.as_ref();
        self.reader.set_copybacks(match settings.lz_mode {
            LzMode::Off => None,
            LzMode::SkipOnly | LzMode::SkipAndCount => Some(CopybacksSettings {
                min_len: settings.copybacks_min_len,
                ..self.copybacks_settings
            }),
        });
        let mut parser = settings.parser(self.kernel);
        // Whether the file being read is a sequence file the parser reads, not one skipped.
        let mut parsing = false;
        // Whether it is a FASTA file with copybacks, whose copies are followed, and whose
        // buffers are the packets of its counting streams.
        let mut tracking = false;
        // A tracked file always comes after a decoder stream's start (`OffsetBase::New`), which
        // starts the tracker's; the parser cuts it into counting streams past their limits.
        let tracker = &mut self.tracker;

        let result = self.reader.read_file(source, |event| match event {
            BinaryEvent::FilePath {
                name,
                base,
                end_offset,
            } => {
                // The previous file is finished before the next one starts, a tracked one's lines
                // too.
                if tracking {
                    parser.end_tracked_file(tracker);
                    parser.finish(&mut func);
                } else if parsing {
                    parser.finish(&mut func);
                }
                if let OffsetBase::New { window } = base {
                    // The stream ends: its marker, before the next file's information.
                    log_lz_stream_cuts(&parser, tracker);
                    parser.send_stream_end(&mut func);
                    let stream = next_lz_stream_id();
                    // Counted, its packets are stamped.
                    let counted = settings.lz_mode == LzMode::SkipAndCount;
                    tracker.start_stream(settings.copy_margin, counted);
                    parser.start_stream(
                        settings.copy_margin,
                        counted.then_some(stream),
                        settings.lz_stream_limits,
                    );
                    tracker.set_lz_window(window);
                    parser.set_lz_window(window);

                    if ggcat_logging::STATS {
                        // Which input a stream's id is, for the bucketing's per-stream lines.
                        ggcat_logging::info!(
                            "LZ stream {stream} starts at {}",
                            name.unwrap_or_default()
                        );
                    }
                }
                let name = name.unwrap_or_default();
                let format = DnaSequencesFileType::from_name(name);
                // Only FASTA files get copybacks, see `with_copybacks`.
                tracking = base != OffsetBase::None;
                debug_assert!(!tracking || format == Some(DnaSequencesFileType::FASTA));
                if tracking {
                    tracker.start_file(end_offset);
                }
                parsing = match format {
                    Some(format @ (DnaSequencesFileType::FASTA | DnaSequencesFileType::FASTQ)) => {
                        parser.reset(format);
                        on_file(name);
                        true
                    }
                    Some(DnaSequencesFileType::GFA) => todo!(),
                    // Archives can hold other files too, such as their documentation.
                    None if is_archive(source) => {
                        ggcat_logging::info!("Skipping {name}: unsupported sequence format");
                        false
                    }
                    None => panic!("Cannot recognize file type of '{}'", source.display()),
                };
                debug_assert!(parsing || !tracking);
            }
            BinaryEvent::Chunk(chunk) => {
                if parsing {
                    parser.parse_data(chunk, &mut func);
                }
            }
            BinaryEvent::WindowGrown { window } => {
                tracker.set_lz_window(window);
                parser.set_lz_window(window);
            }
            BinaryEvent::ChunkWithCopybacks {
                chunk,
                offset,
                copybacks,
            } => {
                debug_assert!(tracking);
                tracker.process_copybacks(copybacks, offset, chunk.len());
                parser.parse_data_tracked(chunk, offset, tracker, &mut func);
            }
        });
        if tracking {
            parser.end_tracked_file(tracker);
            parser.finish(&mut func);
        } else if parsing {
            parser.finish(&mut func);
        }
        // Whether the read failed or not: the stream's marker, with what it handed over.
        log_lz_stream_cuts(&parser, tracker);
        parser.send_stream_end(&mut func);
        if let Err(error) = result {
            ggcat_logging::error!(
                "WARNING: Error while reading file {}: {error:#}",
                source.display()
            );
        }

        if remove_file {
            std::fs::remove_file(source).unwrap();
        }
        parser.records()
    }
}

#[cfg(test)]
#[path = "../../../dev/io/simd/tests.rs"]
mod tests;
