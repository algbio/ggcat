use crate::bucket_colors::ColorRun;
use crate::storage::ColorsSerializerTrait;
use crate::storage::serializer::COLORMAP_STORAGE_VERSION;
use crate::storage::serializer::ColorsFileHeader;
use crate::storage::serializer::ColorsFlushProcessing;
use config::COLORS_SINGLE_INDEX_DEFAULT_COLORS;
use config::ColorIndexType;
use config::DEFAULT_OUTPUT_BUFFER_SIZE;
use desse::Desse;
use io::varint::{BufVarintSource, VarintSource, encode_varint};
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde::Serialize;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::{BufRead, Write};
use std::ops::DerefMut;
use utils::resize_containers::ResizableVec;

fn bincode_serialize_ref<S: Write, D: Serialize>(ser: &mut S, data: &D) {
    bincode::serialize_into(ser, data).unwrap();
}

pub struct ColorIndexSerializer;
impl ColorIndexSerializer {
    /// Writes one color subset in the persistent color-map format, reading the
    /// set as the runs it is held as rather than as individual colors.
    ///
    /// Seen as a whole it is a first absolute color biased by two, then the
    /// sequence of differences between successive colors, then a zero.
    /// What the encoder does with that sequence
    /// depends only on how it breaks into maximal stretches of one repeated
    /// difference: a stretch of three or more is written as the escape `1`, the
    /// difference and the count, and a shorter one as its differences biased by
    /// one. (A literal is at least two, so neither the escape nor the terminator
    /// can be mistaken for one.)
    ///
    /// Runs hand those stretches over directly, which is why nothing here has to
    /// visit a color. Inside a run every difference is one, so a run of any
    /// length is a single stretch costing one iteration instead of its whole
    /// length. Between runs there is one difference, the gap, and because runs
    /// are maximal a gap is never one -- so a stretch of ones never spans a run
    /// boundary, and consecutive gaps join a stretch only where the runs between
    /// them hold a single color.
    pub fn serialize_colors(writer: &mut impl Write, runs: &[ColorRun]) {
        debug_assert!(!runs.is_empty());
        debug_assert!(
            runs.windows(2)
                .all(|window| window[0].end() < window[1].start() as u64)
        );

        let mut emit = |value: u64| encode_varint(|b| writer.write_all(b), value).unwrap();

        // A stretch of `count` differences all equal to `difference`.
        let stretch = |emit: &mut dyn FnMut(u64), difference: u64, count: u64| {
            if count >= 3 {
                emit(1);
                emit(difference);
                emit(count);
            } else {
                for _ in 0..count {
                    emit(difference + 1);
                }
            }
        };

        emit(runs[0].start() as u64 + 2);
        if runs[0].len() > 1 {
            stretch(&mut emit, 1, runs[0].len() - 1);
        }

        let mut index = 1;
        let mut last = runs[0].last() as u64;
        while index < runs.len() {
            let gap = runs[index].start() as u64 - last;
            let mut count = 1;
            last = runs[index].last() as u64;

            // The next gap joins this stretch only when no difference separates
            // them, which is to say only when this run holds one color.
            while runs[index].len() == 1
                && index + 1 < runs.len()
                && runs[index + 1].start() as u64 - last == gap
            {
                index += 1;
                count += 1;
                last = runs[index].last() as u64;
            }
            stretch(&mut emit, gap, count);

            if runs[index].len() > 1 {
                stretch(&mut emit, 1, runs[index].len() - 1);
            }
            index += 1;
        }
        emit(0);
    }

    /// Takes a [`VarintSource`] rather than a `Read` so that a caller holding a
    /// buffered stream gets the word-at-a-time varint decode; a caller with
    /// nothing but a stream still works, one byte at a time.
    #[inline(always)]
    pub fn deserialize_colors_diffs(
        source: &mut impl VarintSource,
        mut add_color: impl FnMut(ColorIndexType),
    ) -> Option<()> {
        add_color((source.next_varint()? - 2) as ColorIndexType);
        loop {
            let result = source.next_varint()? as ColorIndexType;
            if result == 0 {
                break;
            } else if result == 1 {
                // 2nd order encoding
                let value = source.next_varint()? as ColorIndexType;
                let count = source.next_varint()? as ColorIndexType;

                for _ in 0..count {
                    add_color(value);
                }
            } else {
                add_color(result - 1);
            }
        }
        Some(())
    }

    pub fn deserialize_colors(
        source: &mut impl VarintSource,
        colors: &mut Vec<ColorIndexType>,
    ) -> Option<()> {
        colors.clear();

        Self::deserialize_colors_diffs(source, |c| colors.push(c))?;

        let mut last_color = colors[0];
        for i in 1..colors.len() {
            colors[i] += last_color;
            last_color = colors[i];
        }
        Some(())
    }
}

pub struct RunLengthColorsSerializer {
    writer: Mutex<(u64, ColorsFlushProcessing)>,
    condvar: Condvar,
    colors_count: u64,
}

pub struct RunLengthCheckpointTracker {
    checkpoint_distance: u64,
    chunk_written_subsets: u64,
    total_flushed_subsets: u64,
    total_checkpoints: u64,
}

pub struct RunLengthCheckpointWriter<'a> {
    checkpoint_index: u64,
    checkpoint_subset_start: u64,
    checkpoint_buffer: &'a mut ResizableVec<u8, DEFAULT_OUTPUT_BUFFER_SIZE>,
}

impl ColorsSerializerTrait for RunLengthColorsSerializer {
    const MAGIC: [u8; 16] = *b"GGCAT_CMAP_RNLEN";

    type PreSerializer = ResizableVec<u8, COLORS_SINGLE_INDEX_DEFAULT_COLORS>;
    type CheckpointTracker = RunLengthCheckpointTracker;
    type CheckpointBuffer = ResizableVec<u8, DEFAULT_OUTPUT_BUFFER_SIZE>;
    type CompressedCheckpointBuffer = ResizableVec<u8, DEFAULT_OUTPUT_BUFFER_SIZE>;
    type CheckpointWriter<'a> = RunLengthCheckpointWriter<'a>;

    fn decode_color(reader: &mut impl BufRead, out_vec: Option<&mut Vec<u32>>) {
        let mut source = BufVarintSource::new(reader);
        match out_vec {
            None => {
                ColorIndexSerializer::deserialize_colors_diffs(&mut source, |_| {});
            }
            Some(out_vec) => {
                ColorIndexSerializer::deserialize_colors(&mut source, out_vec);
            }
        }
    }

    fn new(
        writer: ColorsFlushProcessing,
        checkpoint_distance: usize,
        colors_count: u64,
    ) -> (Self, Self::CheckpointTracker) {
        (
            Self {
                writer: Mutex::new((0, writer)),
                condvar: Condvar::new(),
                colors_count,
            },
            RunLengthCheckpointTracker {
                checkpoint_distance: checkpoint_distance as u64,
                chunk_written_subsets: 0,
                total_flushed_subsets: 0,
                total_checkpoints: 0,
            },
        )
    }

    #[inline(always)]
    fn preserialize_colors(pre_serializer: &mut Self::PreSerializer, colors: &[ColorRun]) {
        ColorIndexSerializer::serialize_colors(pre_serializer.deref_mut(), colors);
    }

    #[inline(always)]
    fn write_color_subset<'a>(
        tracker: &mut Self::CheckpointTracker,
        buffer: &'a mut Self::CheckpointBuffer,
        pre_serializer: &Self::PreSerializer,
    ) -> Option<Self::CheckpointWriter<'a>> {
        buffer.extend_from_slice(&pre_serializer);
        tracker.chunk_written_subsets += 1;
        if tracker.chunk_written_subsets == tracker.checkpoint_distance {
            let checkpoint_subset_start = tracker.total_flushed_subsets;
            let checkpoint_index = tracker.total_checkpoints;

            tracker.total_checkpoints += 1;
            tracker.total_flushed_subsets += tracker.chunk_written_subsets;
            tracker.chunk_written_subsets = 0;

            Some(RunLengthCheckpointWriter {
                checkpoint_index,
                checkpoint_subset_start,
                checkpoint_buffer: buffer,
            })
        } else {
            None
        }
    }

    fn flush_checkpoint(
        &self,
        checkpoint: Self::CheckpointWriter<'_>,
        compressed_buffer: &mut Self::CheckpointBuffer,
    ) {
        ColorsFlushProcessing::compress_chunk(&checkpoint.checkpoint_buffer, compressed_buffer);

        let mut writer = self.writer.lock();
        while writer.0 != checkpoint.checkpoint_index {
            self.condvar.wait(&mut writer);
        }

        writer.1.write_compressed_chunk(
            checkpoint.checkpoint_subset_start as ColorIndexType,
            checkpoint.checkpoint_buffer.len(),
            &compressed_buffer,
        );
        checkpoint.checkpoint_buffer.clear();
        compressed_buffer.clear();

        writer.0 += 1;
        self.condvar.notify_all();
    }

    fn final_flush_buffer(
        &self,
        tracker: &mut Self::CheckpointTracker,
        mut buffer: Self::CheckpointBuffer,
        mut compressed_buffer: Self::CheckpointBuffer,
    ) {
        if buffer.len() == 0 {
            return;
        }
        self.flush_checkpoint(
            RunLengthCheckpointWriter {
                checkpoint_index: tracker.total_checkpoints,
                checkpoint_subset_start: tracker.total_flushed_subsets,
                checkpoint_buffer: &mut buffer,
            },
            &mut compressed_buffer,
        );
    }

    fn get_subsets_count(tracker: &mut Self::CheckpointTracker) -> u64 {
        tracker.total_flushed_subsets + tracker.chunk_written_subsets
    }
    fn print_stats(tracker: &Self::CheckpointTracker) {
        ggcat_logging::info!(
            "Total color subsets: {}",
            tracker.total_flushed_subsets + tracker.chunk_written_subsets
        )
    }

    fn finalize(self, tracker: Self::CheckpointTracker) {
        let mut colormap_writer = self.writer.into_inner().1;

        let colors_file = &mut colormap_writer.colormap_file;
        let index_map = &mut colormap_writer.colormap_index;
        let subsets_count = tracker.total_flushed_subsets + tracker.chunk_written_subsets;

        index_map.pairs.sort();
        index_map.subsets_count = subsets_count;

        colors_file.flush().unwrap();

        let index_position = colors_file.stream_position().unwrap();

        bincode_serialize_ref(colors_file, index_map);
        colors_file.flush().unwrap();

        let total_size = colors_file.stream_position().unwrap();
        colors_file.seek(SeekFrom::Start(0)).unwrap();

        colors_file
            .write_all(
                &ColorsFileHeader {
                    magic: Self::MAGIC,
                    version: COLORMAP_STORAGE_VERSION,
                    index_offset: index_position,
                    colors_count: self.colors_count,
                    subsets_count,
                    total_size,
                    total_uncompressed_size: colormap_writer.uncompressed_size,
                }
                .serialize()[..],
            )
            .unwrap();

        colors_file.flush().unwrap();
    }
}

#[cfg(test)]
#[path = "../../../../dev/colors/storage/run_length/tests.rs"]
mod tests;
