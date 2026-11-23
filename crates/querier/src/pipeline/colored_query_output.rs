use crate::ColoredQueryOutputFormat;
use crate::structs::query_colored_counters::{ColorsRange, QueryColoredCountersSerializer};
use colors::colors_manager::ColorMapReader;
use colors::colors_manager::{ColorsManager, ColorsMergeManager};
use config::{
    ColorIndexType, KEEP_FILES, OUTPUT_COMPRESSION_LEVEL, QUERIES_COUNT_MIN_BATCH, SwapPriority,
    get_compression_level_info, get_memory_mode,
};
use flate2::Compression;
use ggcat_logging::UnrecoverableErrorLogging;
use hashes::HashFunctionFactory;
use nightly_quirks::prelude::*;
use parallel_processor::buckets::readers::binary_reader::{
    BinaryChunkReader, ChunkedBinaryReaderIndex, DecoderType,
};
use parallel_processor::buckets::readers::compressed_decoder::CompressedStreamDecoder;
use parallel_processor::buckets::readers::typed_binary_reader::TypedStreamReader;
use parallel_processor::buckets::writers::compressed_binary_writer::{
    CompressedBinaryWriter, EncoderMemoryUsage,
};
use parallel_processor::buckets::{LockFreeBucket, SingleBucket};
use parallel_processor::memory_fs::RemoveFileMode;
use parallel_processor::phase_times_monitor::PHASES_TIMES_MONITOR;
use parking_lot::{Condvar, Mutex};
use rayon::prelude::*;
use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::ops::DerefMut;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

enum QueryOutputFileWriter {
    Plain(Option<File>),
    LZ4Compressed(Option<lz4::Encoder<File>>),
    GzipCompressed(Option<flate2::write::GzEncoder<File>>),
    ZstdCompressed(Option<zstd::stream::write::Encoder<'static, File>>),
    BZ2Compressed(Option<bzip2::write::BzEncoder<File>>),
    XZCompressed(Option<liblzma::write::XzEncoder<File>>),
}

impl Write for QueryOutputFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            QueryOutputFileWriter::Plain(w) => w.as_mut().unwrap().write(buf),
            QueryOutputFileWriter::LZ4Compressed(w) => w.as_mut().unwrap().write(buf),
            QueryOutputFileWriter::GzipCompressed(w) => w.as_mut().unwrap().write(buf),
            QueryOutputFileWriter::ZstdCompressed(w) => w.as_mut().unwrap().write(buf),
            QueryOutputFileWriter::BZ2Compressed(w) => w.as_mut().unwrap().write(buf),
            QueryOutputFileWriter::XZCompressed(w) => w.as_mut().unwrap().write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            QueryOutputFileWriter::Plain(w) => w.as_mut().unwrap().flush(),
            QueryOutputFileWriter::LZ4Compressed(w) => w.as_mut().unwrap().flush(),
            QueryOutputFileWriter::GzipCompressed(w) => w.as_mut().unwrap().flush(),
            QueryOutputFileWriter::ZstdCompressed(w) => w.as_mut().unwrap().flush(),
            QueryOutputFileWriter::BZ2Compressed(w) => w.as_mut().unwrap().flush(),
            QueryOutputFileWriter::XZCompressed(w) => w.as_mut().unwrap().flush(),
        }
    }
}

impl Drop for QueryOutputFileWriter {
    fn drop(&mut self) {
        match self {
            QueryOutputFileWriter::Plain(writer) => {
                writer.as_mut().unwrap().flush().unwrap();
            }
            QueryOutputFileWriter::LZ4Compressed(writer) => {
                let (mut file, err) = writer.take().unwrap().finish();
                err.unwrap();
                file.flush().unwrap();
            }
            QueryOutputFileWriter::GzipCompressed(writer) => {
                let mut file = writer.take().unwrap().finish().unwrap();
                file.flush().unwrap();
            }
            QueryOutputFileWriter::ZstdCompressed(writer) => {
                let mut file = writer.take().unwrap().finish().unwrap();
                file.flush().unwrap();
            }
            QueryOutputFileWriter::BZ2Compressed(writer) => {
                let mut file = writer.take().unwrap().finish().unwrap();
                file.flush().unwrap();
            }
            QueryOutputFileWriter::XZCompressed(writer) => {
                let mut file = writer.take().unwrap().finish().unwrap();
                file.flush().unwrap();
            }
        }
    }
}

pub fn colored_query_output<MH: HashFunctionFactory, CX: ColorsManager>(
    colormap: &<CX::ColorsMergeManagerType as ColorsMergeManager>::GlobalColorsTableReader,
    mut colored_query_buckets: Vec<SingleBucket>,
    output_file: PathBuf,
    temp_dir: PathBuf,
    query_kmers_count: &[u64],
    colored_query_output_format: ColoredQueryOutputFormat,
) -> anyhow::Result<()> {
    PHASES_TIMES_MONITOR
        .write()
        .start_phase("phase: colored query output".to_string());

    let buckets_count = colored_query_buckets.len();

    let max_bucket_queries_count = (((query_kmers_count.len() + 1) as u64)
        .nq_div_ceil(*QUERIES_COUNT_MIN_BATCH)
        * *QUERIES_COUNT_MIN_BATCH) as usize;

    static OPS_COUNT: AtomicUsize = AtomicUsize::new(0);
    static COL_COUNT: AtomicUsize = AtomicUsize::new(0);

    colored_query_buckets.reverse();
    let buckets_channel = Mutex::new(colored_query_buckets);

    let output_file = if output_file.extension().is_none() {
        output_file.with_extension("jsonl")
    } else {
        output_file
    };

    let query_output_file = File::create(&output_file)
        .log_unrecoverable_error_with_data("Cannot create output file", output_file.display())?;

    let output_compression_level = OUTPUT_COMPRESSION_LEVEL.load(Ordering::Relaxed);

    let query_output = Mutex::new((
        BufWriter::new(
            match output_file.extension().map(|e| e.to_str()).flatten() {
                Some("lz4") => QueryOutputFileWriter::LZ4Compressed(Some(
                    lz4::EncoderBuilder::new()
                        .level(output_compression_level.min(16))
                        .build(query_output_file)
                        .unwrap(),
                )),
                Some("gz") => {
                    QueryOutputFileWriter::GzipCompressed(Some(flate2::GzBuilder::new().write(
                        query_output_file,
                        Compression::new(output_compression_level.min(9)),
                    )))
                }
                Some("zst") | Some("zstd") => QueryOutputFileWriter::ZstdCompressed(Some(
                    zstd::stream::write::Encoder::new(
                        query_output_file,
                        output_compression_level.min(22) as i32,
                    )
                    .unwrap(),
                )),
                Some("bz2") => {
                    QueryOutputFileWriter::BZ2Compressed(Some(bzip2::write::BzEncoder::new(
                        query_output_file,
                        bzip2::Compression::new(output_compression_level.min(9)),
                    )))
                }
                Some("xz") => {
                    QueryOutputFileWriter::XZCompressed(Some(liblzma::write::XzEncoder::new(
                        query_output_file,
                        output_compression_level.min(9),
                    )))
                }
                _ => QueryOutputFileWriter::Plain(Some(query_output_file)),
            },
        ),
        0,
    ));
    let output_sync_condvar = Condvar::new();

    (0..rayon::current_num_threads())
        .into_par_iter()
        .for_each(|_| {
            #[derive(Copy, Clone)]
            struct QueryColorListItem {
                color: ColorIndexType,
                count: u64,
                next_index: usize,
            }

            let mut queries_colors_list_pool = vec![];
            let mut queries_results =
                vec![(0u32 /* epoch */, 0usize /* list index */); max_bucket_queries_count];
            let mut temp_colors_list = vec![];

            let mut epoch = 0;

            while let Some(input) = {
                let mut lock = buckets_channel.lock();
                let element = lock.pop();
                drop(lock);
                element
            } {
                epoch += 1;
                queries_colors_list_pool.clear();

                let start_query_index =
                    input.index as usize * max_bucket_queries_count / buckets_count;

                let file_index = ChunkedBinaryReaderIndex::from_file(
                    &input.path,
                    RemoveFileMode::Remove {
                        remove_fs: !KEEP_FILES.load(Ordering::Relaxed),
                    },
                );

                TypedStreamReader::get_items::<QueryColoredCountersSerializer>(
                    None,
                    (),
                    file_index.into_chunks(),
                    true,
                    |counters, _| {
                        for query in counters.queries {
                            let (entry_epoch, colors_map_index) = &mut queries_results
                                [query.query_index as usize - start_query_index - 1];

                            if *entry_epoch != epoch {
                                *entry_epoch = epoch;
                                *colors_map_index = usize::MAX;
                            }

                            assert_eq!(counters.colors.len() % 2, 0);
                            for range in counters.colors.chunks(2) {
                                let ColorsRange::Range(range) = ColorsRange::from_slice(range);

                                OPS_COUNT.fetch_add(1, Ordering::Relaxed);
                                COL_COUNT.fetch_add(range.len(), Ordering::Relaxed);

                                for color in range {
                                    queries_colors_list_pool.push(QueryColorListItem {
                                        color,
                                        count: query.count,
                                        next_index: *colors_map_index,
                                    });
                                    *colors_map_index = queries_colors_list_pool.len() - 1;
                                }
                            }
                        }
                    },
                );

                let bucket_index = input.index;

                let compressed_stream = CompressedBinaryWriter::new(
                    &temp_dir.join("query-data"),
                    &(
                        get_memory_mode(SwapPriority::ColoredQueryBuckets),
                        CompressedBinaryWriter::CHECKPOINT_SIZE_UNLIMITED,
                        get_compression_level_info(),
                        EncoderMemoryUsage::Normal,
                    ),
                    bucket_index as usize,
                    &(),
                );

                let mut jsonline_buffer = vec![];
                for (query, mut query_colors_list_index) in
                    queries_results.iter().enumerate().filter_map(|(i, r)| {
                        if r.0 != epoch {
                            None
                        } else {
                            Some((i + start_query_index, r.1))
                        }
                    })
                {
                    jsonline_buffer.clear();
                    write!(
                        jsonline_buffer,
                        "{{\"query_index\":{}, \"matches\":{{",
                        query
                    )
                    .unwrap();

                    temp_colors_list.clear();
                    while query_colors_list_index != usize::MAX {
                        let el = &queries_colors_list_pool[query_colors_list_index];
                        temp_colors_list.push((el.color, el.count));
                        query_colors_list_index = el.next_index;
                    }
                    temp_colors_list.sort_unstable_by_key(|r| r.0);

                    for (i, qc) in temp_colors_list.nq_group_by(|a, b| a.0 == b.0).enumerate() {
                        let color_index = qc[0].0;
                        let color_presence = qc.iter().map(|x| x.1).sum::<u64>();

                        if i != 0 {
                            write!(jsonline_buffer, ",").unwrap();
                        }

                        match colored_query_output_format {
                            ColoredQueryOutputFormat::JsonLinesWithNumbers => {
                                write!(jsonline_buffer, "\"{}\"", color_index)
                            }
                            ColoredQueryOutputFormat::JsonLinesWithNames => {
                                write!(
                                    jsonline_buffer,
                                    "\"{}\"",
                                    colormap.get_color_name(color_index, true)
                                )
                            }
                        }
                        .unwrap();

                        write!(
                            jsonline_buffer,
                            ": {:.2}",
                            (color_presence as f64) / (query_kmers_count[query as usize] as f64)
                        )
                        .unwrap();
                    }
                    writeln!(jsonline_buffer, "}}}}").unwrap();
                    compressed_stream.write_data(&jsonline_buffer);
                }

                let stream_path = compressed_stream.get_path();
                compressed_stream.finalize();

                let file_index = ChunkedBinaryReaderIndex::from_file(
                    stream_path,
                    RemoveFileMode::Remove { remove_fs: true },
                );

                let mut queries_lock = query_output.lock();

                let (queries_file, query_write_index) = {
                    while queries_lock.1 != bucket_index {
                        output_sync_condvar.wait(&mut queries_lock);
                    }
                    queries_lock.deref_mut()
                };

                for chunk in file_index.into_chunks() {
                    assert_eq!(chunk.get_decoder_type(), DecoderType::Compressed);
                    let mut reader = BinaryChunkReader::<CompressedStreamDecoder>::new(chunk);
                    std::io::copy(&mut reader, queries_file).unwrap();
                }

                *query_write_index += 1;
                output_sync_condvar.notify_all();
            }
        });

    ggcat_logging::info!(
        "Operations count: {} vs real {}",
        OPS_COUNT.load(Ordering::Relaxed),
        COL_COUNT.load(Ordering::Relaxed)
    );
    Ok(())
}
