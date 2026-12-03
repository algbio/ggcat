//! Decompressed bytes, straight from a file or a stream.
//!
//! A [`GenericBinaryReader`] hands them out as [`BinaryEvent`]s, in stream order. The LZ codecs
//! (gzip, lz4, xz, zstd) are decoded in place by lz_copyback, and their bytes handed out of the
//! decoder's own ring, where it decoded them. The others (bzip2, uncompressed bytes) come from a
//! [`BinaryDecoder`], which writes its output into a [`DecodedOutput`] one buffer at a time.
//!
//! A tar archive is read as it is decompressed, never loaded whole: each member file is
//! decoded on its own, by the codec its name implies, as if it were a file of its own.
//!
//! A reader made with [`CopybacksSettings`] also hands out the LZ matches ("copybacks") of the
//! files that compress enough: see [`BinaryEvent::ChunkWithCopybacks`].

mod in_place;

use anyhow::{Context, Result};
use config::DEFAULT_OUTPUT_BUFFER_SIZE;
use in_place::{InPlace, Tracking};
use std::collections::VecDeque;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use tar::EntryType;

pub use in_place::CopybacksSettings;
pub use lz_copyback::Copyback;

/// With a buffer size, every chunk but the last of an input is a whole number of these bytes:
/// the blocks the SIMD parser reads.
pub const CHUNK_BLOCK: usize = 64;

/// Opens an input file, keeping the historical failure message.
pub(crate) fn open_input(path: &Path) -> File {
    File::open(path).unwrap_or_else(|_| panic!("Cannot open file {}", path.display()))
}

/// The compression a file name implies.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Codec {
    Gzip,
    Lz4,
    Bzip2,
    Xz,
    Zstd,
    Plain,
}

impl Codec {
    /// Whether it is an LZ codec, which lz_copyback decodes in place, reporting its matches as
    /// copybacks.
    fn is_lz(self) -> bool {
        matches!(self, Codec::Gzip | Codec::Lz4 | Codec::Xz | Codec::Zstd)
    }
}

/// The short names of compressed tar archives: GNU tar's, plus `tb2` and `tlz4`.
const COMPRESSED_ARCHIVE_EXTENSIONS: &[&str] = &[
    "tgz", "taz", "tbz", "tbz2", "tb2", "tz2", "txz", "tzst", "tlz4",
];

pub(crate) fn codec_of(path: &Path) -> Codec {
    match path.extension().and_then(|value| value.to_str()) {
        Some("gz" | "tgz" | "taz") => Codec::Gzip,
        Some("lz4" | "tlz4") => Codec::Lz4,
        Some("bz2" | "tbz" | "tbz2" | "tb2" | "tz2") => Codec::Bzip2,
        Some("xz" | "txz") => Codec::Xz,
        Some("zst" | "zstd" | "tzst") => Codec::Zstd,
        _ => Codec::Plain,
    }
}

/// Whether `path` names a tar archive, compressed or not: `x.tar`, `x.tar.gz`, `x.tgz`, ...
pub(crate) fn is_archive(path: &Path) -> bool {
    let Some(extension) = path.extension().and_then(|value| value.to_str()) else {
        return false;
    };
    if extension == "tar" || COMPRESSED_ARCHIVE_EXTENSIONS.contains(&extension) {
        return true;
    }
    codec_of(path) != Codec::Plain
        && Path::new(path.file_stem().unwrap_or_default())
            .extension()
            .is_some_and(|extension| extension == "tar")
}

/// The archives that the name of a member, as [`BinaryEvent::FilePath`] names them, is nested
/// in, outermost first: the prefixes of `name` that are an archive's name followed by `:`. For
/// `x.tar:dir/inner.tgz:a.fa`, `x.tar` and `x.tar:dir/inner.tgz`. The colons that follow no
/// archive's name, as a directory's, do not end one.
pub fn archive_prefixes(name: &str) -> impl Iterator<Item = &str> {
    name.match_indices(':')
        .map(|(index, _)| &name[..index])
        .filter(|prefix| is_archive(Path::new(prefix)))
}

/// The archive `path` names, and its member if it names one, as colour lists write them:
/// `x.tar.gz:dir/a.fa` is the member `dir/a.fa` of `x.tar.gz`, and `x.tar.gz` the whole archive.
/// The split is at the first of its [`archive_prefixes`], so that the colons of the directories
/// before it, and those of the archives nested in it (`x.tar:inner.tgz:a.fa`), are kept. None if
/// `path` names no archive, or is not UTF-8.
pub fn split_archive_member(path: &Path) -> Option<(PathBuf, Option<PathBuf>)> {
    let name = path.to_str()?;
    if let Some(archive) = archive_prefixes(name).next() {
        let member = PathBuf::from(&name[archive.len() + 1..]);
        return Some((PathBuf::from(archive), Some(member)));
    }
    is_archive(path).then(|| (path.to_owned(), None))
}

/// A decompressor, writing its output into a [`DecodedOutput`] one buffer at a time.
pub trait BinaryDecoder {
    /// Decodes the input to its end.
    fn decode(&mut self, output: &mut impl DecodedOutput) -> Result<()>;
}

/// Where a [`BinaryDecoder`] writes. A decoder that can write into a buffer it is given fills
/// [`Self::free_space`] and calls [`Self::commit`]; one that writes into a buffer of its own
/// hands its output over with [`Self::push`].
pub trait DecodedOutput {
    /// Where the next bytes can be written. Never empty, so a read into it returning 0 means
    /// the end of the input.
    fn free_space(&mut self) -> &mut [u8];

    /// Takes the `count` bytes written at the start of [`Self::free_space`].
    fn commit(&mut self, count: usize);

    /// Takes `data`, the next bytes of the stream.
    fn push(&mut self, data: &[u8]);
}

/// Decodes `reader` straight into the output's free space.
fn decode_read(reader: &mut (impl Read + ?Sized), output: &mut impl DecodedOutput) -> Result<()> {
    loop {
        match reader.read(output.free_space()) {
            Ok(0) => return Ok(()),
            Ok(count) => output.commit(count),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
}

/// The decoders that write into a buffer they are given.
macro_rules! read_decoders {
    ($(impl[$($generics:tt)*] for $decoder:ty;)*) => {$(
        impl<$($generics)*> BinaryDecoder for $decoder {
            fn decode(&mut self, output: &mut impl DecodedOutput) -> Result<()> {
                decode_read(self, output)
            }
        }
    )*};
}

read_decoders! {
    impl[] for File;
    impl['r] for dyn Read + 'r;
}

/// Whether a file's bytes come with copybacks, and which stream their offsets count in.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum OffsetBase {
    /// No copybacks: the bytes come as [`BinaryEvent::Chunk`]s.
    None,
    /// The bytes come as [`BinaryEvent::ChunkWithCopybacks`], from a stream that starts with
    /// this file: its offsets and copybacks have nothing to do with those of earlier files.
    /// `window` is the stream decoder's window as its headers declare it so far, in bytes (the
    /// xz dictionary, the zstd window): the farthest a copyback reaches back from its
    /// destination. A later header declaring a larger one sends [`BinaryEvent::WindowGrown`].
    New { window: u64 },
    /// As [`Self::New`], from the stream of the last file before it with copybacks: both are
    /// members of the same compressed archive, and the copybacks can reach into that file.
    Continued,
}

/// What a [`GenericBinaryReader`] hands out, in stream order.
pub enum BinaryEvent<'a> {
    /// The file the following events come from, sent first and exactly once per input.
    FilePath {
        /// The path as given for a file (converted lossily if it is not UTF-8), `None` for an
        /// input that is not a file. A member of a tar archive is named after the archive and
        /// its path inside it, joined by `:`, as `/data/x.tar.gz:dir/a.fa`, with one more for
        /// each archive inside an archive, as `/data/x.tar:inner.tgz:a.fa`.
        name: Option<&'a str>,
        /// Whether the file's bytes come with copybacks, and in which stream.
        base: OffsetBase,
        /// The stream offset past the file's last byte, for a member of an archive decoded in
        /// place, whose stream goes on past it; `None` for a file that is its own stream.
        end_offset: Option<u64>,
    },
    /// Decoded bytes, never empty. With a buffer size, at most that many and a whole number of
    /// [`CHUNK_BLOCK`] bytes, except for the last chunk of an input, which can be any shorter
    /// length (see [`GenericBinaryReader::new`]).
    Chunk(&'a [u8]),
    /// A [`Self::Chunk`] of a file with copybacks.
    ChunkWithCopybacks {
        chunk: &'a [u8],
        /// Where the chunk is in its stream: the decompressed bytes of the compressed file it is
        /// in, counted from the first as the copybacks count theirs. All the files of a stream,
        /// as the members of a compressed archive, share it, and its offsets go on across them,
        /// skipping the bytes between them (tar headers, members without copybacks).
        offset: u64,
        /// The copybacks the stream's decoder has found and the consumer has not taken out yet,
        /// in stream order. The decoder has gone its window (the farthest its matches reach
        /// back, the xz dictionary or the zstd window) past the end of the chunk, unless the
        /// stream ended earlier: every copyback whose source is in the chunk, or before it, has
        /// been in. The decoder pushes to the back, or extends the last one with a match
        /// continuing it while it is there (see lz_copyback's `peek_copybacks`): once the
        /// consumer took it out, the match comes as a copyback of its own. The reader drops
        /// from the front those landing in bytes it hands out with no copybacks (tar headers,
        /// compressed members, members that get none) as it passes them, but for the last one.
        /// Taking out the others, those of the files it gets with copybacks, is up to the
        /// consumer, else they pile up.
        copybacks: &'a mut VecDeque<Copyback>,
    },
    /// The window of the stream being read grew: a later header (an xz block, a zstd frame)
    /// declared a larger one than [`OffsetBase::New`] or the last of these gave. Sent before the
    /// chunk whose copybacks can reach that far back. Rare: most streams keep one window.
    WindowGrown { window: u64 },
}

/// A zeroed heap buffer whose start is aligned to `align`, carved out of a slightly larger
/// allocation. The slack in front is never written, so it is never backed by memory.
struct AlignedBuffer {
    storage: Vec<u8>,
    start: usize,
    len: usize,
}

impl AlignedBuffer {
    fn new(len: usize, align: usize) -> Self {
        let storage = vec![0; len + align - 1];
        let address = storage.as_ptr() as usize;
        Self {
            start: address.next_multiple_of(align) - address,
            storage,
            len,
        }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.storage[self.start..self.start + self.len]
    }
}

/// Hands the bytes a decoder writes into a buffer to `on_chunk`: without a chunk size,
/// everything as soon as it is written; with one, each chunk of exactly that size as soon as it
/// is complete.
///
/// The buffer is a whole number of chunks and is always filled up to its end before starting
/// over, so a chunk never wraps around and nothing is ever moved back to the start.
struct ChunkRing<'a, F> {
    buffer: &'a mut [u8],
    chunk_size: Option<usize>,
    /// Start of the first chunk not handed out yet.
    emitted: usize,
    /// End of the bytes written so far.
    filled: usize,
    on_chunk: F,
}

impl<'a, F: FnMut(&[u8])> ChunkRing<'a, F> {
    fn new(buffer: &'a mut [u8], chunk_size: Option<usize>, on_chunk: F) -> Self {
        Self {
            buffer,
            chunk_size,
            emitted: 0,
            filled: 0,
            on_chunk,
        }
    }

    /// Hands out the last chunk, shorter than the others.
    fn finish(&mut self) {
        if self.filled > self.emitted {
            (self.on_chunk)(&self.buffer[self.emitted..self.filled]);
        }
        self.filled = 0;
        self.emitted = 0;
    }
}

impl<F: FnMut(&[u8])> DecodedOutput for ChunkRing<'_, F> {
    fn free_space(&mut self) -> &mut [u8] {
        &mut self.buffer[self.filled..]
    }

    fn commit(&mut self, count: usize) {
        self.filled += count;
        match self.chunk_size {
            None => {
                (self.on_chunk)(&self.buffer[..self.filled]);
                self.filled = 0;
            }
            Some(chunk_size) => {
                while self.filled - self.emitted >= chunk_size {
                    (self.on_chunk)(&self.buffer[self.emitted..self.emitted + chunk_size]);
                    self.emitted += chunk_size;
                }
                // The buffer is a whole number of chunks: once full, all of it went out.
                if self.filled == self.buffer.len() {
                    self.filled = 0;
                    self.emitted = 0;
                }
            }
        }
    }

    /// Without a chunk size, `data` goes out as it is; with one, it is copied in.
    fn push(&mut self, mut data: &[u8]) {
        if self.chunk_size.is_none() {
            if !data.is_empty() {
                (self.on_chunk)(data);
            }
            return;
        }
        while !data.is_empty() {
            let space = self.free_space();
            let count = space.len().min(data.len());
            space[..count].copy_from_slice(&data[..count]);
            data = &data[count..];
            self.commit(count);
        }
    }
}

pub struct GenericBinaryReader {
    /// Where the chunks of the inputs that are not decoded in place are cut.
    buffer: AlignedBuffer,
    buffer_size: Option<usize>,
    /// How the inputs decoded in place are handed out.
    in_place: InPlace,
    /// The settings of a reader with copybacks.
    copybacks: Option<CopybacksSettings>,
}

impl GenericBinaryReader {
    /// With `buffer_size`, which must be a power of two of at least [`CHUNK_BLOCK`], every
    /// chunk handed out has at most that many bytes and is a whole number of [`CHUNK_BLOCK`]
    /// bytes, except the last one of each input, which can be shorter. Without it, chunks are
    /// the buffers the decoders produce.
    ///
    /// The LZ inputs (gzip, lz4, xz, zstd) are decoded in place by lz_copyback: their chunks
    /// are handed out of the decoder's own ring, where it decoded them, at any address. A block
    /// split between two pieces of the ring, where it wraps around, is the only part copied,
    /// into a chunk of its own. Without a buffer size the chunks are the pieces of the ring.
    ///
    /// The other inputs (bzip2, uncompressed) are filled in a ring of only two chunks, so that
    /// it stays in the caches: each byte is written there and read back right after, by every
    /// reader at once. Their chunks are exactly `buffer_size` bytes, and aligned to it.
    ///
    /// With `copybacks`, the bytes of the LZ files that compress at least `min_compression_ratio`
    /// times are handed out with their copybacks, as [`BinaryEvent::ChunkWithCopybacks`]. Their
    /// chunks go out once the decoder has decoded its window past them, as far as its matches reach
    /// back (see [`lz_copyback::InPlaceDecoder::window_size`]), so that every copyback copying them
    /// is known along with them; the decoder keeps that window readable on top of the chunk.
    ///
    /// Such a file gets copybacks if its compression ratio is enough: the one its metadata
    /// records, if it is a file of its own and records how much it decompresses to; otherwise,
    /// as for the members of an archive, the one of the bytes decoded before its first chunk
    /// goes out.
    ///
    /// The members of a compressed archive with copybacks share its stream: the uncompressed
    /// ones get its copybacks, at offsets going on across the archive, and the compressed ones,
    /// whose bytes are not the archive's, none. Only a compressed file read outside any stream
    /// with copybacks can start one: a file of its own, or a member of an archive without them,
    /// such as an uncompressed one.
    pub fn new(buffer_size: Option<usize>, copybacks: Option<CopybacksSettings>) -> Self {
        let (capacity, align) = match buffer_size {
            None => (DEFAULT_OUTPUT_BUFFER_SIZE, 1),
            Some(size) => {
                assert!(
                    size.is_power_of_two() && size >= CHUNK_BLOCK,
                    "The buffer size must be a power of two of at least {CHUNK_BLOCK}, got {size}"
                );
                (2 * size, size)
            }
        };
        Self {
            buffer: AlignedBuffer::new(capacity, align),
            buffer_size,
            in_place: InPlace::new(buffer_size),
            copybacks,
        }
    }

    /// Turns copybacks on, with `copybacks`, or off, for the inputs read from now on: see
    /// [`Self::new`].
    pub fn set_copybacks(&mut self, copybacks: Option<CopybacksSettings>) {
        self.copybacks = copybacks;
    }

    /// The copybacks settings, if the file at `path` (a member's inside its archive) can get
    /// copybacks, as [`CopybacksSettings::accepts_file`] says; an archive is not asked.
    fn copybacks_for(&self, path: &Path) -> Option<CopybacksSettings> {
        (self.copybacks).filter(|settings| is_archive(path) || (settings.accepts_file)(path))
    }

    /// Runs `decoder` to the end of its input, as an input that is not a file. The bytes
    /// decoded before an error are still handed out.
    pub fn read_decoder<D: BinaryDecoder + ?Sized>(
        &mut self,
        decoder: &mut D,
        mut callback: impl FnMut(BinaryEvent<'_>),
    ) -> Result<()> {
        callback(BinaryEvent::FilePath {
            name: None,
            base: OffsetBase::None,
            end_offset: None,
        });
        self.decode(decoder, |chunk| callback(BinaryEvent::Chunk(chunk)))
    }

    /// Runs `decoder` to its end, cutting its output into chunks in the ring.
    fn decode<D: BinaryDecoder + ?Sized>(
        &mut self,
        decoder: &mut D,
        on_chunk: impl FnMut(&[u8]),
    ) -> Result<()> {
        let mut ring = ChunkRing::new(self.buffer.as_mut_slice(), self.buffer_size, on_chunk);
        let result = decoder.decode(&mut ring);
        ring.finish();
        result
    }

    /// Reads `stream` to its end.
    pub fn read_stream(
        &mut self,
        stream: &mut dyn Read,
        callback: impl FnMut(BinaryEvent<'_>),
    ) -> Result<()> {
        self.read_decoder(stream, callback)
    }

    /// Reads and decompresses a whole file, by the codec its name implies. A tar archive gets
    /// no [`BinaryEvent::FilePath`] of its own: each member file is read as a file, named
    /// after the archive and its path inside it, and archives inside it are read the same way.
    pub fn read_file(
        &mut self,
        path: &Path,
        mut callback: impl FnMut(BinaryEvent<'_>),
    ) -> Result<()> {
        self.read_path(path, &mut callback)
            .with_context(|| format!("Cannot decompress {}", path.display()))
    }

    fn read_path<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        path: &Path,
        callback: &mut F,
    ) -> Result<()> {
        let name = path.to_string_lossy();
        let codec = codec_of(path);
        if !codec.is_lz() {
            let may_track = self.copybacks.is_some();
            return self.read_stock(&name, path, open_input(path), may_track, callback);
        }
        let tracking = match self.copybacks_for(path) {
            None => Tracking::Off,
            Some(settings) => match crate::input_size::recorded_ratio(path) {
                Some(ratio) if ratio >= settings.min_compression_ratio => Tracking::On,
                // It compresses too little, as its metadata tells already.
                Some(_) => Tracking::Off,
                None => Tracking::Measured,
            },
        };
        let decoder = self.new_decoder(codec, open_input(path), tracking)?;
        self.read_in_place(&name, path, decoder, tracking, callback)
    }

    /// Reads the input `name`, whose own path is `path`, from `source`: an LZ input decoded in
    /// place, with copybacks if it compresses enough, only if `may_track` (it is read outside
    /// any stream with copybacks, in a reader with them); anything else as
    /// [`Self::read_stock`] does.
    fn read_input<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        path: &Path,
        source: impl Read,
        may_track: bool,
        callback: &mut F,
    ) -> Result<()> {
        let codec = codec_of(path);
        if !codec.is_lz() {
            return self.read_stock(name, path, source, may_track, callback);
        }
        let tracking = if may_track && self.copybacks_for(path).is_some() {
            Tracking::Measured
        } else {
            Tracking::Off
        };
        let decoder = self.new_decoder(codec, source, tracking)?;
        self.read_in_place(name, path, decoder, tracking, callback)
    }

    /// Reads the input `name`, whose own path is `path`, from `source`, bzip2 decoded by its
    /// stock decoder, or uncompressed: an archive member by member, its members read as by
    /// [`Self::read_input`] with `may_track`, anything else as a single file.
    fn read_stock<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        path: &Path,
        mut source: impl Read,
        may_track: bool,
        callback: &mut F,
    ) -> Result<()> {
        let codec = codec_of(path);
        let mut decoder;
        let source: &mut dyn Read = match codec {
            Codec::Bzip2 => {
                decoder = bzip2::read::MultiBzDecoder::new(source);
                &mut decoder
            }
            Codec::Plain => &mut source,
            _ => unreachable!("{codec:?} is decoded in place"),
        };
        if is_archive(path) {
            return self.read_archive(name, source, may_track, callback);
        }
        // Sent before the decoder starts, so that a file failing there still gets one.
        callback(BinaryEvent::FilePath {
            name: Some(name),
            base: OffsetBase::None,
            end_offset: None,
        });
        self.decode(source, |chunk| callback(BinaryEvent::Chunk(chunk)))
    }

    /// Reads the tar archive `name` as it comes out of `source`, decoding each member file on
    /// its own as `name:path`, as [`Self::read_input`] does with `may_track`. Directories, links
    /// and other special entries are skipped.
    fn read_archive<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        source: &mut dyn Read,
        may_track: bool,
        callback: &mut F,
    ) -> Result<()> {
        let mut archive = tar::Archive::new(source);
        for entry in archive.entries()? {
            let mut entry = entry?;
            let path = entry.path()?.into_owned();
            let member = format!("{name}:{}", path.to_string_lossy());
            let is_file = matches!(
                entry.header().entry_type(),
                EntryType::Regular | EntryType::Continuous | EntryType::GNUSparse
            );
            if !is_file {
                ggcat_logging::info!("Skipping {member}: not a regular file");
                continue;
            }
            self.read_input(&member, &path, &mut entry, may_track, callback)
                .with_context(|| format!("Cannot read archive member {member}"))?;
        }
        // The tar end marker is not the end of the stream: reading on to it lets the
        // decompressor check what follows, its checksums included.
        std::io::copy(&mut archive.into_inner(), &mut std::io::sink())
            .with_context(|| format!("Cannot read the end of archive {name}"))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../dev/io/binary_reader/tests.rs"]
mod tests;
