//! The LZ inputs (gzip, lz4, xz, zstd), decoded in place by lz_copyback: their bytes are handed
//! out where the decoder left them, in its ring, and, in a stream that records them, along with
//! the copybacks it found at least a window past them. The archives in them are walked here,
//! over the ring, a member at a time.

use super::{
    BinaryEvent, CHUNK_BLOCK, Codec, GenericBinaryReader, OffsetBase, codec_of, is_archive,
};
use anyhow::{Context, Result, bail};
use lz_copyback::{InPlaceDecoder, gzip, lz4, xz, zstd};
use std::collections::VecDeque;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use tar::EntryType;

/// How a reader made with copybacks (see [`GenericBinaryReader::new`]) gets them.
#[derive(Clone, Copy, Debug)]
pub struct CopybacksSettings {
    /// The shortest copyback recorded, the matches continuing one another merged up to its
    /// offset: lz_copyback's soft threshold. Each copyback has `min_len <= len <= offset`.
    pub min_len: u32,
    /// The shortest match the decoder hands over at all, but for one that continues the last
    /// one: lz_copyback's hard threshold, checked in the decoders' own code.
    pub hard_min_len: u32,
    /// The compression ratio, decoded over compressed bytes, a file needs to get copybacks.
    pub min_compression_ratio: f64,
    /// Whether a file can get copybacks, by its path (a member's inside its archive): a stream
    /// of its own that cannot records none. An archive is not asked, but each of its members.
    pub accepts_file: fn(&Path) -> bool,
}

/// How much a stream decoded in place hands out at once without a buffer size: little enough to
/// still be in the caches when it is read, even with a reader on every core sharing the last
/// level.
const IN_PLACE_CHUNK_SIZE: usize = 256 * 1024;

/// Whether a stream decoded in place records its copybacks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Tracking {
    Off,
    On,
    /// If the bytes decoded before its first chunk goes out compress enough.
    Measured,
}

/// How the streams decoded in place are handed out: the size of their chunks, and room for a
/// block split between two pieces of a decoder's ring, the only bytes copied.
pub(super) struct InPlace {
    /// The most bytes handed out at once.
    pub(super) chunk: usize,
    /// Whether every chunk but the last of a file is a whole number of blocks: with a buffer
    /// size.
    blocks: bool,
    side: [u8; CHUNK_BLOCK],
    probe: Probe,
}

/// What the tests watch of an [`InPlace`]: nothing outside them.
#[cfg(not(test))]
#[derive(Default)]
struct Probe;

#[cfg(not(test))]
impl Probe {
    #[inline(always)]
    fn add_copied(&mut self, _blocks: usize) {}
    #[inline(always)]
    fn add_served(&mut self, _bytes: usize) {}
}

#[cfg(test)]
use tests::Probe;

impl InPlace {
    /// Chunks of at most `buffer_size` bytes, as whole blocks. Without it, the pieces of the
    /// ring, at most [`IN_PLACE_CHUNK_SIZE`] long.
    pub(super) fn new(buffer_size: Option<usize>) -> Self {
        Self {
            chunk: buffer_size.unwrap_or(IN_PLACE_CHUNK_SIZE),
            blocks: buffer_size.is_some(),
            side: [0; CHUNK_BLOCK],
            probe: Probe::default(),
        }
    }
}

/// `source` decoded in place by lz_copyback's decoder for `codec`, keeping `retain` bytes, and
/// the window on top of them if `tracking` may record copybacks: the stream is then decoded a
/// window past the bytes it hands out (see [`InPlaceStream`]). `hard_min_len` is the decoder's
/// hard threshold. All of them but lz4's read on past the end of a stream into the next one, as
/// concatenated files and parallel compressors have them. The source is boxed, so that each
/// decoder is compiled once, whatever it reads from.
pub(super) fn in_place_decoder<'a>(
    codec: Codec,
    source: impl Read + 'a,
    retain: usize,
    tracking: Tracking,
    hard_min_len: u32,
) -> io::Result<Box<dyn InPlaceDecoder + 'a>> {
    let source: Box<dyn Read + 'a> = Box::new(source);
    let mut decoder: Box<dyn InPlaceDecoder + 'a> = match codec {
        Codec::Gzip => Box::new(gzip::GzipInPlaceDecoder::new(source, retain, hard_min_len)),
        Codec::Lz4 => Box::new(lz4::Lz4InPlaceDecoder::new(source, retain, hard_min_len)?),
        Codec::Xz => Box::new(xz::XzInPlaceDecoder::new_multi_decoder(
            source,
            retain,
            hard_min_len,
        )),
        Codec::Zstd => Box::new(zstd::ZstdInPlaceDecoder::new(source, retain, hard_min_len)?),
        Codec::Bzip2 | Codec::Plain => unreachable!("{codec:?} is not an LZ codec"),
    };
    if tracking != Tracking::Off {
        decoder.retain_window();
    }
    Ok(decoder)
}

/// Hands out the bytes of `pieces`, from stream offset `offset` on, to `emit` in whole
/// [`CHUNK_BLOCK`]s: straight from the pieces, but for a block split between two of them, which
/// is copied into `side` and handed out on its own. The bytes start at a block boundary of their
/// file and, unless they end it, end at one too, so that the last piece goes out to its end.
/// Returns how many blocks were copied.
fn emit_blocks<'a>(
    pieces: impl Iterator<Item = &'a [u8]>,
    mut offset: u64,
    side: &mut [u8; CHUNK_BLOCK],
    mut emit: impl FnMut(&[u8], u64),
) -> usize {
    let mut pieces = pieces.peekable();
    // The bytes of a split block copied into `side` so far.
    let mut filled = 0;
    let mut copied = 0;
    while let Some(mut piece) = pieces.next() {
        if filled > 0 {
            let count = (CHUNK_BLOCK - filled).min(piece.len());
            side[filled..filled + count].copy_from_slice(&piece[..count]);
            filled += count;
            piece = &piece[count..];
            // The block can go on into the next piece, else it is the last, shorter one.
            if filled < CHUNK_BLOCK && pieces.peek().is_some() {
                continue;
            }
            emit(&side[..filled], offset);
            offset += filled as u64;
            copied += 1;
        }
        let whole = match pieces.peek() {
            Some(_) => piece.len() - piece.len() % CHUNK_BLOCK,
            None => piece.len(),
        };
        if whole > 0 {
            emit(&piece[..whole], offset);
            offset += whole as u64;
        }
        let rest = &piece[whole..];
        side[..rest.len()].copy_from_slice(rest);
        filled = rest.len();
    }
    copied
}

/// A stream decoded in place, read forward from `position`: its offsets are those of its
/// decoder, which count the decoded bytes as the copybacks do.
struct InPlaceStream<'a> {
    decoder: Box<dyn InPlaceDecoder + 'a>,
    position: u64,
    /// Whether the stream is decoded its window past the bytes it hands out, so that the
    /// copybacks copying them are known: with copybacks. `admission_lag` bytes more, as a
    /// copyback enters the queue once its first `min_len` bytes are decoded.
    look_ahead: bool,
    admission_lag: u64,
    chunk: usize,
    /// Whether a file was read from the stream already, see [`Self::declare_file`].
    declared: bool,
    /// The window announced to the consumer: in [`OffsetBase::New`], then raised by each
    /// [`BinaryEvent::WindowGrown`].
    window: u64,
    /// The decoder's error, returned once the bytes decoded before it are handed out.
    error: Option<io::Error>,
}

impl InPlaceStream<'_> {
    /// How far past the bytes it hands out the stream is decoded.
    fn decode_ahead(&self) -> u64 {
        if self.look_ahead {
            self.decoder.window_size() + self.admission_lag
        } else {
            0
        }
    }

    /// Decodes the next `len` bytes (at most a chunk) and the window past them; returns how many
    /// of them there are, fewer only at the end of the stream, or before an error, which is
    /// returned once they are all handed out.
    fn fill(&mut self, len: usize) -> io::Result<usize> {
        while self.error.is_none() {
            let window = self.decode_ahead();
            let target = self.position + len as u64 + window;
            if let Err(error) = self.decoder.decode_to(target) {
                self.error = Some(error);
            }
            // A header decoded on the way can declare a larger window: then on to it.
            if self.decode_ahead() <= window || self.decoder.is_finished() {
                break;
            }
        }
        let decoded = self.decoder.decoded_len();
        let available = decoded.saturating_sub(self.position).min(len as u64) as usize;
        match self.error.take() {
            Some(error) if available == 0 => Err(error),
            error => {
                self.error = error;
                Ok(available)
            }
        }
    }

    /// Decodes the rest of the stream without handing it out, so that the decoder checks it to
    /// its end.
    fn finish(&mut self) -> io::Result<()> {
        match self.error.take() {
            Some(error) => Err(error),
            None => self.decoder.decode_to(u64::MAX).map(drop),
        }
    }

    /// Drops the copybacks whose destination is before the position, from the front of the
    /// queue: those landing in bytes handed out with none (tar headers, compressed members and
    /// the members that get none), which no consumer takes out. The last one stays, as the next
    /// match can extend it.
    fn drop_copybacks_behind(&mut self) {
        let queue = self.decoder.peek_copybacks();
        while queue.len() > 1
            && queue
                .front()
                .is_some_and(|copyback| copyback.destination < self.position)
        {
            queue.pop_front();
        }
    }

    /// Moves on to `position`, past bytes that are not read.
    fn skip_to(&mut self, position: u64) {
        debug_assert!(position >= self.position);
        self.position = position;
    }

    /// Reads exactly `len` bytes out of the stream: the extensions of tar headers.
    fn read_vec(&mut self, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        self.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    /// The offset base of the next file read from the stream: a new one for the first, with the
    /// decoder's window, which becomes the one announced.
    fn declare_file(&mut self) -> OffsetBase {
        if std::mem::replace(&mut self.declared, true) {
            OffsetBase::Continued
        } else {
            self.window = self.decoder.window_size();
            OffsetBase::New {
                window: self.window,
            }
        }
    }
}

/// Copies the bytes out: what is read through it is metadata, or compressed, as the members of
/// an archive whose bytes are not the stream's.
impl Read for InPlaceStream<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let len = self.fill(buffer.len().min(self.chunk))?;
        let range = self.position..self.position + len as u64;
        let mut filled = 0;
        for piece in self.decoder.bytes(range) {
            buffer[filled..filled + piece.len()].copy_from_slice(piece);
            filled += piece.len();
        }
        self.position += len as u64;
        self.drop_copybacks_behind();
        Ok(len)
    }
}

/// The largest tar header extension read: a long name or PAX records.
const MAX_HEADER_EXTENSION: u64 = 1 << 20;

/// The path and the size PAX records give, if they do.
fn pax_fields(records: &[u8]) -> Result<(Option<Vec<u8>>, Option<u64>)> {
    let (mut path, mut size) = (None, None);
    for record in tar::PaxExtensions::new(records) {
        let record = record?;
        match record.key_bytes() {
            b"path" => path = Some(record.value_bytes().to_vec()),
            b"size" => size = Some(record.value()?.parse()?),
            _ => {}
        }
    }
    Ok((path, size))
}

impl GenericBinaryReader {
    /// How many bytes past the window a stream that can record copybacks is decoded: those
    /// that admit a copyback to the queue, its first `min_len`.
    fn admission_lag(&self, tracking: Tracking) -> u64 {
        match (tracking, self.copybacks) {
            (Tracking::Off, _) | (_, None) => 0,
            (_, Some(settings)) => settings.min_len as u64,
        }
    }

    /// How many bytes a decoder in place keeps readable behind the end of what it was asked to
    /// decode, besides its window: a chunk, and the bytes that admit a copyback.
    pub(super) fn retained_len(&self, tracking: Tracking) -> usize {
        self.in_place.chunk + self.admission_lag(tracking) as usize
    }

    /// A decoder in place of `codec` for `source`, as [`in_place_decoder`] makes it, with the
    /// reader's hard threshold.
    pub(super) fn new_decoder<'a>(
        &self,
        codec: Codec,
        source: impl Read + 'a,
        tracking: Tracking,
    ) -> io::Result<Box<dyn InPlaceDecoder + 'a>> {
        // Without copybacks no match is reported: the threshold does not matter.
        let hard_min_len = self
            .copybacks
            .map_or(u32::MAX, |settings| settings.hard_min_len);
        in_place_decoder(
            codec,
            source,
            self.retained_len(tracking),
            tracking,
            hard_min_len,
        )
    }

    /// Reads `name`, whose own path is `path`, decoded in place by `decoder`, with copybacks as
    /// `tracking` says: for [`Tracking::Measured`], if the bytes decoded before the first chunk
    /// goes out compress enough. An archive is walked member by member, its uncompressed members
    /// getting the stream's copybacks and offsets, if it has them.
    pub(super) fn read_in_place<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        path: &Path,
        decoder: Box<dyn InPlaceDecoder + '_>,
        tracking: Tracking,
        callback: &mut F,
    ) -> Result<()> {
        let mut stream = InPlaceStream {
            decoder,
            position: 0,
            look_ahead: tracking != Tracking::Off,
            admission_lag: self.admission_lag(tracking),
            chunk: self.in_place.chunk,
            declared: false,
            window: 0,
            error: None,
        };
        // The decoders record copybacks from the start.
        if tracking == Tracking::Off {
            stream.decoder.set_copybacks_tracking(false);
        } else {
            let settings = self.copybacks.expect("a reader with copybacks");
            stream.decoder.set_copybacks_min_len(settings.min_len);
        }

        let tracked = match tracking {
            Tracking::Off => false,
            Tracking::On => true,
            Tracking::Measured => {
                // The bytes decoded before the first chunk goes out: a chunk and the window. An
                // error there is returned after the bytes decoded before it.
                if let Err(error) = stream.fill(stream.chunk) {
                    stream.error = Some(error);
                }
                let settings = self.copybacks.expect("a reader with copybacks");
                let decoded = stream.decoder.decoded_len() as f64;
                let ratio = decoded / stream.decoder.total_in().max(1) as f64;
                let tracked = ratio >= settings.min_compression_ratio;
                if !tracked {
                    stream.decoder.set_copybacks_tracking(false);
                    *stream.decoder.peek_copybacks() = VecDeque::new();
                    stream.look_ahead = false;
                }
                tracked
            }
        };

        if is_archive(path) {
            // One stream with copybacks at a time: in a stream without them, compressed members
            // can start their own.
            let may_track = !tracked && self.copybacks.is_some();
            self.walk_archive(name, &mut stream, None, tracked, may_track, callback)?;
            // The tar end marker is not the end of the stream: decoding on to it lets the
            // decoder check what follows, its checksums included.
            return stream
                .finish()
                .with_context(|| format!("Cannot read the end of archive {name}"));
        }
        callback(BinaryEvent::FilePath {
            name: Some(name),
            base: if tracked {
                stream.declare_file()
            } else {
                OffsetBase::None
            },
            end_offset: None,
        });
        self.serve(&mut stream, None, tracked, callback)
    }

    /// Hands out the bytes of `stream` from its position up to `end`, or to the end of the
    /// stream, where the decoder left them, a chunk at a time: with a buffer size, as whole
    /// blocks, see [`emit_blocks`], without one as the pieces of the ring.
    fn serve<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        stream: &mut InPlaceStream,
        end: Option<u64>,
        tracked: bool,
        callback: &mut F,
    ) -> Result<()> {
        let in_place = &mut self.in_place;
        loop {
            let left = end.map_or(u64::MAX, |end| end - stream.position);
            if left == 0 {
                return Ok(());
            }
            // A chunk is a whole number of blocks, so the bytes of each but the last start and
            // end at block boundaries of the file.
            let len = stream.fill(left.min(in_place.chunk as u64) as usize)?;
            if len == 0 {
                if end.is_some() {
                    bail!("The stream ends {left} bytes before the end of the file");
                }
                return Ok(());
            }
            let start = stream.position;
            // A header decoded since can have declared a larger window: announced before the
            // chunk, whose copybacks can reach that far.
            let window = stream.decoder.window_size();
            if tracked && window > stream.window {
                stream.window = window;
                callback(BinaryEvent::WindowGrown { window });
            }
            let (pieces, queue) = stream
                .decoder
                .bytes_and_copybacks(start..start + len as u64);
            let mut emit = |chunk: &[u8], offset: u64| {
                callback(if tracked {
                    BinaryEvent::ChunkWithCopybacks {
                        chunk,
                        offset,
                        copybacks: &mut *queue,
                    }
                } else {
                    BinaryEvent::Chunk(chunk)
                })
            };
            if in_place.blocks {
                let copied = emit_blocks(pieces, start, &mut in_place.side, emit);
                in_place.probe.add_copied(copied);
            } else {
                let mut offset = start;
                for piece in pieces {
                    emit(piece, offset);
                    offset += piece.len() as u64;
                }
            }
            in_place.probe.add_served(len);
            stream.position += len as u64;
            // A file of a stream with copybacks that gets none.
            if !tracked {
                stream.drop_copybacks_behind();
            }
        }
    }

    /// Reads the tar archive `name` out of `stream`, from its position up to `end` (an archive
    /// inside the stream's archive) or to its end marker, reading each member file as
    /// `name:path`. Directories, links and other special entries are skipped, and so are
    /// sparse files.
    fn walk_archive<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        stream: &mut InPlaceStream,
        end: Option<u64>,
        tracked: bool,
        may_track: bool,
        callback: &mut F,
    ) -> Result<()> {
        // The extensions of the header that follows them.
        let mut long_name: Option<Vec<u8>> = None;
        let mut pax: Option<(Option<Vec<u8>>, Option<u64>)> = None;
        loop {
            if end == Some(stream.position) {
                return Ok(());
            }
            let mut block = [0u8; 512];
            let mut filled = 0;
            while filled < block.len() {
                match stream.read(&mut block[filled..])? {
                    0 => break,
                    count => filled += count,
                }
            }
            match filled {
                0 => return Ok(()),
                512 => {}
                _ => bail!("Truncated tar header in {name}"),
            }
            if block.iter().all(|byte| *byte == 0) {
                return Ok(());
            }
            let header = tar::Header::from_byte_slice(&block);
            let sum = block[..148]
                .iter()
                .chain(&block[156..])
                .fold(8 * 32, |sum, byte| sum + *byte as u32);
            if sum != header.cksum()? {
                bail!("Tar header checksum mismatch in {name}");
            }

            let entry_type = header.entry_type();
            let (pax_path, pax_size) = pax.take().unwrap_or_default();
            let size = match pax_size {
                Some(size) => size,
                None => header.entry_size()?,
            };
            let data_end = stream.position + size.next_multiple_of(512);
            let extension = matches!(entry_type, EntryType::GNULongName | EntryType::XHeader);
            if extension && size > MAX_HEADER_EXTENSION {
                bail!("Tar header extension of {size} bytes in {name}");
            }
            match entry_type {
                EntryType::GNULongName => {
                    let mut bytes = stream.read_vec(size as usize)?;
                    while bytes.last() == Some(&0) {
                        bytes.pop();
                    }
                    long_name = Some(bytes);
                }
                EntryType::XHeader => pax = Some(pax_fields(&stream.read_vec(size as usize)?)?),
                EntryType::GNULongLink | EntryType::XGlobalHeader => {}
                _ => {
                    let bytes = match long_name.take().or(pax_path) {
                        Some(bytes) => bytes,
                        None => header.path_bytes().into_owned(),
                    };
                    let path = PathBuf::from(String::from_utf8_lossy(&bytes).as_ref());
                    let member = format!("{name}:{}", path.to_string_lossy());
                    match entry_type {
                        EntryType::Regular | EntryType::Continuous => self
                            .read_member(&member, &path, stream, size, tracked, may_track, callback)
                            .with_context(|| format!("Cannot read archive member {member}"))?,
                        EntryType::GNUSparse => ggcat_logging::info!(
                            "Skipping {member}: a sparse file, not read in an archive decoded in place"
                        ),
                        _ => ggcat_logging::info!("Skipping {member}: not a regular file"),
                    }
                }
            }
            // Whatever the entry left unread, and its padding.
            stream.skip_to(data_end);
        }
    }

    /// Reads the archive member `name`, whose own path is `path`, out of the next `size` bytes
    /// of `stream`. An uncompressed one is part of the stream: a file gets its chunks in place,
    /// an archive is walked in turn. A compressed one is a stream of its own, read as
    /// [`Self::read_input`] does: with copybacks of its own, if it compresses enough, only if
    /// `may_track`.
    #[allow(clippy::too_many_arguments)]
    fn read_member<F: FnMut(BinaryEvent<'_>)>(
        &mut self,
        name: &str,
        path: &Path,
        stream: &mut InPlaceStream,
        size: u64,
        tracked: bool,
        may_track: bool,
        callback: &mut F,
    ) -> Result<()> {
        let end = stream.position + size;
        if codec_of(path) != Codec::Plain {
            return self.read_input(name, path, (&mut *stream).take(size), may_track, callback);
        }
        if is_archive(path) {
            return self.walk_archive(name, stream, Some(end), tracked, may_track, callback);
        }
        // In a stream with copybacks, a file that cannot get them is handed out with none,
        // the copybacks landing in it dropped as it goes.
        let tracked = tracked && self.copybacks_for(path).is_some();
        let base = if tracked {
            stream.declare_file()
        } else {
            OffsetBase::None
        };
        callback(BinaryEvent::FilePath {
            name: Some(name),
            base,
            end_offset: Some(end),
        });
        self.serve(stream, Some(end), tracked, callback)
    }
}

#[cfg(test)]
#[path = "../../../../dev/io/binary_reader/in_place/tests.rs"]
mod tests;
