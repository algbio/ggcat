use crate::binary_reader::{BinaryEvent, GenericBinaryReader};
use std::path::Path;

pub struct LinesReader {
    reader: GenericBinaryReader,
}

/// The lines of one chunk of a file, or the end of a file. Handing them over a chunk at a time
/// lets the receiver pick what to do with them once, rather than once per line.
pub struct ChunkLines<'a> {
    chunk: &'a [u8],
    end_of_file: bool,
    /// Whether the previous chunk of the file ended with a `\r`: a `\n` that starts this one is
    /// the rest of that line end, and skipped.
    after_carriage_return: bool,
}

impl<'a> ChunkLines<'a> {
    /// Calls `callback` with each line, as `(line, partial, finished)`: `partial` when the line
    /// continues in the next chunk, `finished` on the single empty line that ends a file. A line
    /// ends at a `\r`, and at a `\n` not right after one, as the SIMD parser reads them: the `\n`
    /// of a `\r\n` belongs to no line, so no line holds a `\r` or a `\n`.
    #[inline(always)]
    pub fn for_each(self, mut callback: impl FnMut(&'a [u8], bool, bool)) {
        if self.end_of_file {
            callback(&[], false, true);
            return;
        }
        let mut buffer = self.chunk;
        if self.after_carriage_return && buffer.first() == Some(&b'\n') {
            buffer = &buffer[1..];
        }
        loop {
            let (full, line) = LinesReader::split_line(&mut buffer);

            if full {
                callback(line, false, false);
            } else {
                if line.len() > 0 {
                    callback(line, true, false);
                }
                break;
            }
        }
    }
}

impl LinesReader {
    pub fn new() -> Self {
        Self {
            reader: GenericBinaryReader::new(None, None),
        }
    }

    /// Takes the first line out of `buffer`: returns whether a line end ends it, rather than
    /// the end of `buffer`, and the line, without its line end. A line ends at a `\r`, and at a
    /// `\n` not right after one: the `\n` of a `\r\n` is taken out with it.
    #[inline]
    fn split_line<'a, 'b>(buffer: &'b mut &'a [u8]) -> (bool, &'a [u8]) {
        match memchr::memchr2(b'\r', b'\n', buffer) {
            None => {
                let line = *buffer;
                *buffer = &[];
                (false, line)
            }
            Some(pos) => {
                let line = &buffer[..pos];
                let crlf = buffer[pos] == b'\r' && buffer.get(pos + 1) == Some(&b'\n');
                *buffer = &buffer[pos + 1 + crlf as usize..];
                (true, line)
            }
        }
    }

    /// Whether `chunk` ends in the middle of a line: unless its last byte is a line end.
    fn ends_mid_line(chunk: &[u8]) -> bool {
        chunk
            .last()
            .is_some_and(|byte| !matches!(byte, b'\r' | b'\n'))
    }

    /// Ends the file `name` with its finished line.
    fn finish_file<T>(
        lines: &mut impl FnMut(&mut T, ChunkLines<'_>),
        state: &mut T,
        name: &str,
        line_pending: bool,
    ) {
        if line_pending {
            ggcat_logging::error!("WARNING: No newline at ending of file '{}'", name);
        }
        lines(
            state,
            ChunkLines {
                chunk: &[],
                end_of_file: true,
                after_carriage_return: false,
            },
        );
    }

    /// Reads `file` a chunk of lines at a time. Every file in it (just `file`, or each member of
    /// an archive) starts with a call to `new_file` with its name, whose result `lines` then
    /// receives along with each chunk of lines of that file, ending with the finished line.
    pub fn process_lines<T>(
        &mut self,
        file: impl AsRef<Path>,
        mut new_file: impl FnMut(Option<&str>) -> T,
        mut lines: impl FnMut(&mut T, ChunkLines<'_>),
        remove: bool,
    ) {
        let file = file.as_ref();
        let mut current: Option<T> = None;
        let mut current_name = String::new();
        let mut line_pending = false;
        // Whether the last chunk of the current file ended with a `\r`.
        let mut after_carriage_return = false;

        let result = self.reader.read_file(file, |event| match event {
            BinaryEvent::FilePath { name, .. } => {
                // The previous file is finished before the next one starts.
                if let Some(state) = &mut current {
                    Self::finish_file(&mut lines, state, &current_name, line_pending);
                }
                current_name.clear();
                current_name.push_str(name.unwrap_or_default());
                line_pending = false;
                after_carriage_return = false;
                current = Some(new_file(name));
            }
            BinaryEvent::WindowGrown { .. } => {}
            BinaryEvent::Chunk(chunk) | BinaryEvent::ChunkWithCopybacks { chunk, .. } => {
                let state = current.as_mut().expect("chunks come after their file path");
                line_pending = Self::ends_mid_line(chunk);
                lines(
                    state,
                    ChunkLines {
                        chunk,
                        end_of_file: false,
                        after_carriage_return,
                    },
                );
                if let Some(&last) = chunk.last() {
                    after_carriage_return = last == b'\r';
                }
            }
        });
        if let Err(error) = result {
            ggcat_logging::error!(
                "WARNING: Error while reading file {}: {error:#}",
                file.display()
            );
        }

        if let Some(state) = &mut current {
            Self::finish_file(&mut lines, state, &current_name, line_pending);
        }

        if remove {
            std::fs::remove_file(file).unwrap();
        }
    }
}

#[cfg(test)]
#[path = "../../../dev/io/lines_reader/tests.rs"]
mod tests;
