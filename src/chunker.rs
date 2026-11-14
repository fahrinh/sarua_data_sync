//! Streaming FastCDC content-defined chunking.

use std::io::{Cursor, Read};

use fastcdc::v2020::{Error as FastCdcError, StreamCDC};

use crate::error::{Error, Result};

/// Minimum and maximum chunk sizes plus the target average.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkerConfig {
    /// Minimum chunk size in bytes.
    pub min_size: u32,
    /// Target average chunk size in bytes.
    pub avg_size: u32,
    /// Maximum chunk size in bytes.
    pub max_size: u32,
}

impl Default for ChunkerConfig {
    fn default() -> Self {
        Self {
            min_size: 512 * 1024,
            avg_size: 1024 * 1024,
            max_size: 8 * 1024 * 1024,
        }
    }
}

impl ChunkerConfig {
    /// Validates FastCDC bounds.
    pub fn validate(&self) -> Result<()> {
        if self.min_size < 64
            || self.min_size > 1024 * 1024
            || self.avg_size < 256
            || self.avg_size > 4 * 1024 * 1024
            || self.max_size < 1024
            || self.max_size > 16 * 1024 * 1024
            || self.min_size > self.avg_size
            || self.avg_size > self.max_size
        {
            return Err(Error::Protocol(format!(
                "invalid FastCDC sizes: min={}, avg={}, max={}",
                self.min_size, self.avg_size, self.max_size
            )));
        }
        Ok(())
    }
}

/// One chunk produced by the chunker, before hashing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkData {
    /// Byte offset in the source stream.
    pub offset: u64,
    /// Chunk bytes.
    pub data: Vec<u8>,
}

impl ChunkData {
    /// Returns the chunk length.
    #[must_use]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns true for the single empty chunk of an empty file.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

/// Iterator adapter over `fastcdc::v2020::StreamCDC`.
///
/// Empty input yields one empty chunk so an empty file still has a manifest
/// with a stable content identifier.
pub struct ChunkStream<R: Read> {
    inner: StreamCDC<R>,
    done: bool,
    yielded_any: bool,
}

impl<R: Read> std::fmt::Debug for ChunkStream<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ChunkStream")
            .field("done", &self.done)
            .field("yielded_any", &self.yielded_any)
            .finish_non_exhaustive()
    }
}

impl<R: Read> ChunkStream<R> {
    /// Creates a streaming chunker.
    pub fn new(source: R, config: ChunkerConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            inner: StreamCDC::new(source, config.min_size, config.avg_size, config.max_size),
            done: false,
            yielded_any: false,
        })
    }
}

impl<R: Read> Iterator for ChunkStream<R> {
    type Item = Result<ChunkData>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.inner.next() {
            Some(Ok(chunk)) => {
                self.yielded_any = true;
                Some(Ok(ChunkData {
                    offset: chunk.offset,
                    data: chunk.data,
                }))
            }
            Some(Err(error)) => {
                self.done = true;
                Some(Err(map_error(error)))
            }
            None => {
                self.done = true;
                if self.yielded_any {
                    None
                } else {
                    self.yielded_any = true;
                    Some(Ok(ChunkData {
                        offset: 0,
                        data: Vec::new(),
                    }))
                }
            }
        }
    }
}

fn map_error(error: FastCdcError) -> Error {
    match error {
        FastCdcError::IoError(error) => Error::Io(error),
        FastCdcError::Other(message) => Error::Protocol(format!("chunker error: {message}")),
        FastCdcError::Empty => Error::Protocol("unexpected end of chunker stream".to_owned()),
    }
}

/// Chunks an in-memory buffer.
pub fn chunk_bytes(data: &[u8], config: ChunkerConfig) -> Result<Vec<ChunkData>> {
    ChunkStream::new(Cursor::new(data), config)?.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SMALL: ChunkerConfig = ChunkerConfig {
        min_size: 64,
        avg_size: 256,
        max_size: 1024,
    };

    #[test]
    fn empty_input_yields_one_empty_chunk() {
        let chunks = chunk_bytes(&[], SMALL).unwrap();
        assert_eq!(
            chunks,
            vec![ChunkData {
                offset: 0,
                data: Vec::new()
            }]
        );
    }

    #[test]
    fn reassembles_input_and_has_contiguous_offsets() {
        let data = (0_u32..20_000)
            .flat_map(u32::to_le_bytes)
            .collect::<Vec<_>>();
        let chunks = chunk_bytes(&data, SMALL).unwrap();
        assert!(chunks.len() > 1);
        let mut rebuilt = Vec::new();
        let mut expected_offset = 0_u64;
        for chunk in &chunks {
            assert_eq!(chunk.offset, expected_offset);
            assert!(chunk.data.len() <= SMALL.max_size as usize);
            expected_offset += chunk.data.len() as u64;
            rebuilt.extend_from_slice(&chunk.data);
        }
        assert_eq!(rebuilt, data);
    }

    #[test]
    fn is_deterministic() {
        let data = vec![0xAB_u8; 100_000];
        let first = chunk_bytes(&data, SMALL).unwrap();
        let second = chunk_bytes(&data, SMALL).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn rejects_invalid_config() {
        let config = ChunkerConfig {
            min_size: 1024,
            avg_size: 256,
            max_size: 2048,
        };
        assert!(config.validate().is_err());
    }
}
