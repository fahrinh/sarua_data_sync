//! Canonical CBOR helpers and atomic metadata writes.

use std::path::Path;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{Error, Result};
use crate::fsutil::{atomic_write, read_limited};

/// Encodes a value as canonical CBOR. Struct field order is deterministic.
pub fn to_cbor<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(value, &mut bytes)
        .map_err(|error| Error::Serde(format!("CBOR encode failed: {error}")))?;
    Ok(bytes)
}

/// Decodes a value from CBOR.
pub fn from_cbor<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    ciborium::de::from_reader(bytes)
        .map_err(|error| Error::Serde(format!("CBOR decode failed: {error}")))
}

/// Writes a CBOR value atomically.
pub fn write_cbor_atomic<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
    mode: Option<u32>,
) -> Result<()> {
    let bytes = to_cbor(value)?;
    atomic_write(path, &bytes, mode)
}

/// Reads a CBOR value with an upper size bound.
pub fn read_cbor<T: DeserializeOwned>(path: &Path, max_bytes: u64) -> Result<T> {
    let bytes = read_limited(path, max_bytes)?;
    from_cbor(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct Sample {
        first: u64,
        second: String,
    }

    #[test]
    fn canonical_roundtrip_is_deterministic() {
        let value = Sample {
            first: 42,
            second: "hello".to_owned(),
        };
        let first = to_cbor(&value).unwrap();
        let second = to_cbor(&value).unwrap();
        assert_eq!(first, second);
        assert_eq!(from_cbor::<Sample>(&first).unwrap(), value);
    }
}
