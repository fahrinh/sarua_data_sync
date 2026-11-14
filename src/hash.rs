//! Content identifiers and domain-separated hashing.

use std::fmt;
use std::str::FromStr;

use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

/// Length of a SHA-256 identifier in bytes.
pub const ID_BYTES: usize = 32;
/// Length of a lowercase hexadecimal identifier.
pub const ID_HEX_LEN: usize = ID_BYTES * 2;

/// A 32-byte SHA-256 content identifier.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectId([u8; ID_BYTES]);

impl ObjectId {
    /// The all-zero ID, used only as a placeholder before derivation.
    pub const ZERO: Self = Self([0_u8; ID_BYTES]);

    /// Creates an ID from a fixed byte array.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; ID_BYTES]) -> Self {
        Self(bytes)
    }

    /// Creates an ID from a byte slice, rejecting non-32-byte inputs.
    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        let array: [u8; ID_BYTES] = bytes
            .try_into()
            .map_err(|_| Error::InvalidId(format!("expected {ID_BYTES} bytes")))?;
        Ok(Self(array))
    }

    /// Parses a 64-character hexadecimal ID. Uppercase input is accepted and
    /// normalized to lowercase.
    pub fn from_hex(value: &str) -> Result<Self> {
        if value.len() != ID_HEX_LEN {
            return Err(Error::InvalidId(format!(
                "expected {ID_HEX_LEN} hex characters, got {}",
                value.len()
            )));
        }
        let decoded = hex::decode(value)
            .map_err(|err| Error::InvalidId(format!("invalid hexadecimal ID: {err}")))?;
        Self::from_slice(&decoded)
    }

    /// Returns the raw bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ID_BYTES] {
        &self.0
    }

    /// Returns a lowercase hexadecimal representation.
    #[must_use]
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }

    /// Returns the first eight hexadecimal characters for logs.
    #[must_use]
    pub fn short(self) -> String {
        self.to_hex()[..8].to_owned()
    }

    /// Returns true when the ID is canonical lowercase hex. This is used for
    /// refs and protocol boundaries where case ambiguity is dangerous.
    #[must_use]
    pub fn is_canonical_str(value: &str) -> bool {
        value.len() == ID_HEX_LEN
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_hex())
    }
}

impl fmt::Debug for ObjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ObjectId({})", self.to_hex())
    }
}

impl FromStr for ObjectId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_hex(value)
    }
}

impl Serialize for ObjectId {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for ObjectId {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let bytes = serde_bytes::ByteBuf::deserialize(deserializer)?;
        Self::from_slice(bytes.as_ref()).map_err(D::Error::custom)
    }
}

/// Domain separation prefix for content chunks.
pub const DOMAIN_CHUNK: &[u8] = b"sarua/chunk/v1\0";
/// Domain separation prefix for file manifests.
pub const DOMAIN_FILE: &[u8] = b"sarua/file/v1\0";
/// Domain separation prefix for snapshot indexes.
pub const DOMAIN_INDEX: &[u8] = b"sarua/index/v1\0";
/// Domain separation prefix for check indexes.
pub const DOMAIN_CHECK: &[u8] = b"sarua/check/v1\0";

/// Hashes arbitrary bytes with a domain prefix.
#[must_use]
pub fn hash_bytes(domain: &[u8], data: &[u8]) -> ObjectId {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(data);
    ObjectId(hasher.finalize().into())
}

/// Computes the identifier of a plaintext chunk.
#[must_use]
pub fn hash_chunk(data: &[u8]) -> ObjectId {
    hash_bytes(DOMAIN_CHUNK, data)
}

/// Computes the identifier of a canonical CBOR manifest.
pub fn hash_canonical<T: Serialize + ?Sized>(domain: &[u8], value: &T) -> Result<ObjectId> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(value, &mut bytes)
        .map_err(|err| Error::Serde(format!("cannot encode canonical CBOR: {err}")))?;
    Ok(hash_bytes(domain, &bytes))
}

/// Fills a fixed-size buffer with cryptographically secure random bytes.
pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0_u8; N];
    getrandom::fill(&mut bytes)
        .map_err(|err| Error::Protocol(format!("random number generator failed: {err}")))?;
    Ok(bytes)
}

/// Generates a random 16-byte identifier used for recovery batches.
pub fn random_recovery_id() -> Result<String> {
    Ok(hex::encode(random_bytes::<16>()?))
}
