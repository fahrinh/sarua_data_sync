//! Object envelope: zstd compression and AES-256-GCM encryption.

use std::io::{Cursor, Read, Write};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::error::{Error, Result};
use crate::hash::random_bytes;
use crate::options::RepoKey;

const MAGIC: [u8; 4] = *b"SDS1";
const HEADER_LEN: usize = 19;
const NONCE_LEN: usize = 12;
const DEFAULT_MAX_PLAINTEXT: usize = 1024 * 1024 * 1024;

/// Kind of object stored in the envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[repr(u8)]
pub enum ObjectKind {
    /// Plaintext content chunk.
    Chunk = 1,
    /// File manifest.
    File = 2,
    /// Snapshot index.
    Index = 3,
    /// Cloud integrity check index.
    Check = 4,
    /// Encrypted external asset state.
    AssetState = 5,
}

impl ObjectKind {
    /// Returns the envelope tag.
    #[must_use]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    /// Parses an envelope tag.
    pub fn from_u8(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Chunk),
            2 => Ok(Self::File),
            3 => Ok(Self::Index),
            4 => Ok(Self::Check),
            5 => Ok(Self::AssetState),
            other => Err(Error::Protocol(format!("unknown object kind {other}"))),
        }
    }
}

/// Encoder/decoder for repository objects.
#[derive(Debug, Clone)]
pub struct Codec {
    key: RepoKey,
    max_plaintext: usize,
}

impl Codec {
    /// Creates a codec with the default 1 GiB decode limit.
    #[must_use]
    pub fn new(key: RepoKey) -> Self {
        Self {
            key,
            max_plaintext: DEFAULT_MAX_PLAINTEXT,
        }
    }

    /// Overrides the maximum decoded plaintext size.
    #[must_use]
    pub fn with_max_plaintext(mut self, max_plaintext: usize) -> Self {
        self.max_plaintext = max_plaintext;
        self
    }

    /// Returns the truncated key-check value stored in snapshot indexes.
    #[must_use]
    pub fn key_check(&self) -> [u8; 16] {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(self.key.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(b"sarua/key-check/v1");
        let digest = mac.finalize().into_bytes();
        let mut result = [0_u8; 16];
        result.copy_from_slice(&digest[..16]);
        result
    }

    /// Returns a clone of the repository key for internal subsystems.
    #[cfg(feature = "lan")]
    #[must_use]
    pub(crate) fn key(&self) -> RepoKey {
        self.key.clone()
    }

    /// Encodes plaintext into the object envelope.
    pub fn encode(&self, kind: ObjectKind, plaintext: &[u8]) -> Result<Vec<u8>> {
        if plaintext.len() > self.max_plaintext {
            return Err(Error::ObjectTooLarge(
                u64::try_from(plaintext.len()).unwrap_or(u64::MAX),
            ));
        }

        let compressed = compress_zstd(plaintext)?;
        let (compression, payload) = if compressed.len() < plaintext.len() {
            (1_u8, compressed)
        } else {
            (0_u8, plaintext.to_vec())
        };

        let mut header = [0_u8; 7];
        header[..4].copy_from_slice(&MAGIC);
        header[4] = kind.as_u8();
        header[5] = compression;
        header[6] = 1; // AES-256-GCM

        let nonce = random_bytes::<NONCE_LEN>()?;
        let cipher =
            Aes256Gcm::new_from_slice(self.key.as_bytes()).map_err(|_| Error::InvalidKey)?;
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: &payload,
                    aad: &header,
                },
            )
            .map_err(|_| Error::DecryptFailed)?;

        let mut encoded = Vec::with_capacity(HEADER_LEN + ciphertext.len());
        encoded.extend_from_slice(&header);
        encoded.extend_from_slice(&nonce);
        encoded.extend_from_slice(&ciphertext);
        Ok(encoded)
    }

    /// Decodes an object envelope and verifies its kind.
    pub fn decode(&self, expected_kind: ObjectKind, encoded: &[u8]) -> Result<Vec<u8>> {
        if encoded.len() < HEADER_LEN {
            return Err(Error::Protocol("truncated object envelope".to_owned()));
        }
        if encoded[..4] != MAGIC {
            return Err(Error::Protocol("invalid object magic".to_owned()));
        }
        let kind = ObjectKind::from_u8(encoded[4])?;
        if kind != expected_kind {
            return Err(Error::Protocol(format!(
                "unexpected object kind {kind:?}, expected {expected_kind:?}"
            )));
        }
        let compression = encoded[5];
        let cipher_flag = encoded[6];
        let nonce = &encoded[7..HEADER_LEN];
        let payload = &encoded[HEADER_LEN..];

        let compressed = match cipher_flag {
            0 => payload.to_vec(),
            1 => {
                let cipher = Aes256Gcm::new_from_slice(self.key.as_bytes())
                    .map_err(|_| Error::InvalidKey)?;
                cipher
                    .decrypt(
                        Nonce::from_slice(nonce),
                        Payload {
                            msg: payload,
                            aad: &encoded[..7],
                        },
                    )
                    .map_err(|_| Error::DecryptFailed)?
            }
            other => {
                return Err(Error::Protocol(format!("unsupported cipher flag {other}")));
            }
        };

        let plaintext = match compression {
            0 => compressed,
            1 => decompress_zstd(&compressed, self.max_plaintext)?,
            other => {
                return Err(Error::Protocol(format!(
                    "unsupported compression flag {other}"
                )));
            }
        };
        if plaintext.len() > self.max_plaintext {
            return Err(Error::ObjectTooLarge(
                u64::try_from(plaintext.len()).unwrap_or(u64::MAX),
            ));
        }
        Ok(plaintext)
    }
}

fn compress_zstd(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3)?;
    encoder.include_checksum(false)?;
    encoder.window_log(19)?;
    encoder.write_all(data)?;
    encoder.finish().map_err(Error::Io)
}

fn decompress_zstd(data: &[u8], max_plaintext: usize) -> Result<Vec<u8>> {
    let decoder = zstd::stream::Decoder::new(Cursor::new(data))?;
    let mut output = Vec::new();
    let limit = u64::try_from(max_plaintext)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    decoder.take(limit).read_to_end(&mut output)?;
    if output.len() > max_plaintext {
        return Err(Error::ObjectTooLarge(
            u64::try_from(output.len()).unwrap_or(u64::MAX),
        ));
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> RepoKey {
        RepoKey::from_bytes([byte; 32])
    }

    #[test]
    fn roundtrips_every_object_kind() {
        let codec = Codec::new(key(7));
        for kind in [
            ObjectKind::Chunk,
            ObjectKind::File,
            ObjectKind::Index,
            ObjectKind::Check,
            ObjectKind::AssetState,
        ] {
            let data = b"some payload that should compress reasonably well".repeat(10);
            let encoded = codec.encode(kind, &data).unwrap();
            assert_eq!(codec.decode(kind, &encoded).unwrap(), data);
        }
    }

    #[test]
    fn rejects_wrong_key_and_tampering() {
        let codec = Codec::new(key(7));
        let other = Codec::new(key(8));
        let encoded = codec.encode(ObjectKind::Chunk, b"payload").unwrap();
        assert!(matches!(
            other.decode(ObjectKind::Chunk, &encoded),
            Err(Error::DecryptFailed)
        ));

        let mut tampered = encoded.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(matches!(
            codec.decode(ObjectKind::Chunk, &tampered),
            Err(Error::DecryptFailed)
        ));

        let mut wrong_kind = encoded;
        wrong_kind[4] = ObjectKind::File.as_u8();
        assert!(codec.decode(ObjectKind::Chunk, &wrong_kind).is_err());
    }

    #[test]
    fn rejects_truncated_objects() {
        let codec = Codec::new(key(7));
        assert!(codec.decode(ObjectKind::Chunk, b"SDS1").is_err());
    }

    #[test]
    fn key_check_is_deterministic() {
        let codec = Codec::new(key(7));
        assert_eq!(codec.key_check(), codec.key_check());
        assert_ne!(codec.key_check(), Codec::new(key(8)).key_check());
    }
}
