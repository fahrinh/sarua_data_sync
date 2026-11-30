//! LAN protocol constants, key derivation, proofs, and validation.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::options::RepoKey;

/// LAN protocol version.
pub const PROTOCOL_VERSION: u8 = 1;
/// Object envelope version accepted by peers.
pub const OBJECT_VERSION: u8 = 5;
/// Discovery time window in seconds.
pub const DISCOVERY_WINDOW_SECS: i64 = 300;
/// Session token time-to-live in milliseconds.
pub const SESSION_TTL_MS: i64 = 10 * 60 * 1000;
/// Challenge nonce time-to-live in milliseconds.
pub const NONCE_TTL_MS: i64 = 5 * 60 * 1000;

/// Role bound into a proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProofRole {
    /// Server proving possession of the auth key.
    Server,
    /// Client proving possession of the auth key.
    Client,
}

impl ProofRole {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Client => "client",
        }
    }
}

/// Server identity response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityResponse {
    /// Protocol version.
    pub protocol: u8,
    /// Object envelope version.
    pub object_version: u8,
    /// Server device ID.
    pub device_id: String,
    /// Server certificate SHA-256 in lowercase hex.
    pub cert_hash: String,
    /// Server challenge nonce.
    pub server_nonce: String,
    /// Server proof.
    pub proof: String,
}

/// Client session request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRequest {
    /// Protocol version.
    pub protocol: u8,
    /// Client device ID.
    pub device_id: String,
    /// Client certificate SHA-256 in lowercase hex.
    pub client_cert_hash: String,
    /// Client challenge nonce.
    pub client_nonce: String,
    /// Server challenge nonce from the identity response.
    pub server_nonce: String,
    /// Client proof.
    pub proof: String,
}

/// Server session response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionResponse {
    /// Protocol version.
    pub protocol: u8,
    /// Bearer token.
    pub token: String,
    /// Expiration time in Unix milliseconds.
    pub expires_at_ms: i64,
    /// Server proof covering both nonces and certificate hashes.
    pub proof: String,
}

/// Availability probe request.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HasRequest {
    /// Chunk IDs in lowercase hex.
    pub chunks: Vec<String>,
    /// File manifest IDs in lowercase hex.
    pub files: Vec<String>,
}

/// Availability probe response.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HasResponse {
    /// Chunk availability parallel to the request.
    pub chunks: Vec<bool>,
    /// File availability parallel to the request.
    pub files: Vec<bool>,
}

/// Derives a 32-byte subkey from the repository key.
pub fn derive_key(key: &RepoKey, info: &[u8]) -> Result<[u8; 32]> {
    let hkdf = Hkdf::<Sha256>::new(None, key.as_bytes());
    let mut output = [0_u8; 32];
    hkdf.expand(info, &mut output)
        .map_err(|error| Error::Protocol(format!("HKDF expansion failed: {error}")))?;
    Ok(output)
}

/// Discovery key derivation info string.
pub const DISCOVERY_INFO: &[u8] = b"sarua/lan/discovery/v1";
/// Authentication key derivation info string.
pub const AUTH_INFO: &[u8] = b"sarua/lan/auth/v1";
/// Session key derivation info string.
pub const SESSION_INFO: &[u8] = b"sarua/lan/session/v1";

/// Computes the discovery tag for a scope and time window.
#[must_use]
pub fn discovery_tag(discovery_key: &[u8; 32], scope: &str, window: i64) -> String {
    let mut mac =
        <Hmac<Sha256> as Mac>::new_from_slice(discovery_key).expect("HMAC accepts any key length");
    mac.update(scope.as_bytes());
    mac.update(b"\0");
    mac.update(window.to_string().as_bytes());
    let digest = mac.finalize().into_bytes();
    URL_SAFE_NO_PAD.encode(&digest[..16])
}

/// Returns true when a tag matches the current or adjacent time window.
#[must_use]
pub fn discovery_tag_valid(discovery_key: &[u8; 32], scope: &str, tag: &str) -> bool {
    let window = crate::fsutil::now_ms() / 1000 / DISCOVERY_WINDOW_SECS;
    (-1..=1).any(|offset| {
        let expected = discovery_tag(discovery_key, scope, window + offset);
        constant_time_eq(expected.as_bytes(), tag.as_bytes())
    })
}

fn proof_message(
    role: ProofRole,
    protocol: u8,
    scope: &str,
    client_nonce: &str,
    server_nonce: &str,
    client_cert_hash: &str,
    server_cert_hash: &str,
) -> Vec<u8> {
    let fields: [&[u8]; 7] = [
        role.as_str().as_bytes(),
        &[protocol],
        scope.as_bytes(),
        client_nonce.as_bytes(),
        server_nonce.as_bytes(),
        client_cert_hash.as_bytes(),
        server_cert_hash.as_bytes(),
    ];
    let mut message = Vec::new();
    for field in fields {
        message.extend_from_slice(&u32::try_from(field.len()).unwrap_or(u32::MAX).to_be_bytes());
        message.extend_from_slice(field);
    }
    message
}

/// Computes a proof as lowercase hexadecimal.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn proof(
    auth_key: &[u8; 32],
    role: ProofRole,
    protocol: u8,
    scope: &str,
    client_nonce: &str,
    server_nonce: &str,
    client_cert_hash: &str,
    server_cert_hash: &str,
) -> String {
    let mut mac =
        <Hmac<Sha256> as Mac>::new_from_slice(auth_key).expect("HMAC accepts any key length");
    mac.update(&proof_message(
        role,
        protocol,
        scope,
        client_nonce,
        server_nonce,
        client_cert_hash,
        server_cert_hash,
    ));
    hex::encode(mac.finalize().into_bytes())
}

/// Verifies a hexadecimal proof against the expected value in constant time.
#[must_use]
pub fn verify_proof(expected: &str, provided: &str) -> bool {
    let Ok(expected_bytes) = hex::decode(expected) else {
        return false;
    };
    let Ok(provided_bytes) = hex::decode(provided) else {
        return false;
    };
    constant_time_eq(&expected_bytes, &provided_bytes)
}

/// Returns true when a nonce is canonical 32-byte lowercase hexadecimal.
#[must_use]
pub fn valid_nonce(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Returns true when a token is canonical 32-byte lowercase hexadecimal.
#[must_use]
pub fn valid_hex_32(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Parses and validates a canonical object ID.
pub fn parse_object_id(value: &str) -> Result<ObjectId> {
    if !ObjectId::is_canonical_str(value) {
        return Err(Error::InvalidId(format!(
            "peer object ID must be 64 lowercase hex characters: {value:?}"
        )));
    }
    ObjectId::from_hex(value)
}

/// Hashes a bearer token for at-rest session storage.
#[must_use]
pub fn token_hash(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// Returns true when an address may participate in LAN sync.
#[must_use]
pub fn is_private_address(address: std::net::IpAddr) -> bool {
    match address {
        std::net::IpAddr::V4(address) => {
            address.is_loopback()
                || address.is_private()
                || address.is_link_local()
                || is_cgnat(address.octets())
        }
        std::net::IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                return is_private_address(std::net::IpAddr::V4(mapped));
            }
            address.is_loopback() || address.is_unique_local() || address.is_unicast_link_local()
        }
    }
}

fn is_cgnat(octets: [u8; 4]) -> bool {
    octets[0] == 100 && (64..=127).contains(&octets[1])
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0_u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> RepoKey {
        RepoKey::from_bytes([byte; 32])
    }

    #[test]
    fn derives_distinct_keys() {
        let repo = key(7);
        let discovery = derive_key(&repo, DISCOVERY_INFO).unwrap();
        let auth = derive_key(&repo, AUTH_INFO).unwrap();
        let session = derive_key(&repo, SESSION_INFO).unwrap();
        assert_ne!(discovery, auth);
        assert_ne!(auth, session);
        assert_eq!(derive_key(&repo, AUTH_INFO).unwrap(), auth);
    }

    #[test]
    fn proofs_roundtrip_and_reject_wrong_keys() {
        let auth = derive_key(&key(1), AUTH_INFO).unwrap();
        let wrong = derive_key(&key(2), AUTH_INFO).unwrap();
        let value = proof(
            &auth,
            ProofRole::Server,
            PROTOCOL_VERSION,
            "scope",
            "client",
            "server",
            "cc",
            "sc",
        );
        assert!(verify_proof(&value, &value));
        assert!(!verify_proof(
            &proof(
                &wrong,
                ProofRole::Server,
                PROTOCOL_VERSION,
                "scope",
                "client",
                "server",
                "cc",
                "sc",
            ),
            &value
        ));
        assert!(!verify_proof(&value, "00"));
    }

    #[test]
    fn discovery_tags_match_time_window() {
        let key = derive_key(&key(3), DISCOVERY_INFO).unwrap();
        let window = crate::fsutil::now_ms() / 1000 / DISCOVERY_WINDOW_SECS;
        let tag = discovery_tag(&key, "scope", window);
        assert!(discovery_tag_valid(&key, "scope", &tag));
        assert!(!discovery_tag_valid(&key, "other", &tag));
    }

    #[test]
    fn rejects_public_addresses() {
        assert!(is_private_address("127.0.0.1".parse().unwrap()));
        assert!(is_private_address("192.168.1.4".parse().unwrap()));
        assert!(is_private_address("10.2.3.4".parse().unwrap()));
        assert!(is_private_address("fe80::1".parse().unwrap()));
        assert!(is_private_address("fd00::1".parse().unwrap()));
        assert!(!is_private_address("8.8.8.8".parse().unwrap()));
        assert!(!is_private_address("2001:4860:4860::8888".parse().unwrap()));
    }
}
