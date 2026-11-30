//! Persistent LAN identity: Ed25519 key, self-signed certificate, and device ID.

use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::fsutil::{atomic_write, read_limited};

const IDENTITY_VERSION: u8 = 1;
const MAX_IDENTITY_BYTES: u64 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct IdentityFile {
    version: u8,
    device_id: String,
    #[serde(with = "serde_bytes")]
    cert_der: Vec<u8>,
    #[serde(with = "serde_bytes")]
    key_der: Vec<u8>,
}

/// A loaded LAN identity.
#[derive(Clone)]
pub struct Identity {
    device_id: String,
    cert_der: Vec<u8>,
    key_der: Vec<u8>,
    cert_hash: [u8; 32],
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Identity")
            .field("device_id", &self.device_id)
            .field("cert_hash", &self.cert_hash_hex())
            .finish_non_exhaustive()
    }
}

impl Identity {
    /// Loads an identity or creates and persists a new one.
    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.is_file() {
            let bytes = read_limited(path, MAX_IDENTITY_BYTES)?;
            let file: IdentityFile = crate::store::atomic::from_cbor(&bytes)?;
            Self::from_file(file)
        } else {
            let identity = Self::generate()?;
            identity.save(path)?;
            Ok(identity)
        }
    }

    fn generate() -> Result<Self> {
        let key_pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).map_err(|error| {
            Error::Protocol(format!("cannot generate LAN identity key: {error}"))
        })?;
        let params = rcgen::CertificateParams::new(vec!["sarua-lan.local".to_owned()])
            .map_err(|error| Error::Protocol(format!("cannot create LAN certificate: {error}")))?;
        let certificate = params
            .self_signed(&key_pair)
            .map_err(|error| Error::Protocol(format!("cannot sign LAN certificate: {error}")))?;
        let cert_der = certificate.der().to_vec();
        let public_key = key_pair.public_key_der();
        let device_id = hex::encode(Sha256::digest(&public_key));
        let cert_hash: [u8; 32] = Sha256::digest(&cert_der).into();
        Ok(Self {
            device_id,
            cert_der,
            key_der: key_pair.serialize_der(),
            cert_hash,
        })
    }

    fn from_file(file: IdentityFile) -> Result<Self> {
        if file.version != IDENTITY_VERSION {
            return Err(Error::UnsupportedObjectVersion(file.version));
        }
        if !crate::lan::protocol::valid_hex_32(&file.device_id) {
            return Err(Error::Protocol(
                "LAN identity device ID is not canonical hex".to_owned(),
            ));
        }
        if file.cert_der.is_empty() || file.key_der.is_empty() {
            return Err(Error::Protocol(
                "LAN identity has an empty certificate or key".to_owned(),
            ));
        }
        let cert_hash: [u8; 32] = Sha256::digest(&file.cert_der).into();
        Ok(Self {
            device_id: file.device_id,
            cert_der: file.cert_der,
            key_der: file.key_der,
            cert_hash,
        })
    }

    fn save(&self, path: &Path) -> Result<()> {
        let file = IdentityFile {
            version: IDENTITY_VERSION,
            device_id: self.device_id.clone(),
            cert_der: self.cert_der.clone(),
            key_der: self.key_der.clone(),
        };
        let bytes = crate::store::atomic::to_cbor(&file)?;
        atomic_write(path, &bytes, Some(0o600))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = fs::metadata(path)?.permissions();
            permissions.set_mode(0o600);
            fs::set_permissions(path, permissions)?;
        }
        Ok(())
    }

    /// Stable device ID.
    #[must_use]
    pub fn device_id(&self) -> &str {
        &self.device_id
    }

    /// SHA-256 of the certificate in lowercase hex.
    #[must_use]
    pub fn cert_hash_hex(&self) -> String {
        hex::encode(self.cert_hash)
    }

    pub(crate) fn cert_der(&self) -> &[u8] {
        &self.cert_der
    }

    pub(crate) fn key_der(&self) -> &[u8] {
        &self.key_der
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_is_stable_across_reload() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("identity.cbor");
        let first = Identity::load_or_create(&path).unwrap();
        let second = Identity::load_or_create(&path).unwrap();
        assert_eq!(first.device_id(), second.device_id());
        assert_eq!(first.cert_hash_hex(), second.cert_hash_hex());
        assert!(path.is_file());
    }
}
