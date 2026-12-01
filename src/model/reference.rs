//! Reference, tag, and sync-source binding models.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::hash::ObjectId;

/// Current on-disk version of the sync-source binding.
pub const SYNC_SOURCE_VERSION: u8 = 1;

/// Binds a one-way sync to an opaque source digest and baseline snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncSourceBinding {
    /// Binding format version.
    pub version: u8,
    /// Opaque caller-supplied source digest. Never contains keys or credentials.
    pub source: String,
    /// Last successfully synchronized snapshot.
    pub baseline: Option<ObjectId>,
}

impl SyncSourceBinding {
    /// Creates a binding.
    pub fn new(source: impl Into<String>, baseline: Option<ObjectId>) -> Result<Self> {
        let binding = Self {
            version: SYNC_SOURCE_VERSION,
            source: source.into(),
            baseline,
        };
        binding.validate()?;
        Ok(binding)
    }

    /// Validates the binding.
    pub fn validate(&self) -> Result<()> {
        if self.version != SYNC_SOURCE_VERSION {
            return Err(Error::UnsupportedObjectVersion(self.version));
        }
        if self.source.is_empty() || self.source.len() > 4096 {
            return Err(Error::Protocol(
                "sync source digest must be between 1 and 4096 characters".to_owned(),
            ));
        }
        if self.source.chars().any(char::is_control) {
            return Err(Error::Protocol(
                "sync source digest contains a control character".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Side-effect-free preview of applying a cloud index in a one-way sync.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncSourcePreview {
    /// Bound opaque source digest, when a binding exists.
    pub source: Option<String>,
    /// Bound baseline snapshot, when a binding exists.
    pub baseline: Option<ObjectId>,
    /// Local latest snapshot ID, when available.
    pub local_id: Option<ObjectId>,
    /// Cloud index being previewed.
    pub cloud_id: ObjectId,
    /// Number of local files.
    pub local_files: usize,
    /// Number of files in the previewed cloud index.
    pub cloud_files: usize,
    /// Number of local files that would be overwritten.
    pub overwrite_files: usize,
    /// Number of local files that would be removed.
    pub remove_files: usize,
    /// Number of conflicts that would materialize a losing version.
    pub conflict_files: usize,
}

/// Validates a ref value, which must be canonical lowercase 64-hex.
pub fn validate_ref_id(value: &str) -> Result<ObjectId> {
    if !ObjectId::is_canonical_str(value) {
        return Err(Error::InvalidId(
            "ref value must be 64 lowercase hexadecimal characters".to_owned(),
        ));
    }
    ObjectId::from_hex(value)
}

/// Validates a tag name.
pub fn validate_tag_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 {
        return Err(Error::Protocol(
            "tag name must be between 1 and 128 characters".to_owned(),
        ));
    }
    if name == "." || name == ".." {
        return Err(Error::Protocol("invalid tag name".to_owned()));
    }
    let mut characters = name.chars();
    let first = characters
        .next()
        .ok_or_else(|| Error::Protocol("tag name must not be empty".to_owned()))?;
    if !first.is_ascii_alphanumeric() {
        return Err(Error::Protocol(
            "tag name must start with an ASCII letter or digit".to_owned(),
        ));
    }
    if !name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-'))
    {
        return Err(Error::Protocol(
            "tag names may contain only ASCII letters, digits, '.', '_', and '-'".to_owned(),
        ));
    }
    if name.ends_with('.') || name.ends_with(' ') {
        return Err(Error::Protocol(
            "tag names may not end with a dot or space".to_owned(),
        ));
    }
    let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    ) {
        return Err(Error::Protocol("reserved Windows tag name".to_owned()));
    }
    Ok(())
}
