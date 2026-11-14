//! File manifest model.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::fsutil::RelPath;
use crate::hash::{DOMAIN_FILE, ObjectId, hash_canonical};

/// Immutable metadata for one version of a workspace file.
///
/// The manifest ID is derived from all fields, including the modification time.
/// Content equality is determined by `chunks`; merge logic uses that to avoid
/// conflicts for metadata-only changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileManifest {
    /// Manifest format version.
    pub version: u8,
    /// Workspace-relative path beginning with `/`.
    pub path: RelPath,
    /// File size in bytes.
    pub size: u64,
    /// Last modification time in Unix milliseconds.
    pub updated_ms: i64,
    /// Ordered chunk identifiers.
    pub chunks: Vec<ObjectId>,
}

impl FileManifest {
    /// Creates a validated manifest.
    pub fn new(path: RelPath, size: u64, updated_ms: i64, chunks: Vec<ObjectId>) -> Result<Self> {
        let manifest = Self {
            version: 1,
            path,
            size,
            updated_ms,
            chunks,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Validates the manifest fields.
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(Error::UnsupportedObjectVersion(self.version));
        }
        if self.chunks.is_empty() {
            return Err(Error::RepoFatal(format!(
                "file {} has no chunks",
                self.path.as_str()
            )));
        }
        if self.chunks.len() > 1_000_000 {
            return Err(Error::RepoFatal(format!(
                "file {} has too many chunks",
                self.path.as_str()
            )));
        }
        Ok(())
    }

    /// Returns the manifest identifier.
    pub fn id(&self) -> Result<ObjectId> {
        hash_canonical(DOMAIN_FILE, self)
    }

    /// Creates a placeholder manifest for a workspace removal.
    ///
    /// Removal entries have no chunks and must never be persisted as file
    /// objects. They exist so checkout hooks can report path, size, and time.
    #[must_use]
    pub fn removal(path: RelPath, size: u64, updated_ms: i64) -> Self {
        Self {
            version: 1,
            path,
            size,
            updated_ms,
            chunks: Vec::new(),
        }
    }

    /// Returns the modification time in whole seconds.
    #[must_use]
    pub fn sec_updated(&self) -> i64 {
        self.updated_ms / 1000
    }

    /// Returns true when the content (size and chunk list) is equal.
    #[must_use]
    pub fn content_eq(&self, other: &Self) -> bool {
        self.size == other.size && self.chunks == other.chunks
    }

    /// Returns true when path, size, and whole-second mtime are equal.
    #[must_use]
    pub fn metadata_eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.size == other.size
            && self.sec_updated() == other.sec_updated()
    }

    /// Returns true when the file has no content.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }
}
