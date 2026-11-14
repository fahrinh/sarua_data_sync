//! Snapshot index and integrity-check models.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::hash::{DOMAIN_CHECK, DOMAIN_INDEX, ObjectId, hash_canonical};

use super::DeviceInfo;
use super::SnapshotLog;

/// Immutable descriptor of a workspace snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotIndex {
    /// Index format version.
    pub version: u8,
    /// Derived identifier.
    pub id: ObjectId,
    /// Mutable human-readable memo. Excluded from the index ID.
    pub memo: String,
    /// Creation time in Unix milliseconds.
    pub created_ms: i64,
    /// File manifest IDs, sorted and unique.
    pub files: Vec<ObjectId>,
    /// Number of files.
    pub count: u64,
    /// Total logical size in bytes.
    pub size: u64,
    /// Device that created the snapshot.
    pub device: DeviceInfo,
    /// Truncated HMAC used to distinguish a wrong key from a corrupt object.
    pub key_check: [u8; 16],
}

#[derive(Serialize)]
struct IndexIdBody<'a> {
    version: u8,
    created_ms: i64,
    files: &'a [ObjectId],
    count: u64,
    size: u64,
    device: &'a DeviceInfo,
    key_check: [u8; 16],
}

impl SnapshotIndex {
    /// Creates a snapshot index, sorting and deduplicating file IDs.
    pub fn new(
        memo: impl Into<String>,
        created_ms: i64,
        mut files: Vec<ObjectId>,
        size: u64,
        device: DeviceInfo,
        key_check: [u8; 16],
    ) -> Result<Self> {
        files.sort_unstable();
        files.dedup();
        let mut index = Self {
            version: 1,
            id: ObjectId::ZERO,
            memo: memo.into(),
            created_ms,
            count: u64::try_from(files.len()).unwrap_or(u64::MAX),
            files,
            size,
            device,
            key_check,
        };
        index.validate()?;
        index.id = index.compute_id()?;
        Ok(index)
    }

    fn body(&self) -> IndexIdBody<'_> {
        IndexIdBody {
            version: self.version,
            created_ms: self.created_ms,
            files: &self.files,
            count: self.count,
            size: self.size,
            device: &self.device,
            key_check: self.key_check,
        }
    }

    /// Computes the derived index ID.
    pub fn compute_id(&self) -> Result<ObjectId> {
        hash_canonical(DOMAIN_INDEX, &self.body())
    }

    /// Verifies that the stored ID matches the body.
    pub fn verify_id(&self) -> Result<()> {
        let computed = self.compute_id()?;
        if computed != self.id {
            return Err(Error::RepoFatal(format!(
                "index {} failed identifier verification (computed {})",
                self.id, computed
            )));
        }
        Ok(())
    }

    /// Validates structural invariants.
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(Error::UnsupportedObjectVersion(self.version));
        }
        if self.memo.len() > 1024 * 1024 {
            return Err(Error::RepoFatal("snapshot memo is too long".to_owned()));
        }
        if self.count != u64::try_from(self.files.len()).unwrap_or(u64::MAX) {
            return Err(Error::RepoFatal(
                "snapshot file count does not match its file list".to_owned(),
            ));
        }
        if self.files.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::RepoFatal(
                "snapshot file IDs must be sorted and unique".to_owned(),
            ));
        }
        self.device.validate()?;
        Ok(())
    }

    /// Returns a display-friendly log view.
    #[must_use]
    pub fn to_log(&self) -> SnapshotLog {
        SnapshotLog::from_index(self)
    }
}

/// One file entry in a cloud integrity check index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckIndexFile {
    /// File manifest ID.
    pub id: ObjectId,
    /// Chunk IDs referenced by the manifest.
    pub chunks: Vec<ObjectId>,
}

/// Cloud-side list of object IDs reachable from one snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckIndex {
    /// Index format version.
    pub version: u8,
    /// Derived identifier.
    pub id: ObjectId,
    /// Snapshot index this check covers.
    pub index_id: ObjectId,
    /// Files and their chunks, sorted by file ID.
    pub files: Vec<CheckIndexFile>,
}

#[derive(Serialize)]
struct CheckIndexBody<'a> {
    version: u8,
    index_id: ObjectId,
    files: &'a [CheckIndexFile],
}

impl CheckIndex {
    /// Creates a check index, sorting files by ID.
    pub fn new(index_id: ObjectId, mut files: Vec<CheckIndexFile>) -> Result<Self> {
        files.sort_by_key(|file| file.id);
        let mut check = Self {
            version: 1,
            id: ObjectId::ZERO,
            index_id,
            files,
        };
        check.validate()?;
        check.id = check.compute_id()?;
        Ok(check)
    }

    fn body(&self) -> CheckIndexBody<'_> {
        CheckIndexBody {
            version: self.version,
            index_id: self.index_id,
            files: &self.files,
        }
    }

    /// Computes the derived check-index ID.
    pub fn compute_id(&self) -> Result<ObjectId> {
        hash_canonical(DOMAIN_CHECK, &self.body())
    }

    /// Verifies the stored ID.
    pub fn verify_id(&self) -> Result<()> {
        let computed = self.compute_id()?;
        if computed != self.id {
            return Err(Error::RepoFatal(format!(
                "check index {} failed identifier verification",
                self.id
            )));
        }
        Ok(())
    }

    /// Validates structural invariants.
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err(Error::UnsupportedObjectVersion(self.version));
        }
        if self.files.windows(2).any(|pair| pair[0].id >= pair[1].id) {
            return Err(Error::RepoFatal(
                "check index files must be sorted and unique".to_owned(),
            ));
        }
        Ok(())
    }

    /// Returns all referenced file and chunk IDs.
    #[must_use]
    pub fn all_object_ids(&self) -> Vec<ObjectId> {
        let mut ids = Vec::with_capacity(self.files.len() * 2);
        for file in &self.files {
            ids.push(file.id);
            ids.extend(file.chunks.iter().copied());
        }
        ids
    }
}

/// Result of a local integrity check.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckReport {
    /// Check timestamp in Unix milliseconds.
    pub check_time_ms: i64,
    /// Number of objects checked.
    pub check_count: u64,
    /// Number of objects repaired.
    pub fix_count: u64,
    /// Missing or corrupt object IDs.
    pub missing_objects: Vec<ObjectId>,
}

/// Result of comparing the workspace with the latest snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotCheck {
    /// True when the workspace differs from the latest snapshot.
    pub changed: bool,
}

/// Statistics returned by local or cloud purge.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeStat {
    /// Number of removed objects.
    pub objects: u64,
    /// Number of removed indexes.
    pub indexes: u64,
    /// Number of bytes removed.
    pub size: u64,
}
