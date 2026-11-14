//! Backend-independent cloud metadata models.

use serde::{Deserialize, Serialize};

/// Metadata of a cloud repository.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudRepoInfo {
    /// Repository name.
    pub name: String,
    /// Total bytes used by the repository.
    pub size: u64,
    /// Last modification time in Unix milliseconds, when available.
    pub updated_ms: Option<i64>,
}

/// Metadata of one cloud object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudObject {
    /// Object key relative to the repository root.
    pub path: String,
    /// Object size in bytes.
    pub size: u64,
    /// Backend version token (ETag, content hash, etc.).
    pub version: Option<String>,
    /// Last modification time in Unix milliseconds, when available.
    pub modified_ms: Option<i64>,
}

/// Aggregate cloud repository usage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudUsage {
    /// Total bytes used.
    pub bytes: u64,
    /// Number of data objects.
    pub objects: u64,
    /// Number of snapshot indexes.
    pub indexes: u64,
}

/// Capabilities advertised by a cloud backend.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudCapabilities {
    /// Supports `If-Match`/`If-None-Match` or equivalent conditional writes.
    pub conditional_writes: bool,
    /// Returns a stable version token for reads/writes.
    pub etags: bool,
    /// Supports prefix listing.
    pub prefix_listing: bool,
    /// Deletion is atomic.
    pub atomic_delete: bool,
}

impl Default for CloudCapabilities {
    fn default() -> Self {
        Self {
            conditional_writes: false,
            etags: false,
            prefix_listing: true,
            atomic_delete: true,
        }
    }
}

/// High-level cloud repository statistics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloudStat {
    /// Bytes used by the sync repository.
    pub sync_bytes: u64,
    /// Number of snapshots.
    pub sync_count: u64,
    /// Bytes used by backups/tags.
    pub backup_bytes: u64,
    /// Number of backup snapshots.
    pub backup_count: u64,
}
