//! Diff, file-delta, and conflict models.

use serde::{Deserialize, Serialize};

use crate::hash::ObjectId;

use super::FileManifest;

/// Change classification between a base and a current file version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileDelta {
    /// Neither content nor metadata changed.
    Unchanged,
    /// Content is equal but metadata changed.
    MetadataOnly,
    /// Content was added or changed.
    Upsert,
    /// The file was removed.
    Remove,
}

impl FileDelta {
    /// Returns true when the delta changes content.
    #[must_use]
    pub const fn content_changed(self) -> bool {
        matches!(self, Self::Upsert | Self::Remove)
    }
}

/// Classifies the difference between an optional base and current version.
#[must_use]
pub fn classify_file_delta(
    base: Option<&FileManifest>,
    current: Option<&FileManifest>,
) -> FileDelta {
    match (base, current) {
        (None, None) => FileDelta::Unchanged,
        (None, Some(_)) => FileDelta::Upsert,
        (Some(_), None) => FileDelta::Remove,
        (Some(base), Some(current)) => {
            if !base.content_eq(current) {
                FileDelta::Upsert
            } else if base != current {
                FileDelta::MetadataOnly
            } else {
                FileDelta::Unchanged
            }
        }
    }
}

/// Difference between two snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDiff {
    /// Left snapshot.
    pub left: super::SnapshotIndex,
    /// Right snapshot.
    pub right: super::SnapshotIndex,
    /// Files present only in the left snapshot.
    pub adds_left: Vec<FileManifest>,
    /// Files updated in the left snapshot relative to the right.
    pub updates_left: Vec<FileManifest>,
    /// Files updated in the right snapshot relative to the left.
    pub updates_right: Vec<FileManifest>,
    /// Files present only in the right snapshot.
    pub removes_right: Vec<FileManifest>,
}

/// Kind of three-way sync conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictType {
    /// Both sides changed the same path.
    LocalUpsertCloudUpsert,
    /// The local side deleted a path that the cloud side changed.
    LocalRemoveCloudUpsert,
    /// The local side changed a path that the cloud side deleted.
    LocalUpsertCloudRemove,
}

impl ConflictType {
    /// Returns the stable wire/display name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LocalUpsertCloudUpsert => "local-upsert-cloud-upsert",
            Self::LocalRemoveCloudUpsert => "local-remove-cloud-upsert",
            Self::LocalUpsertCloudRemove => "local-upsert-cloud-remove",
        }
    }
}

impl std::fmt::Display for ConflictType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Side that won a conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictSide {
    /// The local workspace version won.
    Local,
    /// The cloud version won.
    Cloud,
}

impl ConflictSide {
    /// Returns the stable display name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Cloud => "cloud",
        }
    }
}

impl std::fmt::Display for ConflictSide {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Detailed information about one logical conflict.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictDetail {
    /// Conflicting path.
    pub path: crate::fsutil::RelPath,
    /// Conflict classification.
    pub conflict_type: ConflictType,
    /// Last synchronized base version, if any.
    pub base: Option<FileManifest>,
    /// Local version, if any.
    pub local: Option<FileManifest>,
    /// Cloud version, if any.
    pub cloud: Option<FileManifest>,
    /// Winning side.
    pub winner: ConflictSide,
    /// Optional resolver explanation.
    #[serde(default)]
    pub reason: Option<String>,
}

impl ConflictDetail {
    /// Returns the losing version that should be materialized as a conflict copy.
    #[must_use]
    pub fn copy_file(&self) -> Option<FileManifest> {
        match self.winner {
            ConflictSide::Cloud => self.local.clone(),
            ConflictSide::Local => self.cloud.clone(),
        }
    }

    /// Returns the path.
    #[must_use]
    pub fn path(&self) -> &crate::fsutil::RelPath {
        &self.path
    }
}

/// Typed file counts used by sync previews.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncPreview {
    /// Local latest ID, when available.
    pub local_id: Option<ObjectId>,
    /// Number of local files.
    pub local_files: usize,
    /// Number of files that would be uploaded.
    pub upload_files: usize,
    /// Number of files that would be overwritten locally.
    pub overwrite_files: usize,
    /// Number of files that would be removed locally.
    pub remove_files: usize,
}
