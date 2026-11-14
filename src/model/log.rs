//! Snapshot log views for local and cloud listings.

use serde::{Deserialize, Serialize};
use time::macros::format_description;

use crate::fsutil::timestamp_from_ms;
use crate::hash::ObjectId;

use super::{DeviceInfo, FileManifest, SnapshotIndex};

/// A display-oriented view of a snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotLog {
    /// Snapshot index ID.
    pub id: ObjectId,
    /// Snapshot memo.
    pub memo: String,
    /// Creation time in Unix milliseconds.
    pub created_ms: i64,
    /// Formatted creation time.
    pub created: String,
    /// Files in the snapshot, when requested.
    pub files: Option<Vec<FileManifest>>,
    /// Number of files.
    pub count: u64,
    /// Total logical size.
    pub size: u64,
    /// Formatted total size.
    pub size_human: String,
    /// Device identity.
    pub device: DeviceInfo,
    /// Tag name, when this log came from a tag.
    pub tag: Option<String>,
    /// Tag update time in Unix milliseconds.
    pub tag_updated_ms: Option<i64>,
}

impl SnapshotLog {
    /// Creates a log view from an index.
    #[must_use]
    pub fn from_index(index: &SnapshotIndex) -> Self {
        Self {
            id: index.id,
            memo: index.memo.clone(),
            created_ms: index.created_ms,
            created: format_timestamp(index.created_ms),
            files: None,
            count: index.count,
            size: index.size,
            size_human: format_bytes(index.size),
            device: index.device.clone(),
            tag: None,
            tag_updated_ms: None,
        }
    }

    /// Creates a log view that includes file manifests.
    #[must_use]
    pub fn with_files(index: &SnapshotIndex, files: Vec<FileManifest>) -> Self {
        let mut log = Self::from_index(index);
        log.files = Some(files);
        log
    }
}

/// Formats a Unix millisecond timestamp as `YYYY-MM-DD HH:MM:SS`.
#[must_use]
pub fn format_timestamp(milliseconds: i64) -> String {
    let description = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");
    timestamp_from_ms(milliseconds)
        .format(description)
        .unwrap_or_else(|_| milliseconds.to_string())
}

/// Formats a byte count with two decimal places.
#[must_use]
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} {}", UNITS[unit])
    } else {
        format!("{value:.2} {}", UNITS[unit])
    }
}
