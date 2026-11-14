//! Local stat-observation cache used to avoid re-hashing unchanged files.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::fsutil::{RelPath, atomic_write, read_limited};
use crate::hash::ObjectId;
use crate::store::atomic::{from_cbor, to_cbor};

const FILE_STATE_VERSION: u8 = 1;
const MAX_FILE_STATE_BYTES: u64 = 512 * 1024 * 1024;

static WRITE_SEQUENCE: AtomicU64 = AtomicU64::new(1);
static FILE_WRITES: LazyLock<Mutex<HashMap<PathBuf, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Marks a workspace file as written by this process.
///
/// The caller should invoke this while holding its write lock. A same-size,
/// same-mtime file will then be re-read during the next index operation.
pub fn mark_file_changed(path: impl AsRef<Path>) {
    let sequence = WRITE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    FILE_WRITES
        .lock()
        .insert(normalize_path(path.as_ref()), sequence);
}

/// Returns the write epoch for a path, if this process marked it.
#[must_use]
pub fn write_epoch(path: &Path) -> Option<u64> {
    FILE_WRITES.lock().get(&normalize_path(path)).copied()
}

fn normalize_path(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Size, modification time, and process-local write marker of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStamp {
    /// File size in bytes.
    pub size: u64,
    /// Modification time in Unix nanoseconds.
    pub modified_ns: i64,
    /// Process-local write epoch. Not persisted; zero after restart.
    #[serde(default, skip_serializing)]
    pub write_epoch: u64,
}

impl FileStamp {
    /// Captures a stamp from filesystem metadata.
    #[must_use]
    pub fn from_metadata(path: &Path, metadata: &fs::Metadata) -> Self {
        let modified_ns = metadata
            .modified()
            .ok()
            .and_then(|time| {
                time.duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .and_then(|duration| i64::try_from(duration.as_nanos()).ok())
            })
            .unwrap_or(0);
        Self {
            size: metadata.len(),
            modified_ns,
            write_epoch: write_epoch(path).unwrap_or(0),
        }
    }
}

/// One observed workspace file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileObservation {
    /// Manifest ID last confirmed for this path.
    pub id: ObjectId,
    /// Stat stamp at confirmation time.
    pub stamp: FileStamp,
}

/// Local derived cache keyed by workspace path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileState {
    /// State schema version.
    pub version: u8,
    /// Snapshot index this state was built for.
    pub index_id: ObjectId,
    /// Workspace root at build time.
    pub data_path: String,
    /// Device identity at build time.
    pub device_id: String,
    /// Observations by path.
    pub files: BTreeMap<RelPath, FileObservation>,
}

impl FileState {
    /// Creates an empty state for an index.
    #[must_use]
    pub fn new(
        index_id: ObjectId,
        data_path: impl Into<String>,
        device_id: impl Into<String>,
    ) -> Self {
        Self {
            version: FILE_STATE_VERSION,
            index_id,
            data_path: data_path.into(),
            device_id: device_id.into(),
            files: BTreeMap::new(),
        }
    }

    /// Validates that this state belongs to the expected repository context.
    #[must_use]
    pub fn matches_context(&self, index_id: ObjectId, data_path: &str, device_id: &str) -> bool {
        self.version == FILE_STATE_VERSION
            && self.index_id == index_id
            && self.data_path == data_path
            && self.device_id == device_id
    }

    /// Returns true when the path was observed with this manifest and stamp.
    #[must_use]
    pub fn observed(&self, path: &RelPath, id: ObjectId, stamp: &FileStamp) -> bool {
        self.files
            .get(path)
            .is_some_and(|observation| observation.id == id && observation.stamp == *stamp)
    }

    /// Records a confirmed file observation.
    pub fn remember(&mut self, path: RelPath, id: ObjectId, stamp: FileStamp) {
        self.files.insert(path, FileObservation { id, stamp });
    }

    /// Removes a path observation.
    pub fn forget(&mut self, path: &RelPath) {
        self.files.remove(path);
    }

    /// Returns the observation for a path.
    #[must_use]
    pub fn observation(&self, path: &RelPath) -> Option<&FileObservation> {
        self.files.get(path)
    }
}

/// Loads a state file, returning an empty state when the file is missing,
/// corrupt, or belongs to a different index/workspace/device.
#[must_use]
pub fn load_file_state(
    path: &Path,
    index_id: ObjectId,
    data_path: &str,
    device_id: &str,
) -> FileState {
    let empty = FileState::new(index_id, data_path, device_id);
    let Ok(bytes) = read_limited(path, MAX_FILE_STATE_BYTES) else {
        return empty;
    };
    let Ok(saved) = from_cbor::<FileState>(&bytes) else {
        return empty;
    };
    if !saved.matches_context(index_id, data_path, device_id) {
        return empty;
    }
    saved
}

/// Atomically saves a state file.
pub fn save_file_state(path: &Path, state: &FileState) -> Result<()> {
    let bytes = to_cbor(state)?;
    atomic_write(path, &bytes, Some(0o600))
}

/// Creates a fresh empty state.
#[must_use]
pub fn new_file_state(index_id: ObjectId, data_path: &str, device_id: &str) -> FileState {
    FileState::new(index_id, data_path, device_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fsutil::RelPath;

    #[test]
    fn observations_roundtrip() {
        let path = RelPath::parse("/a.txt").unwrap();
        let id = ObjectId::from_bytes([1; 32]);
        let stamp = FileStamp {
            size: 10,
            modified_ns: 20,
            write_epoch: 3,
        };
        let mut state = FileState::new(ObjectId::from_bytes([2; 32]), "/data", "device");
        assert!(!state.observed(&path, id, &stamp));
        state.remember(path.clone(), id, stamp);
        assert!(state.observed(&path, id, &stamp));
        state.forget(&path);
        assert!(!state.observed(&path, id, &stamp));
    }

    #[test]
    fn file_state_roundtrip_and_context_check() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.cbor");
        let index_id = ObjectId::from_bytes([3; 32]);
        let mut state = FileState::new(index_id, "/data", "device");
        state.remember(
            RelPath::parse("/a.txt").unwrap(),
            ObjectId::from_bytes([4; 32]),
            FileStamp {
                size: 1,
                modified_ns: 2,
                write_epoch: 0,
            },
        );
        save_file_state(&path, &state).unwrap();
        let loaded = load_file_state(&path, index_id, "/data", "device");
        assert_eq!(loaded, state);
        let other = load_file_state(&path, ObjectId::from_bytes([9; 32]), "/data", "device");
        assert!(other.files.is_empty());
    }
}
