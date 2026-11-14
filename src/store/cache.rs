//! In-memory manifest caches and the full-latest disk cache.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::fsutil::atomic_write;
use crate::hash::ObjectId;
use crate::model::{FileManifest, SnapshotIndex};
use crate::store::atomic::{read_cbor, to_cbor};

const FULL_LATEST_MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// LRU cache of file manifests.
pub struct ManifestCache {
    inner: Mutex<LruCache<ObjectId, Arc<FileManifest>>>,
}

impl std::fmt::Debug for ManifestCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManifestCache")
            .field("len", &self.inner.lock().len())
            .finish()
    }
}

impl ManifestCache {
    /// Creates a cache with the given capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = NonZeroUsize::new(capacity).unwrap_or(NonZeroUsize::MIN);
        Self {
            inner: Mutex::new(LruCache::new(capacity)),
        }
    }

    /// Looks up a manifest.
    #[must_use]
    pub fn get(&self, id: &ObjectId) -> Option<Arc<FileManifest>> {
        self.inner.lock().get(id).cloned()
    }

    /// Inserts a manifest.
    pub fn put(&self, id: ObjectId, manifest: Arc<FileManifest>) {
        self.inner.lock().put(id, manifest);
    }

    /// Clears the cache.
    pub fn clear(&self) {
        self.inner.lock().clear();
    }
}

/// LRU cache of snapshot indexes.
pub struct IndexCache {
    inner: Mutex<LruCache<ObjectId, Arc<SnapshotIndex>>>,
}

impl std::fmt::Debug for IndexCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IndexCache")
            .field("len", &self.inner.lock().len())
            .finish()
    }
}

impl IndexCache {
    /// Creates a cache with the given capacity.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = NonZeroUsize::new(capacity).unwrap_or(NonZeroUsize::MIN);
        Self {
            inner: Mutex::new(LruCache::new(capacity)),
        }
    }

    /// Looks up an index.
    #[must_use]
    pub fn get(&self, id: &ObjectId) -> Option<Arc<SnapshotIndex>> {
        self.inner.lock().get(id).cloned()
    }

    /// Inserts an index.
    pub fn put(&self, id: ObjectId, index: Arc<SnapshotIndex>) {
        self.inner.lock().put(id, index);
    }

    /// Clears the cache.
    pub fn clear(&self) {
        self.inner.lock().clear();
    }
}

/// Cached full file list of the latest snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FullLatest {
    /// Snapshot index ID this cache belongs to.
    pub id: ObjectId,
    /// File manifests in the snapshot.
    pub files: Vec<FileManifest>,
}

/// On-disk cache that avoids reading every file manifest in the latest index.
#[derive(Clone, Debug)]
pub struct FullLatestCache {
    path: PathBuf,
}

impl FullLatestCache {
    /// Creates a cache at `path`.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Loads the cache if it matches `expected_id` and validates every file.
    #[must_use]
    pub fn load(&self, expected_id: ObjectId) -> Option<FullLatest> {
        let cached: FullLatest = read_cbor(&self.path, FULL_LATEST_MAX_BYTES).ok()?;
        if cached.id != expected_id {
            return None;
        }
        if cached.files.iter().any(|file| file.validate().is_err()) {
            return None;
        }
        Some(cached)
    }

    /// Saves the cache atomically.
    pub fn save(&self, value: &FullLatest) -> Result<()> {
        let bytes = to_cbor(value)?;
        atomic_write(&self.path, &bytes, Some(0o600))
    }

    /// Removes the cache file if present.
    pub fn clear(&self) -> Result<()> {
        match std::fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
