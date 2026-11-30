//! Local content-addressed object store.

pub mod atomic;
pub mod cache;
pub mod codec;
pub mod layout;

use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::fsutil::read_limited;
use crate::hash::{ObjectId, hash_chunk};
use crate::model::{CheckIndex, FileManifest, SnapshotIndex};
use crate::options::RepoKey;

use self::atomic::{from_cbor, to_cbor};
use self::cache::{FullLatestCache, IndexCache, ManifestCache};
use self::codec::{Codec, ObjectKind};
use self::layout::RepoLayout;

const MAX_ENCODED_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Metadata of a stored object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectStat {
    /// Encoded size in bytes.
    pub size: u64,
    /// Last modification time in Unix milliseconds.
    pub modified_ms: i64,
}

/// Content-addressed store for chunks, file manifests, and indexes.
#[derive(Debug)]
pub struct ObjectStore {
    layout: RepoLayout,
    codec: Codec,
    files: ManifestCache,
    indexes: IndexCache,
}

impl ObjectStore {
    /// Creates a store for a layout and key.
    #[must_use]
    pub fn new(layout: RepoLayout, key: RepoKey) -> Self {
        Self {
            layout,
            codec: Codec::new(key),
            files: ManifestCache::new(200_000),
            indexes: IndexCache::new(512),
        }
    }

    /// Returns the layout.
    #[must_use]
    pub fn layout(&self) -> &RepoLayout {
        &self.layout
    }

    /// Returns the codec.
    #[must_use]
    pub fn codec(&self) -> &Codec {
        &self.codec
    }

    /// Returns the key-check value for new snapshot indexes.
    #[must_use]
    pub fn key_check(&self) -> [u8; 16] {
        self.codec.key_check()
    }

    /// Returns a clone of the repository key for internal subsystems.
    #[cfg(feature = "lan")]
    #[must_use]
    pub(crate) fn key(&self) -> RepoKey {
        self.codec.key()
    }

    /// Full-latest cache for this repository.
    #[must_use]
    pub fn full_latest_cache(&self) -> FullLatestCache {
        FullLatestCache::new(self.layout.full_latest_path())
    }

    /// Returns true when the object exists.
    #[must_use]
    pub fn contains(&self, kind: ObjectKind, id: ObjectId) -> bool {
        self.layout.object_path(kind, id).is_file()
    }

    /// Writes an opaque object if it does not already exist.
    ///
    /// Returns true when the object was written, false when it was already
    /// present (deduplication).
    pub fn put_object(&self, kind: ObjectKind, id: ObjectId, plaintext: &[u8]) -> Result<bool> {
        let path = self.layout.object_path(kind, id);
        if path.is_file() {
            return Ok(false);
        }
        let encoded = self.codec.encode(kind, plaintext)?;
        crate::fsutil::atomic_write(&path, &encoded, Some(0o600))?;
        Ok(true)
    }

    /// Reads and decodes an object.
    pub fn get_object(&self, kind: ObjectKind, id: ObjectId) -> Result<Vec<u8>> {
        let path = self.layout.object_path(kind, id);
        let encoded = match read_limited(&path, MAX_ENCODED_BYTES) {
            Ok(data) => data,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::NotFoundObject(id.to_hex()));
            }
            Err(error) => return Err(error),
        };
        self.codec.decode(kind, &encoded)
    }

    /// Writes a plaintext chunk, deduplicating by content hash.
    pub fn put_chunk_data(&self, data: &[u8]) -> Result<ObjectId> {
        let id = hash_chunk(data);
        self.put_object(ObjectKind::Chunk, id, data)?;
        Ok(id)
    }

    /// Writes a chunk and verifies its declared ID.
    pub fn put_chunk(&self, id: ObjectId, data: &[u8]) -> Result<()> {
        if id != hash_chunk(data) {
            return Err(Error::RepoFatal(
                "chunk ID does not match its data".to_owned(),
            ));
        }
        self.put_object(ObjectKind::Chunk, id, data)?;
        Ok(())
    }

    /// Reads a chunk and verifies its content hash.
    pub fn get_chunk(&self, id: ObjectId) -> Result<Vec<u8>> {
        let data = self.get_object(ObjectKind::Chunk, id)?;
        if hash_chunk(&data) != id {
            return Err(Error::RepoFatal(format!(
                "chunk {id} failed content verification"
            )));
        }
        Ok(data)
    }

    /// Writes a file manifest and returns its ID.
    pub fn put_file(&self, file: &FileManifest) -> Result<ObjectId> {
        file.validate()?;
        let id = file.id()?;
        let encoded = to_cbor(file)?;
        self.put_object(ObjectKind::File, id, &encoded)?;
        self.files.put(id, Arc::new(file.clone()));
        Ok(id)
    }

    /// Reads and verifies a file manifest.
    pub fn get_file(&self, id: ObjectId) -> Result<Arc<FileManifest>> {
        if let Some(cached) = self.files.get(&id) {
            return Ok(cached);
        }
        let encoded = self.get_object(ObjectKind::File, id)?;
        let file: FileManifest = from_cbor(&encoded)?;
        file.validate()?;
        if file.id()? != id {
            return Err(Error::RepoFatal(format!(
                "file manifest {id} failed identifier verification"
            )));
        }
        let file = Arc::new(file);
        self.files.put(id, Arc::clone(&file));
        Ok(file)
    }

    /// Writes a snapshot index.
    pub fn put_index(&self, index: &SnapshotIndex) -> Result<()> {
        index.validate()?;
        index.verify_id()?;
        if index.key_check != self.key_check() {
            return Err(Error::InvalidKeyCheck);
        }
        let encoded = to_cbor(index)?;
        self.put_object(ObjectKind::Index, index.id, &encoded)?;
        self.indexes.put(index.id, Arc::new(index.clone()));
        Ok(())
    }

    /// Reads and verifies a snapshot index, including the key-check value.
    pub fn get_index(&self, id: ObjectId) -> Result<Arc<SnapshotIndex>> {
        if let Some(cached) = self.indexes.get(&id) {
            return Ok(cached);
        }
        let encoded = self.get_object(ObjectKind::Index, id)?;
        let index: SnapshotIndex = from_cbor(&encoded)?;
        index.validate()?;
        index.verify_id()?;
        if index.key_check != self.key_check() {
            return Err(Error::InvalidKeyCheck);
        }
        let index = Arc::new(index);
        self.indexes.put(id, Arc::clone(&index));
        Ok(index)
    }

    /// Writes a snapshot index, replacing an existing object with the same ID
    /// (used for mutable memos).
    pub fn put_index_replace(&self, index: &SnapshotIndex) -> Result<()> {
        index.validate()?;
        index.verify_id()?;
        if index.key_check != self.key_check() {
            return Err(Error::InvalidKeyCheck);
        }
        let encoded = to_cbor(index)?;
        let encoded = self.codec.encode(ObjectKind::Index, &encoded)?;
        let path = self.layout.object_path(ObjectKind::Index, index.id);
        crate::fsutil::atomic_write(&path, &encoded, Some(0o600))?;
        self.indexes.put(index.id, Arc::new(index.clone()));
        Ok(())
    }

    /// Writes a check index.
    pub fn put_check_index(&self, check: &CheckIndex) -> Result<()> {
        check.validate()?;
        check.verify_id()?;
        let encoded = to_cbor(check)?;
        self.put_object(ObjectKind::Check, check.id, &encoded)?;
        Ok(())
    }

    /// Reads a check index.
    pub fn get_check_index(&self, id: ObjectId) -> Result<CheckIndex> {
        let encoded = self.get_object(ObjectKind::Check, id)?;
        let check: CheckIndex = from_cbor(&encoded)?;
        check.validate()?;
        check.verify_id()?;
        Ok(check)
    }

    /// Returns object metadata.
    pub fn stat(&self, kind: ObjectKind, id: ObjectId) -> Result<ObjectStat> {
        let path = self.layout.object_path(kind, id);
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::NotFoundObject(id.to_hex()));
            }
            Err(error) => return Err(error.into()),
        };
        let modified_ms = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |duration| {
                i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
            });
        Ok(ObjectStat {
            size: metadata.len(),
            modified_ms,
        })
    }

    /// Removes an object, ignoring a missing file.
    pub fn remove(&self, kind: ObjectKind, id: ObjectId) -> Result<()> {
        let path = self.layout.object_path(kind, id);
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Lists all object IDs of one kind, sorted.
    pub fn list_ids(&self, kind: ObjectKind) -> Result<Vec<ObjectId>> {
        let mut ids = Vec::new();
        match kind {
            ObjectKind::Chunk => self.collect_split_ids(&self.layout.chunks_dir(), &mut ids)?,
            ObjectKind::File => self.collect_split_ids(&self.layout.files_dir(), &mut ids)?,
            ObjectKind::Index => self.collect_flat_ids(&self.layout.indexes_dir(), &mut ids)?,
            ObjectKind::Check => {
                self.collect_flat_ids(&self.layout.check_indexes_dir(), &mut ids)?;
            }
            ObjectKind::AssetState => {
                self.collect_split_ids(&self.layout.state_dir().join("objects"), &mut ids)?
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// Clears in-memory manifest and index caches.
    pub fn clear_caches(&self) {
        self.files.clear();
        self.indexes.clear();
    }

    fn collect_split_ids(&self, directory: &Path, ids: &mut Vec<ObjectId>) -> Result<()> {
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let directory_name = entry.file_name();
            let prefix = directory_name.to_string_lossy();
            if prefix.len() != 2 || !prefix.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            for child in fs::read_dir(entry.path())? {
                let child = child?;
                if !child.file_type()?.is_file() {
                    continue;
                }
                let child_name = child.file_name();
                let name = child_name.to_string_lossy();
                let joined = format!("{prefix}{name}");
                if let Ok(id) = ObjectId::from_hex(&joined) {
                    ids.push(id);
                }
            }
        }
        Ok(())
    }

    fn collect_flat_ids(&self, directory: &Path, ids: &mut Vec<ObjectId>) -> Result<()> {
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let file_name = entry.file_name();
            let name = file_name.to_string_lossy();
            if let Ok(id) = ObjectId::from_hex(&name) {
                ids.push(id);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fsutil::RelPath;
    use crate::hash::hash_chunk;
    use crate::model::DeviceInfo;

    fn store() -> (tempfile::TempDir, ObjectStore) {
        let directory = tempfile::tempdir().unwrap();
        let layout = RepoLayout::new(directory.path().join("repo"));
        layout.ensure_directories().unwrap();
        layout.ensure_format().unwrap();
        let store = ObjectStore::new(layout, RepoKey::from_bytes([3; 32]));
        (directory, store)
    }

    fn device() -> DeviceInfo {
        DeviceInfo::new("device", "Device", "test").unwrap()
    }

    #[test]
    fn chunks_are_deduplicated_and_verified() {
        let (_directory, store) = store();
        let data = b"chunk data";
        let id = store.put_chunk_data(data).unwrap();
        assert_eq!(id, hash_chunk(data));
        assert!(!store.put_object(ObjectKind::Chunk, id, data).unwrap());
        assert_eq!(store.get_chunk(id).unwrap(), data);
        assert!(matches!(
            store.get_chunk(hash_chunk(b"missing")),
            Err(Error::NotFoundObject(_))
        ));
    }

    #[test]
    fn file_and_index_roundtrip() {
        let (_directory, store) = store();
        let chunk_id = store.put_chunk_data(b"content").unwrap();
        let file =
            FileManifest::new(RelPath::parse("/a.txt").unwrap(), 7, 42, vec![chunk_id]).unwrap();
        let file_id = store.put_file(&file).unwrap();
        assert_eq!(store.get_file(file_id).unwrap().as_ref(), &file);

        let index =
            SnapshotIndex::new("memo", 100, vec![file_id], 7, device(), store.key_check()).unwrap();
        store.put_index(&index).unwrap();
        assert_eq!(store.get_index(index.id).unwrap().as_ref(), &index);
        assert_eq!(store.list_ids(ObjectKind::Index).unwrap(), vec![index.id]);
    }

    #[test]
    fn rejects_corrupt_objects() {
        let (_directory, store) = store();
        let id = store.put_chunk_data(b"content").unwrap();
        let path = store.layout().object_path(ObjectKind::Chunk, id);
        fs::write(&path, b"corrupt").unwrap();
        assert!(store.get_chunk(id).is_err());
    }
}
