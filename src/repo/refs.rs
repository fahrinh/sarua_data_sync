//! Snapshot refs, tags, and sync baseline.

use std::fs;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::model::{SnapshotIndex, validate_tag_name};

use super::open::RepoInner;

impl RepoInner {
    /// Returns the latest snapshot, or `None` when no snapshot exists.
    pub(crate) fn latest_sync(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        self.read_index_ref(&self.layout.latest_ref())
    }

    /// Returns the last synchronized baseline, or `None`.
    pub(crate) fn latest_baseline_sync(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        self.read_index_ref(&self.layout.latest_sync_ref())
    }

    fn read_index_ref(&self, path: &std::path::Path) -> Result<Option<Arc<SnapshotIndex>>> {
        match self.layout.read_ref(path) {
            Ok(id) => Ok(Some(self.store.get_index(id)?)),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Writes the latest ref.
    pub(crate) fn update_latest_sync(&self, id: ObjectId) -> Result<()> {
        self.store.get_index(id)?;
        self.layout.write_ref(&self.layout.latest_ref(), id)
    }

    /// Writes the sync baseline ref.
    #[allow(dead_code)]
    pub(crate) fn update_latest_baseline_sync(&self, id: ObjectId) -> Result<()> {
        self.store.get_index(id)?;
        self.layout.write_ref(&self.layout.latest_sync_ref(), id)
    }

    /// Returns a tag target.
    pub(crate) fn get_tag_sync(&self, tag: &str) -> Result<ObjectId> {
        validate_tag_name(tag)?;
        match self.layout.read_ref(&self.layout.tag_ref(tag)) {
            Ok(id) => Ok(id),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(Error::NotFoundIndex(format!("tag {tag}")))
            }
            Err(error) => Err(error),
        }
    }

    /// Creates or updates a tag under the repository lock.
    pub(crate) fn add_tag_sync(&self, id: ObjectId, tag: &str) -> Result<()> {
        validate_tag_name(tag)?;
        let _guard = self.lock_exclusive()?;
        self.store.get_index(id)?;
        self.layout.write_ref(&self.layout.tag_ref(tag), id)
    }

    /// Removes a tag under the repository lock. Missing tags are ignored.
    pub(crate) fn remove_tag_sync(&self, tag: &str) -> Result<()> {
        validate_tag_name(tag)?;
        let _guard = self.lock_exclusive()?;
        match fs::remove_file(self.layout.tag_ref(tag)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Lists tags with their target IDs and modification times.
    pub(crate) fn list_tags_sync(&self) -> Result<Vec<(String, ObjectId, i64)>> {
        let directory = self.layout.tags_dir();
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut tags = Vec::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if validate_tag_name(&name).is_err() {
                continue;
            }
            let id = match self.layout.read_ref(&entry.path()) {
                Ok(id) => id,
                Err(_) => continue,
            };
            let modified = entry
                .metadata()
                .ok()
                .and_then(|metadata| metadata.modified().ok())
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |duration| {
                    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
                });
            tags.push((name.into_owned(), id, modified));
        }
        tags.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(tags)
    }
}
