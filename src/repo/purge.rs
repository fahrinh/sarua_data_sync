//! Local mark-and-sweep garbage collection.

use std::collections::HashSet;
use std::fs;

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::model::PurgeStat;
use crate::store::codec::ObjectKind;

use super::open::RepoInner;

impl RepoInner {
    /// Purges indexes and objects not reachable from refs, tags, or retention IDs.
    pub(crate) fn purge_sync(&self, retention: &[ObjectId]) -> Result<PurgeStat> {
        let _guard = self.lock_exclusive()?;
        let reachable_indexes = self.reachable_index_ids(retention)?;

        let mut reachable_files = HashSet::new();
        let mut reachable_chunks = HashSet::new();
        for index_id in &reachable_indexes {
            let index = self.store.get_index(*index_id)?;
            for file_id in &index.files {
                reachable_files.insert(*file_id);
                let file = self.store.get_file(*file_id)?;
                reachable_chunks.extend(file.chunks.iter().copied());
            }
        }

        let mut stat = PurgeStat::default();

        let all_indexes = self.store.list_ids(ObjectKind::Index)?;
        for id in all_indexes {
            if reachable_indexes.contains(&id) {
                continue;
            }
            self.store.remove(ObjectKind::Index, id)?;
            stat.indexes += 1;
        }

        let check_indexes = self.store.list_ids(ObjectKind::Check)?;
        for id in check_indexes {
            match self.store.get_check_index(id) {
                Ok(check) if !reachable_indexes.contains(&check.index_id) => {
                    self.store.remove(ObjectKind::Check, id)?;
                }
                Ok(_) => {}
                Err(_) => {
                    // A corrupt check index cannot prove a live index reference;
                    // leave it for an explicit integrity repair.
                }
            }
        }

        let all_files = self.store.list_ids(ObjectKind::File)?;
        for id in all_files {
            if reachable_files.contains(&id) {
                continue;
            }
            stat.size += self
                .store
                .stat(ObjectKind::File, id)
                .map_or(0, |stat| stat.size);
            self.store.remove(ObjectKind::File, id)?;
            stat.objects += 1;
        }

        let all_chunks = self.store.list_ids(ObjectKind::Chunk)?;
        for id in all_chunks {
            if reachable_chunks.contains(&id) {
                continue;
            }
            stat.size += self
                .store
                .stat(ObjectKind::Chunk, id)
                .map_or(0, |stat| stat.size);
            self.store.remove(ObjectKind::Chunk, id)?;
            stat.objects += 1;
        }

        // Keep the compiler honest about the intentionally mutable set.
        Ok(stat)
    }

    fn reachable_index_ids(&self, retention: &[ObjectId]) -> Result<HashSet<ObjectId>> {
        let mut ids = HashSet::new();
        for path in [self.layout.latest_ref(), self.layout.latest_sync_ref()] {
            if let Some(id) = self.read_optional_ref(&path)? {
                ids.insert(id);
            }
        }

        let tags = self.layout.tags_dir();
        match fs::read_dir(&tags) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry?;
                    if !entry.file_type()?.is_file() {
                        continue;
                    }
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    crate::model::validate_tag_name(&name)?;
                    ids.insert(self.layout.read_ref(&entry.path())?);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }

        for id in retention {
            // Fail loudly when a retention root is missing or corrupt.
            self.store.get_index(*id)?;
            ids.insert(*id);
        }
        Ok(ids)
    }

    fn read_optional_ref(&self, path: &std::path::Path) -> Result<Option<ObjectId>> {
        match self.layout.read_ref(path) {
            Ok(id) => Ok(Some(id)),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}
