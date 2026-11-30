//! Snapshot creation and workspace comparison.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::BufReader;
use std::sync::Arc;

use crate::assets::state::AssetStateV1;
use crate::chunker::{ChunkStream, ChunkerConfig};
use crate::error::{Error, Result};
use crate::fsutil::RelPath;
use crate::hash::ObjectId;
use crate::model::{FileManifest, SnapshotCheck, SnapshotIndex};
use crate::repo::file_state::{FileStamp, FileState, load_file_state, save_file_state};
use crate::repo::{IndexOptions, IndexOutcome};
use crate::store::cache::FullLatest;
use crate::store::codec::ObjectKind;

use super::open::RepoInner;
use super::scan::ScannedFile;

const INDEX_RETRIES: usize = 7;

impl RepoInner {
    /// Creates a snapshot if the workspace changed, retrying if files race.
    pub(crate) fn index_sync(&self, memo: &str, options: IndexOptions) -> Result<IndexOutcome> {
        let _guard = self.lock_exclusive()?;
        let mut last_error = None;
        for attempt in 0..INDEX_RETRIES {
            match self.index_once(memo, options) {
                Ok(result) => return Ok(result),
                Err(error @ Error::IndexFileChanged(_)) if attempt + 1 < INDEX_RETRIES => {
                    last_error = Some(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(last_error
            .unwrap_or_else(|| Error::IndexFileChanged("index retries exhausted".to_owned())))
    }

    fn index_once(&self, memo: &str, options: IndexOptions) -> Result<IndexOutcome> {
        let mut asset = self.load_sync_asset_state()?;
        let mut deferred = asset
            .as_ref()
            .map(|(_, state)| state.deferred.clone())
            .unwrap_or_default();
        let mut asset_dirty = false;
        let scanned = self.scan_workspace_sync()?;
        if scanned.is_empty() && deferred.is_empty() {
            return Err(Error::EmptyIndex);
        }

        let latest = self.latest_sync()?;
        let latest_files = match &latest {
            Some(index) => self.get_files_sync(&index.files)?,
            None => Vec::new(),
        };
        let latest_by_path: HashMap<RelPath, Arc<FileManifest>> = latest_files
            .iter()
            .map(|file| (file.path.clone(), Arc::clone(file)))
            .collect();

        let state = match &latest {
            Some(index) => load_file_state(
                &self.layout.file_state_path(),
                index.id,
                &self.data_path_string(),
                &self.device.id,
            ),
            None => FileState::new(ObjectId::ZERO, self.data_path_string(), &self.device.id),
        };

        let mut files = Vec::with_capacity(scanned.len().max(deferred.len()));
        let mut observations =
            FileState::new(ObjectId::ZERO, self.data_path_string(), &self.device.id);
        let mut total_size = 0_u64;
        let mut scanned_paths = HashSet::with_capacity(scanned.len());

        for item in &scanned {
            scanned_paths.insert(item.path.clone());
            // A deferred asset remains at its logical version until the host
            // explicitly materializes it. Placeholder data is never indexed.
            if let Some(deferred_file) = deferred.get(&item.path) {
                total_size += deferred_file.size;
                files.push(Arc::new(deferred_file.clone()));
                continue;
            }
            let previous = latest_by_path.get(&item.path).cloned();
            let mut reused = false;
            if !options.full_check {
                if let Some(previous) = &previous {
                    let previous_id = previous.id()?;
                    if state.observed(&item.path, previous_id, &item.stamp) {
                        if options.check_chunks {
                            for chunk in &previous.chunks {
                                if !self.store.contains(ObjectKind::Chunk, *chunk) {
                                    return Err(Error::RepoFatal(format!(
                                        "snapshot chunk {} is missing for {}",
                                        chunk,
                                        item.path.as_str()
                                    )));
                                }
                            }
                        }
                        total_size += previous.size;
                        observations.remember(item.path.clone(), previous_id, item.stamp);
                        files.push(Arc::clone(previous));
                        reused = true;
                    }
                }
            }

            if !reused {
                let manifest = self.build_manifest(item, true)?;
                total_size += manifest.size;
                observations.remember(item.path.clone(), manifest.id()?, item.stamp);
                if let Some((runtime, _)) = &asset {
                    if runtime.on_demand
                        && runtime.policy.is_asset_path(&manifest.path)
                        && runtime.policy.should_defer(
                            &manifest.path,
                            &manifest,
                            Some(&item.metadata),
                        )
                        && !deferred.contains_key(&manifest.path)
                    {
                        deferred.insert(manifest.path.clone(), manifest.clone());
                        asset_dirty = true;
                    }
                }
                files.push(Arc::new(manifest));
            }

            let current = self.stamp_for_path(&item.path)?;
            if current != item.stamp {
                return Err(Error::IndexFileChanged(item.path.as_str().to_owned()));
            }
        }

        // Logical asset versions whose local file is absent stay in the
        // snapshot instead of being treated as removals.
        for (path, file) in &deferred {
            if !scanned_paths.contains(path) {
                total_size += file.size;
                files.push(Arc::new(file.clone()));
            }
        }

        let mut file_ids: Vec<ObjectId> =
            files.iter().map(|file| file.id()).collect::<Result<_>>()?;
        file_ids.sort_unstable();
        file_ids.dedup();
        let changed = latest
            .as_ref()
            .is_none_or(|index| index.files != file_ids || index.size != total_size);
        if !changed {
            let index = latest.expect("latest index exists when changed is false");
            observations.index_id = index.id;
            save_file_state(&self.layout.file_state_path(), &observations)?;
            self.persist_asset_deferred(&mut asset, &deferred, asset_dirty)?;
            return Ok(IndexOutcome {
                index,
                created: false,
            });
        }

        let index = SnapshotIndex::new(
            memo,
            self.now_ms(),
            file_ids,
            total_size,
            self.device.clone(),
            self.store.key_check(),
        )?;
        self.store.put_index(&index)?;
        self.update_latest_sync(index.id)?;
        let full_latest = FullLatest {
            id: index.id,
            files: files.iter().map(|file| file.as_ref().clone()).collect(),
        };
        self.store.full_latest_cache().save(&full_latest)?;
        observations.index_id = index.id;
        save_file_state(&self.layout.file_state_path(), &observations)?;
        self.persist_asset_deferred(&mut asset, &deferred, asset_dirty)?;
        Ok(IndexOutcome {
            index: Arc::new(index),
            created: true,
        })
    }

    fn persist_asset_deferred(
        &self,
        asset: &mut Option<(crate::assets::state::AssetRuntime, AssetStateV1)>,
        deferred: &BTreeMap<RelPath, FileManifest>,
        dirty: bool,
    ) -> Result<()> {
        if !dirty {
            return Ok(());
        }
        if let Some((runtime, state)) = asset {
            state.deferred = deferred.clone();
            self.save_asset_state(runtime, state)?;
        }
        Ok(())
    }

    /// Loads asset state for indexing, refusing to continue across an
    /// unrecovered apply boundary.
    pub(crate) fn asset_state_for_index(&self) -> Result<Option<AssetStateV1>> {
        let Some(runtime) = self.asset_runtime() else {
            return Ok(None);
        };
        let state = self.load_asset_state(&runtime)?;
        if state.pending.is_some() {
            return Err(Error::AssetApplyPending);
        }
        Ok(Some(state))
    }

    /// Checks whether the workspace differs from the latest snapshot.
    pub(crate) fn check_snapshot_sync(&self) -> Result<SnapshotCheck> {
        let _guard = self.lock_exclusive()?;
        let asset_state = self.asset_state_for_index()?;
        let deferred = asset_state
            .as_ref()
            .map(|state| &state.deferred)
            .cloned()
            .unwrap_or_default();
        let scanned = self.scan_workspace_sync()?;
        if scanned.is_empty() && deferred.is_empty() {
            return Err(Error::EmptyIndex);
        }
        let latest = self.latest_sync()?;
        let Some(latest) = latest else {
            return Ok(SnapshotCheck { changed: true });
        };
        let latest_files = self.get_files_sync(&latest.files)?;
        let by_path: HashMap<RelPath, Arc<FileManifest>> = latest_files
            .into_iter()
            .map(|file| (file.path.clone(), file))
            .collect();
        let state = load_file_state(
            &self.layout.file_state_path(),
            latest.id,
            &self.data_path_string(),
            &self.device.id,
        );

        let mut scanned_paths = HashSet::new();
        for item in &scanned {
            scanned_paths.insert(item.path.clone());
            if deferred.contains_key(&item.path) {
                continue;
            }
            let Some(previous) = by_path.get(&item.path) else {
                return Ok(SnapshotCheck { changed: true });
            };
            if state.observed(&item.path, previous.id()?, &item.stamp) {
                continue;
            }
            let current = self.build_manifest(item, false)?;
            if current.id()? != previous.id()? {
                return Ok(SnapshotCheck { changed: true });
            }
        }
        for path in by_path.keys() {
            if !scanned_paths.contains(path) && !deferred.contains_key(path) {
                return Ok(SnapshotCheck { changed: true });
            }
        }
        Ok(SnapshotCheck { changed: false })
    }

    /// Updates the memo of an existing local index without changing its ID.
    pub(crate) fn set_snapshot_memo_sync(&self, id: ObjectId, memo: &str) -> Result<()> {
        let _guard = self.lock_exclusive()?;
        let index = self.store.get_index(id)?;
        let mut updated = index.as_ref().clone();
        updated.memo = memo.to_owned();
        updated.validate()?;
        self.store.put_index_replace(&updated)
    }

    /// Builds a file manifest. When `persist` is false, chunks are hashed but
    /// not stored, and the manifest is not written.
    fn build_manifest(&self, item: &ScannedFile, persist: bool) -> Result<FileManifest> {
        let file = fs::File::open(&item.absolute)?;
        let before = fs::metadata(&item.absolute)?;
        let before_stamp = FileStamp::from_metadata(&item.absolute, &before);
        if before_stamp.size != item.stamp.size
            || before_stamp.modified_ns != item.stamp.modified_ns
        {
            return Err(Error::IndexFileChanged(item.path.as_str().to_owned()));
        }

        let reader = BufReader::new(file);
        let mut chunks = Vec::new();
        let mut total_size = 0_u64;
        for chunk in ChunkStream::new(reader, ChunkerConfig::default())? {
            let chunk = chunk?;
            total_size += u64::try_from(chunk.data.len()).unwrap_or(u64::MAX);
            chunks.push(if persist {
                self.store.put_chunk_data(&chunk.data)?
            } else {
                crate::hash::hash_chunk(&chunk.data)
            });
        }

        let after = fs::metadata(&item.absolute)?;
        let after_stamp = FileStamp::from_metadata(&item.absolute, &after);
        if after_stamp != item.stamp {
            return Err(Error::IndexFileChanged(item.path.as_str().to_owned()));
        }
        if total_size != item.metadata.size {
            return Err(Error::IndexFileChanged(format!(
                "{} size changed while reading",
                item.path.as_str()
            )));
        }

        let manifest = FileManifest::new(
            item.path.clone(),
            total_size,
            item.metadata.modified_ms,
            chunks,
        )?;
        if persist {
            self.store.put_file(&manifest)?;
        }
        Ok(manifest)
    }

    fn stamp_for_path(&self, path: &RelPath) -> Result<FileStamp> {
        let absolute = self.absolute_path(path);
        let metadata = fs::symlink_metadata(&absolute)?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(Error::IndexFileChanged(path.as_str().to_owned()));
        }
        Ok(FileStamp::from_metadata(&absolute, &metadata))
    }
}
