//! Two-way and one-way synchronization over a cloud repository.

pub mod cloud_lock;
pub mod cloud_repo;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::events::TrafficStats;
use crate::fsutil::{RelPath, atomic_write};
use crate::hash::ObjectId;
use crate::model::{
    ConflictDetail, ConflictSide, ConflictType, FileManifest, SnapshotIndex, classify_file_delta,
};
use crate::repo::IndexOptions;
use crate::repo::file_state::{FileStamp, FileState, save_file_state};
use crate::repo::open::RepoInner;
use crate::store::codec::ObjectKind;

use self::cloud_repo::{CloudRepo, REF_LATEST};

/// Sync direction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncMode {
    /// Merge and publish both directions.
    #[default]
    TwoWay,
    /// Apply cloud changes locally, preserving local-only changes.
    DownloadOnly,
    /// Publish local changes without applying cloud changes.
    UploadOnly,
}

/// Options for a sync operation.
#[derive(Clone, Debug)]
pub struct SyncOptions {
    /// Direction.
    pub mode: SyncMode,
    /// Memo used if a snapshot must be created or rewritten.
    pub memo: String,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self {
            mode: SyncMode::TwoWay,
            memo: "[Sync]".to_owned(),
        }
    }
}

/// Result of a sync operation.
#[derive(Clone, Debug, Default)]
pub struct SyncOutcome {
    /// Direction used.
    pub mode: SyncMode,
    /// Local latest before the operation.
    pub local_id: Option<ObjectId>,
    /// Cloud latest before the operation.
    pub cloud_id: Option<ObjectId>,
    /// Local latest after the operation.
    pub resulting_id: Option<ObjectId>,
    /// Files written locally.
    pub upserts: Vec<FileManifest>,
    /// Files removed locally.
    pub removes: Vec<FileManifest>,
    /// Losing versions that should be materialized as conflict copies.
    pub conflicts: Vec<FileManifest>,
    /// Structured conflict details.
    pub conflict_details: Vec<ConflictDetail>,
    /// History paths written for losing versions.
    pub history_paths: Vec<RelPath>,
    /// Traffic counters.
    pub traffic: TrafficStats,
}

impl SyncOutcome {
    /// Number of logical conflicts.
    #[must_use]
    pub fn conflict_count(&self) -> usize {
        if self.conflict_details.is_empty() {
            self.conflicts.len()
        } else {
            self.conflict_details.len()
        }
    }

    /// Paths of logical conflicts.
    #[must_use]
    pub fn conflict_paths(&self) -> Vec<RelPath> {
        if self.conflict_details.is_empty() {
            self.conflicts
                .iter()
                .map(|file| file.path.clone())
                .collect()
        } else {
            self.conflict_details
                .iter()
                .map(|detail| detail.path.clone())
                .collect()
        }
    }

    /// True when workspace data changed.
    #[must_use]
    pub fn data_changed(&self) -> bool {
        !self.upserts.is_empty() || !self.removes.is_empty() || !self.conflicts.is_empty()
    }

    /// True when history was written.
    #[must_use]
    pub fn has_history(&self) -> bool {
        !self.history_paths.is_empty() || !self.conflicts.is_empty()
    }
}

impl crate::repo::Repository {
    /// Runs a two-way or one-way sync.
    pub async fn sync(&self, options: SyncOptions) -> Result<SyncOutcome> {
        self.run_sync(options).await
    }

    /// Convenience wrapper for download-only sync.
    pub async fn sync_download(&self, memo: impl Into<String>) -> Result<SyncOutcome> {
        self.sync(SyncOptions {
            mode: SyncMode::DownloadOnly,
            memo: memo.into(),
        })
        .await
    }

    /// Convenience wrapper for upload-only sync.
    pub async fn sync_upload(&self, memo: impl Into<String>) -> Result<SyncOutcome> {
        self.sync(SyncOptions {
            mode: SyncMode::UploadOnly,
            memo: memo.into(),
        })
        .await
    }
}

impl RepoInner {
    pub(crate) fn sync_sync(&self, options: &SyncOptions) -> Result<SyncOutcome> {
        let _guard = self.lock_exclusive()?;
        let cloud = self.cloud.clone().ok_or_else(|| {
            Error::Protocol("sync requires a configured cloud backend".to_owned())
        })?;
        block_on(cloud.ensure_repo())?;

        let local = self.latest_sync()?;
        let local_id = local.as_ref().map(|index| index.id);
        let lock = block_on(cloud.acquire_lock(&self.device.id, 65_000, self.now_ms()))?;

        let operation = (|| {
            let cloud_latest = block_on(cloud.latest())?;
            let cloud_id = cloud_latest.as_ref().map(|index| index.id);
            match options.mode {
                SyncMode::UploadOnly => {
                    let local = match local {
                        Some(local) => local,
                        None => {
                            self.index_sync(&options.memo, IndexOptions::default())?
                                .index
                        }
                    };
                    self.sync_upload_locked(&cloud, &local, options, cloud_id)
                }
                SyncMode::TwoWay | SyncMode::DownloadOnly => {
                    self.sync_locked(&cloud, local, cloud_latest, options, cloud_id)
                }
            }
        })();

        let release = block_on(cloud.release_lock(&lock));
        match (operation, release) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(mut outcome), Ok(())) => {
                if outcome.local_id.is_none() {
                    outcome.local_id = local_id;
                }
                Ok(outcome)
            }
        }
    }

    fn sync_locked(
        &self,
        cloud: &CloudRepo,
        local: Option<Arc<SnapshotIndex>>,
        cloud_latest: Option<Arc<SnapshotIndex>>,
        options: &SyncOptions,
        cloud_id: Option<ObjectId>,
    ) -> Result<SyncOutcome> {
        let mut outcome = SyncOutcome {
            mode: options.mode,
            local_id: local.as_ref().map(|index| index.id),
            cloud_id,
            ..SyncOutcome::default()
        };
        let Some(cloud_latest) = cloud_latest else {
            let local = match local {
                Some(local) => local,
                None => {
                    self.index_sync(&options.memo, IndexOptions::default())?
                        .index
                }
            };
            self.upload_snapshot_locked(cloud, &local)?;
            self.update_latest_baseline_sync(local.id)?;
            outcome.local_id = Some(local.id);
            outcome.resulting_id = Some(local.id);
            return Ok(outcome);
        };
        if local
            .as_ref()
            .is_some_and(|local| local.id == cloud_latest.id)
        {
            self.update_latest_baseline_sync(cloud_latest.id)?;
            outcome.resulting_id = Some(cloud_latest.id);
            return Ok(outcome);
        }

        self.download_snapshot_locked(cloud, &cloud_latest, &mut outcome.traffic)?;

        let local_files = match &local {
            Some(local) => self.get_files_sync(&local.files)?,
            None => Vec::new(),
        };
        let cloud_files = self.get_files_sync(&cloud_latest.files)?;
        let base_files = match self.latest_baseline_sync()? {
            Some(base) => self.get_files_sync(&base.files)?,
            None => Vec::new(),
        };
        let plan = merge_files(&base_files, &local_files, &cloud_files);

        self.apply_merge_changes_sync(&plan, &mut outcome)?;
        let merged = self.build_index(&options.memo, &plan.files)?;
        self.store.put_index(&merged)?;
        self.update_latest_sync(merged.id)?;
        self.save_workspace_state(&merged, &plan.files)?;
        outcome.resulting_id = Some(merged.id);
        outcome.upserts = plan.local_upserts.clone();
        outcome.removes = plan.local_removes.clone();
        outcome.conflicts = plan.conflicts.clone();
        outcome.conflict_details = plan.conflict_details.clone();
        outcome.history_paths = self.archive_history(&plan.history_files)?;

        if options.mode == SyncMode::DownloadOnly {
            self.update_latest_baseline_sync(cloud_latest.id)?;
        } else {
            self.upload_snapshot_locked(cloud, &merged)?;
            self.update_latest_baseline_sync(merged.id)?;
        }
        Ok(outcome)
    }

    fn sync_upload_locked(
        &self,
        cloud: &CloudRepo,
        local: &SnapshotIndex,
        options: &SyncOptions,
        cloud_id: Option<ObjectId>,
    ) -> Result<SyncOutcome> {
        let mut outcome = SyncOutcome {
            mode: options.mode,
            local_id: Some(local.id),
            cloud_id,
            resulting_id: Some(local.id),
            ..SyncOutcome::default()
        };
        let _ = options;
        self.upload_snapshot_locked(cloud, local)?;
        self.update_latest_baseline_sync(local.id)?;
        Ok(std::mem::take(&mut outcome))
    }

    fn download_snapshot_locked(
        &self,
        cloud: &CloudRepo,
        index: &SnapshotIndex,
        traffic: &mut TrafficStats,
    ) -> Result<()> {
        self.store.put_index(index)?;
        for file_id in &index.files {
            let file = block_on(cloud.read_file(*file_id))?;
            self.store.put_file(&file)?;
            traffic.download_file_count += 1;
            traffic.download_bytes += file.size;
            for chunk_id in &file.chunks {
                if self.store.contains(ObjectKind::Chunk, *chunk_id) {
                    continue;
                }
                let data = block_on(cloud.read_chunk(*chunk_id))?;
                self.store.put_chunk(*chunk_id, &data)?;
                traffic.download_chunk_count += 1;
                traffic.download_bytes += u64::try_from(data.len()).unwrap_or(u64::MAX);
            }
        }
        Ok(())
    }

    fn upload_snapshot_locked(&self, cloud: &CloudRepo, index: &SnapshotIndex) -> Result<()> {
        let files = self.get_files_sync(&index.files)?;
        for file in &files {
            for chunk_id in &file.chunks {
                if !block_on(cloud.contains_object(ObjectKind::Chunk, *chunk_id))? {
                    let data = self.store.get_chunk(*chunk_id)?;
                    block_on(cloud.write_chunk(*chunk_id, &data))?;
                }
            }
            block_on(cloud.write_file(file))?;
        }
        block_on(cloud.write_index(index))?;
        block_on(cloud.replace_ref(REF_LATEST, index.id))?;
        Ok(())
    }

    fn apply_merge_changes_sync(&self, plan: &MergePlan, outcome: &mut SyncOutcome) -> Result<()> {
        for file in &plan.local_upserts {
            let data = self.open_file_sync(file)?;
            let absolute = self.absolute_path(&file.path);
            atomic_write(&absolute, &data, None)?;
            crate::fsutil::set_modified(&absolute, file.updated_ms)?;
            crate::repo::file_state::mark_file_changed(&absolute);
            outcome.traffic.download_bytes += file.size;
        }
        for file in &plan.local_removes {
            let absolute = self.absolute_path(&file.path);
            match fs::remove_file(&absolute) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn build_index(&self, memo: &str, files: &[FileManifest]) -> Result<SnapshotIndex> {
        let mut ids = files
            .iter()
            .map(FileManifest::id)
            .collect::<Result<Vec<_>>>()?;
        ids.sort_unstable();
        ids.dedup();
        let size = files.iter().map(|file| file.size).sum();
        SnapshotIndex::new(
            memo,
            self.now_ms(),
            ids,
            size,
            self.device.clone(),
            self.store.key_check(),
        )
    }

    fn save_workspace_state(&self, index: &SnapshotIndex, files: &[FileManifest]) -> Result<()> {
        let mut state = FileState::new(index.id, self.data_path_string(), &self.device.id);
        for file in files {
            let absolute = self.absolute_path(&file.path);
            let metadata = match fs::symlink_metadata(&absolute) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
                continue;
            }
            state.remember(
                file.path.clone(),
                file.id()?,
                FileStamp::from_metadata(&absolute, &metadata),
            );
        }
        save_file_state(&self.layout.file_state_path(), &state)
    }

    fn archive_history(&self, files: &[FileManifest]) -> Result<Vec<RelPath>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let directory = self.history_path.join(format!("{}-sync", self.now_ms()));
        let mut paths = Vec::new();
        for file in files {
            let data = self.open_file_sync(file)?;
            let target = directory.join(file.path.to_relative_path());
            atomic_write(&target, &data, Some(0o600))?;
            paths.push(file.path.clone());
        }
        Ok(paths)
    }
}

#[derive(Default)]
struct MergePlan {
    files: Vec<FileManifest>,
    local_upserts: Vec<FileManifest>,
    local_removes: Vec<FileManifest>,
    conflicts: Vec<FileManifest>,
    conflict_details: Vec<ConflictDetail>,
    history_files: Vec<FileManifest>,
}

fn merge_files(
    base_files: &[Arc<FileManifest>],
    local_files: &[Arc<FileManifest>],
    cloud_files: &[Arc<FileManifest>],
) -> MergePlan {
    let base: BTreeMap<RelPath, Arc<FileManifest>> = base_files
        .iter()
        .map(|file| (file.path.clone(), Arc::clone(file)))
        .collect();
    let local: BTreeMap<RelPath, Arc<FileManifest>> = local_files
        .iter()
        .map(|file| (file.path.clone(), Arc::clone(file)))
        .collect();
    let cloud: BTreeMap<RelPath, Arc<FileManifest>> = cloud_files
        .iter()
        .map(|file| (file.path.clone(), Arc::clone(file)))
        .collect();
    let paths: BTreeSet<RelPath> = base
        .keys()
        .chain(local.keys())
        .chain(cloud.keys())
        .cloned()
        .collect();

    let mut plan = MergePlan::default();
    let mut history_keys = HashSet::new();
    for path in paths {
        let base_file = base.get(&path).map(AsRef::as_ref);
        let local_file = local.get(&path).map(AsRef::as_ref);
        let cloud_file = cloud.get(&path).map(AsRef::as_ref);
        let local_delta = classify_file_delta(base_file, local_file);
        let cloud_delta = classify_file_delta(base_file, cloud_file);

        let mut winner: Option<&FileManifest> = None;
        let mut loser: Option<&FileManifest> = None;
        let mut conflict_type = None;

        match (local_file, cloud_file) {
            (None, None) => {}
            (Some(local_file), None) => {
                if base_file.is_some() && local_delta.content_changed() {
                    winner = Some(local_file);
                    conflict_type = Some(ConflictType::LocalUpsertCloudRemove);
                } else if base_file.is_none() {
                    winner = Some(local_file);
                }
            }
            (None, Some(cloud_file)) => {
                if base_file.is_some() && cloud_delta.content_changed() {
                    winner = Some(cloud_file);
                    conflict_type = Some(ConflictType::LocalRemoveCloudUpsert);
                } else if base_file.is_none() {
                    winner = Some(cloud_file);
                }
            }
            (Some(local_file), Some(cloud_file)) => {
                if local_file.content_eq(cloud_file)
                    || (!local_delta.content_changed() && !cloud_delta.content_changed())
                {
                    winner = Some(if cloud_file.updated_ms > local_file.updated_ms {
                        cloud_file
                    } else {
                        local_file
                    });
                } else if !local_delta.content_changed() {
                    winner = Some(cloud_file);
                } else if !cloud_delta.content_changed() {
                    winner = Some(local_file);
                } else {
                    conflict_type = Some(ConflictType::LocalUpsertCloudUpsert);
                    if cloud_file.updated_ms > local_file.updated_ms {
                        winner = Some(cloud_file);
                        loser = Some(local_file);
                    } else {
                        winner = Some(local_file);
                        loser = Some(cloud_file);
                    }
                }
            }
        }

        // Never apply a cloud `.tmp` file over a local version.
        if path.file_name().ends_with(".tmp") {
            if let Some(cloud_file) = cloud_file {
                if winner.is_some_and(|file| {
                    file.content_eq(cloud_file) && file.updated_ms == cloud_file.updated_ms
                }) {
                    if let Some(local_file) = local_file {
                        winner = Some(local_file);
                        loser = Some(cloud_file);
                    } else {
                        winner = None;
                        conflict_type = None;
                    }
                }
            }
        }

        if let Some(winner) = winner {
            plan.files.push(winner.clone());
            let local_same = local_file.is_some_and(|local_file| {
                local_file.content_eq(winner)
                    && local_file.updated_ms == winner.updated_ms
                    && local_file.path == winner.path
            });
            if !local_same {
                plan.local_upserts.push(winner.clone());
            }
        } else if let Some(local_file) = local_file {
            plan.local_removes.push(local_file.clone());
        }

        if let Some(loser) = loser {
            plan.conflicts.push(loser.clone());
            if history_keys.insert(loser.path.clone()) {
                plan.history_files.push(loser.clone());
            }
        }

        if let Some(conflict_type) = conflict_type {
            let winner_side = if winner.is_some_and(|winner| {
                cloud_file.is_some_and(|cloud_file| {
                    cloud_file.content_eq(winner) && cloud_file.updated_ms == winner.updated_ms
                })
            }) {
                ConflictSide::Cloud
            } else {
                ConflictSide::Local
            };
            plan.conflict_details.push(ConflictDetail {
                path,
                conflict_type,
                base: base_file.cloned(),
                local: local_file.cloned(),
                cloud: cloud_file.cloned(),
                winner: winner_side,
            });
        }
    }
    plan.files.sort_by(|left, right| left.path.cmp(&right.path));
    plan.local_upserts
        .sort_by(|left, right| left.path.cmp(&right.path));
    plan.local_removes
        .sort_by(|left, right| left.path.cmp(&right.path));
    plan.conflicts
        .sort_by(|left, right| left.path.cmp(&right.path));
    plan
}

fn block_on<F, T>(future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|_| Error::Protocol("sync requires a Tokio runtime".to_owned()))?;
    handle.block_on(future)
}
