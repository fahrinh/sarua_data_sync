//! Two-way and one-way synchronization over a cloud repository.

pub mod cloud_lock;
pub mod cloud_ops;
pub mod cloud_repo;
pub mod source;
pub mod source_binding;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::sync::Arc;

use crate::assets::state::{AssetRuntime, AssetStateV1};
use crate::chunker::{ChunkerConfig, chunk_bytes};
use crate::error::{Error, Result};
use crate::events::TrafficStats;
use crate::fsutil::{RelPath, atomic_write};
use crate::hash::ObjectId;
pub use crate::hooks::SyncHooks;
use crate::hooks::{ConflictContext, MergeContent, MergeContext};
use crate::model::{
    ConflictDetail, ConflictSide, ConflictType, FileManifest, SnapshotIndex, SyncPreview,
    classify_file_delta,
};
use crate::repo::IndexOptions;
use crate::repo::file_state::{FileStamp, FileState, save_file_state};
use crate::repo::open::{RepoInner, block_on};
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
    /// Runs a two-way or one-way sync with application hooks.
    pub async fn sync_with_hooks(
        &self,
        options: SyncOptions,
        hooks: SyncHooks,
    ) -> Result<SyncOutcome> {
        self.run(move |inner| inner.sync_sync(&options, &hooks, None))
            .await
    }

    /// Runs a two-way or one-way sync.
    pub async fn sync(&self, options: SyncOptions) -> Result<SyncOutcome> {
        self.sync_with_hooks(options, SyncHooks::default()).await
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

    /// Computes a side-effect-free sync preview.
    pub async fn preview_sync(&self) -> Result<crate::model::SyncPreview> {
        self.run(RepoInner::preview_sync_sync).await
    }
}

impl RepoInner {
    pub(crate) fn preview_sync_sync(&self) -> Result<SyncPreview> {
        let cloud = self.require_cloud()?;
        let local = self.latest_sync()?;
        let cloud_latest = block_on(cloud.latest())?;
        let local_files = match &local {
            Some(index) => self.get_files_sync(&index.files)?,
            None => Vec::new(),
        };
        let cloud_files = match &cloud_latest {
            Some(index) => self.get_files_sync(&index.files)?,
            None => Vec::new(),
        };
        let base_files = match self.latest_baseline_sync()? {
            Some(base) => self.get_files_sync(&base.files)?,
            None => Vec::new(),
        };
        let plan = finalize_decisions(classify_decisions(&base_files, &local_files, &cloud_files));
        let cloud_by_path: BTreeMap<RelPath, &FileManifest> = cloud_files
            .iter()
            .map(|file| (file.path.clone(), file.as_ref()))
            .collect();
        let upload_files = plan
            .files
            .iter()
            .filter(|file| {
                !cloud_by_path.get(&file.path).is_some_and(|cloud_file| {
                    cloud_file.content_eq(file) && cloud_file.updated_ms == file.updated_ms
                })
            })
            .count();
        Ok(SyncPreview {
            local_id: local.as_ref().map(|index| index.id),
            local_files: local_files.len(),
            upload_files,
            overwrite_files: plan.local_upserts.len(),
            remove_files: plan.local_removes.len(),
        })
    }

    pub(crate) fn sync_sync(
        &self,
        options: &SyncOptions,
        hooks: &SyncHooks,
        requested_source: Option<&str>,
    ) -> Result<SyncOutcome> {
        let _guard = self.lock_exclusive()?;
        if options.mode == SyncMode::DownloadOnly {
            self.check_download_guard(requested_source)?;
        }
        let cloud = self.cloud.clone().ok_or_else(|| {
            Error::Protocol("sync requires a configured cloud backend".to_owned())
        })?;
        block_on(cloud.ensure_repo())?;

        let local = self.latest_sync()?;
        let local_id = local.as_ref().map(|index| index.id);
        let asset = self.load_sync_asset_state()?;
        let deferred: BTreeSet<RelPath> = asset
            .as_ref()
            .map(|(_, state)| state.deferred.keys().cloned().collect())
            .unwrap_or_default();
        let mut sync_assets = SyncAssetState {
            deferred,
            asset,
            dirty: false,
        };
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
                SyncMode::TwoWay | SyncMode::DownloadOnly => self.sync_locked(
                    &cloud,
                    local,
                    cloud_latest,
                    SyncRun { options, hooks },
                    cloud_id,
                    &mut sync_assets,
                ),
            }
        })();

        let release = block_on(cloud.release_lock(&lock));
        match (operation, release) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(mut outcome), Ok(())) => {
                if options.mode == SyncMode::DownloadOnly {
                    self.refresh_sync_source_baseline()?;
                }
                if outcome.local_id.is_none() {
                    outcome.local_id = local_id;
                }
                Ok(outcome)
            }
        }
    }

    pub(crate) fn load_sync_asset_state(&self) -> Result<Option<(AssetRuntime, AssetStateV1)>> {
        let Some(runtime) = self.asset_runtime() else {
            return Ok(None);
        };
        let state = self.load_asset_state(&runtime)?;
        if state.pending.is_some() {
            return Err(Error::AssetApplyPending);
        }
        Ok(Some((runtime, state)))
    }

    fn sync_locked(
        &self,
        cloud: &CloudRepo,
        local: Option<Arc<SnapshotIndex>>,
        cloud_latest: Option<Arc<SnapshotIndex>>,
        run: SyncRun<'_>,
        cloud_id: Option<ObjectId>,
        assets: &mut SyncAssetState,
    ) -> Result<SyncOutcome> {
        let SyncRun { options, hooks } = run;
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
            if options.mode == SyncMode::DownloadOnly {
                outcome.local_id = Some(local.id);
                outcome.resulting_id = Some(local.id);
                return Ok(outcome);
            }
            self.upload_snapshot_locked(cloud, &local, &assets.deferred)?;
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

        self.download_snapshot_locked(
            cloud,
            &cloud_latest,
            &mut outcome.traffic,
            &mut assets.deferred,
            &mut assets.asset,
            &mut assets.dirty,
        )?;

        let local_files = match &local {
            Some(local) => self.get_files_sync(&local.files)?,
            None => Vec::new(),
        };
        let cloud_files = self.get_files_sync(&cloud_latest.files)?;
        let base_files = match self.latest_baseline_sync()? {
            Some(base) => self.get_files_sync(&base.files)?,
            None => Vec::new(),
        };
        let plan = finalize_decisions(self.apply_sync_hooks(
            classify_decisions(&base_files, &local_files, &cloud_files),
            hooks,
        )?);

        self.apply_merge_changes_sync(&plan, &mut outcome, &assets.deferred)?;
        let merged = self.build_index(&options.memo, &plan.files)?;
        self.store.put_index(&merged)?;
        self.update_latest_sync(merged.id)?;
        self.save_workspace_state(&merged, &plan.files)?;
        outcome.resulting_id = Some(merged.id);
        outcome.upserts = plan
            .local_upserts
            .iter()
            .filter(|file| !assets.deferred.contains(&file.path))
            .cloned()
            .collect();
        outcome.removes = plan
            .local_removes
            .iter()
            .filter(|file| !assets.deferred.contains(&file.path))
            .cloned()
            .collect();
        outcome.conflicts = plan.conflicts.clone();
        outcome.conflict_details = plan.conflict_details.clone();
        outcome.history_paths = self.archive_history(&plan.history_files, &assets.deferred)?;

        if let Some((runtime, state)) = &mut assets.asset {
            let merged_by_path: BTreeMap<&RelPath, &FileManifest> =
                plan.files.iter().map(|file| (&file.path, file)).collect();
            let mut changed = assets.dirty;
            let deferred_paths: Vec<RelPath> = state.deferred.keys().cloned().collect();
            for path in deferred_paths {
                match merged_by_path.get(&path) {
                    Some(file) => {
                        let file = (*file).clone();
                        if state.deferred.get(&path) != Some(&file) {
                            state.deferred.insert(path, file);
                            changed = true;
                        }
                    }
                    None => {
                        state.deferred.remove(&path);
                        changed = true;
                    }
                }
            }
            if changed {
                self.save_asset_state(runtime, state)?;
            }
        }

        if options.mode == SyncMode::DownloadOnly {
            self.update_latest_baseline_sync(cloud_latest.id)?;
        } else {
            self.upload_snapshot_locked(cloud, &merged, &assets.deferred)?;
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
        let deferred = self
            .load_sync_asset_state()?
            .map(|(_, state)| state.deferred.keys().cloned().collect())
            .unwrap_or_default();
        self.upload_snapshot_locked(cloud, local, &deferred)?;
        self.update_latest_baseline_sync(local.id)?;
        Ok(std::mem::take(&mut outcome))
    }

    pub(crate) fn download_snapshot_locked(
        &self,
        _cloud: &CloudRepo,
        index: &SnapshotIndex,
        traffic: &mut TrafficStats,
        deferred: &mut BTreeSet<RelPath>,
        asset: &mut Option<(AssetRuntime, AssetStateV1)>,
        asset_dirty: &mut bool,
    ) -> Result<()> {
        self.store.put_index(index)?;
        for file_id in &index.files {
            let file = self.fetch_file(file_id, traffic)?;
            self.store.put_file(&file)?;
            traffic.download_file_count += 1;
            traffic.download_bytes += file.size;

            if !deferred.contains(&file.path) {
                if let Some((runtime, state)) = asset {
                    if runtime.on_demand && runtime.policy.is_asset_path(&file.path) {
                        let absolute = self.absolute_path(&file.path);
                        let local_meta =
                            fs::symlink_metadata(&absolute).ok().and_then(|metadata| {
                                crate::fsutil::FsMeta::from_metadata(&metadata).ok()
                            });
                        if runtime
                            .policy
                            .should_defer(&file.path, &file, local_meta.as_ref())
                        {
                            state
                                .deferred
                                .insert(file.path.clone(), file.as_ref().clone());
                            deferred.insert(file.path.clone());
                            *asset_dirty = true;
                        }
                    }
                }
            }

            if deferred.contains(&file.path) {
                continue;
            }
            for chunk_id in &file.chunks {
                if self.store.contains(ObjectKind::Chunk, *chunk_id) {
                    continue;
                }
                let data = self.fetch_chunk(*chunk_id, traffic)?;
                self.store.put_chunk(*chunk_id, &data)?;
                traffic.download_chunk_count += 1;
                traffic.download_bytes += u64::try_from(data.len()).unwrap_or(u64::MAX);
            }
        }
        Ok(())
    }

    fn fetch_file(&self, id: &ObjectId, traffic: &mut TrafficStats) -> Result<Arc<FileManifest>> {
        if let Some(source) = self.object_source() {
            match block_on(source.file(*id)) {
                Ok(file) => {
                    file.validate()?;
                    if file.id()? == *id {
                        traffic.peer_download_file_count += 1;
                        return Ok(file);
                    }
                }
                Err(_) => {
                    traffic.peer_fallback_count += 1;
                }
            }
        }
        let cloud = self.cloud.as_ref().ok_or_else(|| {
            Error::Protocol("sync requires a configured cloud backend".to_owned())
        })?;
        block_on(cloud.read_file(*id))
    }

    fn fetch_chunk(&self, id: ObjectId, traffic: &mut TrafficStats) -> Result<Vec<u8>> {
        if let Some(source) = self.object_source() {
            match block_on(source.chunk(id)) {
                Ok(data) => {
                    if crate::hash::hash_chunk(&data) == id {
                        traffic.peer_download_chunk_count += 1;
                        traffic.peer_download_bytes +=
                            u64::try_from(data.len()).unwrap_or(u64::MAX);
                        return Ok(data);
                    }
                }
                Err(_) => {
                    traffic.peer_fallback_count += 1;
                }
            }
        }
        let cloud = self.cloud.as_ref().ok_or_else(|| {
            Error::Protocol("sync requires a configured cloud backend".to_owned())
        })?;
        block_on(cloud.read_chunk(id))
    }

    fn upload_snapshot_locked(
        &self,
        cloud: &CloudRepo,
        index: &SnapshotIndex,
        deferred: &BTreeSet<RelPath>,
    ) -> Result<()> {
        let files = self.get_files_sync(&index.files)?;
        for file in &files {
            for chunk_id in &file.chunks {
                if block_on(cloud.contains_object(ObjectKind::Chunk, *chunk_id))? {
                    continue;
                }
                let data = match self.store.get_chunk(*chunk_id) {
                    Ok(data) => data,
                    Err(Error::NotFoundObject(_)) if deferred.contains(&file.path) => {
                        return Err(Error::AssetNotDownloaded(format!(
                            "deferred asset {} has chunks that are missing in the cloud",
                            file.path.as_str()
                        )));
                    }
                    Err(error) => return Err(error),
                };
                block_on(cloud.write_chunk(*chunk_id, &data))?;
            }
            block_on(cloud.write_file(file))?;
        }
        verify_cloud_objects(cloud, &files)?;
        block_on(cloud.write_index(index))?;
        verify_cloud_index(cloud, index)?;
        block_on(cloud.replace_ref(REF_LATEST, index.id))?;
        if let Some(source) = self.object_source() {
            let _ = block_on(source.notify_commit());
        }
        Ok(())
    }

    fn apply_merge_changes_sync(
        &self,
        plan: &MergePlan,
        outcome: &mut SyncOutcome,
        deferred: &BTreeSet<RelPath>,
    ) -> Result<()> {
        for file in &plan.local_upserts {
            if deferred.contains(&file.path) {
                continue;
            }
            let data = self.open_file_sync(file)?;
            let absolute = self.absolute_path(&file.path);
            atomic_write(&absolute, &data, None)?;
            crate::fsutil::set_modified(&absolute, file.updated_ms)?;
            crate::repo::file_state::mark_file_changed(&absolute);
            outcome.traffic.download_bytes += file.size;
        }
        for file in &plan.local_removes {
            if deferred.contains(&file.path) {
                continue;
            }
            let absolute = self.absolute_path(&file.path);
            match fs::remove_file(&absolute) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn apply_sync_hooks(
        &self,
        mut decisions: Vec<PathDecision>,
        hooks: &SyncHooks,
    ) -> Result<Vec<PathDecision>> {
        if hooks.content_merger.is_none() && hooks.conflict_resolver.is_none() {
            return Ok(decisions);
        }
        for decision in &mut decisions {
            if decision.conflict_type != Some(ConflictType::LocalUpsertCloudUpsert)
                || decision.path.file_name().ends_with(".tmp")
            {
                continue;
            }
            let Some(policy) = self.app_policy.as_ref() else {
                continue;
            };
            if !policy.allow_structured_merge(&decision.path) {
                continue;
            }
            let Some(merger) = hooks.content_merger.as_ref() else {
                continue;
            };
            let (Some(local), Some(cloud)) = (decision.local.clone(), decision.cloud.clone())
            else {
                continue;
            };
            let local_content = match self.open_file_sync(&local) {
                Ok(data) => data,
                Err(Error::NotFoundObject(_)) => continue,
                Err(error) => return Err(error),
            };
            let cloud_content = match self.open_file_sync(&cloud) {
                Ok(data) => data,
                Err(Error::NotFoundObject(_)) => continue,
                Err(error) => return Err(error),
            };
            let context = MergeContext {
                path: &decision.path,
                base: decision.base.as_ref(),
                local: &local,
                cloud: &cloud,
                local_content: &local_content,
                cloud_content: &cloud_content,
            };
            match block_on(merger.merge(&context)) {
                Ok(MergeContent::Merged(bytes)) => {
                    let winner = if bytes == local_content {
                        local
                    } else if bytes == cloud_content {
                        cloud
                    } else {
                        self.persist_merged_content(&decision.path, &bytes)?
                    };
                    decision.winner = Some(winner);
                    decision.loser = None;
                    decision.conflict_type = None;
                }
                Ok(MergeContent::Conflict) | Err(_) => {}
            }
        }

        for decision in &mut decisions {
            if decision.conflict_type.is_none() || decision.path.file_name().ends_with(".tmp") {
                continue;
            }
            let Some(resolver) = hooks.conflict_resolver.as_ref() else {
                continue;
            };
            let conflict_type = decision.conflict_type.expect("conflict type checked above");
            let context = ConflictContext {
                path: &decision.path,
                conflict_type,
                base: decision.base.as_ref(),
                local: decision.local.as_ref(),
                cloud: decision.cloud.as_ref(),
            };
            let resolution = block_on(resolver.resolve(&context))?;
            let (winner, loser) = match resolution.winner {
                ConflictSide::Local => (decision.local.clone(), decision.cloud.clone()),
                ConflictSide::Cloud => (decision.cloud.clone(), decision.local.clone()),
            };
            decision.winner = winner;
            decision.loser = loser;
            decision.winner_side = resolution.winner;
            decision.archive_loser = resolution.archive_loser;
            decision.reason = resolution.reason;
        }

        Ok(decisions)
    }

    fn persist_merged_content(&self, path: &RelPath, data: &[u8]) -> Result<FileManifest> {
        let mut chunks = Vec::new();
        for chunk in chunk_bytes(data, ChunkerConfig::default())? {
            chunks.push(self.store.put_chunk_data(&chunk.data)?);
        }
        let manifest = FileManifest::new(
            path.clone(),
            u64::try_from(data.len()).unwrap_or(u64::MAX),
            self.now_ms(),
            chunks,
        )?;
        self.store.put_file(&manifest)?;
        Ok(manifest)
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

    fn archive_history(
        &self,
        files: &[FileManifest],
        deferred: &BTreeSet<RelPath>,
    ) -> Result<Vec<RelPath>> {
        if files.is_empty() {
            return Ok(Vec::new());
        }
        let directory = self.history_path.join(format!("{}-sync", self.now_ms()));
        let mut paths = Vec::new();
        for file in files {
            let data = match self.open_file_sync(file) {
                Ok(data) => data,
                Err(Error::NotFoundObject(_)) if deferred.contains(&file.path) => {
                    // A deferred losing version has no local chunks. It remains
                    // recoverable from the cloud snapshot instead.
                    continue;
                }
                Err(error) => return Err(error),
            };
            let target = directory.join(file.path.to_relative_path());
            atomic_write(&target, &data, Some(0o600))?;
            paths.push(file.path.clone());
        }
        Ok(paths)
    }
}

struct SyncRun<'a> {
    options: &'a SyncOptions,
    hooks: &'a SyncHooks,
}

fn verify_cloud_objects(cloud: &CloudRepo, files: &[Arc<FileManifest>]) -> Result<()> {
    for file in files {
        let file_id = file.id()?;
        if !block_on(cloud.contains_object(ObjectKind::File, file_id))? {
            return Err(Error::RepoFatal(format!(
                "cloud file manifest {file_id} missing after upload"
            )));
        }
        for chunk in &file.chunks {
            if !block_on(cloud.contains_object(ObjectKind::Chunk, *chunk))? {
                return Err(Error::RepoFatal(format!(
                    "cloud chunk {chunk} missing after upload"
                )));
            }
        }
    }
    Ok(())
}

fn verify_cloud_index(cloud: &CloudRepo, index: &SnapshotIndex) -> Result<()> {
    let readback = block_on(cloud.read_index(index.id))?;
    if readback.id != index.id {
        return Err(Error::RepoFatal(format!(
            "cloud index {} failed read-back verification",
            index.id
        )));
    }
    Ok(())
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

struct PathDecision {
    path: RelPath,
    base: Option<FileManifest>,
    local: Option<FileManifest>,
    cloud: Option<FileManifest>,
    winner: Option<FileManifest>,
    loser: Option<FileManifest>,
    /// Version archived to history without becoming a conflict copy.
    history_only: Option<FileManifest>,
    winner_side: ConflictSide,
    conflict_type: Option<ConflictType>,
    archive_loser: bool,
    reason: Option<String>,
}

struct SyncAssetState {
    deferred: BTreeSet<RelPath>,
    asset: Option<(AssetRuntime, AssetStateV1)>,
    dirty: bool,
}

/// Tolerated clock skew between devices, in milliseconds. When the side
/// that content-changed is older than the unchanged side by more than this,
/// merge treats the older timestamp as skewed and keeps the unchanged side,
/// archiving the changed version to history (PLAN 7.2 rule 3).
const CLOCK_SKEW_TOLERANCE_MS: i64 = 7 * 60 * 1000;

fn classify_decisions(
    base_files: &[Arc<FileManifest>],
    local_files: &[Arc<FileManifest>],
    cloud_files: &[Arc<FileManifest>],
) -> Vec<PathDecision> {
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

    let mut decisions = Vec::new();
    for path in paths {
        let base_file = base.get(&path).map(AsRef::as_ref);
        let local_file = local.get(&path).map(AsRef::as_ref);
        let cloud_file = cloud.get(&path).map(AsRef::as_ref);
        let local_delta = classify_file_delta(base_file, local_file);
        let cloud_delta = classify_file_delta(base_file, cloud_file);
        let mut decision = PathDecision {
            path: path.clone(),
            base: base_file.cloned(),
            local: local_file.cloned(),
            cloud: cloud_file.cloned(),
            winner: None,
            loser: None,
            history_only: None,
            winner_side: ConflictSide::Local,
            conflict_type: None,
            archive_loser: true,
            reason: None,
        };

        match (local_file, cloud_file) {
            (None, None) => {}
            (Some(local_file), None) => {
                if base_file.is_some() && local_delta.content_changed() {
                    decision.winner = Some(local_file.clone());
                    decision.conflict_type = Some(ConflictType::LocalUpsertCloudRemove);
                } else if base_file.is_none() {
                    decision.winner = Some(local_file.clone());
                }
            }
            (None, Some(cloud_file)) => {
                if base_file.is_some() && cloud_delta.content_changed() {
                    decision.winner = Some(cloud_file.clone());
                    decision.winner_side = ConflictSide::Cloud;
                    decision.conflict_type = Some(ConflictType::LocalRemoveCloudUpsert);
                } else if base_file.is_none() {
                    decision.winner = Some(cloud_file.clone());
                    decision.winner_side = ConflictSide::Cloud;
                }
            }
            (Some(local_file), Some(cloud_file)) => {
                if local_file.content_eq(cloud_file)
                    || (!local_delta.content_changed() && !cloud_delta.content_changed())
                {
                    if cloud_file.updated_ms > local_file.updated_ms {
                        decision.winner = Some(cloud_file.clone());
                        decision.winner_side = ConflictSide::Cloud;
                    } else {
                        decision.winner = Some(local_file.clone());
                    }
                } else if !local_delta.content_changed() {
                    // Rule 3: only the cloud side changed, so it wins unless
                    // its timestamp is older than the local side by more than
                    // the tolerated clock skew.
                    if cloud_file
                        .updated_ms
                        .saturating_add(CLOCK_SKEW_TOLERANCE_MS)
                        < local_file.updated_ms
                    {
                        decision.winner = Some(local_file.clone());
                        decision.history_only = Some(cloud_file.clone());
                    } else {
                        decision.winner = Some(cloud_file.clone());
                        decision.winner_side = ConflictSide::Cloud;
                    }
                } else if !cloud_delta.content_changed() {
                    // Rule 3 mirrored: only the local side changed, so it wins
                    // unless it is older than the cloud side by more than the
                    // tolerated clock skew.
                    if local_file
                        .updated_ms
                        .saturating_add(CLOCK_SKEW_TOLERANCE_MS)
                        < cloud_file.updated_ms
                    {
                        decision.winner = Some(cloud_file.clone());
                        decision.winner_side = ConflictSide::Cloud;
                        decision.history_only = Some(local_file.clone());
                    } else {
                        decision.winner = Some(local_file.clone());
                    }
                } else {
                    decision.conflict_type = Some(ConflictType::LocalUpsertCloudUpsert);
                    if cloud_file.updated_ms > local_file.updated_ms {
                        decision.winner = Some(cloud_file.clone());
                        decision.winner_side = ConflictSide::Cloud;
                        decision.loser = Some(local_file.clone());
                    } else {
                        decision.winner = Some(local_file.clone());
                        decision.loser = Some(cloud_file.clone());
                    }
                }
            }
        }

        // Never apply a cloud `.tmp` file over a local version.
        if path.file_name().ends_with(".tmp") {
            if let Some(cloud_file) = cloud_file {
                if decision.winner.as_ref().is_some_and(|file| {
                    file.content_eq(cloud_file) && file.updated_ms == cloud_file.updated_ms
                }) {
                    if let Some(local_file) = local_file {
                        decision.winner = Some(local_file.clone());
                        decision.winner_side = ConflictSide::Local;
                        decision.loser = Some(cloud_file.clone());
                    } else {
                        decision.winner = None;
                        decision.conflict_type = None;
                    }
                }
            }
        }

        decisions.push(decision);
    }
    decisions
}

fn finalize_decisions(decisions: Vec<PathDecision>) -> MergePlan {
    let mut plan = MergePlan::default();
    let mut history_keys = HashSet::new();
    for decision in decisions {
        if let Some(winner) = &decision.winner {
            plan.files.push(winner.clone());
            let local_same = decision.local.as_ref().is_some_and(|local_file| {
                local_file.content_eq(winner)
                    && local_file.updated_ms == winner.updated_ms
                    && local_file.path == winner.path
            });
            if !local_same {
                plan.local_upserts.push(winner.clone());
            }
        } else if let Some(local_file) = &decision.local {
            plan.local_removes.push(local_file.clone());
        }

        if decision.archive_loser {
            if let Some(loser) = &decision.loser {
                plan.conflicts.push(loser.clone());
                if history_keys.insert(loser.path.clone()) {
                    plan.history_files.push(loser.clone());
                }
            }
        }

        if let Some(history_only) = &decision.history_only {
            if history_keys.insert(history_only.path.clone()) {
                plan.history_files.push(history_only.clone());
            }
        }

        if let Some(conflict_type) = decision.conflict_type {
            plan.conflict_details.push(ConflictDetail {
                path: decision.path,
                conflict_type,
                base: decision.base,
                local: decision.local,
                cloud: decision.cloud,
                winner: decision.winner_side,
                reason: decision.reason,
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
