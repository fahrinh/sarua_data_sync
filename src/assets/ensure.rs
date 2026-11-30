//! Asset state configuration and materialization.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::assets::state::{AssetApply, AssetRecovery, AssetRuntime, AssetStateV1};
use crate::assets::{AssetDownloadOutcome, AssetPolicy, validate_asset_scope};
use crate::error::{Error, Result};
use crate::fsutil::{RelPath, atomic_write};
use crate::hash::{ObjectId, hash_chunk, random_recovery_id};
use crate::model::FileManifest;
use crate::repo::open::{RepoInner, block_on};

impl RepoInner {
    pub(crate) fn configure_asset_downloads_sync(
        &self,
        on_demand: bool,
        state_path: std::path::PathBuf,
        scope: String,
        policy: Option<Arc<dyn AssetPolicy>>,
    ) -> Result<()> {
        validate_asset_scope(&scope)?;
        let _guard = self.lock_exclusive()?;
        let policy = policy.unwrap_or_else(|| self.default_asset_policy());
        let mut runtime = AssetRuntime::new(state_path, scope.clone(), on_demand, policy);
        let marker_exists = self.layout.asset_marker_path().is_file();
        let state_exists = runtime.state_path.is_file();

        if marker_exists && !state_exists {
            return Err(Error::AssetState(format!(
                "asset marker exists but the state file is missing: {}",
                runtime.state_path.display()
            )));
        }

        let mut state = if state_exists {
            self.load_asset_state_unchecked(&runtime)?
        } else {
            AssetStateV1::new(scope.clone())
        };

        if state.scope != scope {
            if !state.can_change_scope() {
                return Err(Error::AssetState(
                    "cannot change asset scope while assets are deferred, pending, or unacknowledged"
                        .to_owned(),
                ));
            }
            if self.has_incomplete_snapshots_sync()? {
                return Err(Error::AssetState(
                    "cannot change asset scope while retained snapshots have incomplete chunks"
                        .to_owned(),
                ));
            }
            state = AssetStateV1::new(scope.clone());
        }

        runtime.on_demand = on_demand;
        state.version = 1;
        self.write_asset_marker(&scope)?;
        self.save_asset_state(&runtime, &state)?;
        self.replace_asset_runtime(Some(runtime));
        Ok(())
    }

    pub(crate) fn deferred_assets_sync(&self) -> Result<Vec<FileManifest>> {
        let Some(runtime) = self.asset_runtime() else {
            return Ok(Vec::new());
        };
        let state = self.load_asset_state(&runtime)?;
        Ok(state.deferred.into_values().collect())
    }

    pub(crate) fn ensure_assets_sync(
        &self,
        paths: Option<Vec<RelPath>>,
    ) -> Result<AssetDownloadOutcome> {
        let _guard = self.lock_exclusive()?;
        let runtime = self.require_asset_runtime()?;
        let mut state = self.load_asset_state(&runtime)?;
        if state.pending.is_some() {
            return Err(Error::AssetApplyPending);
        }

        let latest = self.latest_sync()?;
        let latest_files = match &latest {
            Some(index) => self.get_files_sync(&index.files)?,
            None => Vec::new(),
        };
        let latest_by_path: BTreeMap<RelPath, FileManifest> = latest_files
            .iter()
            .map(|file| (file.path.clone(), file.as_ref().clone()))
            .collect();

        let targets: Vec<FileManifest> = match paths {
            Some(paths) => {
                let mut targets = Vec::with_capacity(paths.len());
                for path in paths {
                    let file = state
                        .deferred
                        .get(&path)
                        .cloned()
                        .or_else(|| latest_by_path.get(&path).cloned())
                        .ok_or_else(|| Error::AssetNotDownloaded(path.as_str().to_owned()))?;
                    targets.push(file);
                }
                targets
            }
            None => state.deferred.values().cloned().collect(),
        };
        if targets.is_empty() {
            return Ok(AssetDownloadOutcome::default());
        }

        let mut outcome = AssetDownloadOutcome::default();
        for file in &targets {
            self.ensure_file_chunks_inner(file, &mut outcome)?;
        }

        let before: BTreeMap<RelPath, FileManifest> = targets
            .iter()
            .filter_map(|file| {
                latest_by_path
                    .get(&file.path)
                    .map(|current| (file.path.clone(), current.clone()))
            })
            .collect();
        let index = latest.clone().ok_or_else(|| {
            Error::AssetState("cannot materialize assets without a latest snapshot".to_owned())
        })?;
        state.pending = Some(AssetApply {
            source: None,
            index: index.as_ref().clone(),
            base: self
                .latest_baseline_sync()?
                .map(|base| base.as_ref().clone()),
            deferred: state.deferred.clone(),
            upserts: targets.clone(),
            removes: Vec::new(),
            before,
        });
        self.save_asset_state(&runtime, &state)?;

        for file in &targets {
            let data = self.open_file_sync(file)?;
            let absolute = self.absolute_path(&file.path);
            atomic_write(&absolute, &data, None)?;
            crate::fsutil::set_modified(&absolute, file.updated_ms)?;
            crate::repo::file_state::mark_file_changed(&absolute);
        }

        let recovery_id = random_recovery_id()?;
        state.pending = None;
        for file in &targets {
            state.deferred.remove(&file.path);
        }
        let recovery_files = targets.clone();
        state.recovery = Some(AssetRecovery {
            id: recovery_id.clone(),
            files: recovery_files.clone(),
        });
        self.save_asset_state(&runtime, &state)?;
        outcome.recovery_id = Some(recovery_id);
        outcome.files = recovery_files;
        Ok(outcome)
    }

    pub(crate) fn ensure_file_chunks_sync(&self, file: &FileManifest) -> Result<u64> {
        file.validate()?;
        let mut outcome = AssetDownloadOutcome::default();
        self.ensure_file_chunks_inner(file, &mut outcome)?;
        Ok(outcome.downloaded_chunks)
    }

    pub(crate) fn ensure_all_snapshot_chunks_sync(&self) -> Result<AssetDownloadOutcome> {
        let mut outcome = AssetDownloadOutcome::default();
        let mut seen = BTreeSet::new();
        for index_id in self
            .store
            .list_ids(crate::store::codec::ObjectKind::Index)?
        {
            let index = self.store.get_index(index_id)?;
            for file in self.get_files_sync(&index.files)? {
                for chunk in &file.chunks {
                    if !seen.insert(*chunk) {
                        continue;
                    }
                    if self.download_chunk(*chunk, &mut outcome)? {
                        outcome.downloaded_chunks += 1;
                    }
                }
            }
        }
        Ok(outcome)
    }

    pub(crate) fn has_incomplete_snapshots_sync(&self) -> Result<bool> {
        for index_id in self
            .store
            .list_ids(crate::store::codec::ObjectKind::Index)?
        {
            let index = self.store.get_index(index_id)?;
            for file in self.get_files_sync(&index.files)? {
                for chunk in &file.chunks {
                    if self.store.get_chunk(*chunk).is_err() {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn clear_asset_download_state_sync(&self) -> Result<()> {
        let _guard = self.lock_exclusive()?;
        let Some(runtime) = self.asset_runtime() else {
            return Ok(());
        };
        let state = self.load_asset_state(&runtime)?;
        if !state.deferred.is_empty() {
            return Err(Error::AssetState(
                "cannot clear asset state while assets are deferred".to_owned(),
            ));
        }
        if state.pending.is_some() {
            return Err(Error::AssetApplyPending);
        }
        if state.recovery.is_some() {
            return Err(Error::AssetState(
                "cannot clear asset state while recovery changes are unacknowledged".to_owned(),
            ));
        }
        if self.has_incomplete_snapshots_sync()? {
            return Err(Error::AssetState(
                "cannot clear asset state while retained snapshots have incomplete chunks"
                    .to_owned(),
            ));
        }
        crate::assets::state::remove_if_exists(&runtime.state_path)?;
        crate::assets::state::remove_if_exists(&runtime.lock_path())?;
        self.remove_asset_marker()?;
        self.replace_asset_runtime(None);
        Ok(())
    }

    pub(crate) fn require_asset_runtime(&self) -> Result<AssetRuntime> {
        self.asset_runtime().ok_or_else(|| {
            Error::AssetState("on-demand asset downloads are not configured".to_owned())
        })
    }

    fn ensure_file_chunks_inner(
        &self,
        file: &FileManifest,
        outcome: &mut AssetDownloadOutcome,
    ) -> Result<()> {
        for chunk in &file.chunks {
            if self.download_chunk(*chunk, outcome)? {
                outcome.downloaded_chunks += 1;
            }
        }
        Ok(())
    }

    /// Returns true when the chunk was downloaded rather than already present.
    fn download_chunk(&self, id: ObjectId, outcome: &mut AssetDownloadOutcome) -> Result<bool> {
        match self.store.get_chunk(id) {
            Ok(_) => return Ok(false),
            Err(Error::NotFoundObject(_)) => {}
            Err(error) => return Err(error),
        }

        if let Some(source) = self.object_source() {
            match block_on(source.chunk(id)) {
                Ok(data) if hash_chunk(&data) == id => {
                    let bytes = u64::try_from(data.len()).unwrap_or(u64::MAX);
                    self.store.put_chunk(id, &data)?;
                    outcome.downloaded_bytes += bytes;
                    return Ok(true);
                }
                Ok(_) => {}
                Err(_) => {}
            }
        }

        if let Some(cloud) = &self.cloud {
            let data = block_on(cloud.read_chunk(id))?;
            let bytes = u64::try_from(data.len()).unwrap_or(u64::MAX);
            self.store.put_chunk(id, &data)?;
            outcome.downloaded_bytes += bytes;
            return Ok(true);
        }

        Err(Error::AssetNotDownloaded(format!(
            "chunk {id} is not available locally, from a peer, or from the cloud"
        )))
    }
}
