//! On-demand assets: policy, encrypted state, materialization, and recovery.
//!
//! Asset mode lets a host keep large files as logical snapshot entries without
//! storing their chunks locally. The state file is supplied by the caller and
//! encrypted with the repository key. A marker file in the repository detects a
//! missing state file instead of silently treating every asset as downloaded.

pub mod ensure;
pub mod policy;
pub mod recovery;
pub mod state;

use std::path::PathBuf;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::fsutil::RelPath;
use crate::model::FileManifest;
use crate::repo::Repository;
use crate::sync::source::ObjectSource;

pub use policy::{AssetPolicy, NoopAssetPolicy};
pub use state::{AssetApply, AssetRecovery, AssetStateV1};

/// Result of an asset materialization operation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AssetDownloadOutcome {
    /// Recovery batch ID, when files were materialized.
    pub recovery_id: Option<String>,
    /// Files materialized by this operation.
    pub files: Vec<FileManifest>,
    /// Chunks downloaded from a peer or cloud.
    pub downloaded_chunks: u64,
    /// Bytes downloaded from a peer or cloud.
    pub downloaded_bytes: u64,
}

pub(crate) fn validate_asset_scope(scope: &str) -> Result<()> {
    if scope.is_empty() || scope.len() > 4096 {
        return Err(Error::AssetState(
            "asset scope must be between 1 and 4096 characters".to_owned(),
        ));
    }
    if scope.chars().any(char::is_control) {
        return Err(Error::AssetState(
            "asset scope contains a control character".to_owned(),
        ));
    }
    Ok(())
}

impl Repository {
    /// Enables on-demand asset mode and binds it to a state file and scope.
    ///
    /// `on_demand` records whether new assets should be deferred by policy.
    /// The state file is created if missing and encrypted with the repo key.
    pub async fn configure_asset_downloads(
        &self,
        on_demand: bool,
        state_path: impl Into<PathBuf>,
        scope: impl Into<String>,
    ) -> Result<()> {
        self.configure_asset_downloads_with_policy(on_demand, state_path, scope, None)
            .await
    }

    /// Like [`Repository::configure_asset_downloads`] with an explicit policy.
    pub async fn configure_asset_downloads_with_policy(
        &self,
        on_demand: bool,
        state_path: impl Into<PathBuf>,
        scope: impl Into<String>,
        policy: Option<Arc<dyn AssetPolicy>>,
    ) -> Result<()> {
        let state_path = state_path.into();
        let scope = scope.into();
        self.run(move |inner| {
            inner.configure_asset_downloads_sync(on_demand, state_path, scope, policy)
        })
        .await
    }

    /// Returns logical asset versions that are not materialized locally.
    pub async fn deferred_assets(&self) -> Result<Vec<FileManifest>> {
        self.run(crate::repo::open::RepoInner::deferred_assets_sync)
            .await
    }

    /// Downloads and materializes one asset from the latest snapshot.
    pub async fn ensure_asset(&self, path: impl AsRef<str>) -> Result<AssetDownloadOutcome> {
        let path = RelPath::parse(path.as_ref())?;
        self.run(move |inner| inner.ensure_assets_sync(Some(vec![path])))
            .await
    }

    /// Materializes every deferred asset.
    pub async fn ensure_all_assets(&self) -> Result<AssetDownloadOutcome> {
        self.run(|inner| inner.ensure_assets_sync(None)).await
    }

    /// Downloads any missing chunks for one file manifest.
    pub async fn ensure_file_chunks(&self, file: &FileManifest) -> Result<u64> {
        let file = file.clone();
        self.run(move |inner| inner.ensure_file_chunks_sync(&file))
            .await
    }

    /// Downloads any missing chunks referenced by retained snapshots.
    pub async fn ensure_all_snapshot_chunks(&self) -> Result<AssetDownloadOutcome> {
        self.run(crate::repo::open::RepoInner::ensure_all_snapshot_chunks_sync)
            .await
    }

    /// Returns true when a retained snapshot references a missing chunk.
    pub async fn has_incomplete_snapshots(&self) -> Result<bool> {
        self.run(crate::repo::open::RepoInner::has_incomplete_snapshots_sync)
            .await
    }

    /// Resolves an interrupted asset apply and returns unacknowledged changes.
    pub async fn recover_asset_downloads(&self) -> Result<Option<AssetRecovery>> {
        self.run(crate::repo::open::RepoInner::recover_asset_downloads_sync)
            .await
    }

    /// Returns unacknowledged asset changes, if any.
    pub async fn asset_download_changes(&self) -> Result<Option<AssetRecovery>> {
        self.run(crate::repo::open::RepoInner::asset_download_changes_sync)
            .await
    }

    /// Acknowledges a recovery batch by its exact ID.
    pub async fn acknowledge_asset_download_changes(&self, id: impl Into<String>) -> Result<()> {
        let id = id.into();
        self.run(move |inner| inner.acknowledge_asset_download_changes_sync(&id))
            .await
    }

    /// Removes the asset state and marker. Refuses while any asset or retained
    /// snapshot chunk is incomplete.
    pub async fn clear_asset_download_state(&self) -> Result<()> {
        self.run(crate::repo::open::RepoInner::clear_asset_download_state_sync)
            .await
    }

    /// Installs an external object source for peer-assisted downloads.
    pub async fn set_object_source(&self, source: Arc<dyn ObjectSource>) {
        self.set_object_source_inner(Some(source));
    }

    /// Removes any installed external object source.
    pub async fn clear_object_source(&self) {
        self.set_object_source_inner(None);
    }
}
