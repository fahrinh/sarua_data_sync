//! Asynchronous repository facade and local snapshot engine.

pub mod check;
pub mod checkout;
pub mod diff;
pub mod file_state;
pub mod index;
pub mod logs;
pub mod open;
pub mod purge;
pub mod refs;
pub mod reset;
pub mod scan;
pub mod search;

use std::path::Path;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::hooks::CheckoutHooks;
use crate::model::{CheckReport, DeviceInfo, FileManifest, IndexDiff, PurgeStat, SnapshotIndex};
use crate::options::RepoOptions;
use crate::sync::{SyncOptions, SyncOutcome};

use self::open::RepoInner;

/// Options controlling snapshot creation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexOptions {
    /// Re-read every file instead of trusting the local stat cache.
    pub full_check: bool,
    /// Verify that chunks of reused files still exist locally.
    pub check_chunks: bool,
}

/// Result of creating a snapshot.
#[derive(Clone, Debug)]
pub struct IndexOutcome {
    /// Latest index after the operation.
    pub index: Arc<SnapshotIndex>,
    /// True when a new snapshot was created.
    pub created: bool,
}

/// Options controlling checkout.
#[derive(Clone, Default)]
pub struct CheckoutOptions {
    /// Optional lifecycle hooks.
    pub hooks: Option<Arc<dyn CheckoutHooks>>,
}

impl std::fmt::Debug for CheckoutOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CheckoutOptions")
            .field("has_hooks", &self.hooks.is_some())
            .finish()
    }
}

/// Files replaced and removed by a checkout.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckoutOutcome {
    /// Files written to the workspace.
    pub upserts: Vec<FileManifest>,
    /// Files removed from the workspace.
    pub removes: Vec<FileManifest>,
}

/// One page of results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<T> {
    /// Page items.
    pub items: Vec<T>,
    /// One-based page number.
    pub page: usize,
    /// Page size.
    pub page_size: usize,
    /// Total number of items.
    pub total: usize,
    /// Total number of pages.
    pub pages: usize,
}

/// Search results with the snapshot that contributed each file version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchResult {
    /// Matching file versions.
    pub files: Vec<FileManifest>,
    /// Snapshot IDs parallel to `files`.
    pub index_ids: Vec<ObjectId>,
    /// Total matches.
    pub total: usize,
    /// Total pages.
    pub pages: usize,
}

/// A local snapshot repository.
#[derive(Clone)]
pub struct Repository {
    inner: Arc<RepoInner>,
}

impl std::fmt::Debug for Repository {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Repository")
            .field("data_path", &self.inner.data_path)
            .field("repo_path", &self.inner.layout.root())
            .field("device", &self.inner.device)
            .finish_non_exhaustive()
    }
}

impl Repository {
    /// Opens an existing repository.
    pub async fn open(options: RepoOptions) -> Result<Self> {
        let inner = tokio::task::spawn_blocking(move || RepoInner::open(options, false))
            .await
            .map_err(join_error)??;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Initializes a repository, or opens it if it already exists.
    pub async fn init(options: RepoOptions) -> Result<Self> {
        let inner = tokio::task::spawn_blocking(move || RepoInner::open(options, true))
            .await
            .map_err(join_error)??;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Workspace root.
    #[must_use]
    pub fn data_path(&self) -> &Path {
        &self.inner.data_path
    }

    /// Repository metadata root.
    #[must_use]
    pub fn repo_path(&self) -> &Path {
        self.inner.layout.root()
    }

    /// Conflict history root.
    #[must_use]
    pub fn history_path(&self) -> &Path {
        &self.inner.history_path
    }

    /// Temporary staging root.
    #[must_use]
    pub fn temp_path(&self) -> &Path {
        &self.inner.temp_path
    }

    /// Device identity.
    #[must_use]
    pub fn device(&self) -> &DeviceInfo {
        &self.inner.device
    }

    /// Returns the latest snapshot, if any.
    pub fn latest(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        self.inner.latest_sync()
    }

    /// Returns the last synchronized baseline, if any.
    pub fn latest_sync(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        self.inner.latest_baseline_sync()
    }

    /// Creates a snapshot if the workspace changed.
    pub async fn index(
        &self,
        memo: impl Into<String>,
        options: IndexOptions,
    ) -> Result<IndexOutcome> {
        let memo = memo.into();
        self.run(move |inner| inner.index_sync(&memo, options))
            .await
    }

    /// Checks whether the workspace differs from the latest snapshot.
    pub async fn check_snapshot(&self) -> Result<crate::model::SnapshotCheck> {
        self.run(RepoInner::check_snapshot_sync).await
    }

    /// Updates the local memo of a snapshot without changing its identity.
    pub async fn set_snapshot_memo(&self, id: ObjectId, memo: impl Into<String>) -> Result<()> {
        let memo = memo.into();
        self.run(move |inner| inner.set_snapshot_memo_sync(id, &memo))
            .await
    }

    /// Returns a snapshot index.
    pub fn get_index(&self, id: ObjectId) -> Result<Arc<SnapshotIndex>> {
        self.inner.store.get_index(id)
    }

    /// Returns a file manifest.
    pub fn get_file(&self, id: ObjectId) -> Result<Arc<FileManifest>> {
        self.inner.store.get_file(id)
    }

    /// Returns all file manifests in a snapshot.
    pub fn get_files(&self, index: &SnapshotIndex) -> Result<Vec<Arc<FileManifest>>> {
        self.inner.get_files_sync(&index.files)
    }

    /// Reconstructs a file's content from authenticated chunks.
    pub fn open_file(&self, file: &FileManifest) -> Result<Vec<u8>> {
        self.inner.open_file_sync(file)
    }

    /// Checks out a snapshot into the workspace.
    pub async fn checkout(
        &self,
        id: ObjectId,
        options: CheckoutOptions,
    ) -> Result<CheckoutOutcome> {
        self.run(move |inner| inner.checkout_sync(id, &options))
            .await
    }

    /// Diffs two snapshots.
    pub async fn diff_index(&self, left: ObjectId, right: ObjectId) -> Result<IndexDiff> {
        self.run(move |inner| inner.diff_index_sync(left, right))
            .await
    }

    /// Searches file paths across all snapshots, newest first.
    pub fn search(&self, keyword: &str, page: usize, page_size: usize) -> Result<SearchResult> {
        self.inner.search_sync(keyword, page, page_size, false)
    }

    /// Searches file names across all snapshots, newest first.
    pub fn search_by_name(
        &self,
        name: &str,
        page: usize,
        page_size: usize,
    ) -> Result<SearchResult> {
        self.inner.search_sync(name, page, page_size, true)
    }

    /// Returns a tag target.
    pub fn get_tag(&self, tag: &str) -> Result<ObjectId> {
        self.inner.get_tag_sync(tag)
    }

    /// Creates or updates a tag.
    pub async fn add_tag(&self, id: ObjectId, tag: impl Into<String>) -> Result<()> {
        let tag = tag.into();
        self.run(move |inner| inner.add_tag_sync(id, &tag)).await
    }

    /// Removes a tag if present.
    pub async fn remove_tag(&self, tag: impl Into<String>) -> Result<()> {
        let tag = tag.into();
        self.run(move |inner| inner.remove_tag_sync(&tag)).await
    }

    /// Returns tag logs, newest first.
    pub fn tag_logs(&self) -> Result<Vec<crate::model::SnapshotLog>> {
        self.inner.tag_logs_sync()
    }

    /// Returns a page of snapshots, newest first.
    pub fn indexes(&self, page: usize, page_size: usize) -> Result<Page<Arc<SnapshotIndex>>> {
        self.inner.indexes_sync(page, page_size)
    }

    /// Returns a page of snapshot logs, newest first.
    pub fn index_logs(
        &self,
        page: usize,
        page_size: usize,
    ) -> Result<Page<crate::model::SnapshotLog>> {
        self.inner.index_logs_sync(page, page_size)
    }

    /// Counts local snapshot indexes.
    pub fn count_indexes(&self) -> Result<usize> {
        self.inner.count_indexes_sync()
    }

    /// Purges unreachable local objects and indexes.
    pub async fn purge(&self, retention: Vec<ObjectId>) -> Result<PurgeStat> {
        self.run(move |inner| inner.purge_sync(&retention)).await
    }

    /// Removes all repository metadata and reinitializes the repo.
    pub async fn reset(&self) -> Result<()> {
        self.run(RepoInner::reset_sync).await
    }

    /// Verifies local indexes, manifests, and chunks.
    pub async fn check(&self) -> Result<CheckReport> {
        self.run(RepoInner::check_sync).await
    }

    /// Removes temporary checkout files in the workspace.
    pub async fn cleanup_checkout_temps(&self) -> Result<u64> {
        self.run(RepoInner::cleanup_checkout_temps_sync).await
    }

    pub(crate) async fn run<T, F>(&self, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&RepoInner) -> Result<T> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || operation(&inner))
            .await
            .map_err(join_error)?
    }

    pub(crate) async fn run_sync(&self, options: SyncOptions) -> Result<SyncOutcome> {
        self.run(move |inner| inner.sync_sync(&options)).await
    }

    pub(crate) fn set_object_source_inner(
        &self,
        source: Option<Arc<dyn crate::sync::source::ObjectSource>>,
    ) {
        self.inner.set_object_source_inner(source);
    }

    #[cfg(feature = "lan")]
    pub(crate) fn repo_key_inner(&self) -> crate::options::RepoKey {
        self.inner.store.key()
    }
}

fn join_error(error: tokio::task::JoinError) -> Error {
    Error::RepoFatal(format!("blocking repository task failed: {error}"))
}
