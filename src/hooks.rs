//! Application extension hooks for ignore policy, structured merge, conflict
//! resolution, and checkout lifecycle.

use std::sync::Arc;

use async_trait::async_trait;

use crate::error::{Error, Result};
use crate::fsutil::{FsMeta, RelPath};
use crate::ignore::IgnoreDecision;
use crate::model::{ConflictSide, ConflictType, FileManifest};

/// Application policy for path selection and deferred assets.
pub trait AppPolicy: Send + Sync {
    /// Decides whether a walked entry is included, ignored, or prunes a directory.
    fn ignore(&self, _path: &RelPath, _meta: &FsMeta) -> IgnoreDecision {
        IgnoreDecision::Include
    }

    /// Returns true when a path is an on-demand asset candidate.
    fn is_asset_path(&self, _path: &RelPath) -> bool {
        false
    }

    /// Returns true when an asset should be represented logically but not
    /// materialized locally.
    fn should_defer_asset(
        &self,
        _path: &RelPath,
        _file: &FileManifest,
        _local: Option<&FsMeta>,
    ) -> bool {
        false
    }

    /// Returns true when the host can merge structured content for this path.
    fn allow_structured_merge(&self, _path: &RelPath) -> bool {
        false
    }

    /// Dot-directories the host explicitly allows the scanner to traverse.
    fn hidden_directory_names(&self) -> &[String] {
        &[]
    }
}

/// Context passed to a structured content merger.
#[derive(Debug)]
pub struct MergeContext<'a> {
    /// Path being merged.
    pub path: &'a RelPath,
    /// Last synchronized version, if any.
    pub base: Option<&'a FileManifest>,
    /// Local version.
    pub local: &'a FileManifest,
    /// Cloud version.
    pub cloud: &'a FileManifest,
    /// Local file content.
    pub local_content: &'a [u8],
    /// Cloud file content.
    pub cloud_content: &'a [u8],
}

/// Outcome of a structured content merge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeContent {
    /// The host produced merged bytes.
    Merged(Vec<u8>),
    /// The host declined or could not merge; fall back to a conflict decision.
    Conflict,
}

/// Application-supplied structured merger.
#[async_trait]
pub trait ContentMerger: Send + Sync {
    /// Merges the local and cloud versions of a both-changed file.
    async fn merge(&self, context: &MergeContext<'_>) -> Result<MergeContent>;
}

/// Context passed to a conflict resolver.
#[derive(Debug)]
pub struct ConflictContext<'a> {
    /// Conflicting path.
    pub path: &'a RelPath,
    /// Conflict type.
    pub conflict_type: ConflictType,
    /// Last synchronized version, if any.
    pub base: Option<&'a FileManifest>,
    /// Local version, if any.
    pub local: Option<&'a FileManifest>,
    /// Cloud version, if any.
    pub cloud: Option<&'a FileManifest>,
}

/// Decision returned by a conflict resolver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictDecision {
    /// Winning side.
    pub winner: ConflictSide,
    /// Whether to archive the losing version. Defaults to true for safety.
    pub archive_loser: bool,
    /// Optional reason recorded in diagnostics.
    pub reason: Option<String>,
}

impl ConflictDecision {
    /// Creates a decision that archives the losing version.
    #[must_use]
    pub fn archive(winner: ConflictSide, reason: impl Into<String>) -> Self {
        Self {
            winner,
            archive_loser: true,
            reason: Some(reason.into()),
        }
    }
}

/// Application-supplied conflict override.
#[async_trait]
pub trait ConflictResolver: Send + Sync {
    /// Resolves a conflict. Returning an error aborts the sync batch.
    async fn resolve(&self, context: &ConflictContext<'_>) -> Result<ConflictDecision>;
}

/// Application hooks used while applying and merging sync downloads.
#[derive(Clone, Default)]
pub struct SyncHooks {
    /// Structured merger for both-changed files.
    pub content_merger: Option<Arc<dyn ContentMerger>>,
    /// Conflict override for paths that remain in conflict.
    pub conflict_resolver: Option<Arc<dyn ConflictResolver>>,
}

impl std::fmt::Debug for SyncHooks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SyncHooks")
            .field("has_content_merger", &self.content_merger.is_some())
            .field("has_conflict_resolver", &self.conflict_resolver.is_some())
            .finish()
    }
}

/// Progress of one file during checkout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckoutProgress {
    /// Workspace-relative path.
    pub path: RelPath,
    /// Bytes written for this file in the current batch.
    pub written: u64,
    /// Total file size.
    pub size: u64,
    /// One-based file count.
    pub count: usize,
    /// Total files in the batch.
    pub total: usize,
}

type PlanReader = Arc<dyn Fn(&RelPath) -> Result<Vec<u8>> + Send + Sync>;

/// Complete replacement/removal set for one checkout batch.
///
/// File metadata is cloned; the host must not mutate the plan. The reader is
/// only valid for the duration of the `Preflight` callback.
#[derive(Clone)]
pub struct CheckoutPlan {
    /// Files that will be written.
    pub upserts: Vec<FileManifest>,
    /// Files that will be removed.
    pub removes: Vec<FileManifest>,
    reader: Option<PlanReader>,
}

impl std::fmt::Debug for CheckoutPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CheckoutPlan")
            .field("upserts", &self.upserts.len())
            .field("removes", &self.removes.len())
            .finish_non_exhaustive()
    }
}

impl CheckoutPlan {
    /// Creates a plan without a content reader.
    #[must_use]
    pub fn new(upserts: Vec<FileManifest>, removes: Vec<FileManifest>) -> Self {
        Self {
            upserts,
            removes,
            reader: None,
        }
    }

    /// Attaches a content reader used by preflight callbacks.
    #[must_use]
    pub fn with_reader(
        mut self,
        reader: impl Fn(&RelPath) -> Result<Vec<u8>> + Send + Sync + 'static,
    ) -> Self {
        self.reader = Some(Arc::new(reader));
        self
    }

    /// Reads authenticated target content for a path in the upsert set.
    pub fn read_file(&self, path: &RelPath) -> Result<Vec<u8>> {
        let reader = self.reader.as_ref().ok_or_else(|| {
            Error::Protocol("checkout preflight reader is not available".to_owned())
        })?;
        reader(path)
    }

    /// Removes the reader after the preflight callback.
    #[allow(dead_code)]
    pub(crate) fn clear_reader(&mut self) {
        self.reader = None;
    }
}

/// Checkout lifecycle callbacks. Callbacks must not re-enter the repository.
pub trait CheckoutHooks: Send + Sync {
    /// Called before the workspace is modified; the host should pause input.
    fn apply(&self) -> Result<()> {
        Ok(())
    }

    /// Called after the batch is durable; the host may resume its indexes.
    fn applied(&self) {}

    /// Called before the first write/removal in a batch.
    fn preflight(&self, _plan: &CheckoutPlan) -> Result<()> {
        Ok(())
    }

    /// Called before each batch of file replacements.
    fn before(&self, _files: &[FileManifest]) -> Result<()> {
        Ok(())
    }

    /// Reports per-file write progress.
    fn progress(&self, _progress: &CheckoutProgress) {}

    /// Reports a committed file.
    fn committed(&self, _file: &FileManifest) {}

    /// Reports a removed file.
    fn removed(&self, _file: &FileManifest) {}

    /// Reports bytes released by temporary-file cleanup.
    fn cleaned(&self, _bytes: u64) {}
}
