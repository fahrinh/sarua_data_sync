//! `sarua_data_sync` is a clean-slate, content-addressed snapshot and sync
//! library for Sarua.
//!
//! The public API is async-first (Tokio). CPU and disk work is executed on the
//! blocking pool with bounded concurrency.
//!
//! # Security and formats
//!
//! - Object IDs are domain-separated SHA-256 digests.
//! - Objects are compressed with zstd and encrypted with AES-256-GCM.
//! - Stored metadata is canonical CBOR.
//! - Repository paths are validated before touching the filesystem.
//!
//! # Feature flags
//!
//! `local` (default) provides the core/local functionality. `s3`, `webdav`,
//! `lan`, and `cli` are opt-in; `full` enables the standard parity backend set.

#![forbid(unsafe_code)]
#![warn(missing_debug_implementations)]

pub mod assets;
pub mod chunker;
pub mod cloud;
pub mod error;
pub mod events;
pub mod fsutil;
pub mod hash;
pub mod hooks;
pub mod ignore;
#[cfg(feature = "lan")]
pub mod lan;
pub mod model;
pub mod options;
pub mod repo;
pub mod store;
pub mod sync;

pub use assets::{
    AssetApply, AssetDownloadOutcome, AssetPolicy, AssetRecovery, AssetStateV1, NoopAssetPolicy,
};
pub use cloud::{CloudStore, GetResult, PutCondition, PutResult, Version};
pub use error::{CloudError, CloudErrorKind, Error, Result};
pub use events::{NoopObserver, SyncEvent, SyncObserver, TrafficStats};
pub use hooks::{
    AppPolicy, CheckoutHooks, CheckoutPlan, CheckoutProgress, ConflictContext, ConflictDecision,
    ConflictResolver, ContentMerger, MergeContent, MergeContext, SyncHooks,
};
#[cfg(feature = "lan")]
pub use lan::{LanOptions, Manager as LanManager};
pub use model::{
    CheckIndex, CheckIndexFile, CheckReport, Chunk, CloudCapabilities, CloudObject, CloudRepoInfo,
    CloudStat, CloudUsage, ConflictDetail, ConflictSide, ConflictType, DeviceInfo, FileDelta,
    FileManifest, IndexDiff, PurgeStat, SnapshotCheck, SnapshotIndex, SnapshotLog, SyncPreview,
    SyncSourceBinding, SyncSourcePreview,
};
pub use options::{Clock, Concurrency, RepoKey, RepoOptions, SystemClock};
pub use repo::{
    CheckoutOptions, CheckoutOutcome, IndexOptions, IndexOutcome, Page, Repository, SearchResult,
};
pub use store::codec::{Codec, ObjectKind};
pub use store::layout::RepoLayout;
pub use store::{ObjectStat, ObjectStore};
pub use sync::source::{ChunkSource, ObjectSource};
pub use sync::{SyncMode, SyncOptions, SyncOutcome};

/// Commonly used imports for library consumers.
pub mod prelude {
    pub use crate::assets::{AssetPolicy, AssetRecovery, AssetStateV1};
    pub use crate::cloud::{CloudStore, PutCondition};
    pub use crate::error::{Error, Result};
    pub use crate::hash::ObjectId;
    pub use crate::hooks::SyncHooks;
    pub use crate::model::{
        CheckIndex, CheckReport, ConflictDetail, ConflictSide, ConflictType, DeviceInfo, FileDelta,
        FileManifest, IndexDiff, PurgeStat, SnapshotCheck, SnapshotIndex, SnapshotLog,
        SyncSourceBinding, SyncSourcePreview,
    };
    pub use crate::options::{Concurrency, RepoKey, RepoOptions};
    pub use crate::repo::{CheckoutOptions, IndexOptions, Repository};
    pub use crate::sync::{SyncMode, SyncOptions, SyncOutcome};
}
