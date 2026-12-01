//! Core immutable data model.

pub mod chunk;
pub mod cloud;
pub mod device;
pub mod diff;
pub mod file;
pub mod index;
pub mod log;
pub mod reference;

pub use chunk::Chunk;
pub use cloud::{CloudCapabilities, CloudObject, CloudRepoInfo, CloudStat, CloudUsage};
pub use device::DeviceInfo;
pub use diff::{
    ConflictDetail, ConflictSide, ConflictType, FileDelta, IndexDiff, SyncPreview,
    classify_file_delta,
};
pub use file::FileManifest;
pub use index::{CheckIndex, CheckIndexFile, CheckReport, PurgeStat, SnapshotCheck, SnapshotIndex};
pub use log::SnapshotLog;
pub use reference::{SyncSourceBinding, SyncSourcePreview, validate_ref_id, validate_tag_name};
