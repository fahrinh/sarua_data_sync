//! Asset deferral policy hooks.

use std::sync::Arc;

use crate::fsutil::{FsMeta, RelPath};
use crate::hooks::AppPolicy;
use crate::model::FileManifest;

/// Decides which files may be represented logically before their content is
/// downloaded.
pub trait AssetPolicy: Send + Sync + std::fmt::Debug {
    /// Returns true when the path is an asset candidate.
    fn is_asset_path(&self, _path: &RelPath) -> bool {
        false
    }

    /// Returns true when an asset may be kept as a logical manifest without
    /// materializing its chunks locally.
    fn should_defer(&self, _path: &RelPath, _file: &FileManifest, _local: Option<&FsMeta>) -> bool {
        false
    }
}

/// Policy that never defers an asset.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopAssetPolicy;

impl AssetPolicy for NoopAssetPolicy {}

/// Adapts an [`AppPolicy`] to the asset policy interface.
#[derive(Clone)]
pub(crate) struct AppPolicyAdapter {
    policy: Arc<dyn AppPolicy>,
}

impl AppPolicyAdapter {
    pub(crate) fn new(policy: Arc<dyn AppPolicy>) -> Self {
        Self { policy }
    }
}

impl std::fmt::Debug for AppPolicyAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AppPolicyAdapter")
    }
}

impl AssetPolicy for AppPolicyAdapter {
    fn is_asset_path(&self, path: &RelPath) -> bool {
        self.policy.is_asset_path(path)
    }

    fn should_defer(&self, path: &RelPath, file: &FileManifest, local: Option<&FsMeta>) -> bool {
        self.policy.should_defer_asset(path, file, local)
    }
}
