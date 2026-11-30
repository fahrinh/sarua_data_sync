//! Encrypted on-demand asset state.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::assets::policy::{AppPolicyAdapter, AssetPolicy, NoopAssetPolicy};
use crate::error::{Error, Result};
use crate::fsutil::{FileLock, RelPath, atomic_write, read_limited};
use crate::model::{FileManifest, SnapshotIndex};
use crate::repo::open::RepoInner;
use crate::store::atomic::{from_cbor, to_cbor};
use crate::store::codec::ObjectKind;

const ASSET_STATE_VERSION: u8 = 1;
const MAX_ASSET_STATE_BYTES: u64 = 1024 * 1024 * 1024;
const MARKER_PREFIX: &str = "sarua-asset-downloads-v1";

/// Pending workspace apply recorded before asset files are written.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetApply {
    /// Optional sync source digest.
    pub source: Option<String>,
    /// Snapshot that triggered the apply.
    pub index: SnapshotIndex,
    /// Previous synchronized snapshot, if any.
    pub base: Option<SnapshotIndex>,
    /// Deferred logical versions before the apply.
    pub deferred: BTreeMap<RelPath, FileManifest>,
    /// Files to materialize.
    pub upserts: Vec<FileManifest>,
    /// Files to remove.
    pub removes: Vec<FileManifest>,
    /// Local versions observed before the apply.
    pub before: BTreeMap<RelPath, FileManifest>,
}

impl AssetApply {
    fn validate(&self) -> Result<()> {
        self.index.validate()?;
        if let Some(base) = &self.base {
            base.validate()?;
        }
        for file in self
            .upserts
            .iter()
            .chain(self.removes.iter())
            .chain(self.deferred.values())
            .chain(self.before.values())
        {
            file.validate()?;
        }
        Ok(())
    }
}

/// Changes produced by an asset materialization that the host has not
/// acknowledged yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetRecovery {
    /// Random recovery batch ID.
    pub id: String,
    /// Files changed by the asset materialization.
    pub files: Vec<FileManifest>,
}

impl AssetRecovery {
    fn validate(&self) -> Result<()> {
        if self.id.len() != 32 || !self.id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::AssetState(
                "asset recovery ID must be 32 hexadecimal characters".to_owned(),
            ));
        }
        for file in &self.files {
            file.validate()?;
        }
        Ok(())
    }
}

/// Persistent asset mode state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetStateV1 {
    /// State schema version.
    pub version: u8,
    /// Caller identity/source digest this state belongs to.
    pub scope: String,
    /// Logical versions whose chunks are not required locally.
    pub deferred: BTreeMap<RelPath, FileManifest>,
    /// In-progress apply boundary.
    pub pending: Option<AssetApply>,
    /// Unacknowledged completed apply.
    pub recovery: Option<AssetRecovery>,
}

impl AssetStateV1 {
    /// Creates empty state for a scope.
    #[must_use]
    pub fn new(scope: impl Into<String>) -> Self {
        Self {
            version: ASSET_STATE_VERSION,
            scope: scope.into(),
            deferred: BTreeMap::new(),
            pending: None,
            recovery: None,
        }
    }

    /// Validates the state schema and every manifest.
    pub fn validate(&self) -> Result<()> {
        if self.version != ASSET_STATE_VERSION {
            return Err(Error::UnsupportedObjectVersion(self.version));
        }
        if self.scope.is_empty() || self.scope.len() > 4096 {
            return Err(Error::AssetState(
                "asset state scope must be between 1 and 4096 characters".to_owned(),
            ));
        }
        if self.scope.chars().any(char::is_control) {
            return Err(Error::AssetState(
                "asset state scope contains a control character".to_owned(),
            ));
        }
        for (path, file) in &self.deferred {
            file.validate()?;
            if &file.path != path {
                return Err(Error::AssetState(format!(
                    "deferred asset key {} does not match manifest path {}",
                    path.as_str(),
                    file.path.as_str()
                )));
            }
        }
        if let Some(pending) = &self.pending {
            pending.validate()?;
        }
        if let Some(recovery) = &self.recovery {
            recovery.validate()?;
        }
        Ok(())
    }

    /// Returns true when a scope transition is safe.
    #[must_use]
    pub fn can_change_scope(&self) -> bool {
        self.deferred.is_empty() && self.pending.is_none() && self.recovery.is_none()
    }
}

/// Runtime asset configuration.
#[derive(Clone)]
pub(crate) struct AssetRuntime {
    pub(crate) state_path: PathBuf,
    pub(crate) scope: String,
    pub(crate) on_demand: bool,
    pub(crate) policy: Arc<dyn AssetPolicy>,
}

impl std::fmt::Debug for AssetRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AssetRuntime")
            .field("state_path", &self.state_path)
            .field("scope", &self.scope)
            .field("on_demand", &self.on_demand)
            .finish_non_exhaustive()
    }
}

impl AssetRuntime {
    pub(crate) fn new(
        state_path: PathBuf,
        scope: String,
        on_demand: bool,
        policy: Arc<dyn AssetPolicy>,
    ) -> Self {
        Self {
            state_path,
            scope,
            on_demand,
            policy,
        }
    }

    pub(crate) fn lock_path(&self) -> PathBuf {
        let mut value = self.state_path.clone().into_os_string();
        value.push(".lock");
        PathBuf::from(value)
    }
}

impl RepoInner {
    pub(crate) fn asset_runtime(&self) -> Option<AssetRuntime> {
        self.asset.lock().clone()
    }

    pub(crate) fn replace_asset_runtime(
        &self,
        runtime: Option<AssetRuntime>,
    ) -> Option<AssetRuntime> {
        std::mem::replace(&mut *self.asset.lock(), runtime)
    }

    pub(crate) fn default_asset_policy(&self) -> Arc<dyn AssetPolicy> {
        match &self.app_policy {
            Some(policy) => Arc::new(AppPolicyAdapter::new(Arc::clone(policy))),
            None => Arc::new(NoopAssetPolicy),
        }
    }

    /// Loads and decrypts the state file, rejecting scope mismatches.
    pub(crate) fn load_asset_state(&self, runtime: &AssetRuntime) -> Result<AssetStateV1> {
        let state = self.load_asset_state_unchecked(runtime)?;
        if state.scope != runtime.scope {
            return Err(Error::AssetState(format!(
                "asset state scope {:?} does not match configured scope {:?}",
                state.scope, runtime.scope
            )));
        }
        Ok(state)
    }

    /// Loads state without enforcing the configured scope. Used by explicit
    /// scope transitions, which validate safety separately.
    pub(crate) fn load_asset_state_unchecked(
        &self,
        runtime: &AssetRuntime,
    ) -> Result<AssetStateV1> {
        let _guard = FileLock::acquire(&runtime.lock_path(), true)?;
        if !runtime.state_path.is_file() {
            if self.layout.asset_marker_path().is_file() {
                return Err(Error::AssetState(format!(
                    "asset state file is missing: {}",
                    runtime.state_path.display()
                )));
            }
            return Ok(AssetStateV1::new(runtime.scope.clone()));
        }
        let encoded = read_limited(&runtime.state_path, MAX_ASSET_STATE_BYTES)?;
        let plaintext = self
            .store
            .codec()
            .decode(ObjectKind::AssetState, &encoded)?;
        let state: AssetStateV1 = from_cbor(&plaintext)?;
        state.validate()?;
        Ok(state)
    }

    /// Encrypts and atomically writes the state file under its own lock.
    pub(crate) fn save_asset_state(
        &self,
        runtime: &AssetRuntime,
        state: &AssetStateV1,
    ) -> Result<()> {
        state.validate()?;
        if state.scope != runtime.scope {
            return Err(Error::AssetState(
                "refusing to save asset state for a different scope".to_owned(),
            ));
        }
        let _guard = FileLock::acquire(&runtime.lock_path(), true)?;
        let plaintext = to_cbor(state)?;
        let encoded = self
            .store
            .codec()
            .encode(ObjectKind::AssetState, &plaintext)?;
        atomic_write(&runtime.state_path, &encoded, Some(0o600))
    }

    pub(crate) fn write_asset_marker(&self, scope: &str) -> Result<()> {
        let content = format!("{MARKER_PREFIX}\n{scope}\n");
        atomic_write(
            &self.layout.asset_marker_path(),
            content.as_bytes(),
            Some(0o600),
        )
    }

    pub(crate) fn remove_asset_marker(&self) -> Result<()> {
        remove_if_exists(&self.layout.asset_marker_path())
    }
}

pub(crate) fn remove_if_exists(path: &Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}
