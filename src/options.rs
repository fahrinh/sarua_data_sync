//! Repository configuration and key handling.

use std::path::PathBuf;
use std::sync::Arc;

use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::cloud::CloudStore;
use crate::error::{Error, Result};
use crate::fsutil::now_ms;
use crate::hash::random_bytes;
use crate::hooks::AppPolicy;
use crate::model::DeviceInfo;

/// A 256-bit repository encryption key.
///
/// The key is zeroized on drop and never included in `Debug` output.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct RepoKey([u8; 32]);

impl RepoKey {
    /// Creates a key from exactly 32 bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parses a 64-character hexadecimal key.
    pub fn from_hex(value: &str) -> Result<Self> {
        if value.len() != 64 {
            return Err(Error::InvalidKey);
        }
        let bytes = hex::decode(value).map_err(|_| Error::InvalidKey)?;
        let array: [u8; 32] = bytes.try_into().map_err(|_| Error::InvalidKey)?;
        Ok(Self(array))
    }

    /// Generates a cryptographically secure random key.
    pub fn generate() -> Result<Self> {
        Ok(Self(random_bytes::<32>()?))
    }

    /// Returns the raw key bytes. Callers must not log or persist this value in
    /// plaintext.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Returns a lowercase hexadecimal representation for explicit key export.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }
}

impl std::fmt::Debug for RepoKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RepoKey([REDACTED])")
    }
}

/// Bounded concurrency settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Concurrency {
    /// Number of blocking workers used for hashing, compression, and file I/O.
    pub io: usize,
    /// Number of concurrent network requests issued by a backend.
    pub network: usize,
}

impl Default for Concurrency {
    fn default() -> Self {
        Self { io: 4, network: 8 }
    }
}

impl Concurrency {
    /// Validates that both limits are non-zero and bounded.
    pub fn validate(&self) -> Result<()> {
        if self.io == 0 || self.io > 256 {
            return Err(Error::InvalidPath(
                "concurrency.io must be between 1 and 256".to_owned(),
            ));
        }
        if self.network == 0 || self.network > 1024 {
            return Err(Error::InvalidPath(
                "concurrency.network must be between 1 and 1024".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Injectable clock used by repository operations and tests.
pub trait Clock: Send + Sync {
    /// Returns the current Unix time in milliseconds.
    fn now_ms(&self) -> i64;
}

/// Clock backed by the operating system.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        now_ms()
    }
}

/// Options used to open or initialize a repository.
#[derive(Clone)]
pub struct RepoOptions {
    /// Workspace root containing the user's data.
    pub data_path: PathBuf,
    /// Repository metadata root. Must not be inside `data_path`.
    pub repo_path: PathBuf,
    /// Root for conflict history.
    pub history_path: PathBuf,
    /// Temporary workspace for staging.
    pub temp_path: PathBuf,
    /// Device identity written into snapshots.
    pub device: DeviceInfo,
    /// Repository encryption key.
    pub key: RepoKey,
    /// Gitignore-style ignore rules.
    pub ignore_lines: Vec<String>,
    /// Optional app-specific ignore rule path, relative to `data_path`.
    pub ignore_rule_path: Option<String>,
    /// Hidden dot-directories that the host explicitly allows.
    pub hidden_directory_names: Vec<String>,
    /// Concurrency limits.
    pub concurrency: Concurrency,
    /// Optional cloud backend.
    pub cloud: Option<Arc<dyn CloudStore>>,
    /// Cloud repository name. Defaults to the local repo directory name.
    pub cloud_repo_name: String,
    /// Optional application policy hooks.
    pub app_policy: Option<Arc<dyn AppPolicy>>,
    /// Optional injectable clock.
    pub clock: Option<Arc<dyn Clock>>,
}

impl std::fmt::Debug for RepoOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RepoOptions")
            .field("data_path", &self.data_path)
            .field("repo_path", &self.repo_path)
            .field("history_path", &self.history_path)
            .field("temp_path", &self.temp_path)
            .field("device", &self.device)
            .field("key", &self.key)
            .field("ignore_lines", &self.ignore_lines.len())
            .field("ignore_rule_path", &self.ignore_rule_path)
            .field("hidden_directory_names", &self.hidden_directory_names)
            .field("concurrency", &self.concurrency)
            .field("cloud", &self.cloud.as_ref().map(|cloud| cloud.name()))
            .field("has_app_policy", &self.app_policy.is_some())
            .field("has_clock", &self.clock.is_some())
            .finish()
    }
}

impl RepoOptions {
    /// Creates options with the default concurrency and no cloud/policy hooks.
    #[must_use]
    pub fn new(
        data_path: impl Into<PathBuf>,
        repo_path: impl Into<PathBuf>,
        history_path: impl Into<PathBuf>,
        temp_path: impl Into<PathBuf>,
        device: DeviceInfo,
        key: RepoKey,
    ) -> Self {
        let repo_path = repo_path.into();
        let cloud_repo_name = repo_path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "repo".to_owned());
        Self {
            data_path: data_path.into(),
            repo_path,
            history_path: history_path.into(),
            temp_path: temp_path.into(),
            device,
            key,
            ignore_lines: Vec::new(),
            ignore_rule_path: None,
            hidden_directory_names: Vec::new(),
            concurrency: Concurrency::default(),
            cloud: None,
            cloud_repo_name,
            app_policy: None,
            clock: None,
        }
    }

    /// Validates paths and identity. Path existence is checked by
    /// `Repository::open`/`Repository::init`.
    pub fn validate(&self) -> Result<()> {
        if self.data_path.as_os_str().is_empty()
            || self.repo_path.as_os_str().is_empty()
            || self.history_path.as_os_str().is_empty()
            || self.temp_path.as_os_str().is_empty()
        {
            return Err(Error::InvalidPath(
                "data, repo, history, and temp paths must not be empty".to_owned(),
            ));
        }
        self.device.validate()?;
        self.concurrency.validate()?;
        if self.cloud_repo_name.is_empty() {
            return Err(Error::InvalidPath(
                "cloud repository name must not be empty".to_owned(),
            ));
        }
        crate::cloud::validate_repo_name(&self.cloud_repo_name)?;
        if let Some(rule_path) = &self.ignore_rule_path {
            crate::fsutil::RelPath::parse(rule_path)?;
        }
        for name in &self.hidden_directory_names {
            if name.is_empty() || name.contains('/') || name.contains('\\') {
                return Err(Error::InvalidPath(format!(
                    "invalid hidden directory name {name:?}"
                )));
            }
        }
        Ok(())
    }

    /// Returns the effective clock.
    #[must_use]
    pub fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone().unwrap_or_else(|| Arc::new(SystemClock))
    }
}
