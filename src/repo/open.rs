//! Repository initialization, opening, and shared accessors.

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard};

use crate::error::{Error, Result};
use crate::fsutil::{FileLock, RelPath};
use crate::hash::ObjectId;
use crate::hooks::AppPolicy;
use crate::ignore::IgnoreMatcher;
use crate::model::{DeviceInfo, FileManifest};
use crate::options::{Clock, RepoOptions};
use crate::store::ObjectStore;
use crate::store::layout::RepoLayout;
use crate::sync::cloud_repo::CloudRepo;
use crate::sync::source::ObjectSource;

/// Shared repository state accessed by the engine modules.
pub(crate) struct RepoInner {
    pub(crate) data_path: PathBuf,
    pub(crate) history_path: PathBuf,
    pub(crate) temp_path: PathBuf,
    pub(crate) layout: RepoLayout,
    pub(crate) device: DeviceInfo,
    pub(crate) store: Arc<ObjectStore>,
    pub(crate) ignore: IgnoreMatcher,
    pub(crate) app_policy: Option<Arc<dyn AppPolicy>>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) cloud: Option<Arc<CloudRepo>>,
    pub(crate) asset: Mutex<Option<crate::assets::state::AssetRuntime>>,
    pub(crate) object_source: Mutex<Option<Arc<dyn ObjectSource>>>,
    pub(crate) operation_lock: Mutex<()>,
}

impl std::fmt::Debug for RepoInner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RepoInner")
            .field("data_path", &self.data_path)
            .field("repo_path", &self.layout.root())
            .field("device", &self.device)
            .field("has_app_policy", &self.app_policy.is_some())
            .finish_non_exhaustive()
    }
}

impl RepoInner {
    /// Opens or initializes a repository.
    pub(crate) fn open(options: RepoOptions, create: bool) -> Result<Self> {
        options.validate()?;

        let data_absolute = absolute_clean(&options.data_path)?;
        let repo_absolute = absolute_clean(&options.repo_path)?;
        if repo_absolute == data_absolute || repo_absolute.starts_with(&data_absolute) {
            return Err(Error::InvalidPath(
                "repository path must not be inside the data path".to_owned(),
            ));
        }

        for path in [
            &options.data_path,
            &options.repo_path,
            &options.history_path,
            &options.temp_path,
        ] {
            fs::create_dir_all(path)?;
        }

        let layout = RepoLayout::new(&options.repo_path);
        if create {
            layout.ensure_format()?;
        } else if !layout.is_initialized() {
            return Err(Error::RepoFatal(format!(
                "repository is not initialized: {}",
                options.repo_path.display()
            )));
        } else {
            layout.read_format_version()?;
        }
        layout.ensure_directories()?;

        let rule_path = match &options.ignore_rule_path {
            Some(value) => Some(RelPath::parse(value)?),
            None => None,
        };
        let mut ignore_lines = options.ignore_lines.clone();
        if let Some(rule) = &rule_path {
            let rule_abs = options.data_path.join(rule.to_relative_path());
            match fs::read_to_string(&rule_abs) {
                Ok(content) => {
                    ignore_lines.extend(content.replace("\r\n", "\n").lines().map(str::to_owned));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        let mut hidden = options.hidden_directory_names.clone();
        if let Some(policy) = &options.app_policy {
            hidden.extend(policy.hidden_directory_names().iter().cloned());
        }
        let ignore = IgnoreMatcher::new(&ignore_lines, &hidden, rule_path.as_ref())?;

        let store = Arc::new(ObjectStore::new(layout.clone(), options.key.clone()));
        let cloud = match &options.cloud {
            Some(store) => Some(Arc::new(CloudRepo::new(
                Arc::clone(store),
                options.cloud_repo_name.clone(),
                options.key.clone(),
            )?)),
            None => None,
        };
        let clock = options.clock();
        Ok(Self {
            data_path: options.data_path,
            history_path: options.history_path,
            temp_path: options.temp_path,
            layout,
            device: options.device,
            store,
            ignore,
            app_policy: options.app_policy,
            clock,
            cloud,
            asset: Mutex::new(None),
            object_source: Mutex::new(None),
            operation_lock: Mutex::new(()),
        })
    }

    /// Acquires the process mutex and the cross-process repository lock.
    pub(crate) fn lock_exclusive(&self) -> Result<RepoGuard<'_>> {
        let thread = self.operation_lock.lock();
        let file = FileLock::acquire(&self.layout.lock_path(), true)?;
        Ok(RepoGuard {
            _thread: thread,
            _file: file,
        })
    }

    /// Returns the current clock time in Unix milliseconds.
    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    /// Returns the workspace path string used by the file-state cache.
    pub(crate) fn data_path_string(&self) -> String {
        self.data_path.to_string_lossy().into_owned()
    }

    /// Loads all file manifests referenced by an index.
    pub(crate) fn get_files_sync(&self, ids: &[ObjectId]) -> Result<Vec<Arc<FileManifest>>> {
        ids.iter().map(|id| self.store.get_file(*id)).collect()
    }

    /// Reconstructs a file's content and verifies its size.
    pub(crate) fn open_file_sync(&self, file: &FileManifest) -> Result<Vec<u8>> {
        file.validate()?;
        let capacity = usize::try_from(file.size).unwrap_or(0);
        let mut data = Vec::with_capacity(capacity);
        for chunk_id in &file.chunks {
            let chunk = self.store.get_chunk(*chunk_id)?;
            data.extend_from_slice(&chunk);
        }
        if u64::try_from(data.len()).unwrap_or(u64::MAX) != file.size {
            return Err(Error::RepoFatal(format!(
                "file {} size mismatch: expected {}, reconstructed {}",
                file.path.as_str(),
                file.size,
                data.len()
            )));
        }
        Ok(data)
    }

    /// Returns the absolute path for a workspace-relative path.
    pub(crate) fn absolute_path(&self, path: &RelPath) -> PathBuf {
        self.data_path.join(path.to_relative_path())
    }

    /// Returns the configured external object source, if any.
    pub(crate) fn object_source(&self) -> Option<Arc<dyn ObjectSource>> {
        self.object_source.lock().clone()
    }

    /// Replaces the external object source.
    pub(crate) fn set_object_source_inner(&self, source: Option<Arc<dyn ObjectSource>>) {
        *self.object_source.lock() = source;
    }
}

/// Runs a future to completion on the current Tokio runtime.
pub(crate) fn block_on<F, T>(future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let handle = tokio::runtime::Handle::try_current()
        .map_err(|_| Error::Protocol("operation requires a Tokio runtime".to_owned()))?;
    handle.block_on(future)
}

/// RAII guard for in-process and cross-process repository serialization.
pub(crate) struct RepoGuard<'a> {
    _thread: MutexGuard<'a, ()>,
    _file: FileLock,
}

fn absolute_clean(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut cleaned = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other.as_os_str()),
        }
    }
    Ok(cleaned)
}
