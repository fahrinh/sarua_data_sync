//! Local-folder cloud backend used for tests and simple shared folders.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::cloud::{CloudStore, GetResult, PutCondition, PutResult, Version, validate_repo_name};
use crate::error::{CloudError, Error, Result};
use crate::fsutil::{FileLock, RelPath, atomic_write, read_limited, write_new};
use crate::model::{CloudCapabilities, CloudObject, CloudRepoInfo, CloudUsage};

const MAX_OBJECT_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// A cloud backend rooted at an ordinary directory.
#[derive(Debug, Clone)]
pub struct LocalCloud {
    root: PathBuf,
}

impl LocalCloud {
    /// Creates a local cloud rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    /// Root directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn repo_root(&self, repo: &str) -> Result<PathBuf> {
        validate_repo_name(repo)?;
        Ok(self.root.join("repos").join(repo))
    }

    fn object_path(&self, repo: &str, key: &str) -> Result<PathBuf> {
        let relative = RelPath::parse(key)?;
        Ok(self.repo_root(repo)?.join(relative.to_relative_path()))
    }

    fn lock_repo(&self, repo: &str) -> Result<FileLock> {
        validate_repo_name(repo)?;
        let path = self.root.join(".locks").join(format!("{repo}.lock"));
        FileLock::acquire(&path, true)
    }

    fn list_files(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>> {
        let root = self.repo_root(repo)?;
        let trimmed = prefix.trim_matches('/');
        let prefix_path = if trimmed.is_empty() {
            root.clone()
        } else {
            root.join(RelPath::parse(trimmed)?.to_relative_path())
        };
        let mut objects = Vec::new();
        if !prefix_path.exists() {
            return Ok(objects);
        }
        if prefix_path.is_file() {
            let key = prefix_path
                .strip_prefix(&root)
                .map_err(|_| Error::RepoFatal("cloud path escaped repository".to_owned()))?;
            objects.push(object_entry(&prefix_path, key)?);
            return Ok(objects);
        }
        walk_files(&prefix_path, &root, &mut objects)?;
        objects.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(objects)
    }
}

#[async_trait]
impl CloudStore for LocalCloud {
    fn name(&self) -> &str {
        "local"
    }

    fn concurrency(&self) -> usize {
        1
    }

    async fn probe(&self) -> Result<CloudCapabilities> {
        Ok(CloudCapabilities {
            conditional_writes: true,
            etags: true,
            prefix_listing: true,
            atomic_delete: true,
        })
    }

    async fn create_repo(&self, name: &str) -> Result<()> {
        fs::create_dir_all(self.repo_root(name)?)?;
        Ok(())
    }

    async fn delete_repo(&self, name: &str) -> Result<()> {
        match fs::remove_dir_all(self.repo_root(name)?) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    async fn list_repos(&self) -> Result<Vec<CloudRepoInfo>> {
        let directory = self.root.join("repos");
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut repos = Vec::new();
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy().into_owned();
            if validate_repo_name(&name).is_err() {
                continue;
            }
            let usage = self.repo_usage(&name).await?;
            let updated_ms = entry
                .metadata()
                .ok()
                .and_then(|metadata| metadata.modified().ok())
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX));
            repos.push(CloudRepoInfo {
                name,
                size: usage.bytes,
                updated_ms,
            });
        }
        repos.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(repos)
    }

    async fn repo_usage(&self, name: &str) -> Result<CloudUsage> {
        let root = self.repo_root(name)?;
        let mut usage = CloudUsage::default();
        walk_usage(&root, &root, &mut usage)?;
        Ok(usage)
    }

    async fn put(
        &self,
        repo: &str,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult> {
        let path = self.object_path(repo, key)?;
        let parent = path
            .parent()
            .ok_or_else(|| Error::invalid_path("cloud object has no parent".to_owned()))?;
        fs::create_dir_all(parent)?;
        let _lock = self.lock_repo(repo)?;
        let version = content_version(&data);
        match condition {
            PutCondition::Any => {
                atomic_write(&path, &data, Some(0o600))?;
            }
            PutCondition::IfAbsent => match write_new(&path, &data, Some(0o600)) {
                Ok(()) => {}
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Ok(PutResult::NotModified);
                }
                Err(error) => return Err(error),
            },
            PutCondition::IfVersion(expected) => {
                let current = match fs::read(&path) {
                    Ok(current) => current,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        return Err(
                            CloudError::conflict("conditional write on missing object").into()
                        );
                    }
                    Err(error) => return Err(error.into()),
                };
                if content_version(&current) != expected.0 {
                    return Err(CloudError::conflict("conditional write version mismatch").into());
                }
                atomic_write(&path, &data, Some(0o600))?;
            }
        }
        Ok(PutResult::Written {
            version: Some(Version(version)),
        })
    }

    async fn put_file(
        &self,
        repo: &str,
        key: &str,
        path: &Path,
        condition: PutCondition,
    ) -> Result<PutResult> {
        let data = read_limited(path, MAX_OBJECT_BYTES)?;
        self.put(repo, key, Bytes::from(data), condition).await
    }

    async fn get(&self, repo: &str, key: &str) -> Result<Bytes> {
        let path = self.object_path(repo, key)?;
        let data = match read_limited(&path, MAX_OBJECT_BYTES) {
            Ok(data) => data,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(CloudError::not_found(key).into());
            }
            Err(error) => return Err(error),
        };
        Ok(Bytes::from(data))
    }

    async fn get_versioned(
        &self,
        repo: &str,
        key: &str,
        known: Option<&Version>,
    ) -> Result<GetResult> {
        let data = self.get(repo, key).await?;
        let version = Version(content_version(&data));
        if known == Some(&version) {
            return Ok(GetResult::NotModified);
        }
        Ok(GetResult::Data {
            data,
            version: Some(version),
        })
    }

    async fn delete(&self, repo: &str, key: &str, condition: Option<&Version>) -> Result<()> {
        let path = self.object_path(repo, key)?;
        let _lock = self.lock_repo(repo)?;
        if let Some(expected) = condition {
            let current = match fs::read(&path) {
                Ok(current) => current,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(CloudError::not_found(key).into());
                }
                Err(error) => return Err(error.into()),
            };
            if content_version(&current) != expected.0 {
                return Err(CloudError::conflict("delete version mismatch").into());
            }
        }
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Err(CloudError::not_found(key).into())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn list(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>> {
        self.list_files(repo, prefix)
    }
}

fn content_version(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    hex::encode(digest)
}

fn object_entry(path: &Path, relative: &Path) -> Result<CloudObject> {
    let metadata = fs::metadata(path)?;
    let modified_ms = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX));
    Ok(CloudObject {
        path: relative.to_string_lossy().replace('\\', "/"),
        size: metadata.len(),
        version: None,
        modified_ms,
    })
}

fn walk_files(directory: &Path, root: &Path, objects: &mut Vec<CloudObject>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.is_dir() && !metadata.file_type().is_symlink() {
            walk_files(&entry.path(), root, objects)?;
        } else if metadata.is_file() {
            let relative = entry
                .path()
                .strip_prefix(root)
                .map_err(|_| Error::RepoFatal("cloud path escaped repository".to_owned()))?
                .to_path_buf();
            objects.push(object_entry(&entry.path(), &relative)?);
        }
    }
    Ok(())
}

fn walk_usage(directory: &Path, root: &Path, usage: &mut CloudUsage) -> Result<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.is_dir() && !metadata.file_type().is_symlink() {
            walk_usage(&entry.path(), root, usage)?;
        } else if metadata.is_file() {
            usage.bytes += metadata.len();
            usage.objects += 1;
            let relative = entry.path();
            let relative = relative.strip_prefix(root).unwrap_or(&relative);
            if relative.starts_with("indexes") {
                usage.indexes += 1;
            }
        }
    }
    Ok(())
}

/// Creates a unique local cloud directory for tests.
pub fn temporary_cloud() -> Result<(tempfile::TempDir, LocalCloud)> {
    let directory = tempfile::tempdir()?;
    let cloud = LocalCloud::new(directory.path().join("cloud"))?;
    Ok((directory, cloud))
}
