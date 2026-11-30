//! Backend-independent cloud storage abstraction.
//!
//! Backends implement only dumb object storage. Repository semantics (refs,
//! tags, indexes, locks) are layered on top by the sync module.

use std::path::Path;

use async_trait::async_trait;
use bytes::Bytes;

use crate::error::{Error, Result};
use crate::model::{CloudCapabilities, CloudObject, CloudRepoInfo, CloudUsage};

pub mod local;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "webdav")]
pub mod webdav;

/// Validates a cloud repository name.
pub fn validate_repo_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 {
        return Err(Error::InvalidPath(
            "cloud repository name must be between 1 and 128 characters".to_owned(),
        ));
    }
    if name == "." || name == ".." || name.contains("..") {
        return Err(Error::InvalidPath(
            "cloud repository name may not contain '..'".to_owned(),
        ));
    }
    let mut characters = name.chars();
    let first = characters
        .next()
        .ok_or_else(|| Error::InvalidPath("empty cloud repository name".to_owned()))?;
    if !first.is_ascii_alphanumeric() {
        return Err(Error::InvalidPath(
            "cloud repository name must start with an ASCII letter or digit".to_owned(),
        ));
    }
    if !name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-'))
    {
        return Err(Error::InvalidPath(
            "cloud repository name contains invalid characters".to_owned(),
        ));
    }
    Ok(())
}

/// Opaque backend version token, such as an S3 ETag or a local content hash.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Version(pub String);

impl std::fmt::Display for Version {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Precondition for a write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutCondition {
    /// Overwrite unconditionally.
    Any,
    /// Write only if the object does not exist.
    IfAbsent,
    /// Write only if the current version matches.
    IfVersion(Version),
}

/// Result of a write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutResult {
    /// The object was written.
    Written {
        /// New version token, when the backend provides one.
        version: Option<Version>,
    },
    /// The object already existed and `IfAbsent`/`IfVersion` prevented the write.
    NotModified,
}

/// Result of a version-aware read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GetResult {
    /// The object was read.
    Data {
        /// Object bytes.
        data: Bytes,
        /// Version token, when available.
        version: Option<Version>,
    },
    /// The caller's known version is still current.
    NotModified,
}

/// Minimal object-store interface implemented by local, S3, and WebDAV backends.
#[async_trait]
pub trait CloudStore: Send + Sync + std::fmt::Debug {
    /// Backend display name.
    fn name(&self) -> &str;

    /// Configured network concurrency.
    fn concurrency(&self) -> usize;

    /// Probes backend capabilities.
    async fn probe(&self) -> Result<CloudCapabilities>;

    /// Creates a repository namespace.
    async fn create_repo(&self, name: &str) -> Result<()>;

    /// Deletes a repository namespace and all of its objects.
    async fn delete_repo(&self, name: &str) -> Result<()>;

    /// Lists repositories.
    async fn list_repos(&self) -> Result<Vec<CloudRepoInfo>>;

    /// Computes repository usage.
    async fn repo_usage(&self, name: &str) -> Result<CloudUsage>;

    /// Writes an object.
    async fn put(
        &self,
        repo: &str,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult>;

    /// Streams a file into an object.
    async fn put_file(
        &self,
        repo: &str,
        key: &str,
        path: &Path,
        condition: PutCondition,
    ) -> Result<PutResult>;

    /// Reads an object.
    async fn get(&self, repo: &str, key: &str) -> Result<Bytes>;

    /// Reads an object unless the known version is still current.
    async fn get_versioned(
        &self,
        repo: &str,
        key: &str,
        known: Option<&Version>,
    ) -> Result<GetResult>;

    /// Deletes an object, optionally conditioned on its current version.
    async fn delete(&self, repo: &str, key: &str, condition: Option<&Version>) -> Result<()>;

    /// Lists objects under a key prefix.
    async fn list(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>>;
}
