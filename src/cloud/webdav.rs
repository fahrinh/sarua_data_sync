//! WebDAV cloud backend.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::header::{ETAG, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::Digest;

use crate::cloud::{CloudStore, GetResult, PutCondition, PutResult, Version, validate_repo_name};
use crate::error::{CloudError, CloudErrorKind, Error, Result};
use crate::model::{CloudCapabilities, CloudObject, CloudRepoInfo, CloudUsage};

const MAX_OBJECT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const PROPFIND_BODY: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<propfind xmlns="DAV:"><prop><resourcetype/><getcontentlength/><getetag/><getlastmodified/></prop></propfind>"#;

/// WebDAV connection configuration.
#[derive(Clone, Serialize, Deserialize)]
pub struct WebDavConfig {
    /// Collection URL, for example `https://example.com/dav`.
    pub endpoint: String,
    /// Basic-auth username.
    pub username: String,
    /// Basic-auth password.
    pub password: String,
    /// Accept self-signed or otherwise invalid TLS certificates.
    pub skip_tls_verify: bool,
    /// Per-request timeout.
    #[serde(with = "duration_millis")]
    pub timeout: Duration,
    /// Maximum concurrent requests.
    pub concurrency: usize,
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(u64::try_from(value.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        let millis = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(millis))
    }
}

impl std::fmt::Debug for WebDavConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebDavConfig")
            .field("endpoint", &self.endpoint)
            .field("username", &redacted(&self.username))
            .field("password", &redacted(&self.password))
            .field("skip_tls_verify", &self.skip_tls_verify)
            .field("timeout", &self.timeout)
            .field("concurrency", &self.concurrency)
            .finish()
    }
}

fn redacted(value: &str) -> &'static str {
    if value.is_empty() {
        "[unset]"
    } else {
        "[REDACTED]"
    }
}

impl Default for WebDavConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            username: String::new(),
            password: String::new(),
            skip_tls_verify: false,
            timeout: Duration::from_secs(60),
            concurrency: 8,
        }
    }
}

impl WebDavConfig {
    /// Validates the configuration.
    pub fn validate(&self) -> Result<()> {
        if self.endpoint.trim().is_empty() {
            return Err(Error::Protocol("WebDAV endpoint is empty".to_owned()));
        }
        if self.concurrency == 0 || self.concurrency > 1024 {
            return Err(Error::Protocol(
                "WebDAV concurrency must be between 1 and 1024".to_owned(),
            ));
        }
        if self.timeout.is_zero() {
            return Err(Error::Protocol(
                "WebDAV timeout must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

/// A WebDAV-backed cloud store.
#[derive(Clone)]
pub struct WebDavCloud {
    client: reqwest::Client,
    base: Url,
    username: String,
    password: String,
    concurrency: usize,
    created: Arc<Mutex<HashSet<String>>>,
}

impl std::fmt::Debug for WebDavCloud {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebDavCloud")
            .field("endpoint", &self.base.origin().ascii_serialization())
            .field("concurrency", &self.concurrency)
            .finish_non_exhaustive()
    }
}

impl WebDavCloud {
    /// Creates a WebDAV backend.
    pub fn new(config: WebDavConfig) -> Result<Self> {
        config.validate()?;
        let endpoint = config.endpoint.trim_end_matches('/');
        let endpoint = if endpoint.contains("://") {
            endpoint.to_owned()
        } else {
            format!("http://{endpoint}")
        };
        let base = Url::parse(&endpoint)
            .map_err(|error| Error::Protocol(format!("invalid WebDAV URL: {error}")))?;
        if base.cannot_be_a_base() {
            return Err(Error::Protocol(
                "WebDAV endpoint must be an absolute collection URL".to_owned(),
            ));
        }
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(config.skip_tls_verify)
            .timeout(config.timeout)
            .build()
            .map_err(|error| {
                Error::Cloud(CloudError::new(
                    CloudErrorKind::Other,
                    format!("cannot build WebDAV client: {error}"),
                    false,
                ))
            })?;
        Ok(Self {
            client,
            base,
            username: config.username,
            password: config.password,
            concurrency: config.concurrency,
            created: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    fn url(&self, segments: &[&str]) -> Result<Url> {
        let mut url = self.base.clone();
        {
            let mut path = url.path_segments_mut().map_err(|_| {
                Error::Protocol("WebDAV endpoint cannot be used as a base".to_owned())
            })?;
            path.pop_if_empty();
            for segment in segments {
                path.push(segment);
            }
        }
        Ok(url)
    }

    fn repo_url(&self, repo: &str, key: &str) -> Result<Url> {
        validate_repo_name(repo)?;
        let mut segments = vec!["repos", repo];
        segments.extend(key.split('/').filter(|segment| !segment.is_empty()));
        self.url(&segments)
    }

    fn repo_root_url(&self, repo: &str) -> Result<Url> {
        validate_repo_name(repo)?;
        self.url(&["repos", repo])
    }

    fn repos_url(&self) -> Result<Url> {
        self.url(&["repos"])
    }

    async fn request(
        &self,
        method: Method,
        url: Url,
        headers: HeaderMap,
        body: Option<Bytes>,
    ) -> Result<reqwest::Response> {
        let mut last_error = None;
        for attempt in 0..3_u32 {
            let mut request = self
                .client
                .request(method.clone(), url.clone())
                .basic_auth(&self.username, Some(&self.password))
                .headers(headers.clone());
            if let Some(body) = &body {
                request = request.body(body.clone());
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    if matches!(status.as_u16(), 429 | 502 | 503 | 504) && attempt < 2 {
                        last_error = Some(format!("WebDAV returned {status}"));
                        tokio::time::sleep(Duration::from_millis(100 * (1 << attempt))).await;
                        continue;
                    }
                    return Ok(response);
                }
                Err(error) if error.is_timeout() || error.is_connect() => {
                    last_error = Some(error.to_string());
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(100 * (1 << attempt))).await;
                        continue;
                    }
                }
                Err(error) => {
                    return Err(Error::Cloud(CloudError::new(
                        CloudErrorKind::Unavailable,
                        format!("WebDAV request failed: {error}"),
                        true,
                    )));
                }
            }
        }
        Err(Error::Cloud(CloudError::new(
            CloudErrorKind::Unavailable,
            last_error.unwrap_or_else(|| "WebDAV request failed".to_owned()),
            true,
        )))
    }

    async fn ensure_collection(&self, url: &Url) -> Result<()> {
        let key = url.as_str().to_owned();
        if self.created.lock().contains(&key) {
            return Ok(());
        }
        let response = self
            .request(
                Method::from_bytes(b"MKCOL").expect("MKCOL is valid"),
                url.clone(),
                HeaderMap::new(),
                None,
            )
            .await?;
        let status = response.status();
        if status.is_success() || status == StatusCode::METHOD_NOT_ALLOWED {
            self.created.lock().insert(key);
            return Ok(());
        }
        if status == StatusCode::CONFLICT {
            // Create the parent chain, then retry once.
            if let Some(parent) = parent_url(url) {
                Box::pin(self.ensure_parent_chain(&parent)).await?;
                let response = self
                    .request(
                        Method::from_bytes(b"MKCOL").expect("MKCOL is valid"),
                        url.clone(),
                        HeaderMap::new(),
                        None,
                    )
                    .await?;
                if response.status().is_success()
                    || response.status() == StatusCode::METHOD_NOT_ALLOWED
                {
                    self.created.lock().insert(key);
                    return Ok(());
                }
            }
        }
        Err(status_error(status, "create WebDAV collection"))
    }

    async fn ensure_parent_chain(&self, url: &Url) -> Result<()> {
        let base_segments: Vec<String> = self
            .base
            .path_segments()
            .map(|parts| {
                parts
                    .filter(|part| !part.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let target_segments: Vec<String> = url
            .path_segments()
            .map(|parts| {
                parts
                    .filter(|part| !part.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        if target_segments.len() <= base_segments.len() {
            return Ok(());
        }
        for end in (base_segments.len() + 1)..=target_segments.len() {
            let relative: Vec<&str> = target_segments[base_segments.len()..end]
                .iter()
                .map(String::as_str)
                .collect();
            let current = self.url(&relative)?;
            self.ensure_collection(&current).await?;
        }
        Ok(())
    }

    async fn ensure_parent_of(&self, url: &Url) -> Result<()> {
        let Some(parent) = parent_url(url) else {
            return Ok(());
        };
        self.ensure_parent_chain(&parent).await
    }

    async fn propfind(&self, url: Url) -> Result<Vec<DavEntry>> {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("depth"),
            HeaderValue::from_static("1"),
        );
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml; charset=utf-8"),
        );
        let response = self
            .request(
                Method::from_bytes(b"PROPFIND").expect("PROPFIND is valid"),
                url.clone(),
                headers,
                Some(Bytes::from_static(PROPFIND_BODY.as_bytes())),
            )
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !response.status().is_success() {
            return Err(status_error(response.status(), "PROPFIND"));
        }
        let body = response.bytes().await.map_err(network_error)?;
        parse_multistatus(&body, &url).map_err(|error| {
            Error::Cloud(CloudError::new(
                CloudErrorKind::Protocol,
                format!("invalid WebDAV PROPFIND response: {error}"),
                false,
            ))
        })
    }

    async fn list_recursive(&self, repo: &str) -> Result<Vec<DavEntry>> {
        let root = self.repo_root_url(repo)?;
        let mut entries = Vec::new();
        let mut queue = vec![(root, String::new())];
        while let Some((url, prefix)) = queue.pop() {
            for mut entry in self.propfind(url).await? {
                if entry.path.is_empty() {
                    continue;
                }
                let full_path = if prefix.is_empty() {
                    entry.path.clone()
                } else {
                    format!("{prefix}/{}", entry.path)
                };
                if full_path == prefix {
                    continue;
                }
                entry.path = full_path.clone();
                if entry.is_collection {
                    queue.push((
                        self.repo_url(repo, &format!("{}/", full_path.trim_end_matches('/')))?,
                        full_path.clone(),
                    ));
                }
                entries.push(entry);
            }
        }
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(entries)
    }

    async fn delete_repo_inner(&self, repo: &str) -> Result<()> {
        let entries = self.list_recursive(repo).await?;
        for entry in entries.iter().filter(|entry| !entry.is_collection) {
            let url = self.repo_url(repo, &entry.path)?;
            let response = self
                .request(Method::DELETE, url, HeaderMap::new(), None)
                .await?;
            if !response.status().is_success()
                && response.status() != StatusCode::NOT_FOUND
                && response.status() != StatusCode::METHOD_NOT_ALLOWED
            {
                return Err(status_error(response.status(), "delete WebDAV object"));
            }
        }
        let mut collections: Vec<&DavEntry> =
            entries.iter().filter(|entry| entry.is_collection).collect();
        collections.sort_by_key(|entry| std::cmp::Reverse(entry.path.len()));
        for entry in collections {
            let url = self.repo_url(repo, entry.path.trim_end_matches('/'))?;
            let response = self
                .request(Method::DELETE, url, HeaderMap::new(), None)
                .await?;
            if !response.status().is_success()
                && response.status() != StatusCode::NOT_FOUND
                && response.status() != StatusCode::METHOD_NOT_ALLOWED
            {
                return Err(status_error(response.status(), "delete WebDAV collection"));
            }
        }
        let root = self.repo_root_url(repo)?;
        let response = self
            .request(Method::DELETE, root, HeaderMap::new(), None)
            .await?;
        if !response.status().is_success() && response.status() != StatusCode::NOT_FOUND {
            return Err(status_error(response.status(), "delete WebDAV repository"));
        }
        Ok(())
    }

    async fn put_conditional_fallback(
        &self,
        repo: &str,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult> {
        let current = match self.get_versioned(repo, key, None).await {
            Ok(GetResult::Data { version, .. }) => version,
            Ok(GetResult::NotModified) => None,
            Err(Error::Cloud(error)) if error.kind == CloudErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        match condition {
            PutCondition::Any => self.put(repo, key, data, PutCondition::Any).await,
            PutCondition::IfAbsent => {
                if current.is_some() {
                    Ok(PutResult::NotModified)
                } else {
                    self.put(repo, key, data, PutCondition::Any).await
                }
            }
            PutCondition::IfVersion(expected) => {
                if current.as_ref() == Some(&expected) {
                    self.put(repo, key, data, PutCondition::Any).await
                } else {
                    Err(
                        CloudError::conflict("WebDAV conditional write unsupported or stale")
                            .into(),
                    )
                }
            }
        }
    }
}

#[async_trait]
impl CloudStore for WebDavCloud {
    fn name(&self) -> &str {
        "webdav"
    }

    fn concurrency(&self) -> usize {
        self.concurrency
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
        self.ensure_parent_chain(&self.repos_url()?).await?;
        self.ensure_collection(&self.repo_root_url(name)?).await?;
        let _ = self
            .put(
                name,
                "format",
                Bytes::from_static(b"sarua-repo-v1\n"),
                PutCondition::IfAbsent,
            )
            .await?;
        Ok(())
    }

    async fn delete_repo(&self, name: &str) -> Result<()> {
        self.delete_repo_inner(name).await
    }

    async fn list_repos(&self) -> Result<Vec<CloudRepoInfo>> {
        let entries = match self.propfind(self.repos_url()?).await {
            Ok(entries) => entries,
            Err(Error::Cloud(error)) if error.kind == CloudErrorKind::NotFound => {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        let mut repos = Vec::new();
        for entry in entries {
            if !entry.is_collection {
                continue;
            }
            let name = entry
                .path
                .trim_end_matches('/')
                .rsplit('/')
                .next()
                .unwrap_or("");
            if validate_repo_name(name).is_err() {
                continue;
            }
            let usage = self.repo_usage(name).await?;
            repos.push(CloudRepoInfo {
                name: name.to_owned(),
                size: usage.bytes,
                updated_ms: entry.modified_ms,
            });
        }
        repos.sort_by(|left, right| left.name.cmp(&right.name));
        repos.dedup_by(|left, right| left.name == right.name);
        Ok(repos)
    }

    async fn repo_usage(&self, name: &str) -> Result<CloudUsage> {
        let entries = match self.list_recursive(name).await {
            Ok(entries) => entries,
            Err(Error::Cloud(error)) if error.kind == CloudErrorKind::NotFound => {
                return Ok(CloudUsage::default());
            }
            Err(error) => return Err(error),
        };
        let mut usage = CloudUsage::default();
        for entry in entries.into_iter().filter(|entry| !entry.is_collection) {
            usage.bytes += entry.size;
            usage.objects += 1;
            if entry.path.starts_with("indexes/") {
                usage.indexes += 1;
            }
        }
        Ok(usage)
    }

    async fn put(
        &self,
        repo: &str,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult> {
        let url = self.repo_url(repo, key)?;
        self.ensure_parent_of(&url).await?;
        let fallback_hash = format!("sha256:{}", hex::encode(sha2::Sha256::digest(&data)));
        let mut headers = HeaderMap::new();
        if let PutCondition::IfAbsent = condition {
            headers.insert(
                reqwest::header::IF_NONE_MATCH,
                HeaderValue::from_static("*"),
            );
        }
        if let PutCondition::IfVersion(version) = &condition {
            if !version.0.starts_with("sha256:") {
                headers.insert(
                    reqwest::header::IF_MATCH,
                    HeaderValue::from_str(&version.0)
                        .map_err(|_| Error::Protocol("invalid WebDAV version token".to_owned()))?,
                );
            }
        }
        let sent_conditional = headers.contains_key(reqwest::header::IF_NONE_MATCH)
            || headers.contains_key(reqwest::header::IF_MATCH);
        let verify_fallback = matches!(&condition, PutCondition::IfVersion(version) if version.0.starts_with("sha256:"));
        if verify_fallback {
            if let Ok(GetResult::Data {
                version: Some(current),
                ..
            }) = self.get_versioned(repo, key, None).await
            {
                if let PutCondition::IfVersion(expected) = &condition {
                    if &current != expected {
                        return Err(CloudError::conflict("WebDAV version mismatch").into());
                    }
                }
            } else if let PutCondition::IfVersion(_) = &condition {
                return Err(
                    CloudError::conflict("WebDAV conditional write on missing object").into(),
                );
            }
        }

        let response = self
            .request(Method::PUT, url, headers, Some(data.clone()))
            .await?;
        let status = response.status();
        if matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && sent_conditional
        {
            return self
                .put_conditional_fallback(repo, key, data, condition)
                .await;
        }
        if status == StatusCode::PRECONDITION_FAILED {
            return match condition {
                PutCondition::IfAbsent => Ok(PutResult::NotModified),
                _ => Err(CloudError::conflict("WebDAV conditional write failed").into()),
            };
        }
        if (status == StatusCode::CONFLICT || status == StatusCode::NOT_FOUND) && !sent_conditional
        {
            self.ensure_parent_of(&self.repo_url(repo, key)?).await?;
            let response = self
                .request(
                    Method::PUT,
                    self.repo_url(repo, key)?,
                    HeaderMap::new(),
                    Some(data.clone()),
                )
                .await?;
            if response.status().is_success() {
                let version = response
                    .headers()
                    .get(ETAG)
                    .and_then(|value| value.to_str().ok())
                    .map(|value| Version(value.to_owned()))
                    .unwrap_or_else(|| Version(fallback_hash));
                return Ok(PutResult::Written {
                    version: Some(version),
                });
            }
            return Err(status_error(response.status(), "PUT"));
        }
        if !status.is_success() {
            return Err(status_error(status, "PUT"));
        }
        let version = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .map_or(Version(fallback_hash), |value| Version(value.to_owned()));
        Ok(PutResult::Written {
            version: Some(version),
        })
    }

    async fn put_file(
        &self,
        repo: &str,
        key: &str,
        path: &Path,
        condition: PutCondition,
    ) -> Result<PutResult> {
        let metadata = tokio::fs::metadata(path).await?;
        if metadata.len() > MAX_OBJECT_BYTES {
            return Err(Error::ObjectTooLarge(metadata.len()));
        }
        let data = tokio::fs::read(path).await?;
        self.put(repo, key, Bytes::from(data), condition).await
    }

    async fn get(&self, repo: &str, key: &str) -> Result<Bytes> {
        let url = self.repo_url(repo, key)?;
        let response = self
            .request(Method::GET, url, HeaderMap::new(), None)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CloudError::not_found(key).into());
        }
        if !response.status().is_success() {
            return Err(status_error(response.status(), "GET"));
        }
        let content_length = response.content_length().unwrap_or(0);
        if content_length > MAX_OBJECT_BYTES {
            return Err(Error::ObjectTooLarge(content_length));
        }
        response.bytes().await.map_err(network_error)
    }

    async fn get_versioned(
        &self,
        repo: &str,
        key: &str,
        known: Option<&Version>,
    ) -> Result<GetResult> {
        let url = self.repo_url(repo, key)?;
        let mut headers = HeaderMap::new();
        if let Some(known) = known {
            if !known.0.starts_with("sha256:") {
                headers.insert(
                    reqwest::header::IF_NONE_MATCH,
                    HeaderValue::from_str(&known.0)
                        .map_err(|_| Error::Protocol("invalid WebDAV version token".to_owned()))?,
                );
            }
        }
        let mut response = self
            .request(Method::GET, url.clone(), headers, None)
            .await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && known.is_some()
        {
            response = self
                .request(Method::GET, url, HeaderMap::new(), None)
                .await?;
        }
        if response.status() == StatusCode::NOT_MODIFIED {
            return Ok(GetResult::NotModified);
        }
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CloudError::not_found(key).into());
        }
        if !response.status().is_success() {
            return Err(status_error(response.status(), "GET"));
        }
        let version = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .map(|value| Version(value.to_owned()));
        let data = response.bytes().await.map_err(network_error)?;
        let version = version.unwrap_or_else(|| {
            Version(format!(
                "sha256:{}",
                hex::encode(sha2::Sha256::digest(&data))
            ))
        });
        if known == Some(&version) {
            return Ok(GetResult::NotModified);
        }
        Ok(GetResult::Data {
            data,
            version: Some(version),
        })
    }

    async fn delete(&self, repo: &str, key: &str, condition: Option<&Version>) -> Result<()> {
        let url = self.repo_url(repo, key)?;
        let mut headers = HeaderMap::new();
        if let Some(expected) = condition {
            if expected.0.starts_with("sha256:") {
                let current = self.get_versioned(repo, key, None).await?;
                match current {
                    GetResult::Data {
                        version: Some(version),
                        ..
                    } if &version == expected => {}
                    GetResult::Data { version: None, .. } => {}
                    _ => {
                        return Err(CloudError::conflict("WebDAV delete version mismatch").into());
                    }
                }
            } else {
                headers.insert(
                    reqwest::header::IF_MATCH,
                    HeaderValue::from_str(&expected.0)
                        .map_err(|_| Error::Protocol("invalid WebDAV version token".to_owned()))?,
                );
            }
        }
        let mut response = self
            .request(Method::DELETE, url.clone(), headers, None)
            .await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && condition.is_some()
        {
            match self.get_versioned(repo, key, None).await? {
                GetResult::Data {
                    version: Some(current),
                    ..
                } if Some(&current) == condition => {}
                _ => {
                    return Err(CloudError::conflict(
                        "WebDAV conditional delete unsupported or stale",
                    )
                    .into());
                }
            }
            response = self
                .request(Method::DELETE, url, HeaderMap::new(), None)
                .await?;
        }
        match response.status() {
            status if status.is_success() => Ok(()),
            StatusCode::NOT_FOUND => Err(CloudError::not_found(key).into()),
            StatusCode::PRECONDITION_FAILED => {
                Err(CloudError::conflict("WebDAV conditional delete failed").into())
            }
            status => Err(status_error(status, "DELETE")),
        }
    }

    async fn list(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>> {
        let entries = match self.list_recursive(repo).await {
            Ok(entries) => entries,
            Err(Error::Cloud(error)) if error.kind == CloudErrorKind::NotFound => {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        let prefix = prefix.trim_matches('/');
        let mut objects: Vec<CloudObject> = entries
            .into_iter()
            .filter(|entry| !entry.is_collection)
            .filter(|entry| {
                prefix.is_empty()
                    || entry.path == prefix
                    || entry.path.starts_with(&format!("{prefix}/"))
            })
            .map(|entry| CloudObject {
                path: entry.path,
                size: entry.size,
                version: entry.etag.map(|version| version.0),
                modified_ms: entry.modified_ms,
            })
            .collect();
        objects.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(objects)
    }
}

fn parent_url(url: &Url) -> Option<Url> {
    let mut parent = url.clone();
    {
        let mut segments = parent.path_segments_mut().ok()?;
        segments.pop();
    }
    Some(parent)
}

fn status_error(status: StatusCode, operation: &str) -> Error {
    let kind = match status.as_u16() {
        401 => CloudErrorKind::Auth,
        403 => CloudErrorKind::Forbidden,
        404 => CloudErrorKind::NotFound,
        409 | 412 | 423 => CloudErrorKind::Conflict,
        429 => CloudErrorKind::RateLimited,
        500..=599 => CloudErrorKind::Unavailable,
        _ => CloudErrorKind::Protocol,
    };
    Error::Cloud(CloudError::new(
        kind,
        format!("WebDAV {operation} failed with HTTP {status}"),
        matches!(
            kind,
            CloudErrorKind::RateLimited | CloudErrorKind::Unavailable
        ),
    ))
}

fn network_error(error: reqwest::Error) -> Error {
    let kind = if error.is_timeout() || error.is_connect() {
        CloudErrorKind::Unavailable
    } else {
        CloudErrorKind::Protocol
    };
    Error::Cloud(CloudError::new(
        kind,
        format!("WebDAV response failed: {error}"),
        error.is_timeout() || error.is_connect(),
    ))
}

#[derive(Clone, Debug, Default)]
struct DavEntry {
    path: String,
    is_collection: bool,
    size: u64,
    etag: Option<Version>,
    modified_ms: Option<i64>,
}

fn parse_multistatus(body: &[u8], base: &Url) -> std::result::Result<Vec<DavEntry>, String> {
    let base_path = base.path().trim_end_matches('/').to_owned();
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut entries = Vec::new();
    let mut current: Option<DavEntry> = None;
    let mut in_response = false;
    let mut property: Option<Vec<u8>> = None;

    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(event)) => {
                let name = event.local_name();
                match name.as_ref() {
                    b"response" => {
                        in_response = true;
                        current = Some(DavEntry::default());
                    }
                    b"href" | b"getcontentlength" | b"getetag" | b"getlastmodified" => {
                        property = Some(name.as_ref().to_vec());
                    }
                    b"collection" => {
                        if let Some(entry) = current.as_mut() {
                            entry.is_collection = true;
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Empty(event)) => {
                if in_response && event.local_name().as_ref() == b"collection" {
                    if let Some(entry) = current.as_mut() {
                        entry.is_collection = true;
                    }
                }
            }
            Ok(Event::Text(text)) if in_response => {
                let decoded = text
                    .decode()
                    .map_err(|error| format!("invalid XML text encoding: {error}"))?;
                let value = quick_xml::escape::unescape(&decoded)
                    .map_err(|error| format!("invalid XML entity: {error}"))?
                    .into_owned();
                if let Some(entry) = current.as_mut() {
                    match property.as_deref() {
                        Some(b"href") => entry.path = relative_href(&value, &base_path)?,
                        Some(b"getcontentlength") => {
                            entry.size = value.trim().parse::<u64>().unwrap_or(0);
                        }
                        Some(b"getetag") => entry.etag = Some(Version(value)),
                        Some(b"getlastmodified") => {
                            entry.modified_ms = parse_http_date(&value);
                        }
                        _ => {}
                    }
                }
            }
            Ok(Event::End(event)) => {
                let name = event.local_name();
                match name.as_ref() {
                    b"response" => {
                        in_response = false;
                        if let Some(entry) = current.take() {
                            entries.push(entry);
                        }
                    }
                    b"href" | b"getcontentlength" | b"getetag" | b"getlastmodified" => {
                        property = None;
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(error) => return Err(format!("XML parse error: {error}")),
            _ => {}
        }
        buffer.clear();
    }
    Ok(entries)
}

fn relative_href(value: &str, base_path: &str) -> std::result::Result<String, String> {
    let decoded = percent_decode(value);
    let path = if let Some(rest) = decoded.strip_prefix("http://") {
        rest.find('/').map(|index| &rest[index..]).unwrap_or("")
    } else if let Some(rest) = decoded.strip_prefix("https://") {
        rest.find('/').map(|index| &rest[index..]).unwrap_or("")
    } else {
        decoded.as_str()
    };
    let path = path.trim_end_matches('/');
    let prefix = format!("{base_path}/");
    let relative = if path == base_path {
        ""
    } else if let Some(rest) = path.strip_prefix(&prefix) {
        rest
    } else {
        path.trim_matches('/')
    };
    Ok(relative.to_owned())
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let high = (bytes[index + 1] as char).to_digit(16);
            let low = (bytes[index + 2] as char).to_digit(16);
            if let (Some(high), Some(low)) = (high, low) {
                output.push(u8::try_from(high * 16 + low).unwrap_or(0));
                index += 3;
                continue;
            }
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn parse_http_date(value: &str) -> Option<i64> {
    use time::format_description::well_known::Rfc2822;
    // HTTP dates are at most 29 bytes. Capping the input bounds the
    // recursion depth in `time`'s RFC 2822 parser (RUSTSEC-2026-0009,
    // fixed in time 0.3.47, which requires Rust 1.88 and would break MSRV 1.85).
    if value.len() > 64 {
        return None;
    }
    let time = time::OffsetDateTime::parse(value, &Rfc2822).ok()?;
    Some(i64::try_from(time.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multistatus_entries() {
        let body = br#"<?xml version="1.0"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/dav/repos/demo/refs/latest</d:href>
    <d:propstat><d:prop>
      <d:getcontentlength>64</d:getcontentlength>
      <d:getetag>"abc"</d:getetag>
      <d:getlastmodified>Wed, 21 Oct 2015 07:28:00 GMT</d:getlastmodified>
    </d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/dav/repos/demo/objects/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
</d:multistatus>"#;
        let base = Url::parse("http://example.test/dav/repos/demo").unwrap();
        let entries = parse_multistatus(body, &base).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].path, "refs/latest");
        assert_eq!(entries[0].size, 64);
        assert_eq!(entries[0].etag.as_ref().unwrap().0, "\"abc\"");
        assert!(entries[0].modified_ms.is_some());
        assert_eq!(entries[1].path, "objects");
        assert!(entries[1].is_collection);
    }

    #[test]
    fn resolves_relative_and_absolute_hrefs() {
        assert_eq!(
            relative_href("/dav/repos/demo/refs/latest", "/dav/repos/demo").unwrap(),
            "refs/latest"
        );
        assert_eq!(
            relative_href(
                "https://example.test/dav/repos/demo/a%20b.txt",
                "/dav/repos/demo"
            )
            .unwrap(),
            "a b.txt"
        );
    }

    #[test]
    fn debug_redacts_credentials() {
        let config = WebDavConfig {
            endpoint: "https://example.test/dav".to_owned(),
            username: "user-secret".to_owned(),
            password: "super-secret".to_owned(),
            ..WebDavConfig::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("user-secret"));
        assert!(!debug.contains("super-secret"));
        assert!(debug.contains("[REDACTED]"));
    }
}
