//! S3-compatible cloud backend with SigV4 signing and conditional writes.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hmac::{Hmac, Mac};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::header::{ETAG, HeaderMap, HeaderName, HeaderValue};
use reqwest::{Method, StatusCode, Url};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::cloud::{CloudStore, GetResult, PutCondition, PutResult, Version, validate_repo_name};
use crate::error::{CloudError, CloudErrorKind, Error, Result};
use crate::model::{CloudCapabilities, CloudObject, CloudRepoInfo, CloudUsage};

const MAX_OBJECT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// S3-compatible connection configuration.
#[derive(Clone, Serialize, Deserialize)]
pub struct S3Config {
    /// Optional custom endpoint, for example `http://127.0.0.1:9000`.
    pub endpoint: Option<String>,
    /// AWS region.
    pub region: String,
    /// Bucket name.
    pub bucket: String,
    /// Key prefix inside the bucket.
    pub prefix: String,
    /// Access key ID. Empty credentials disable signing.
    pub access_key: String,
    /// Secret access key.
    pub secret_key: String,
    /// Use `endpoint/bucket/key` instead of `bucket.endpoint/key`.
    pub path_style: bool,
    /// Accept invalid TLS certificates.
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
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("access_key", &redacted(&self.access_key))
            .field("secret_key", &redacted(&self.secret_key))
            .field("path_style", &self.path_style)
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

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: None,
            region: "us-east-1".to_owned(),
            bucket: String::new(),
            prefix: String::new(),
            access_key: String::new(),
            secret_key: String::new(),
            path_style: false,
            skip_tls_verify: false,
            timeout: Duration::from_secs(60),
            concurrency: 8,
        }
    }
}

impl S3Config {
    /// Validates the configuration.
    pub fn validate(&self) -> Result<()> {
        if self.bucket.is_empty()
            || !self.bucket.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '.' | '-')
            })
        {
            return Err(Error::Protocol("invalid S3 bucket name".to_owned()));
        }
        if self.region.is_empty() {
            return Err(Error::Protocol("S3 region must not be empty".to_owned()));
        }
        if self.concurrency == 0 || self.concurrency > 1024 {
            return Err(Error::Protocol(
                "S3 concurrency must be between 1 and 1024".to_owned(),
            ));
        }
        if self.timeout.is_zero() {
            return Err(Error::Protocol(
                "S3 timeout must be greater than zero".to_owned(),
            ));
        }
        if self.access_key.is_empty() != self.secret_key.is_empty() {
            return Err(Error::Protocol(
                "S3 access and secret keys must both be set or both be empty".to_owned(),
            ));
        }
        Ok(())
    }
}

/// An S3-compatible cloud store.
#[derive(Clone)]
pub struct S3Cloud {
    client: reqwest::Client,
    base: Url,
    bucket: String,
    region: String,
    key_prefix: String,
    access_key: String,
    secret_key: String,
    concurrency: usize,
}

impl std::fmt::Debug for S3Cloud {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("S3Cloud")
            .field("endpoint", &self.base.origin().ascii_serialization())
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.key_prefix)
            .field("concurrency", &self.concurrency)
            .finish_non_exhaustive()
    }
}

impl S3Cloud {
    /// Creates an S3 backend.
    pub fn new(config: S3Config) -> Result<Self> {
        config.validate()?;
        let endpoint = match &config.endpoint {
            Some(endpoint) if !endpoint.trim().is_empty() => {
                let endpoint = endpoint.trim_end_matches('/');
                if endpoint.contains("://") {
                    endpoint.to_owned()
                } else {
                    format!("http://{endpoint}")
                }
            }
            _ => format!("https://s3.{}.amazonaws.com", config.region),
        };
        let endpoint_url = Url::parse(&endpoint)
            .map_err(|error| Error::Protocol(format!("invalid S3 endpoint: {error}")))?;
        if endpoint_url.cannot_be_a_base() {
            return Err(Error::Protocol(
                "S3 endpoint must be an absolute URL".to_owned(),
            ));
        }
        let base = if config.path_style {
            with_path_segment(&endpoint_url, &config.bucket)?
        } else {
            virtual_host_url(&endpoint_url, &config.bucket)?
        };
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(config.skip_tls_verify)
            .timeout(config.timeout)
            .build()
            .map_err(|error| {
                Error::Cloud(CloudError::new(
                    CloudErrorKind::Other,
                    format!("cannot build S3 client: {error}"),
                    false,
                ))
            })?;
        let key_prefix = normalize_key_prefix(&config.prefix);
        Ok(Self {
            client,
            base,
            bucket: config.bucket,
            region: config.region,
            key_prefix,
            access_key: config.access_key,
            secret_key: config.secret_key,
            concurrency: config.concurrency,
        })
    }

    fn repo_prefix(&self, repo: &str) -> Result<String> {
        validate_repo_name(repo)?;
        Ok(format!("{}repos/{repo}/", self.key_prefix))
    }

    fn object_key(&self, repo: &str, key: &str) -> Result<String> {
        if key.is_empty() {
            return Err(Error::invalid_path("S3 object key is empty".to_owned()));
        }
        if key.chars().any(char::is_control)
            || key
                .split('/')
                .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        {
            return Err(Error::invalid_path(format!(
                "invalid S3 object key {key:?}"
            )));
        }
        Ok(format!(
            "{}{}",
            self.repo_prefix(repo)?,
            key.trim_start_matches('/')
        ))
    }

    fn url_for_key(&self, key: &str, query: &[(String, String)]) -> Result<Url> {
        let mut url = self.base.clone();
        {
            let mut segments = url.path_segments_mut().map_err(|_| {
                Error::Protocol("S3 endpoint cannot be used as a base URL".to_owned())
            })?;
            segments.pop_if_empty();
            for segment in key.split('/').filter(|segment| !segment.is_empty()) {
                segments.push(segment);
            }
        }
        if !query.is_empty() {
            let mut pairs = query.to_vec();
            pairs.sort();
            let encoded = pairs
                .iter()
                .map(|(key, value)| {
                    format!(
                        "{}={}",
                        aws_uri_encode(key, true),
                        aws_uri_encode(value, true)
                    )
                })
                .collect::<Vec<_>>()
                .join("&");
            url.set_query(Some(&encoded));
        }
        Ok(url)
    }

    async fn send(
        &self,
        method: Method,
        url: Url,
        body: Bytes,
        extra: &[(&str, String)],
    ) -> Result<reqwest::Response> {
        let mut last_error = None;
        for attempt in 0..3_u32 {
            let mut headers = HeaderMap::new();
            for (name, value) in extra {
                headers.insert(
                    HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| Error::Protocol(format!("invalid S3 header name {name}")))?,
                    HeaderValue::from_str(value).map_err(|_| {
                        Error::Protocol(format!("invalid S3 header value for {name}"))
                    })?,
                );
            }
            if !self.access_key.is_empty() {
                self.sign(&method, &url, &body, &mut headers)?;
            }
            let mut request = self
                .client
                .request(method.clone(), url.clone())
                .headers(headers);
            if method != Method::GET && method != Method::HEAD && method != Method::DELETE {
                request = request.body(body.clone());
            }
            match request.send().await {
                Ok(response) => {
                    if matches!(response.status().as_u16(), 429 | 500 | 502 | 503 | 504)
                        && attempt < 2
                    {
                        last_error = Some(format!("S3 returned {}", response.status()));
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
                        format!("S3 request failed: {error}"),
                        true,
                    )));
                }
            }
        }
        Err(Error::Cloud(CloudError::new(
            CloudErrorKind::Unavailable,
            last_error.unwrap_or_else(|| "S3 request failed".to_owned()),
            true,
        )))
    }

    fn sign(&self, method: &Method, url: &Url, body: &[u8], headers: &mut HeaderMap) -> Result<()> {
        let now = time::OffsetDateTime::now_utc();
        let timestamp = now
            .format(time::macros::format_description!(
                "[year][month][day]T[hour][minute][second]Z"
            ))
            .map_err(|error| Error::Protocol(format!("cannot format S3 timestamp: {error}")))?;
        let date = &timestamp[..8];
        let payload_hash = if body.is_empty() {
            empty_payload_hash().to_owned()
        } else {
            hex::encode(Sha256::digest(body))
        };
        headers.insert(
            HeaderName::from_static("x-amz-content-sha256"),
            HeaderValue::from_str(&payload_hash)
                .map_err(|_| Error::Protocol("invalid payload hash".to_owned()))?,
        );
        headers.insert(
            HeaderName::from_static("x-amz-date"),
            HeaderValue::from_str(&timestamp)
                .map_err(|_| Error::Protocol("invalid S3 timestamp".to_owned()))?,
        );
        let host = host_header(url)?;
        headers.insert(
            reqwest::header::HOST,
            HeaderValue::from_str(&host)
                .map_err(|_| Error::Protocol("invalid S3 host header".to_owned()))?,
        );

        let mut canonical_headers = BTreeMap::new();
        canonical_headers.insert("host".to_owned(), host);
        canonical_headers.insert("x-amz-content-sha256".to_owned(), payload_hash.clone());
        canonical_headers.insert("x-amz-date".to_owned(), timestamp.clone());
        let canonical_headers_string = canonical_headers
            .iter()
            .map(|(name, value)| format!("{name}:{}\n", value.trim()))
            .collect::<String>();
        let signed_headers = canonical_headers
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .join(";");
        let canonical_uri = if url.path().is_empty() {
            "/".to_owned()
        } else {
            url.path().to_owned()
        };
        let canonical_query = url.query().unwrap_or("");
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            canonical_uri,
            canonical_query,
            canonical_headers_string,
            signed_headers,
            payload_hash
        );
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );
        let mut key = hmac_sha256(
            format!("AWS4{}", self.secret_key).as_bytes(),
            date.as_bytes(),
        );
        key = hmac_sha256(&key, self.region.as_bytes());
        key = hmac_sha256(&key, b"s3");
        key = hmac_sha256(&key, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        );
        headers.insert(
            reqwest::header::AUTHORIZATION,
            HeaderValue::from_str(&authorization)
                .map_err(|_| Error::Protocol("invalid S3 authorization header".to_owned()))?,
        );
        Ok(())
    }

    async fn head_version(&self, repo: &str, key: &str) -> Result<Option<Version>> {
        let object_key = self.object_key(repo, key)?;
        let url = self.url_for_key(&object_key, &[])?;
        let response = self.send(Method::HEAD, url, Bytes::new(), &[]).await?;
        match response.status() {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => Ok(response
                .headers()
                .get(ETAG)
                .and_then(|value| value.to_str().ok())
                .map(|value| Version(unquote_etag(value)))),
            _ => Err(s3_error(response, "HEAD").await),
        }
    }

    async fn put_unconditional(&self, repo: &str, key: &str, data: Bytes) -> Result<PutResult> {
        let object_key = self.object_key(repo, key)?;
        let url = self.url_for_key(&object_key, &[])?;
        let response = self.send(Method::PUT, url, data, &[]).await?;
        if !response.status().is_success() {
            return Err(s3_error(response, "PUT").await);
        }
        let version = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .map(|value| Version(unquote_etag(value)));
        Ok(PutResult::Written { version })
    }

    async fn put_capability_fallback(
        &self,
        repo: &str,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult> {
        match condition {
            PutCondition::Any => self.put_unconditional(repo, key, data).await,
            PutCondition::IfAbsent => match self.head_version(repo, key).await? {
                Some(_) => Ok(PutResult::NotModified),
                None => self.put_unconditional(repo, key, data).await,
            },
            PutCondition::IfVersion(expected) => match self.head_version(repo, key).await? {
                Some(current) if current == expected => {
                    self.put_unconditional(repo, key, data).await
                }
                _ => Err(CloudError::conflict("S3 conditional write unsupported or stale").into()),
            },
        }
    }

    async fn get_inner(&self, repo: &str, key: &str, known: Option<&Version>) -> Result<GetResult> {
        let object_key = self.object_key(repo, key)?;
        let url = self.url_for_key(&object_key, &[])?;
        let mut extra = Vec::new();
        if let Some(known) = known {
            extra.push(("if-none-match", quote_etag(&known.0)));
        }
        let mut response = self
            .send(Method::GET, url.clone(), Bytes::new(), &extra)
            .await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && known.is_some()
        {
            response = self.send(Method::GET, url, Bytes::new(), &[]).await?;
        }
        if response.status() == StatusCode::NOT_MODIFIED {
            return Ok(GetResult::NotModified);
        }
        if response.status() == StatusCode::NOT_FOUND {
            return Err(CloudError::not_found(key).into());
        }
        if !response.status().is_success() {
            return Err(s3_error(response, "GET").await);
        }
        let version = response
            .headers()
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .map(|value| Version(unquote_etag(value)));
        let data = response.bytes().await.map_err(network_error)?;
        let version = version.unwrap_or_else(|| Version(hex::encode(Sha256::digest(&data))));
        if known == Some(&version) {
            return Ok(GetResult::NotModified);
        }
        Ok(GetResult::Data {
            data,
            version: Some(version),
        })
    }

    async fn list_page(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
    ) -> Result<S3ListPage> {
        let mut query = vec![
            ("list-type".to_owned(), "2".to_owned()),
            ("max-keys".to_owned(), "1000".to_owned()),
            ("prefix".to_owned(), prefix.to_owned()),
        ];
        if let Some(delimiter) = delimiter {
            query.push(("delimiter".to_owned(), delimiter.to_owned()));
        }
        if let Some(token) = token {
            query.push(("continuation-token".to_owned(), token.to_owned()));
        }
        let url = self.url_for_key("", &query)?;
        let response = self.send(Method::GET, url, Bytes::new(), &[]).await?;
        if !response.status().is_success() {
            return Err(s3_error(response, "ListObjectsV2").await);
        }
        let body = response.bytes().await.map_err(network_error)?;
        parse_list_page(&body).map_err(|error| {
            Error::Cloud(CloudError::new(
                CloudErrorKind::Protocol,
                format!("invalid S3 list response: {error}"),
                false,
            ))
        })
    }

    async fn list_all(&self, prefix: &str) -> Result<Vec<S3ListObject>> {
        let mut objects = Vec::new();
        let mut token = None;
        for _ in 0..10_000 {
            let page = self.list_page(prefix, None, token.as_deref()).await?;
            objects.extend(page.objects);
            match page.next_token {
                Some(next) if page.truncated => token = Some(next),
                _ => break,
            }
        }
        Ok(objects)
    }
}

#[async_trait]
impl CloudStore for S3Cloud {
    fn name(&self) -> &str {
        "s3"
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
        let key = self.object_key(name, "format")?;
        let url = self.url_for_key(&key, &[])?;
        let data = Bytes::from_static(b"sarua-repo-v1\n");
        let response = self
            .send(
                Method::PUT,
                url,
                data.clone(),
                &[("if-none-match", "*".to_owned())],
            )
            .await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) {
            return match self.head_version(name, "format").await? {
                Some(_) => Ok(()),
                None => {
                    self.put_unconditional(name, "format", data).await?;
                    Ok(())
                }
            };
        }
        match response.status() {
            status if status.is_success() => Ok(()),
            StatusCode::PRECONDITION_FAILED => Ok(()),
            _ => Err(s3_error(response, "create repository").await),
        }
    }

    async fn delete_repo(&self, name: &str) -> Result<()> {
        let prefix = self.repo_prefix(name)?;
        let objects = self.list_all(&prefix).await?;
        for object in objects {
            let url = self.url_for_key(&object.key, &[])?;
            let response = self.send(Method::DELETE, url, Bytes::new(), &[]).await?;
            if !response.status().is_success() && response.status() != StatusCode::NOT_FOUND {
                return Err(s3_error(response, "delete repository object").await);
            }
        }
        Ok(())
    }

    async fn list_repos(&self) -> Result<Vec<CloudRepoInfo>> {
        let prefix = format!("{}repos/", self.key_prefix);
        let mut common_prefixes = Vec::new();
        let mut token = None;
        for _ in 0..10_000 {
            let page = self.list_page(&prefix, Some("/"), token.as_deref()).await?;
            common_prefixes.extend(page.common_prefixes);
            if page.truncated {
                token = page.next_token;
                if token.is_some() {
                    continue;
                }
            }
            break;
        }
        let mut repos = Vec::new();
        for common in common_prefixes {
            let name = common
                .strip_prefix(&prefix)
                .unwrap_or(&common)
                .trim_end_matches('/');
            if validate_repo_name(name).is_err() {
                continue;
            }
            let usage = self.repo_usage(name).await?;
            repos.push(CloudRepoInfo {
                name: name.to_owned(),
                size: usage.bytes,
                updated_ms: None,
            });
        }
        repos.sort_by(|left, right| left.name.cmp(&right.name));
        repos.dedup_by(|left, right| left.name == right.name);
        Ok(repos)
    }

    async fn repo_usage(&self, name: &str) -> Result<CloudUsage> {
        let prefix = self.repo_prefix(name)?;
        let objects = self.list_all(&prefix).await?;
        let mut usage = CloudUsage::default();
        for object in objects {
            usage.bytes += object.size;
            usage.objects += 1;
            let relative = object.key.strip_prefix(&prefix).unwrap_or(&object.key);
            if relative.starts_with("indexes/") {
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
        let object_key = self.object_key(repo, key)?;
        let url = self.url_for_key(&object_key, &[])?;
        let mut extra = Vec::new();
        match &condition {
            PutCondition::Any => {}
            PutCondition::IfAbsent => extra.push(("if-none-match", "*".to_owned())),
            PutCondition::IfVersion(version) => {
                extra.push(("if-match", quote_etag(&version.0)));
            }
        }
        let response = self.send(Method::PUT, url, data.clone(), &extra).await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && !extra.is_empty()
        {
            return self
                .put_capability_fallback(repo, key, data, condition)
                .await;
        }
        match response.status() {
            StatusCode::PRECONDITION_FAILED => match condition {
                PutCondition::IfAbsent => Ok(PutResult::NotModified),
                _ => Err(CloudError::conflict("S3 conditional write failed").into()),
            },
            status if status.is_success() => {
                let version = response
                    .headers()
                    .get(ETAG)
                    .and_then(|value| value.to_str().ok())
                    .map(|value| Version(unquote_etag(value)));
                Ok(PutResult::Written { version })
            }
            _ => Err(s3_error(response, "PUT").await),
        }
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
        match self.get_inner(repo, key, None).await? {
            GetResult::Data { data, .. } => Ok(data),
            GetResult::NotModified => Err(Error::Protocol(
                "unconditional S3 GET returned not-modified".to_owned(),
            )),
        }
    }

    async fn get_versioned(
        &self,
        repo: &str,
        key: &str,
        known: Option<&Version>,
    ) -> Result<GetResult> {
        self.get_inner(repo, key, known).await
    }

    async fn delete(&self, repo: &str, key: &str, condition: Option<&Version>) -> Result<()> {
        let object_key = self.object_key(repo, key)?;
        let url = self.url_for_key(&object_key, &[])?;
        let mut extra = Vec::new();
        if let Some(version) = condition {
            extra.push(("if-match", quote_etag(&version.0)));
        }
        let mut response = self
            .send(Method::DELETE, url.clone(), Bytes::new(), &extra)
            .await?;
        if matches!(
            response.status(),
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED
        ) && condition.is_some()
        {
            match self.head_version(repo, key).await? {
                Some(current) if Some(&current) == condition => {}
                _ => {
                    return Err(
                        CloudError::conflict("S3 conditional delete unsupported or stale").into(),
                    );
                }
            }
            response = self.send(Method::DELETE, url, Bytes::new(), &[]).await?;
        }
        match response.status() {
            status if status.is_success() => Ok(()),
            StatusCode::NOT_FOUND => Err(CloudError::not_found(key).into()),
            StatusCode::PRECONDITION_FAILED => {
                Err(CloudError::conflict("S3 conditional delete failed").into())
            }
            _ => Err(s3_error(response, "DELETE").await),
        }
    }

    async fn list(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>> {
        let repo_prefix = self.repo_prefix(repo)?;
        let full_prefix = format!("{repo_prefix}{}", prefix.trim_start_matches('/'));
        let objects = self.list_all(&full_prefix).await?;
        let mut result = Vec::new();
        for object in objects {
            let Some(relative) = object.key.strip_prefix(&repo_prefix) else {
                continue;
            };
            result.push(CloudObject {
                path: relative.to_owned(),
                size: object.size,
                version: object.etag,
                modified_ms: object.modified_ms,
            });
        }
        result.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(result)
    }
}

fn normalize_key_prefix(value: &str) -> String {
    let trimmed = value.trim().trim_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("{trimmed}/")
    }
}

fn with_path_segment(base: &Url, segment: &str) -> Result<Url> {
    let mut url = base.clone();
    let mut segments = url
        .path_segments_mut()
        .map_err(|_| Error::Protocol("invalid S3 endpoint path".to_owned()))?;
    segments.pop_if_empty();
    segments.push(segment);
    drop(segments);
    Ok(url)
}

fn virtual_host_url(base: &Url, bucket: &str) -> Result<Url> {
    let host = base
        .host_str()
        .ok_or_else(|| Error::Protocol("S3 endpoint has no host".to_owned()))?;
    let new_host = format!("{bucket}.{host}");
    let mut url = base.clone();
    url.set_host(Some(&new_host))
        .map_err(|_| Error::Protocol("cannot build S3 virtual-host URL".to_owned()))?;
    Ok(url)
}

fn host_header(url: &Url) -> Result<String> {
    let host = url
        .host_str()
        .ok_or_else(|| Error::Protocol("S3 URL has no host".to_owned()))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn quote_etag(value: &str) -> String {
    if value.starts_with('"') && value.ends_with('"') {
        value.to_owned()
    } else {
        format!("\"{value}\"")
    }
}

fn unquote_etag(value: &str) -> String {
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value)
        .to_owned()
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn aws_uri_encode(value: &str, encode_slash: bool) -> String {
    let mut output = String::with_capacity(value.len());
    for byte in value.bytes() {
        let keep = byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && byte == b'/');
        if keep {
            output.push(char::from(byte));
        } else {
            output.push('%');
            output.push_str(&format!("{byte:02X}"));
        }
    }
    output
}

fn network_error(error: reqwest::Error) -> Error {
    let kind = if error.is_timeout() || error.is_connect() {
        CloudErrorKind::Unavailable
    } else {
        CloudErrorKind::Protocol
    };
    Error::Cloud(CloudError::new(
        kind,
        format!("S3 response failed: {error}"),
        error.is_timeout() || error.is_connect(),
    ))
}

async fn s3_error(response: reqwest::Response, operation: &str) -> Error {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let code = extract_xml_tag(&body, "Code").unwrap_or_default();
    let kind = match (status.as_u16(), code.as_str()) {
        (404, _) | (_, "NoSuchKey" | "NoSuchBucket" | "NotFound") => CloudErrorKind::NotFound,
        (401, _) | (_, "InvalidAccessKeyId" | "SignatureDoesNotMatch" | "ExpiredToken") => {
            CloudErrorKind::Auth
        }
        (403, _) | (_, "AccessDenied") => CloudErrorKind::Forbidden,
        (409 | 412, _) | (_, "PreconditionFailed") => CloudErrorKind::Conflict,
        (429, _) | (_, "SlowDown" | "Throttling") => CloudErrorKind::RateLimited,
        (500..=599, _) => CloudErrorKind::Unavailable,
        _ => CloudErrorKind::Protocol,
    };
    Error::Cloud(CloudError::new(
        kind,
        format!("S3 {operation} failed with HTTP {status} {code}")
            .trim_end()
            .to_owned(),
        matches!(
            kind,
            CloudErrorKind::RateLimited | CloudErrorKind::Unavailable
        ),
    ))
}

fn extract_xml_tag(body: &str, tag: &str) -> Option<String> {
    let start = format!("<{tag}>");
    let end = format!("</{tag}>");
    let from = body.find(&start)? + start.len();
    let to = body[from..].find(&end)? + from;
    Some(body[from..to].to_owned())
}

#[derive(Clone, Debug, Default)]
struct S3ListObject {
    key: String,
    size: u64,
    etag: Option<String>,
    modified_ms: Option<i64>,
}

#[derive(Clone, Debug, Default)]
struct S3ListPage {
    objects: Vec<S3ListObject>,
    common_prefixes: Vec<String>,
    truncated: bool,
    next_token: Option<String>,
}

fn parse_list_page(body: &[u8]) -> std::result::Result<S3ListPage, String> {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut page = S3ListPage::default();
    let mut current: Option<S3ListObject> = None;
    let mut property: Option<Vec<u8>> = None;
    let mut in_contents = false;
    let mut in_common = false;
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(event)) => {
                let name = event.local_name();
                match name.as_ref() {
                    b"Contents" => {
                        in_contents = true;
                        current = Some(S3ListObject::default());
                    }
                    b"CommonPrefixes" => in_common = true,
                    b"Key"
                    | b"Size"
                    | b"ETag"
                    | b"LastModified"
                    | b"IsTruncated"
                    | b"NextContinuationToken"
                    | b"Prefix" => {
                        property = Some(name.as_ref().to_vec());
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(text)) => {
                let decoded = text
                    .decode()
                    .map_err(|error| format!("invalid XML text encoding: {error}"))?;
                let value = quick_xml::escape::unescape(&decoded)
                    .map_err(|error| format!("invalid XML entity: {error}"))?
                    .into_owned();
                if in_contents {
                    if let Some(entry) = current.as_mut() {
                        match property.as_deref() {
                            Some(b"Key") => entry.key = value,
                            Some(b"Size") => entry.size = value.parse().unwrap_or(0),
                            Some(b"ETag") => entry.etag = Some(unquote_etag(&value)),
                            Some(b"LastModified") => entry.modified_ms = parse_iso8601(&value),
                            _ => {}
                        }
                    }
                } else if in_common && property.as_deref() == Some(b"Prefix") {
                    page.common_prefixes.push(value);
                } else {
                    match property.as_deref() {
                        Some(b"IsTruncated") => page.truncated = value.eq_ignore_ascii_case("true"),
                        Some(b"NextContinuationToken") => page.next_token = Some(value),
                        _ => {}
                    }
                }
            }
            Ok(Event::End(event)) => {
                let name = event.local_name();
                match name.as_ref() {
                    b"Contents" => {
                        in_contents = false;
                        if let Some(entry) = current.take() {
                            if !entry.key.is_empty() {
                                page.objects.push(entry);
                            }
                        }
                    }
                    b"CommonPrefixes" => in_common = false,
                    b"Key"
                    | b"Size"
                    | b"ETag"
                    | b"LastModified"
                    | b"IsTruncated"
                    | b"NextContinuationToken"
                    | b"Prefix" => property = None,
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(error) => return Err(format!("XML parse error: {error}")),
            _ => {}
        }
        buffer.clear();
    }
    Ok(page)
}

fn parse_iso8601(value: &str) -> Option<i64> {
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]Z"
    );
    if let Ok(time) = time::OffsetDateTime::parse(value, &format) {
        return Some(i64::try_from(time.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX));
    }
    let format =
        time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second]Z");
    time::OffsetDateTime::parse(value, &format)
        .ok()
        .map(|time| i64::try_from(time.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX))
}

fn empty_payload_hash() -> &'static str {
    EMPTY_SHA256
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_sigv4_components() {
        assert_eq!(aws_uri_encode("a b/c", false), "a%20b/c");
        assert_eq!(aws_uri_encode("a b/c", true), "a%20b%2Fc");
        assert_eq!(aws_uri_encode("A-z_0.9~", true), "A-z_0.9~");
        assert_eq!(empty_payload_hash().len(), 64);
    }

    #[test]
    fn parses_list_objects_response() {
        let body = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <Prefix>repos/demo/</Prefix>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>token</NextContinuationToken>
  <Contents><Key>repos/demo/refs/latest</Key><Size>64</Size><ETag>&quot;abc&quot;</ETag><LastModified>2026-01-02T03:04:05.000Z</LastModified></Contents>
  <CommonPrefixes><Prefix>repos/other/</Prefix></CommonPrefixes>
</ListBucketResult>"#;
        let page = parse_list_page(body).unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "repos/demo/refs/latest");
        assert_eq!(page.objects[0].size, 64);
        assert_eq!(page.objects[0].etag.as_deref(), Some("abc"));
        assert!(page.truncated);
        assert_eq!(page.next_token.as_deref(), Some("token"));
        assert_eq!(page.common_prefixes, vec!["repos/other/"]);
    }

    #[test]
    fn quotes_etags_once() {
        assert_eq!(quote_etag("abc"), "\"abc\"");
        assert_eq!(quote_etag("\"abc\""), "\"abc\"");
    }

    #[test]
    fn debug_redacts_credentials() {
        let config = S3Config {
            access_key: "access-secret".to_owned(),
            secret_key: "super-secret".to_owned(),
            bucket: "bucket".to_owned(),
            ..S3Config::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("access-secret"));
        assert!(!debug.contains("super-secret"));
        assert!(debug.contains("[REDACTED]"));
    }
}
