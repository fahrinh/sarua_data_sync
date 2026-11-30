#![cfg(feature = "s3")]

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::s3::{S3Cloud, S3Config};
use sarua_data_sync::cloud::{GetResult, PutCondition, PutResult};
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sha2::Digest;
use tokio::net::TcpListener;

#[derive(Default)]
struct S3State {
    objects: BTreeMap<String, Vec<u8>>,
}

fn etag(data: &[u8]) -> String {
    format!("\"{}\"", hex::encode(sha2::Sha256::digest(data)))
}

fn unquote(value: &str) -> &str {
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value)
}

async fn spawn_s3() -> (String, tokio::task::JoinHandle<()>) {
    let state = Arc::new(parking_lot::Mutex::new(S3State::default()));
    let app = Router::new().fallback(move |request: Request<Body>| {
        let state = Arc::clone(&state);
        async move {
            let (parts, body) = request.into_parts();
            let method = parts.method;
            let key = parts
                .uri
                .path()
                .strip_prefix("/test/")
                .unwrap_or_else(|| parts.uri.path().trim_start_matches('/'))
                .to_owned();
            if !parts
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 "))
            {
                return s3_xml_error(StatusCode::FORBIDDEN, "AccessDenied");
            }
            let bytes = axum::body::to_bytes(body, 16 * 1024 * 1024)
                .await
                .unwrap_or_default();
            match method {
                Method::PUT => {
                    let mut state = state.lock();
                    let existing = state.objects.get(&key);
                    if parts
                        .headers
                        .get("if-none-match")
                        .is_some_and(|value| value == "*")
                        && existing.is_some()
                    {
                        return s3_xml_error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
                    }
                    if let Some(expected) = parts
                        .headers
                        .get("if-match")
                        .and_then(|value| value.to_str().ok())
                    {
                        if existing.map(|data| unquote(&etag(data)).to_owned())
                            != Some(unquote(expected).to_owned())
                        {
                            return s3_xml_error(
                                StatusCode::PRECONDITION_FAILED,
                                "PreconditionFailed",
                            );
                        }
                    }
                    state.objects.insert(key, bytes.to_vec());
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("etag", etag(&bytes))
                        .body(Body::empty())
                        .unwrap()
                }
                Method::GET => {
                    let state = state.lock();
                    let Some(data) = state.objects.get(&key) else {
                        if parts
                            .uri
                            .query()
                            .is_some_and(|query| query.contains("list-type=2"))
                        {
                            return list_objects(&state, parts.uri.query().unwrap_or(""));
                        }
                        return s3_xml_error(StatusCode::NOT_FOUND, "NoSuchKey");
                    };
                    let etag = etag(data);
                    if parts
                        .headers
                        .get("if-none-match")
                        .and_then(|value| value.to_str().ok())
                        .is_some_and(|value| unquote(value) == unquote(&etag))
                    {
                        return Response::builder()
                            .status(StatusCode::NOT_MODIFIED)
                            .header("etag", etag)
                            .body(Body::empty())
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("etag", etag)
                        .body(Body::from(data.clone()))
                        .unwrap()
                }
                Method::DELETE => {
                    let mut state = state.lock();
                    if let Some(expected) = parts
                        .headers
                        .get("if-match")
                        .and_then(|value| value.to_str().ok())
                    {
                        if state
                            .objects
                            .get(&key)
                            .map(|data| unquote(&etag(data)).to_owned())
                            != Some(unquote(expected).to_owned())
                        {
                            return s3_xml_error(
                                StatusCode::PRECONDITION_FAILED,
                                "PreconditionFailed",
                            );
                        }
                    }
                    if state.objects.remove(&key).is_none() {
                        return Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Body::empty())
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::NO_CONTENT)
                        .body(Body::empty())
                        .unwrap()
                }
                _ => Response::builder()
                    .status(StatusCode::METHOD_NOT_ALLOWED)
                    .body(Body::empty())
                    .unwrap(),
            }
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), handle)
}

fn list_objects(state: &S3State, query: &str) -> Response<Body> {
    let params: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let delimiter = params.get("delimiter").cloned();
    let mut contents = String::new();
    let mut prefixes = std::collections::BTreeSet::new();
    for (key, data) in &state.objects {
        if !key.starts_with(&prefix) {
            continue;
        }
        let rest = &key[prefix.len()..];
        if let Some(delimiter) = &delimiter {
            if let Some(index) = rest.find(delimiter) {
                prefixes.insert(format!("{prefix}{}", &rest[..index + delimiter.len()]));
                continue;
            }
        }
        contents.push_str(&format!(
            "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag></Contents>",
            xml_escape(key),
            data.len(),
            xml_escape(&etag(data))
        ));
    }
    let mut body = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>",
    );
    body.push_str(&contents);
    for prefix in prefixes {
        body.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_escape(&prefix)
        ));
    }
    body.push_str("</ListBucketResult>");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(Body::from(body))
        .unwrap()
}

fn s3_xml_error(status: StatusCode, code: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(format!(
            "<Error><Code>{code}</Code><Message>{code}</Message></Error>"
        )))
        .unwrap()
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn config(endpoint: String) -> S3Config {
    S3Config {
        endpoint: Some(endpoint),
        region: "us-east-1".to_owned(),
        bucket: "test".to_owned(),
        prefix: "cloud".to_owned(),
        access_key: "access".to_owned(),
        secret_key: "secret".to_owned(),
        path_style: true,
        ..S3Config::default()
    }
}

#[tokio::test]
async fn s3_crud_cas_and_listing() {
    let (endpoint, handle) = spawn_s3().await;
    let cloud = S3Cloud::new(config(endpoint)).unwrap();
    cloud.create_repo("demo").await.unwrap();
    let first = cloud
        .put(
            "demo",
            "objects/chunks/aa/value",
            Bytes::from_static(b"one"),
            PutCondition::IfAbsent,
        )
        .await
        .unwrap();
    assert!(matches!(first, PutResult::Written { .. }));
    assert_eq!(
        cloud
            .put(
                "demo",
                "objects/chunks/aa/value",
                Bytes::from_static(b"two"),
                PutCondition::IfAbsent
            )
            .await
            .unwrap(),
        PutResult::NotModified
    );
    assert_eq!(
        cloud
            .get("demo", "objects/chunks/aa/value")
            .await
            .unwrap()
            .as_ref(),
        b"one"
    );
    let version = match cloud
        .get_versioned("demo", "objects/chunks/aa/value", None)
        .await
        .unwrap()
    {
        GetResult::Data { version, .. } => version.unwrap(),
        GetResult::NotModified => panic!("expected data"),
    };
    assert!(matches!(
        cloud
            .get_versioned("demo", "objects/chunks/aa/value", Some(&version))
            .await
            .unwrap(),
        GetResult::NotModified
    ));
    cloud
        .put(
            "demo",
            "objects/chunks/aa/value",
            Bytes::from_static(b"two"),
            PutCondition::IfVersion(version),
        )
        .await
        .unwrap();
    let objects = cloud.list("demo", "objects/").await.unwrap();
    assert_eq!(objects.len(), 1);
    let usage = cloud.repo_usage("demo").await.unwrap();
    assert_eq!(usage.objects, 2); // format + chunk
    assert_eq!(usage.bytes, 3 + b"sarua-repo-v1\n".len() as u64);
    let repos = cloud.list_repos().await.unwrap();
    assert_eq!(repos.len(), 1);
    assert_eq!(repos[0].name, "demo");
    cloud.delete_repo("demo").await.unwrap();
    assert!(cloud.list_repos().await.unwrap().is_empty());
    handle.abort();
}

fn repo_options(root: &std::path::Path, name: &str, cloud: Arc<dyn CloudStore>) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        DeviceInfo::new(name, name, "linux").unwrap(),
        RepoKey::from_bytes([41; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
    options
}

#[tokio::test]
async fn two_repositories_sync_through_s3() {
    let (endpoint, handle) = spawn_s3().await;
    let cloud: Arc<dyn CloudStore> = Arc::new(S3Cloud::new(config(endpoint)).unwrap());
    let root = tempfile::tempdir().unwrap();
    let a = Repository::init(repo_options(root.path(), "a", Arc::clone(&cloud)))
        .await
        .unwrap();
    std::fs::create_dir_all(root.path().join("a/data/notes")).unwrap();
    std::fs::write(root.path().join("a/data/notes/a.md"), b"hello s3").unwrap();
    a.index("a", IndexOptions::default()).await.unwrap();
    a.sync(Default::default()).await.unwrap();

    let b = Repository::init(repo_options(root.path(), "b", Arc::clone(&cloud)))
        .await
        .unwrap();
    b.sync(Default::default()).await.unwrap();
    assert_eq!(
        std::fs::read(root.path().join("b/data/notes/a.md")).unwrap(),
        b"hello s3"
    );
    handle.abort();
}
