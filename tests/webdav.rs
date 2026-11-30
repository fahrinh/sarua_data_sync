#![cfg(feature = "webdav")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, Response, StatusCode};
use bytes::Bytes;
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::webdav::{WebDavCloud, WebDavConfig};
use sarua_data_sync::cloud::{GetResult, PutCondition, PutResult};
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sha2::Digest;
use tokio::net::TcpListener;

#[derive(Default)]
struct DavState {
    files: BTreeMap<String, Vec<u8>>,
    collections: BTreeSet<String>,
}

struct DavServer {
    state: Arc<parking_lot::Mutex<DavState>>,
    base_path: String,
}

impl DavServer {
    fn etag(data: &[u8]) -> String {
        format!("\"{}\"", hex::encode(sha2::Sha256::digest(data)))
    }

    fn ensure_parents(state: &mut DavState, path: &str) {
        let mut current = String::new();
        for segment in path.split('/').filter(|segment| !segment.is_empty()) {
            if !current.is_empty() {
                current.push('/');
            }
            current.push_str(segment);
            state.collections.insert(current.clone());
        }
    }

    fn multistatus(&self, prefix: &str, headers: &HeaderMap) -> Response<Body> {
        let state = self.state.lock();
        let mut children: BTreeMap<String, bool> = BTreeMap::new();
        let normalized = prefix.trim_end_matches('/');
        for path in state.collections.iter().chain(state.files.keys()) {
            if let Some(rest) = path.strip_prefix(&format!("{normalized}/")) {
                if !rest.is_empty() {
                    let first = rest.split('/').next().unwrap_or("");
                    let full = format!("{normalized}/{first}");
                    children.insert(
                        first.to_owned(),
                        rest.contains('/') || state.collections.contains(&full),
                    );
                }
            }
        }
        let mut body = String::from(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><d:multistatus xmlns=\"DAV:\">",
        );
        let base_path = self.base_path.clone();
        let mut push_entry = |path: &str, is_collection: bool, data: Option<&Vec<u8>>| {
            body.push_str("<d:response><d:href>");
            body.push_str(&xml_escape(&format!(
                "{base_path}/{}",
                path.trim_matches('/')
            )));
            if is_collection {
                body.push('/');
            }
            body.push_str("</d:href><d:propstat><d:prop><d:resourcetype>");
            if is_collection {
                body.push_str("<d:collection/>");
            }
            body.push_str("</d:resourcetype>");
            if let Some(data) = data {
                body.push_str(&format!(
                    "<d:getcontentlength>{}</d:getcontentlength><d:getetag>{}</d:getetag>",
                    data.len(),
                    xml_escape(&Self::etag(data))
                ));
            }
            body.push_str("</d:prop></d:propstat></d:response>");
        };
        let self_is_collection = state.collections.contains(normalized);
        if self_is_collection {
            push_entry(normalized, true, None);
        } else if let Some(data) = state.files.get(normalized) {
            push_entry(normalized, false, Some(data));
        }
        for (name, is_collection) in children {
            let path = format!("{normalized}/{name}");
            if is_collection {
                push_entry(&path, true, None);
            } else if let Some(data) = state.files.get(&path) {
                push_entry(&path, false, Some(data));
            }
        }
        body.push_str("</d:multistatus>");
        let _ = headers;
        Response::builder()
            .status(StatusCode::MULTI_STATUS)
            .header("content-type", "application/xml; charset=utf-8")
            .body(Body::from(body))
            .unwrap()
    }
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn spawn_dav(
    username: &'static str,
    password: &'static str,
) -> (String, tokio::task::JoinHandle<()>) {
    let state = Arc::new(parking_lot::Mutex::new(DavState::default()));
    let server = Arc::new(DavServer {
        state: Arc::clone(&state),
        base_path: "/dav".to_owned(),
    });
    let app = Router::new().fallback(move |request: Request<Body>| {
        let server = Arc::clone(&server);
        async move {
            let (parts, body) = request.into_parts();
            let method = parts.method;
            let path = parts.uri.path().trim_end_matches('/').to_owned();
            let path = path.strip_prefix("/dav").unwrap_or(&path).to_owned();
            let path = path.trim_start_matches('/').to_owned();

            let authorization = parts
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("");
            let expected = format!(
                "Basic {}",
                base64::Engine::encode(
                    &base64::engine::general_purpose::STANDARD,
                    format!("{username}:{password}")
                )
            );
            if authorization != expected {
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(Body::empty())
                    .unwrap();
            }

            let bytes = axum::body::to_bytes(body, 16 * 1024 * 1024)
                .await
                .unwrap_or_default();
            match method {
                method if method.as_str() == "MKCOL" => {
                    let mut state = server.state.lock();
                    DavServer::ensure_parents(&mut state, &path);
                    if state.files.contains_key(&path) {
                        return Response::builder()
                            .status(StatusCode::METHOD_NOT_ALLOWED)
                            .body(Body::empty())
                            .unwrap();
                    }
                    let created = state.collections.insert(path);
                    Response::builder()
                        .status(if created {
                            StatusCode::CREATED
                        } else {
                            StatusCode::METHOD_NOT_ALLOWED
                        })
                        .body(Body::empty())
                        .unwrap()
                }
                Method::PUT => {
                    let mut state = server.state.lock();
                    let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
                    if !parent.is_empty() && !state.collections.contains(parent) {
                        return Response::builder()
                            .status(StatusCode::CONFLICT)
                            .body(Body::empty())
                            .unwrap();
                    }
                    let existing = state.files.get(&path);
                    if parts
                        .headers
                        .get("if-none-match")
                        .is_some_and(|value| value == "*")
                        && existing.is_some()
                    {
                        return Response::builder()
                            .status(StatusCode::PRECONDITION_FAILED)
                            .body(Body::empty())
                            .unwrap();
                    }
                    if let Some(expected) = parts.headers.get("if-match") {
                        if existing.is_none()
                            || existing.map(|data| DavServer::etag(data))
                                != Some(expected.to_str().unwrap_or("").to_owned())
                        {
                            return Response::builder()
                                .status(StatusCode::PRECONDITION_FAILED)
                                .body(Body::empty())
                                .unwrap();
                        }
                    }
                    DavServer::ensure_parents(&mut state, parent);
                    state.files.insert(path.clone(), bytes.to_vec());
                    Response::builder()
                        .status(StatusCode::CREATED)
                        .header("etag", DavServer::etag(&bytes))
                        .body(Body::empty())
                        .unwrap()
                }
                Method::GET => {
                    let state = server.state.lock();
                    let Some(data) = state.files.get(&path) else {
                        return Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Body::empty())
                            .unwrap();
                    };
                    let etag = DavServer::etag(data);
                    if parts
                        .headers
                        .get("if-none-match")
                        .and_then(|value| value.to_str().ok())
                        == Some(etag.as_str())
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
                    let mut state = server.state.lock();
                    if state.files.remove(&path).is_some() {
                        return Response::builder()
                            .status(StatusCode::NO_CONTENT)
                            .body(Body::empty())
                            .unwrap();
                    }
                    if state.collections.remove(&path) {
                        return Response::builder()
                            .status(StatusCode::NO_CONTENT)
                            .body(Body::empty())
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(Body::empty())
                        .unwrap()
                }
                method if method.as_str() == "PROPFIND" => {
                    server.multistatus(&path, &parts.headers)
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
    (format!("http://{address}/dav"), handle)
}

fn config_with(endpoint: String, username: &str, password: &str) -> WebDavConfig {
    WebDavConfig {
        endpoint,
        username: username.to_owned(),
        password: password.to_owned(),
        ..WebDavConfig::default()
    }
}

fn config(endpoint: String) -> WebDavConfig {
    config_with(endpoint, "user", "secret")
}

#[tokio::test]
async fn webdav_crud_cas_and_listing() {
    let (endpoint, handle) = spawn_dav("user", "secret").await;
    let cloud = WebDavCloud::new(config(endpoint)).unwrap();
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

#[tokio::test]
async fn webdav_rejects_bad_credentials() {
    let (endpoint, handle) = spawn_dav("user", "secret").await;
    let cloud = WebDavCloud::new(config_with(endpoint, "user", "wrong")).unwrap();
    let error = cloud.create_repo("demo").await.unwrap_err();
    assert!(matches!(
        error,
        sarua_data_sync::Error::Cloud(ref cloud) if cloud.kind == sarua_data_sync::CloudErrorKind::Auth
    ));
    handle.abort();
}

fn device(name: &str) -> DeviceInfo {
    DeviceInfo::new(name, name, "linux").unwrap()
}

fn repo_options(root: &std::path::Path, name: &str, cloud: Arc<dyn CloudStore>) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        device(name),
        RepoKey::from_bytes([31; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
    options
}

#[tokio::test]
async fn two_repositories_sync_through_webdav() {
    let (endpoint, handle) = spawn_dav("user", "secret").await;
    let cloud: Arc<dyn CloudStore> = Arc::new(WebDavCloud::new(config(endpoint)).unwrap());
    let root = tempfile::tempdir().unwrap();

    let a = Repository::init(repo_options(root.path(), "a", Arc::clone(&cloud)))
        .await
        .unwrap();
    std::fs::create_dir_all(root.path().join("a/data/notes")).unwrap();
    std::fs::write(root.path().join("a/data/notes/a.md"), b"hello").unwrap();
    a.index("a", IndexOptions::default()).await.unwrap();
    a.sync(Default::default()).await.unwrap();

    let b = Repository::init(repo_options(root.path(), "b", Arc::clone(&cloud)))
        .await
        .unwrap();
    b.sync(Default::default()).await.unwrap();
    assert_eq!(
        std::fs::read(root.path().join("b/data/notes/a.md")).unwrap(),
        b"hello"
    );
    handle.abort();
}
