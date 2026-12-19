//! TLS peer server for LAN object transfer.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::connect_info::ConnectInfo;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::task::JoinHandle;

use crate::error::{Error, Result};
use crate::fsutil::read_limited;
use crate::hash::ObjectId;
use crate::hash::random_bytes;
use crate::lan::identity::Identity;
use crate::lan::protocol::{
    AUTH_INFO, HasRequest, HasResponse, IdentityResponse, NONCE_TTL_MS, OBJECT_VERSION,
    PROTOCOL_VERSION, ProofRole, SESSION_TTL_MS, SessionRequest, SessionResponse, derive_key,
    parse_object_id, proof, token_hash, valid_hex_32, valid_nonce, verify_proof,
};
use crate::store::atomic::{from_cbor, to_cbor};
use crate::store::codec::ObjectKind;
use crate::store::layout::RepoLayout;

const MAX_METADATA_BODY: usize = 1024 * 1024;
const MAX_ENCODED_OBJECT: u64 = 64 * 1024 * 1024;
const MAX_HAS_IDS: usize = 4096;

#[derive(Debug)]
struct SessionRecord {
    expires_at_ms: i64,
}

/// Shared server state.
pub(crate) struct PeerServerState {
    pub(crate) identity: Identity,
    auth_key: [u8; 32],
    scope_id: String,
    layout: RepoLayout,
    nonces: Mutex<HashMap<String, i64>>,
    sessions: Mutex<HashMap<String, SessionRecord>>,
    _identity_path: PathBuf,
}

impl std::fmt::Debug for PeerServerState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerServerState")
            .field("device_id", &self.identity.device_id())
            .field("scope_id", &self.scope_id)
            .finish_non_exhaustive()
    }
}

impl PeerServerState {
    pub(crate) fn new(
        identity: Identity,
        repo_key: &crate::options::RepoKey,
        scope_id: String,
        repo_path: PathBuf,
        identity_path: PathBuf,
    ) -> Result<Self> {
        Ok(Self {
            identity,
            auth_key: derive_key(repo_key, AUTH_INFO)?,
            scope_id,
            layout: RepoLayout::new(repo_path),
            nonces: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            _identity_path: identity_path,
        })
    }

    fn now_ms() -> i64 {
        crate::fsutil::now_ms()
    }

    fn authorize(&self, headers: &HeaderMap) -> std::result::Result<(), PeerHttpError> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(PeerHttpError::unauthorized())?;
        if !valid_hex_32(token) {
            return Err(PeerHttpError::unauthorized());
        }
        let hash = token_hash(token);
        let now = Self::now_ms();
        let mut sessions = self.sessions.lock();
        sessions.retain(|_, record| record.expires_at_ms > now);
        if sessions.contains_key(&hash) {
            Ok(())
        } else {
            Err(PeerHttpError::unauthorized())
        }
    }

    fn issue_nonce(&self) -> Result<String> {
        let nonce = hex::encode(random_bytes::<32>()?);
        let now = Self::now_ms();
        let mut nonces = self.nonces.lock();
        nonces.retain(|_, expires| *expires > now);
        nonces.insert(nonce.clone(), now.saturating_add(NONCE_TTL_MS));
        Ok(nonce)
    }

    fn consume_nonce(&self, nonce: &str) -> bool {
        let now = Self::now_ms();
        let mut nonces = self.nonces.lock();
        nonces.retain(|_, expires| *expires > now);
        nonces.remove(nonce).is_some()
    }

    fn issue_token(&self, _device_id: String) -> Result<(String, i64)> {
        let token = hex::encode(random_bytes::<32>()?);
        let expires_at_ms = Self::now_ms().saturating_add(SESSION_TTL_MS);
        let mut sessions = self.sessions.lock();
        sessions.insert(token_hash(&token), SessionRecord { expires_at_ms });
        Ok((token, expires_at_ms))
    }

    fn object_exists(&self, kind: ObjectKind, id: ObjectId) -> bool {
        self.layout.object_path(kind, id).is_file()
    }

    fn read_object(&self, kind: ObjectKind, id: ObjectId) -> Result<Option<Vec<u8>>> {
        let path = self.layout.object_path(kind, id);
        match read_limited(&path, MAX_ENCODED_OBJECT) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[derive(Debug)]
struct PeerHttpError {
    status: StatusCode,
    message: &'static str,
}

impl PeerHttpError {
    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: "unauthorized",
        }
    }

    fn forbidden() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: "forbidden",
        }
    }

    fn bad_request(message: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message,
        }
    }

    fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: "not found",
        }
    }

    fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: "internal error",
        }
    }
}

impl IntoResponse for PeerHttpError {
    fn into_response(self) -> Response {
        (self.status, self.message).into_response()
    }
}

fn guard(peer: SocketAddr) -> std::result::Result<(), PeerHttpError> {
    if crate::lan::protocol::is_private_address(peer.ip()) {
        Ok(())
    } else {
        Err(PeerHttpError::forbidden())
    }
}

fn cbor_response<T: serde::Serialize>(value: &T) -> std::result::Result<Response, PeerHttpError> {
    let bytes = to_cbor(value).map_err(|_| PeerHttpError::internal())?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/cbor")
        .body(axum::body::Body::from(bytes))
        .map_err(|_| PeerHttpError::internal())
}

#[derive(Deserialize)]
struct IdentityQuery {
    nonce: String,
}

async fn identity(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Query(query): Query<IdentityQuery>,
) -> std::result::Result<Response, PeerHttpError> {
    guard(peer)?;
    if !valid_nonce(&query.nonce) {
        return Err(PeerHttpError::bad_request("invalid nonce"));
    }
    let server_nonce = state.issue_nonce().map_err(|_| PeerHttpError::internal())?;
    let cert_hash = state.identity.cert_hash_hex();
    let server_proof = proof(
        &state.auth_key,
        ProofRole::Server,
        PROTOCOL_VERSION,
        &state.scope_id,
        &query.nonce,
        &server_nonce,
        "",
        &cert_hash,
    );
    cbor_response(&IdentityResponse {
        protocol: PROTOCOL_VERSION,
        object_version: OBJECT_VERSION,
        device_id: state.identity.device_id().to_owned(),
        cert_hash,
        server_nonce,
        proof: server_proof,
    })
}

async fn session(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    body: Bytes,
) -> std::result::Result<Response, PeerHttpError> {
    guard(peer)?;
    let request: SessionRequest =
        from_cbor(&body).map_err(|_| PeerHttpError::bad_request("invalid session request"))?;
    if request.protocol != PROTOCOL_VERSION {
        return Err(PeerHttpError::bad_request("unsupported protocol"));
    }
    if !valid_nonce(&request.client_nonce) || !valid_nonce(&request.server_nonce) {
        return Err(PeerHttpError::bad_request("invalid nonce"));
    }
    if !valid_hex_32(&request.client_cert_hash) || !valid_hex_32(&request.device_id) {
        return Err(PeerHttpError::bad_request("invalid identity"));
    }
    if !state.consume_nonce(&request.server_nonce) {
        return Err(PeerHttpError::bad_request("unknown or replayed nonce"));
    }
    let server_cert_hash = state.identity.cert_hash_hex();
    let expected = proof(
        &state.auth_key,
        ProofRole::Client,
        PROTOCOL_VERSION,
        &state.scope_id,
        &request.client_nonce,
        &request.server_nonce,
        &request.client_cert_hash,
        &server_cert_hash,
    );
    if !verify_proof(&expected, &request.proof) {
        return Err(PeerHttpError::unauthorized());
    }
    let (token, expires_at_ms) = state
        .issue_token(request.device_id)
        .map_err(|_| PeerHttpError::internal())?;
    let server_proof = proof(
        &state.auth_key,
        ProofRole::Server,
        PROTOCOL_VERSION,
        &state.scope_id,
        &request.client_nonce,
        &request.server_nonce,
        &request.client_cert_hash,
        &server_cert_hash,
    );
    cbor_response(&SessionResponse {
        protocol: PROTOCOL_VERSION,
        token,
        expires_at_ms,
        proof: server_proof,
    })
}

async fn has(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, PeerHttpError> {
    guard(peer)?;
    state.authorize(&headers)?;
    let request: HasRequest =
        from_cbor(&body).map_err(|_| PeerHttpError::bad_request("invalid has request"))?;
    if request.chunks.len() > MAX_HAS_IDS || request.files.len() > MAX_HAS_IDS {
        return Err(PeerHttpError::bad_request("too many IDs"));
    }
    let chunks = request
        .chunks
        .iter()
        .map(|value| {
            parse_object_id(value)
                .map(|id| state.object_exists(ObjectKind::Chunk, id))
                .unwrap_or(false)
        })
        .collect();
    let files = request
        .files
        .iter()
        .map(|value| {
            parse_object_id(value)
                .map(|id| state.object_exists(ObjectKind::File, id))
                .unwrap_or(false)
        })
        .collect();
    cbor_response(&HasResponse { chunks, files })
}

async fn chunk_object(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Response, PeerHttpError> {
    object_response(state, peer, headers, ObjectKind::Chunk, &id)
}

async fn file_object(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> std::result::Result<Response, PeerHttpError> {
    object_response(state, peer, headers, ObjectKind::File, &id)
}

fn object_response(
    state: Arc<PeerServerState>,
    peer: SocketAddr,
    headers: HeaderMap,
    kind: ObjectKind,
    value: &str,
) -> std::result::Result<Response, PeerHttpError> {
    guard(peer)?;
    state.authorize(&headers)?;
    let id = parse_object_id(value).map_err(|_| PeerHttpError::bad_request("invalid ID"))?;
    let bytes = state
        .read_object(kind, id)
        .map_err(|_| PeerHttpError::internal())?
        .ok_or_else(PeerHttpError::not_found)?;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CACHE_CONTROL, "no-store")
        .body(axum::body::Body::from(bytes))
        .map_err(|_| PeerHttpError::internal())
}

async fn commit(
    State(state): State<Arc<PeerServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> std::result::Result<StatusCode, PeerHttpError> {
    guard(peer)?;
    state.authorize(&headers)?;
    Ok(StatusCode::NO_CONTENT)
}

fn router(state: Arc<PeerServerState>) -> Router {
    Router::new()
        .route("/v1/identity", get(identity))
        .route("/v1/session", post(session))
        .route("/v1/has", post(has))
        .route("/v1/objects/chunks/{id}", get(chunk_object))
        .route("/v1/objects/files/{id}", get(file_object))
        .route("/v1/commit", post(commit))
        .layer(DefaultBodyLimit::max(MAX_METADATA_BODY))
        .with_state(state)
}

/// Starts the TLS peer server and returns the bound address and task handle.
pub(crate) async fn start_server(
    state: Arc<PeerServerState>,
    listen: SocketAddr,
) -> Result<(SocketAddr, JoinHandle<()>)> {
    if !listen.ip().is_unspecified() && !crate::lan::protocol::is_private_address(listen.ip()) {
        return Err(Error::Protocol(format!(
            "LAN server refuses to bind non-private address {}",
            listen.ip()
        )));
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let certificate = rustls::pki_types::CertificateDer::from(state.identity.cert_der().to_vec());
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(
        state.identity.key_der().to_vec(),
    ));
    let server_config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| Error::Protocol(format!("cannot configure LAN TLS: {error}")))?
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .map_err(|error| Error::Protocol(format!("cannot configure LAN certificate: {error}")))?;
    let tls =
        axum_server::tls_rustls::RustlsConfig::from_config(std::sync::Arc::new(server_config));
    let std_listener = std::net::TcpListener::bind(listen)?;
    let actual = std_listener.local_addr()?;
    if !actual.ip().is_unspecified() && !crate::lan::protocol::is_private_address(actual.ip()) {
        return Err(Error::Protocol(
            "LAN server bound a non-private address".to_owned(),
        ));
    }
    std_listener.set_nonblocking(true)?;
    let app = router(state);
    let handle = tokio::spawn(async move {
        let service = app.into_make_service_with_connect_info::<SocketAddr>();
        let Ok(server) = axum_server::from_tcp_rustls(std_listener, tls) else {
            return;
        };
        if let Err(error) = server.serve(service).await {
            // The manager stops the task during shutdown; no further reporting
            // channel is available here.
            let _ = error;
        }
    });
    Ok((actual, handle))
}

/// Returns true when an address is acceptable for a LAN bind.
#[must_use]
pub fn can_bind(address: IpAddr) -> bool {
    address.is_unspecified() || crate::lan::protocol::is_private_address(address)
}
