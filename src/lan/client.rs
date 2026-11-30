//! HTTPS client used to fetch objects from LAN peers.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Mutex;

use crate::error::{Error, Result};
use crate::hash::{ObjectId, random_bytes};
use crate::lan::identity::Identity;
use crate::lan::protocol::{
    AUTH_INFO, HasRequest, HasResponse, IdentityResponse, OBJECT_VERSION, PROTOCOL_VERSION,
    ProofRole, SessionRequest, SessionResponse, derive_key, proof, verify_proof,
};
use crate::model::FileManifest;
use crate::options::RepoKey;
use crate::store::atomic::{from_cbor, to_cbor};
use crate::store::codec::{Codec, ObjectKind};

const MAX_CHUNK_RESPONSE: u64 = 64 * 1024 * 1024;
const MAX_FILE_RESPONSE: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Debug)]
struct PeerSession {
    token: String,
    expires_at_ms: i64,
}

/// A connection to one LAN peer.
#[derive(Clone)]
pub(crate) struct PeerClient {
    base: String,
    address: SocketAddr,
    client: reqwest::Client,
    codec: Codec,
    auth_key: [u8; 32],
    scope_id: String,
    local_cert_hash: String,
    local_device_id: String,
    session: Arc<Mutex<Option<PeerSession>>>,
}

impl std::fmt::Debug for PeerClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerClient")
            .field("address", &self.address)
            .field("device_id", &self.local_device_id)
            .finish_non_exhaustive()
    }
}

impl PeerClient {
    pub(crate) fn new(
        address: SocketAddr,
        local_identity: &Identity,
        repo_key: &RepoKey,
        scope_id: &str,
        timeout: Duration,
    ) -> Result<Self> {
        if !crate::lan::protocol::is_private_address(address.ip()) {
            return Err(Error::Protocol(format!(
                "LAN peer address must be private: {address}"
            )));
        }
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .timeout(timeout)
            .build()
            .map_err(|error| Error::Protocol(format!("cannot build LAN peer client: {error}")))?;
        let host = match address.ip() {
            std::net::IpAddr::V4(ip) => format!("{ip}:{}", address.port()),
            std::net::IpAddr::V6(ip) => format!("[{ip}]:{}", address.port()),
        };
        Ok(Self {
            base: format!("https://{host}"),
            address,
            client,
            codec: Codec::new(repo_key.clone()),
            auth_key: derive_key(repo_key, AUTH_INFO)?,
            scope_id: scope_id.to_owned(),
            local_cert_hash: local_identity.cert_hash_hex(),
            local_device_id: local_identity.device_id().to_owned(),
            session: Arc::new(Mutex::new(None)),
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    async fn authenticate(&self) -> Result<PeerSession> {
        let client_nonce = hex::encode(random_bytes::<32>()?);
        let url = format!("{}/v1/identity?nonce={client_nonce}", self.base);
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(peer_network_error)?;
        if !response.status().is_success() {
            return Err(Error::Protocol(format!(
                "LAN peer identity request failed with HTTP {}",
                response.status()
            )));
        }
        let bytes = response.bytes().await.map_err(peer_network_error)?;
        let identity: IdentityResponse = from_cbor(&bytes)
            .map_err(|_| Error::Protocol("invalid LAN identity response".to_owned()))?;
        if identity.protocol != PROTOCOL_VERSION || identity.object_version != OBJECT_VERSION {
            return Err(Error::Protocol(
                "LAN peer uses an unsupported protocol version".to_owned(),
            ));
        }
        if !crate::lan::protocol::valid_nonce(&identity.server_nonce)
            || !crate::lan::protocol::valid_hex_32(&identity.cert_hash)
            || !crate::lan::protocol::valid_hex_32(&identity.device_id)
        {
            return Err(Error::Protocol(
                "LAN peer identity contains invalid fields".to_owned(),
            ));
        }
        let expected = proof(
            &self.auth_key,
            ProofRole::Server,
            PROTOCOL_VERSION,
            &self.scope_id,
            &client_nonce,
            &identity.server_nonce,
            "",
            &identity.cert_hash,
        );
        if !verify_proof(&expected, &identity.proof) {
            return Err(Error::Protocol(
                "LAN peer failed authentication; wrong repository key or scope".to_owned(),
            ));
        }

        let request = SessionRequest {
            protocol: PROTOCOL_VERSION,
            device_id: self.local_device_id.clone(),
            client_cert_hash: self.local_cert_hash.clone(),
            client_nonce: client_nonce.clone(),
            server_nonce: identity.server_nonce.clone(),
            proof: proof(
                &self.auth_key,
                ProofRole::Client,
                PROTOCOL_VERSION,
                &self.scope_id,
                &client_nonce,
                &identity.server_nonce,
                &self.local_cert_hash,
                &identity.cert_hash,
            ),
        };
        let body = to_cbor(&request)?;
        let response = self
            .client
            .post(format!("{}/v1/session", self.base))
            .header(reqwest::header::CONTENT_TYPE, "application/cbor")
            .body(body)
            .send()
            .await
            .map_err(peer_network_error)?;
        if !response.status().is_success() {
            return Err(Error::Protocol(format!(
                "LAN peer session request failed with HTTP {}",
                response.status()
            )));
        }
        let bytes = response.bytes().await.map_err(peer_network_error)?;
        let session: SessionResponse = from_cbor(&bytes)
            .map_err(|_| Error::Protocol("invalid LAN session response".to_owned()))?;
        if session.protocol != PROTOCOL_VERSION
            || !crate::lan::protocol::valid_hex_32(&session.token)
        {
            return Err(Error::Protocol(
                "LAN peer session response contains invalid fields".to_owned(),
            ));
        }
        let expected = proof(
            &self.auth_key,
            ProofRole::Server,
            PROTOCOL_VERSION,
            &self.scope_id,
            &client_nonce,
            &identity.server_nonce,
            &self.local_cert_hash,
            &identity.cert_hash,
        );
        if !verify_proof(&expected, &session.proof) {
            return Err(Error::Protocol(
                "LAN peer failed session authentication".to_owned(),
            ));
        }
        Ok(PeerSession {
            token: session.token,
            expires_at_ms: session.expires_at_ms,
        })
    }

    async fn token(&self) -> Result<String> {
        let mut guard = self.session.lock().await;
        let now = crate::fsutil::now_ms();
        if let Some(session) = guard.as_ref() {
            if session.expires_at_ms > now + 30_000 {
                return Ok(session.token.clone());
            }
        }
        let session = self.authenticate().await?;
        let token = session.token.clone();
        *guard = Some(session);
        Ok(token)
    }

    async fn clear_session(&self) {
        *self.session.lock().await = None;
    }

    async fn get_object(&self, kind: ObjectKind, id: ObjectId) -> Result<Bytes> {
        let path = match kind {
            ObjectKind::Chunk => "chunks",
            ObjectKind::File => "files",
            _ => {
                return Err(Error::Protocol(
                    "LAN peers only serve chunks and file manifests".to_owned(),
                ));
            }
        };
        for attempt in 0..2 {
            let token = self.token().await?;
            let response = self
                .client
                .get(format!("{}/v1/objects/{path}/{}", self.base, id.to_hex()))
                .bearer_auth(&token)
                .send()
                .await
                .map_err(peer_network_error)?;
            if matches!(response.status().as_u16(), 401 | 403) && attempt == 0 {
                self.clear_session().await;
                continue;
            }
            if !response.status().is_success() {
                return Err(Error::NotFoundObject(format!(
                    "LAN peer object {id} returned HTTP {}",
                    response.status()
                )));
            }
            let limit = match kind {
                ObjectKind::Chunk => MAX_CHUNK_RESPONSE,
                _ => MAX_FILE_RESPONSE,
            };
            if response.content_length().is_some_and(|size| size > limit) {
                return Err(Error::ObjectTooLarge(
                    response.content_length().unwrap_or(0),
                ));
            }
            let bytes = response.bytes().await.map_err(peer_network_error)?;
            if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > limit {
                return Err(Error::ObjectTooLarge(
                    u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                ));
            }
            return Ok(bytes);
        }
        Err(Error::Protocol(
            "LAN peer rejected the session token".to_owned(),
        ))
    }

    pub(crate) async fn chunk(&self, id: ObjectId) -> Result<Vec<u8>> {
        let encoded = self.get_object(ObjectKind::Chunk, id).await?;
        let plaintext = self.codec.decode(ObjectKind::Chunk, &encoded)?;
        if crate::hash::hash_chunk(&plaintext) != id {
            return Err(Error::Protocol(
                "LAN peer returned a chunk with a mismatched hash".to_owned(),
            ));
        }
        Ok(plaintext)
    }

    pub(crate) async fn file(&self, id: ObjectId) -> Result<Arc<FileManifest>> {
        let encoded = self.get_object(ObjectKind::File, id).await?;
        let plaintext = self.codec.decode(ObjectKind::File, &encoded)?;
        let file: FileManifest = from_cbor(&plaintext)?;
        file.validate()?;
        if file.id()? != id {
            return Err(Error::Protocol(
                "LAN peer returned a file manifest with a mismatched ID".to_owned(),
            ));
        }
        Ok(Arc::new(file))
    }

    pub(crate) async fn has(
        &self,
        chunks: &[ObjectId],
        files: &[ObjectId],
    ) -> Result<(Vec<bool>, Vec<bool>)> {
        let token = self.token().await?;
        let request = HasRequest {
            chunks: chunks.iter().map(|id| id.to_hex()).collect(),
            files: files.iter().map(|id| id.to_hex()).collect(),
        };
        let body = to_cbor(&request)?;
        let response = self
            .client
            .post(format!("{}/v1/has", self.base))
            .bearer_auth(&token)
            .header(reqwest::header::CONTENT_TYPE, "application/cbor")
            .body(body)
            .send()
            .await
            .map_err(peer_network_error)?;
        if !response.status().is_success() {
            return Err(Error::Protocol(format!(
                "LAN peer availability probe failed with HTTP {}",
                response.status()
            )));
        }
        let bytes = response.bytes().await.map_err(peer_network_error)?;
        let response: HasResponse = from_cbor(&bytes)
            .map_err(|_| Error::Protocol("invalid LAN availability response".to_owned()))?;
        if response.chunks.len() != chunks.len() || response.files.len() != files.len() {
            return Err(Error::Protocol(
                "LAN peer availability response length mismatch".to_owned(),
            ));
        }
        Ok((response.chunks, response.files))
    }

    pub(crate) async fn notify_commit(&self) -> Result<()> {
        let token = self.token().await?;
        let response = self
            .client
            .post(format!("{}/v1/commit", self.base))
            .bearer_auth(&token)
            .send()
            .await
            .map_err(peer_network_error)?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(Error::Protocol(format!(
                "LAN peer commit notification failed with HTTP {}",
                response.status()
            )))
        }
    }
}

fn peer_network_error(error: reqwest::Error) -> Error {
    Error::Protocol(format!("LAN peer request failed: {error}"))
}
