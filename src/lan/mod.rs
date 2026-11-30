//! LAN peer sync: discovery, authenticated TLS object transfer, and fallback.
//!
//! LAN peers are read-only object sources. They never publish refs or mutate a
//! peer repository. Both sides prove possession of the repository key with
//! HMAC proofs bound to certificate hashes and nonces; TLS protects transport.

pub mod client;
pub mod discovery;
pub mod identity;
pub mod protocol;
pub mod server;
pub mod source;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use mdns_sd::{ServiceDaemon, ServiceEvent};
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::error::{Error, Result};
use crate::lan::client::PeerClient;
use crate::lan::identity::Identity;
use crate::lan::protocol::{DISCOVERY_INFO, derive_key};
use crate::lan::server::{PeerServerState, start_server};
use crate::lan::source::LanObjectSource;
use crate::options::RepoKey;
use crate::repo::Repository;
use crate::sync::source::ObjectSource;

pub use identity::Identity as LanIdentity;

/// Options for a LAN manager.
#[derive(Clone, Debug)]
pub struct LanOptions {
    /// Path to the persisted identity key and certificate.
    pub identity_path: std::path::PathBuf,
    /// Opaque scope digest. Peers must use the same value and repository key.
    pub scope_id: String,
    /// TLS listen address. Defaults to loopback with an ephemeral port.
    pub listen: SocketAddr,
    /// Advertise through mDNS and accept matching discovered peers.
    pub advertise: bool,
    /// Manual peer addresses.
    pub peers: Vec<SocketAddr>,
    /// Request timeout.
    pub timeout: Duration,
    /// Bounded network concurrency hint.
    pub concurrency: usize,
}

impl Default for LanOptions {
    fn default() -> Self {
        Self {
            identity_path: std::path::PathBuf::from("sarua-lan-identity.cbor"),
            scope_id: "default".to_owned(),
            listen: SocketAddr::from(([127, 0, 0, 1], 0)),
            advertise: false,
            peers: Vec::new(),
            timeout: Duration::from_secs(30),
            concurrency: 4,
        }
    }
}

impl LanOptions {
    /// Validates options.
    pub fn validate(&self) -> Result<()> {
        if self.scope_id.is_empty() || self.scope_id.len() > 4096 {
            return Err(Error::Protocol(
                "LAN scope must be between 1 and 4096 characters".to_owned(),
            ));
        }
        if self.scope_id.chars().any(char::is_control) {
            return Err(Error::Protocol(
                "LAN scope contains a control character".to_owned(),
            ));
        }
        if self.identity_path.as_os_str().is_empty() {
            return Err(Error::InvalidPath(
                "LAN identity path must not be empty".to_owned(),
            ));
        }
        if !server::can_bind(self.listen.ip()) {
            return Err(Error::Protocol(
                "LAN listen address must be unspecified or private".to_owned(),
            ));
        }
        if self.concurrency == 0 || self.concurrency > 256 {
            return Err(Error::Protocol(
                "LAN concurrency must be between 1 and 256".to_owned(),
            ));
        }
        if self.timeout.is_zero() {
            return Err(Error::Protocol(
                "LAN timeout must be greater than zero".to_owned(),
            ));
        }
        for peer in &self.peers {
            if !protocol::is_private_address(peer.ip()) {
                return Err(Error::Protocol(format!(
                    "LAN peer address must be private: {peer}"
                )));
            }
        }
        Ok(())
    }
}

struct ManagerInner {
    repository: Repository,
    source: Arc<LanObjectSource>,
    identity: Identity,
    repo_key: RepoKey,
    scope_id: String,
    discovery_key: [u8; 32],
    address: SocketAddr,
    timeout: Duration,
    server_task: Mutex<Option<JoinHandle<()>>>,
    mdns: Mutex<Option<ServiceDaemon>>,
    mdns_task: Mutex<Option<JoinHandle<()>>>,
    stopped: AtomicBool,
}

impl std::fmt::Debug for ManagerInner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LanManager")
            .field("address", &self.address)
            .field("scope_id", &self.scope_id)
            .field("device_id", &self.identity.device_id())
            .field("peers", &self.source.peers().len())
            .finish_non_exhaustive()
    }
}

impl ManagerInner {
    fn add_peer_address(&self, address: SocketAddr) -> Result<()> {
        if !protocol::is_private_address(address.ip()) {
            return Err(Error::Protocol(format!(
                "LAN peer address must be private: {address}"
            )));
        }
        if self
            .source
            .peers()
            .iter()
            .any(|peer| peer.address() == address)
        {
            return Ok(());
        }
        let peer = PeerClient::new(
            address,
            &self.identity,
            &self.repo_key,
            &self.scope_id,
            self.timeout,
        )?;
        self.source.add_peer(Arc::new(peer));
        Ok(())
    }
}

impl Drop for ManagerInner {
    fn drop(&mut self) {
        if let Some(task) = self.server_task.lock().take() {
            task.abort();
        }
        if let Some(task) = self.mdns_task.lock().take() {
            task.abort();
        }
        if let Some(daemon) = self.mdns.lock().take() {
            let _ = daemon.shutdown();
        }
    }
}

/// A running LAN manager and peer source.
#[derive(Clone)]
pub struct Manager {
    inner: Arc<ManagerInner>,
}

impl std::fmt::Debug for Manager {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(formatter)
    }
}

impl Manager {
    /// Starts a peer server, installs the object source on the repository, and
    /// optionally advertises through mDNS.
    pub async fn start<R>(repository: R, options: LanOptions) -> Result<Self>
    where
        R: std::borrow::Borrow<Repository>,
    {
        options.validate()?;
        let repository = repository.borrow().clone();
        let repo_key = repository.repo_key_inner();
        let identity = Identity::load_or_create(&options.identity_path)?;
        let discovery_key = derive_key(&repo_key, DISCOVERY_INFO)?;
        let server_state = Arc::new(PeerServerState::new(
            identity.clone(),
            &repo_key,
            options.scope_id.clone(),
            repository.repo_path().to_path_buf(),
            options.identity_path.clone(),
        )?);
        let (address, server_task) = start_server(server_state, options.listen).await?;

        let source = Arc::new(LanObjectSource::new());
        let inner = Arc::new(ManagerInner {
            repository: repository.clone(),
            source: Arc::clone(&source),
            identity,
            repo_key: repo_key.clone(),
            scope_id: options.scope_id.clone(),
            discovery_key,
            address,
            timeout: options.timeout,
            server_task: Mutex::new(Some(server_task)),
            mdns: Mutex::new(None),
            mdns_task: Mutex::new(None),
            stopped: AtomicBool::new(false),
        });

        for peer in &options.peers {
            inner.add_peer_address(*peer)?;
        }
        if options.advertise {
            Self::start_discovery(&inner);
        }
        repository
            .set_object_source(Arc::clone(&source) as Arc<dyn ObjectSource>)
            .await;
        Ok(Self { inner })
    }

    fn start_discovery(inner: &Arc<ManagerInner>) {
        let Ok(daemon) = ServiceDaemon::new() else {
            return;
        };
        let Ok(info) = discovery::service_info(
            &inner.identity,
            &inner.discovery_key,
            &inner.scope_id,
            inner.address,
        ) else {
            return;
        };
        if daemon.register(info).is_err() {
            return;
        }
        let Ok(receiver) = daemon.browse(discovery::SERVICE_TYPE) else {
            return;
        };
        let weak = Arc::downgrade(inner);
        let task = tokio::spawn(async move {
            while let Ok(event) = receiver.recv_async().await {
                if let ServiceEvent::ServiceResolved(resolved) = event {
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    if let Some(address) = discovery::peer_from_resolved(
                        &resolved,
                        &inner.discovery_key,
                        &inner.scope_id,
                        inner.identity.device_id(),
                    ) {
                        let _ = inner.add_peer_address(address);
                    }
                }
            }
        });
        *inner.mdns.lock() = Some(daemon);
        *inner.mdns_task.lock() = Some(task);
    }

    /// Bound TLS address.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.inner.address
    }

    /// Auth key fingerprint (for diagnostics only; never a secret).
    #[must_use]
    pub fn discovery_scope(&self) -> String {
        discovery::scope_hash(&self.inner.scope_id)
    }

    /// Adds a manual peer.
    pub fn add_peer(&self, address: SocketAddr) -> Result<()> {
        self.inner.add_peer_address(address)
    }

    /// Removes a manual or discovered peer.
    pub fn remove_peer(&self, address: SocketAddr) {
        self.inner.source.remove_peer(address);
    }

    /// Number of configured peers.
    #[must_use]
    pub fn peer_count(&self) -> usize {
        self.inner.source.peers().len()
    }

    /// Returns the peer-backed source.
    #[must_use]
    pub fn source(&self) -> Arc<dyn ObjectSource> {
        Arc::clone(&self.inner.source) as Arc<dyn ObjectSource>
    }

    /// Stops the server, discovery, and uninstalls the source.
    pub async fn shutdown(&self) {
        if self.inner.stopped.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(task) = self.inner.mdns_task.lock().take() {
            task.abort();
        }
        if let Some(daemon) = self.inner.mdns.lock().take() {
            let _ = daemon.shutdown();
        }
        if let Some(task) = self.inner.server_task.lock().take() {
            task.abort();
        }
        self.inner.repository.clear_object_source().await;
    }
}
