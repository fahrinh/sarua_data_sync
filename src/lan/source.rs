//! ObjectSource adapter over LAN peers.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::RwLock;

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::lan::client::PeerClient;
use crate::model::FileManifest;
use crate::sync::source::{ChunkSource, ObjectSource};

/// Peer-backed object source with ordered fallback across peers.
pub(crate) struct LanObjectSource {
    peers: RwLock<Vec<Arc<PeerClient>>>,
}

impl std::fmt::Debug for LanObjectSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LanObjectSource")
            .field("peers", &self.peers.read().len())
            .finish()
    }
}

impl LanObjectSource {
    pub(crate) fn new() -> Self {
        Self {
            peers: RwLock::new(Vec::new()),
        }
    }

    pub(crate) fn add_peer(&self, peer: Arc<PeerClient>) {
        let address = peer.address();
        let mut peers = self.peers.write();
        if peers.iter().any(|existing| existing.address() == address) {
            return;
        }
        peers.push(peer);
    }

    pub(crate) fn remove_peer(&self, address: std::net::SocketAddr) {
        self.peers.write().retain(|peer| peer.address() != address);
    }

    pub(crate) fn peers(&self) -> Vec<Arc<PeerClient>> {
        self.peers.read().clone()
    }
}

#[async_trait]
impl ChunkSource for LanObjectSource {
    async fn chunk(&self, id: ObjectId) -> Result<Vec<u8>> {
        let peers = self.peers();
        if peers.is_empty() {
            return Err(Error::NotFoundObject(format!(
                "no LAN peers are configured for chunk {id}"
            )));
        }
        let mut last_error = None;
        for peer in peers {
            match peer.chunk(id).await {
                Ok(data) => return Ok(data),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::NotFoundObject(id.to_hex())))
    }
}

#[async_trait]
impl ObjectSource for LanObjectSource {
    async fn file(&self, id: ObjectId) -> Result<Arc<FileManifest>> {
        let peers = self.peers();
        if peers.is_empty() {
            return Err(Error::NotFoundObject(format!(
                "no LAN peers are configured for file {id}"
            )));
        }
        let mut last_error = None;
        for peer in peers {
            match peer.file(id).await {
                Ok(file) => return Ok(file),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::NotFoundObject(id.to_hex())))
    }

    async fn has_chunks(&self, ids: &[ObjectId]) -> Result<Option<Vec<bool>>> {
        let peers = self.peers();
        if peers.is_empty() {
            return Ok(None);
        }
        let mut available = vec![false; ids.len()];
        for peer in peers {
            if let Ok((chunks, _)) = peer.has(ids, &[]).await {
                for (index, present) in chunks.into_iter().enumerate() {
                    available[index] |= present;
                }
            }
        }
        Ok(Some(available))
    }

    async fn notify_commit(&self) -> Result<()> {
        for peer in self.peers() {
            let _ = peer.notify_commit().await;
        }
        Ok(())
    }
}
