//! Object sources used for peer-assisted and on-demand downloads.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;
use crate::hash::ObjectId;
use crate::model::FileManifest;

/// Source of authenticated plaintext chunks.
#[async_trait]
pub trait ChunkSource: Send + Sync + Debug {
    /// Returns the plaintext bytes of a chunk. Implementations must verify the
    /// returned content against `id`.
    async fn chunk(&self, id: ObjectId) -> Result<Vec<u8>>;
}

/// Source of authenticated file manifests and chunks.
#[async_trait]
pub trait ObjectSource: ChunkSource {
    /// Returns a verified file manifest.
    async fn file(&self, id: ObjectId) -> Result<Arc<FileManifest>>;

    /// Reports which chunk IDs are immediately available. A source may return
    /// `None` when it does not implement availability probing.
    async fn has_chunks(&self, _ids: &[ObjectId]) -> Result<Option<Vec<bool>>> {
        Ok(None)
    }

    /// Optional commit notification used by LAN peers after a cloud ref update.
    async fn notify_commit(&self) -> Result<()> {
        Ok(())
    }
}
