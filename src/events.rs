//! Typed progress events and traffic statistics.

use serde::{Deserialize, Serialize};

use crate::fsutil::RelPath;
use crate::hash::ObjectId;
use crate::model::{ConflictSide, ConflictType};

/// Counters describing sync traffic.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficStats {
    /// Files downloaded from the cloud.
    pub download_file_count: u64,
    /// Chunks downloaded from the cloud.
    pub download_chunk_count: u64,
    /// Bytes downloaded from the cloud.
    pub download_bytes: u64,
    /// Files downloaded from LAN peers.
    pub peer_download_file_count: u64,
    /// Chunks downloaded from LAN peers.
    pub peer_download_chunk_count: u64,
    /// Bytes downloaded from LAN peers.
    pub peer_download_bytes: u64,
    /// Number of peer attempts that fell back to the cloud.
    pub peer_fallback_count: u64,
    /// Files uploaded.
    pub upload_file_count: u64,
    /// Chunks uploaded.
    pub upload_chunk_count: u64,
    /// Bytes uploaded.
    pub upload_bytes: u64,
    /// Cloud API GET calls.
    pub api_get: u64,
    /// Cloud API PUT calls.
    pub api_put: u64,
}

impl TrafficStats {
    /// Adds another set of counters.
    pub fn merge(&mut self, other: &Self) {
        self.download_file_count += other.download_file_count;
        self.download_chunk_count += other.download_chunk_count;
        self.download_bytes += other.download_bytes;
        self.peer_download_file_count += other.peer_download_file_count;
        self.peer_download_chunk_count += other.peer_download_chunk_count;
        self.peer_download_bytes += other.peer_download_bytes;
        self.peer_fallback_count += other.peer_fallback_count;
        self.upload_file_count += other.upload_file_count;
        self.upload_chunk_count += other.upload_chunk_count;
        self.upload_bytes += other.upload_bytes;
        self.api_get += other.api_get;
        self.api_put += other.api_put;
    }
}

/// Typed sync/index/checkout event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncEvent {
    /// A workspace scan started.
    ScanStarted {
        /// Total entries, when known.
        total: Option<u64>,
    },
    /// A file was indexed.
    FileIndexed {
        /// Path.
        path: RelPath,
        /// File size.
        size: u64,
        /// One-based count.
        count: u64,
        /// Total files, when known.
        total: Option<u64>,
    },
    /// Checkout progress for one file.
    CheckoutProgress {
        /// Path.
        path: RelPath,
        /// Bytes written.
        written: u64,
        /// File size.
        size: u64,
        /// One-based count.
        count: usize,
        /// Total files.
        total: usize,
    },
    /// A sync plan was computed.
    SyncPlan {
        /// Local latest ID.
        local_id: Option<ObjectId>,
        /// Cloud latest ID.
        cloud_id: Option<ObjectId>,
        /// Local writes.
        upserts: usize,
        /// Local removes.
        removes: usize,
        /// Conflicts.
        conflicts: usize,
    },
    /// Bytes downloaded.
    DownloadProgress {
        /// Bytes downloaded so far.
        bytes: u64,
        /// Objects downloaded so far.
        count: u64,
        /// Total objects, when known.
        total: Option<u64>,
    },
    /// Bytes uploaded.
    UploadProgress {
        /// Bytes uploaded so far.
        bytes: u64,
        /// Objects uploaded so far.
        count: u64,
        /// Total objects, when known.
        total: Option<u64>,
    },
    /// Cloud lock state changed.
    CloudLock {
        /// True when acquired, false when released.
        acquired: bool,
    },
    /// A logical conflict was resolved.
    Conflict {
        /// Path.
        path: RelPath,
        /// Conflict type.
        conflict_type: ConflictType,
        /// Winning side.
        winner: ConflictSide,
    },
    /// The operation completed.
    Completed {
        /// Whether workspace data changed.
        data_changed: bool,
        /// Number of conflicts.
        conflicts: usize,
        /// Number of history entries.
        history: usize,
    },
}

/// Alias emphasizing progress events.
pub type ProgressEvent = SyncEvent;

/// Observer for typed sync events.
pub trait SyncObserver: Send + Sync {
    /// Receives one event. Implementations must not block the async runtime.
    fn on_event(&self, event: &SyncEvent);
}

/// Observer that discards all events.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopObserver;

impl SyncObserver for NoopObserver {
    fn on_event(&self, _event: &SyncEvent) {}
}

/// Observer backed by an unbounded Tokio channel.
#[derive(Clone, Debug)]
pub struct ChannelObserver {
    sender: tokio::sync::mpsc::UnboundedSender<SyncEvent>,
}

impl ChannelObserver {
    /// Creates an observer and its receiving end.
    #[must_use]
    pub fn channel() -> (Self, tokio::sync::mpsc::UnboundedReceiver<SyncEvent>) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        (Self { sender }, receiver)
    }
}

impl SyncObserver for ChannelObserver {
    fn on_event(&self, event: &SyncEvent) {
        let _ = self.sender.send(event.clone());
    }
}
