//! Typed errors used throughout the library.

use std::fmt;

/// Result alias used by the library.
pub type Result<T> = std::result::Result<T, Error>;

/// Category of a cloud backend failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloudErrorKind {
    /// The requested object does not exist.
    NotFound,
    /// Credentials are missing, invalid, or rejected.
    Auth,
    /// The account is not allowed to perform the operation.
    Forbidden,
    /// The provider asked the client to slow down.
    RateLimited,
    /// The provider is temporarily unavailable.
    Unavailable,
    /// A conditional write lost a race.
    Conflict,
    /// The client clock is too far from the provider clock.
    TimeSkew,
    /// The provider returned a malformed/unexpected response.
    Protocol,
    /// Any other backend failure.
    Other,
}

/// A backend-independent cloud error.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{kind:?}: {message}")]
pub struct CloudError {
    /// Failure category.
    pub kind: CloudErrorKind,
    /// Human-readable message. Must never contain secrets or signed URLs.
    pub message: String,
    /// Whether a bounded retry may succeed.
    pub retryable: bool,
}

impl CloudError {
    /// Creates a new cloud error.
    #[must_use]
    pub fn new(kind: CloudErrorKind, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            kind,
            message: message.into(),
            retryable,
        }
    }

    /// Creates a not-found error.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(CloudErrorKind::NotFound, message, false)
    }

    /// Creates an authentication error.
    #[must_use]
    pub fn auth(message: impl Into<String>) -> Self {
        Self::new(CloudErrorKind::Auth, message, false)
    }

    /// Creates a conditional-write conflict.
    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(CloudErrorKind::Conflict, message, false)
    }

    /// Creates a retryable service-unavailable error.
    #[must_use]
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(CloudErrorKind::Unavailable, message, true)
    }
}

/// Error that identifies the stage of a failed checkout.
#[derive(Debug, thiserror::Error)]
#[error("checkout {stage}: {source}")]
pub struct CheckoutError {
    /// Stage that failed, for example `preflight` or `apply files`.
    pub stage: String,
    /// Whether the workspace may already have been modified.
    pub may_have_applied: bool,
    /// Underlying failure.
    #[source]
    pub source: Box<dyn std::error::Error + Send + Sync + 'static>,
}

impl CheckoutError {
    /// Wraps an error with checkout stage metadata.
    #[must_use]
    pub fn new(
        stage: impl Into<String>,
        may_have_applied: bool,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            stage: stage.into(),
            may_have_applied,
            source: Box::new(source),
        }
    }
}

/// Top-level library error.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A fatal repository inconsistency was detected.
    #[error("repository fatal error: {0}")]
    RepoFatal(String),

    /// The workspace produced no files and no snapshot can be created.
    #[error("empty index")]
    EmptyIndex,

    /// A file changed while it was being indexed.
    #[error("file changed during indexing: {0}")]
    IndexFileChanged(String),

    /// A workspace scan was incomplete.
    #[error("snapshot scan incomplete: {0}")]
    SnapshotScanIncomplete(String),

    /// An index ID was not found.
    #[error("index not found: {0}")]
    NotFoundIndex(String),

    /// An object ID was not found.
    #[error("object not found: {0}")]
    NotFoundObject(String),

    /// An ID was not canonical or did not have the expected length.
    #[error("invalid ID: {0}")]
    InvalidId(String),

    /// A path was absolute, escaped the root, or contained forbidden components.
    #[error("invalid path: {0}")]
    InvalidPath(String),

    /// Two paths collide on a case-insensitive filesystem.
    #[error("path collision: {0}")]
    PathCollision(String),

    /// AEAD authentication failed.
    #[error("decrypt failed: object is corrupt or the repository key is wrong")]
    DecryptFailed,

    /// The repository key is missing or malformed.
    #[error("invalid repository key")]
    InvalidKey,

    /// The index key-check value does not match the repository key.
    #[error("repository key check failed")]
    InvalidKeyCheck,

    /// A deferred asset is not available locally.
    #[error("asset not downloaded: {0}")]
    AssetNotDownloaded(String),

    /// An asset apply must be recovered before continuing.
    #[error("asset apply pending: recovery is required")]
    AssetApplyPending,

    /// The asset state file is missing, corrupt, or inconsistent.
    #[error("invalid asset download state: {0}")]
    AssetState(String),

    /// The cloud repository is locked by another device.
    #[error("cloud repository is locked by another device")]
    CloudLocked,

    /// A local or cloud lock could not be acquired.
    #[error("lock failed: {0}")]
    LockFailed(String),

    /// A one-way sync source changed without explicit reconfiguration.
    #[error("sync source changed; choose a one-way sync")]
    SyncSourceChanged,

    /// The previewed sync source no longer matches the live repositories.
    #[error("sync source preview changed; review the source again")]
    SyncSourcePreviewChanged,

    /// The cloud storage size limit would be exceeded.
    #[error("cloud storage limit size exceeded")]
    CloudStorageLimit,

    /// The cloud backup count limit would be exceeded.
    #[error("cloud backup count exceeded")]
    CloudBackupLimit,

    /// A checkout failed at a named stage.
    #[error(transparent)]
    Checkout(#[from] CheckoutError),

    /// A cloud backend failure.
    #[error(transparent)]
    Cloud(#[from] CloudError),

    /// The operation was cancelled.
    #[error("operation cancelled")]
    Cancelled,

    /// Repository format version is not supported.
    #[error("unsupported repository format version: {0}")]
    UnsupportedRepoVersion(u32),

    /// Object envelope version is not supported.
    #[error("unsupported object version: {0}")]
    UnsupportedObjectVersion(u8),

    /// An object exceeded the configured decode limit.
    #[error("object too large: {0} bytes")]
    ObjectTooLarge(u64),

    /// A protocol frame or field was malformed.
    #[error("protocol error: {0}")]
    Protocol(String),

    /// Serialization or deserialization failed.
    #[error("serialization error: {0}")]
    Serde(String),

    /// Filesystem or I/O failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    /// Creates a fatal repository error.
    #[must_use]
    pub fn repo_fatal(message: impl fmt::Display) -> Self {
        Self::RepoFatal(message.to_string())
    }

    /// Creates an invalid-path error.
    #[must_use]
    pub fn invalid_path(message: impl fmt::Display) -> Self {
        Self::InvalidPath(message.to_string())
    }

    /// Creates a protocol error.
    #[must_use]
    pub fn protocol(message: impl fmt::Display) -> Self {
        Self::Protocol(message.to_string())
    }

    /// Returns true when the error means an object was not found.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFoundIndex(_) | Self::NotFoundObject(_))
            || matches!(self, Self::Cloud(err) if err.kind == CloudErrorKind::NotFound)
    }
}
