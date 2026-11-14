//! Cloud lease lock with compare-and-swap acquisition and refresh.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::cloud::{PutCondition, PutResult, Version};
use crate::error::{CloudError, CloudErrorKind, Error, Result};
use crate::hash::random_bytes;
use crate::store::atomic::{from_cbor, to_cbor};

use super::cloud_repo::{CloudRepo, LOCK_KEY};

/// Lease information stored in the cloud lock object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct LockInfo {
    version: u8,
    device_id: String,
    nonce: String,
    acquired_at_ms: i64,
    expires_at_ms: i64,
}

/// A held cloud lock.
#[derive(Clone, Debug)]
pub struct CloudLock {
    device_id: String,
    nonce: String,
    version: Version,
    expires_at_ms: i64,
}

impl CloudRepo {
    /// Acquires the repository lease, retrying conflicts up to three times.
    pub async fn acquire_lock(
        &self,
        device_id: &str,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<CloudLock> {
        for _ in 0..3 {
            let current = self.read_raw(LOCK_KEY).await?;
            let (condition, existing_device) = match current {
                None => (PutCondition::IfAbsent, None),
                Some((data, version)) => {
                    let info: LockInfo = from_cbor(&data)
                        .map_err(|_| Error::Protocol("invalid cloud lock object".to_owned()))?;
                    if info.version != 1 || info.device_id.is_empty() {
                        return Err(Error::Protocol("invalid cloud lock object".to_owned()));
                    }
                    if info.expires_at_ms > now_ms && info.device_id != device_id {
                        return Err(Error::CloudLocked);
                    }
                    let version = version.ok_or_else(|| {
                        Error::Cloud(CloudError::new(
                            CloudErrorKind::Protocol,
                            "cloud backend did not return a lock version",
                            false,
                        ))
                    })?;
                    (PutCondition::IfVersion(version), Some(info.device_id))
                }
            };
            let _ = existing_device;
            let nonce = hex::encode(random_bytes::<16>()?);
            let info = LockInfo {
                version: 1,
                device_id: device_id.to_owned(),
                nonce: nonce.clone(),
                acquired_at_ms: now_ms,
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            };
            let encoded = to_cbor(&info)?;
            match self
                .write_raw(LOCK_KEY, Bytes::from(encoded), condition)
                .await
            {
                Ok(PutResult::Written {
                    version: Some(version),
                }) => {
                    return Ok(CloudLock {
                        device_id: device_id.to_owned(),
                        nonce,
                        version,
                        expires_at_ms: info.expires_at_ms,
                    });
                }
                Ok(PutResult::Written { version: None }) => {
                    if let Some((_, version)) = self.read_raw(LOCK_KEY).await? {
                        let version = version.ok_or_else(|| {
                            Error::Protocol("cloud lock version missing after write".to_owned())
                        })?;
                        return Ok(CloudLock {
                            device_id: device_id.to_owned(),
                            nonce,
                            version,
                            expires_at_ms: info.expires_at_ms,
                        });
                    }
                    return Err(Error::Protocol(
                        "cloud lock disappeared after write".to_owned(),
                    ));
                }
                Ok(PutResult::NotModified) => continue,
                Err(Error::Cloud(error)) if error.kind == CloudErrorKind::Conflict => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Error::CloudLocked)
    }

    /// Refreshes a held lease.
    pub async fn refresh_lock(
        &self,
        lock: &CloudLock,
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<CloudLock> {
        let info = LockInfo {
            version: 1,
            device_id: lock.device_id.clone(),
            nonce: lock.nonce.clone(),
            acquired_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        };
        let encoded = to_cbor(&info)?;
        match self
            .write_raw(
                LOCK_KEY,
                Bytes::from(encoded),
                PutCondition::IfVersion(lock.version.clone()),
            )
            .await?
        {
            PutResult::Written {
                version: Some(version),
            } => Ok(CloudLock {
                version,
                expires_at_ms: info.expires_at_ms,
                ..lock.clone()
            }),
            PutResult::Written { version: None } => Err(Error::Protocol(
                "cloud lock refresh did not return a version".to_owned(),
            )),
            PutResult::NotModified => Err(Error::CloudLocked),
        }
    }

    /// Releases a held lease. Missing locks are treated as released.
    pub async fn release_lock(&self, lock: &CloudLock) -> Result<()> {
        match self.delete_raw(LOCK_KEY, Some(&lock.version)).await {
            Ok(()) => Ok(()),
            Err(Error::Cloud(error)) if error.kind == CloudErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

impl CloudLock {
    /// Expiration time in Unix milliseconds.
    #[must_use]
    pub fn expires_at_ms(&self) -> i64 {
        self.expires_at_ms
    }
}
