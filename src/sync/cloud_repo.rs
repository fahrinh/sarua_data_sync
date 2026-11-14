//! Repository-level operations layered on a dumb object store.

use std::sync::Arc;

use bytes::Bytes;

use crate::cloud::{CloudStore, GetResult, PutCondition, PutResult, Version, validate_repo_name};
use crate::error::{CloudError, Error, Result};
use crate::hash::ObjectId;
use crate::model::{CheckIndex, FileManifest, SnapshotIndex};
use crate::options::RepoKey;
use crate::store::atomic::{from_cbor, to_cbor};
use crate::store::codec::{Codec, ObjectKind};
use crate::store::layout::RepoLayout;

/// Latest ref key.
pub const REF_LATEST: &str = "refs/latest";
/// Sync baseline ref key (rarely published).
pub const REF_LATEST_SYNC: &str = "refs/latest-sync";
/// Lock object key.
pub const LOCK_KEY: &str = "lock";
/// Tag prefix.
pub const TAG_PREFIX: &str = "refs/tags/";

/// Repository-level cloud facade.
#[derive(Debug, Clone)]
pub struct CloudRepo {
    store: Arc<dyn CloudStore>,
    name: String,
    codec: Codec,
}

impl CloudRepo {
    /// Creates a cloud repository facade.
    pub fn new(store: Arc<dyn CloudStore>, name: impl Into<String>, key: RepoKey) -> Result<Self> {
        let name = name.into();
        validate_repo_name(&name)?;
        Ok(Self {
            store,
            name,
            codec: Codec::new(key),
        })
    }

    /// Repository name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Underlying object store.
    #[must_use]
    pub fn store(&self) -> &Arc<dyn CloudStore> {
        &self.store
    }

    /// Ensures the cloud repository exists.
    pub async fn ensure_repo(&self) -> Result<()> {
        self.store.create_repo(&self.name).await
    }

    /// Reads an object by kind and ID.
    pub async fn read_object(&self, kind: ObjectKind, id: ObjectId) -> Result<Vec<u8>> {
        let key = RepoLayout::object_key(kind, id);
        let data = self.store.get(&self.name, &key).await?;
        self.codec.decode(kind, &data)
    }

    /// Writes an object by kind and ID.
    pub async fn write_object(
        &self,
        kind: ObjectKind,
        id: ObjectId,
        plaintext: &[u8],
        condition: PutCondition,
    ) -> Result<PutResult> {
        let key = RepoLayout::object_key(kind, id);
        let data = self.codec.encode(kind, plaintext)?;
        self.store
            .put(&self.name, &key, Bytes::from(data), condition)
            .await
    }

    /// Returns true when an object exists.
    pub async fn contains_object(&self, kind: ObjectKind, id: ObjectId) -> Result<bool> {
        let key = RepoLayout::object_key(kind, id);
        let objects = self.store.list(&self.name, &key).await?;
        Ok(objects.iter().any(|object| object.path == key))
    }

    /// Reads a ref and its backend version.
    pub async fn read_ref(&self, key: &str) -> Result<Option<(ObjectId, Option<Version>)>> {
        match self.store.get_versioned(&self.name, key, None).await {
            Ok(GetResult::Data { data, version }) => {
                let value = std::str::from_utf8(&data)
                    .map_err(|_| Error::Protocol("ref is not UTF-8".to_owned()))?;
                Ok(Some((
                    crate::model::validate_ref_id(value.trim())?,
                    version,
                )))
            }
            Ok(GetResult::NotModified) => Ok(None),
            Err(Error::Cloud(error)) if error.kind == crate::error::CloudErrorKind::NotFound => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Writes a ref with a precondition.
    pub async fn write_ref(
        &self,
        key: &str,
        id: ObjectId,
        condition: PutCondition,
    ) -> Result<PutResult> {
        self.store
            .put(
                &self.name,
                key,
                Bytes::from(id.to_hex().into_bytes()),
                condition,
            )
            .await
    }

    /// Replaces a ref with compare-and-swap semantics.
    pub async fn replace_ref(&self, key: &str, id: ObjectId) -> Result<PutResult> {
        for _ in 0..3 {
            let current = self.read_ref(key).await?;
            let condition = match &current {
                Some((_, Some(version))) => PutCondition::IfVersion(version.clone()),
                Some((_, None)) => PutCondition::Any,
                None => PutCondition::IfAbsent,
            };
            match self.write_ref(key, id, condition).await {
                Ok(PutResult::Written { version }) => return Ok(PutResult::Written { version }),
                Ok(PutResult::NotModified) => continue,
                Err(Error::Cloud(error))
                    if error.kind == crate::error::CloudErrorKind::Conflict =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        Err(CloudError::conflict("cloud ref compare-and-swap failed").into())
    }

    /// Reads a snapshot index.
    pub async fn read_index(&self, id: ObjectId) -> Result<Arc<SnapshotIndex>> {
        let plaintext = self.read_object(ObjectKind::Index, id).await?;
        let index: SnapshotIndex = from_cbor(&plaintext)?;
        index.validate()?;
        index.verify_id()?;
        if index.key_check != self.codec.key_check() {
            return Err(Error::InvalidKeyCheck);
        }
        Ok(Arc::new(index))
    }

    /// Writes a snapshot index.
    pub async fn write_index(&self, index: &SnapshotIndex) -> Result<PutResult> {
        index.validate()?;
        index.verify_id()?;
        if index.key_check != self.codec.key_check() {
            return Err(Error::InvalidKeyCheck);
        }
        let plaintext = to_cbor(index)?;
        self.write_object(
            ObjectKind::Index,
            index.id,
            &plaintext,
            PutCondition::IfAbsent,
        )
        .await
    }

    /// Reads a file manifest.
    pub async fn read_file(&self, id: ObjectId) -> Result<Arc<FileManifest>> {
        let plaintext = self.read_object(ObjectKind::File, id).await?;
        let file: FileManifest = from_cbor(&plaintext)?;
        file.validate()?;
        if file.id()? != id {
            return Err(Error::RepoFatal(format!(
                "cloud file {id} failed identifier verification"
            )));
        }
        Ok(Arc::new(file))
    }

    /// Writes a file manifest.
    pub async fn write_file(&self, file: &FileManifest) -> Result<PutResult> {
        file.validate()?;
        let id = file.id()?;
        let plaintext = to_cbor(file)?;
        self.write_object(ObjectKind::File, id, &plaintext, PutCondition::IfAbsent)
            .await
    }

    /// Reads a chunk and verifies its content hash.
    pub async fn read_chunk(&self, id: ObjectId) -> Result<Vec<u8>> {
        let data = self.read_object(ObjectKind::Chunk, id).await?;
        if crate::hash::hash_chunk(&data) != id {
            return Err(Error::RepoFatal(format!(
                "cloud chunk {id} failed content verification"
            )));
        }
        Ok(data)
    }

    /// Writes a chunk.
    pub async fn write_chunk(&self, id: ObjectId, data: &[u8]) -> Result<PutResult> {
        if crate::hash::hash_chunk(data) != id {
            return Err(Error::RepoFatal(
                "chunk ID does not match its data".to_owned(),
            ));
        }
        self.write_object(ObjectKind::Chunk, id, data, PutCondition::IfAbsent)
            .await
    }

    /// Writes a check index.
    pub async fn write_check_index(&self, check: &CheckIndex) -> Result<PutResult> {
        check.validate()?;
        check.verify_id()?;
        let plaintext = to_cbor(check)?;
        self.write_object(
            ObjectKind::Check,
            check.id,
            &plaintext,
            PutCondition::IfAbsent,
        )
        .await
    }

    /// Reads a check index.
    pub async fn read_check_index(&self, id: ObjectId) -> Result<CheckIndex> {
        let plaintext = self.read_object(ObjectKind::Check, id).await?;
        let check: CheckIndex = from_cbor(&plaintext)?;
        check.validate()?;
        check.verify_id()?;
        Ok(check)
    }

    /// Returns the cloud latest snapshot, if any.
    pub async fn latest(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        match self.read_ref(REF_LATEST).await? {
            Some((id, _)) => Ok(Some(self.read_index(id).await?)),
            None => Ok(None),
        }
    }

    /// Lists index IDs.
    pub async fn list_index_ids(&self) -> Result<Vec<ObjectId>> {
        let objects = self.store.list(&self.name, "indexes/").await?;
        let mut ids = Vec::new();
        for object in objects {
            let Some(name) = object.path.rsplit('/').next() else {
                continue;
            };
            if let Ok(id) = ObjectId::from_hex(name) {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// Lists tags and their targets.
    pub async fn list_tags(&self) -> Result<Vec<(String, ObjectId)>> {
        let objects = self.store.list(&self.name, TAG_PREFIX).await?;
        let mut tags = Vec::new();
        for object in objects {
            let name = object
                .path
                .strip_prefix(TAG_PREFIX)
                .unwrap_or(&object.path)
                .to_owned();
            if crate::model::validate_tag_name(&name).is_err() {
                continue;
            }
            if let Some((id, _)) = self.read_ref(&object.path).await? {
                tags.push((name, id));
            }
        }
        tags.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(tags)
    }

    /// Reads an arbitrary raw object and version.
    pub(crate) async fn read_raw(&self, key: &str) -> Result<Option<(Bytes, Option<Version>)>> {
        match self.store.get_versioned(&self.name, key, None).await {
            Ok(GetResult::Data { data, version }) => Ok(Some((data, version))),
            Ok(GetResult::NotModified) => Ok(None),
            Err(Error::Cloud(error)) if error.kind == crate::error::CloudErrorKind::NotFound => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Writes arbitrary raw bytes with a precondition.
    pub(crate) async fn write_raw(
        &self,
        key: &str,
        data: Bytes,
        condition: PutCondition,
    ) -> Result<PutResult> {
        self.store.put(&self.name, key, data, condition).await
    }

    /// Deletes an object with an optional version precondition.
    pub(crate) async fn delete_raw(&self, key: &str, version: Option<&Version>) -> Result<()> {
        self.store.delete(&self.name, key, version).await
    }
}
