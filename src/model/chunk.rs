//! Content chunk model.

use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::hash::{ObjectId, hash_chunk};

/// A plaintext data chunk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chunk {
    /// Content identifier of the plaintext bytes.
    pub id: ObjectId,
    /// Plaintext chunk data.
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,
}

impl Chunk {
    /// Creates a chunk and derives its identifier.
    #[must_use]
    pub fn new(data: Vec<u8>) -> Self {
        let id = hash_chunk(&data);
        Self { id, data }
    }

    /// Verifies that the declared ID matches the plaintext bytes.
    pub fn verify(&self) -> Result<()> {
        if self.id != hash_chunk(&self.data) {
            return Err(crate::error::Error::RepoFatal(format!(
                "chunk {} failed content verification",
                self.id
            )));
        }
        Ok(())
    }
}
