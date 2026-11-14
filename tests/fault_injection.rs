use std::fs;

use sarua_data_sync::error::Error;
use sarua_data_sync::fsutil::{atomic_write, write_new};
use sarua_data_sync::hash::hash_chunk;
use sarua_data_sync::options::RepoKey;
use sarua_data_sync::store::ObjectStore;
use sarua_data_sync::store::codec::{Codec, ObjectKind};
use sarua_data_sync::store::layout::RepoLayout;

fn store() -> (tempfile::TempDir, ObjectStore) {
    let directory = tempfile::tempdir().unwrap();
    let layout = RepoLayout::new(directory.path().join("repo"));
    layout.ensure_directories().unwrap();
    layout.ensure_format().unwrap();
    let store = ObjectStore::new(layout, RepoKey::from_bytes([9; 32]));
    (directory, store)
}

#[test]
fn truncated_chunk_is_rejected() {
    let (_directory, store) = store();
    let data = b"fault injection payload";
    let id = store.put_chunk_data(data).unwrap();
    let path = store.layout().object_path(ObjectKind::Chunk, id);
    let encoded = fs::read(&path).unwrap();
    fs::write(&path, &encoded[..encoded.len() / 2]).unwrap();
    assert!(matches!(
        store.get_chunk(id),
        Err(Error::Protocol(_)) | Err(Error::DecryptFailed)
    ));
}

#[test]
fn corrupt_chunk_is_rejected() {
    let (_directory, store) = store();
    let data = b"fault injection payload";
    let id = store.put_chunk_data(data).unwrap();
    let path = store.layout().object_path(ObjectKind::Chunk, id);
    let mut encoded = fs::read(&path).unwrap();
    let last = encoded.len() - 1;
    encoded[last] ^= 0xFF;
    fs::write(&path, encoded).unwrap();
    assert!(matches!(store.get_chunk(id), Err(Error::DecryptFailed)));
}

#[test]
fn atomic_write_never_leaves_partial_destination() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("value");
    atomic_write(&path, b"first", None).unwrap();
    atomic_write(&path, b"second", None).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"second");
}

#[test]
fn write_new_refuses_to_overwrite() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("latest");
    write_new(&path, b"one", None).unwrap();
    let error = write_new(&path, b"two", None).unwrap_err();
    assert!(matches!(error, Error::Io(ref io) if io.kind() == std::io::ErrorKind::AlreadyExists));
    assert_eq!(fs::read(&path).unwrap(), b"one");
}

#[test]
fn wrong_key_cannot_read_object() {
    let directory = tempfile::tempdir().unwrap();
    let layout = RepoLayout::new(directory.path().join("repo"));
    layout.ensure_directories().unwrap();
    layout.ensure_format().unwrap();
    let writer = ObjectStore::new(layout.clone(), RepoKey::from_bytes([1; 32]));
    let id = writer.put_chunk_data(b"secret").unwrap();
    let reader = ObjectStore::new(layout, RepoKey::from_bytes([2; 32]));
    assert!(matches!(reader.get_chunk(id), Err(Error::DecryptFailed)));
}

#[test]
fn codec_rejects_header_tampering() {
    let codec = Codec::new(RepoKey::from_bytes([3; 32]));
    let encoded = codec.encode(ObjectKind::Chunk, b"payload").unwrap();
    let mut tampered = encoded;
    tampered[5] ^= 1;
    assert!(codec.decode(ObjectKind::Chunk, &tampered).is_err());
    let _ = hash_chunk(b"payload");
}
