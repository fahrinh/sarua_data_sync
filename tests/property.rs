use proptest::prelude::*;
use sarua_data_sync::chunker::{ChunkerConfig, chunk_bytes};
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::hash::{ObjectId, hash_chunk};
use sarua_data_sync::model::FileManifest;
use sarua_data_sync::options::RepoKey;
use sarua_data_sync::store::codec::{Codec, ObjectKind};

const TEST_CONFIG: ChunkerConfig = ChunkerConfig {
    min_size: 64,
    avg_size: 256,
    max_size: 1024,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn codec_roundtrips_arbitrary_bytes(data in prop::collection::vec(any::<u8>(), 0..=16_384)) {
        let codec = Codec::new(RepoKey::from_bytes([7; 32]));
        let encoded = codec.encode(ObjectKind::Chunk, &data).unwrap();
        let decoded = codec.decode(ObjectKind::Chunk, &encoded).unwrap();
        prop_assert_eq!(decoded, data);
    }

    #[test]
    fn chunking_reassembles_arbitrary_bytes(data in prop::collection::vec(any::<u8>(), 0..=32_768)) {
        let chunks = chunk_bytes(&data, TEST_CONFIG).unwrap();
        let mut rebuilt = Vec::with_capacity(data.len());
        let mut offset = 0_u64;
        for chunk in chunks {
            prop_assert_eq!(chunk.offset, offset);
            offset += chunk.data.len() as u64;
            rebuilt.extend_from_slice(&chunk.data);
        }
        prop_assert_eq!(rebuilt, data);
    }

    #[test]
    fn manifest_ids_are_stable(path in ".{1,80}") {
        let Ok(path) = RelPath::parse(&format!("/{path}")) else {
            return Ok(());
        };
        let manifest = FileManifest::new(
            path,
            4,
            1_700_000_000_000,
            vec![hash_chunk(b"data")],
        ).unwrap();
        prop_assert_eq!(manifest.id().unwrap(), manifest.id().unwrap());
        prop_assert!(manifest.content_eq(&manifest.clone()));
    }

    #[test]
    fn parsed_paths_are_safe_and_contained(value in ".{0,200}") {
        let Ok(path) = RelPath::parse(&value) else {
            return Ok(());
        };
        prop_assert!(path.as_str().starts_with('/'));
        prop_assert!(!path.as_str().contains("//"));
        prop_assert!(!path.as_str().split('/').any(|part| part == ".." || part == "."));

        let root = tempfile::tempdir().unwrap();
        let resolved = sarua_data_sync::fsutil::resolve_under(root.path(), &path);
        if let Ok(resolved) = resolved {
            let canonical_root = root.path().canonicalize().unwrap();
            prop_assert!(resolved.starts_with(canonical_root));
        }
    }

    #[test]
    fn object_ids_roundtrip_hex(bytes in any::<[u8; 32]>()) {
        let id = ObjectId::from_bytes(bytes);
        let parsed = ObjectId::from_hex(&id.to_hex()).unwrap();
        prop_assert_eq!(id, parsed);
    }
}
