#![cfg(feature = "local")]

use std::fs;
use std::sync::Arc;

use sarua_data_sync::assets::{AssetPolicy, NoopAssetPolicy};
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::model::{DeviceInfo, FileManifest};
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

#[derive(Debug)]
struct DeferAssets;

impl AssetPolicy for DeferAssets {
    fn is_asset_path(&self, path: &RelPath) -> bool {
        path.as_str().contains("/assets/")
    }

    fn should_defer(
        &self,
        path: &RelPath,
        _file: &FileManifest,
        _local: Option<&sarua_data_sync::fsutil::FsMeta>,
    ) -> bool {
        path.as_str().contains("/assets/")
    }
}

fn options(root: &std::path::Path, name: &str, cloud: Arc<dyn CloudStore>) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        DeviceInfo::new(name, name, "linux").unwrap(),
        RepoKey::from_bytes([21; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "assets".to_owned();
    options
}

fn write(root: &std::path::Path, repo: &str, relative: &str, content: &[u8]) {
    let path = root
        .join(repo)
        .join("data")
        .join(relative.trim_start_matches('/'));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

#[tokio::test]
async fn deferred_asset_sync_ensure_and_ack() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let state_path = root.path().join("asset-state.cbor");

    let a = Repository::init(options(root.path(), "a", Arc::clone(&cloud)))
        .await
        .unwrap();
    a.configure_asset_downloads_with_policy(
        true,
        &state_path,
        "scope-a",
        Some(Arc::new(DeferAssets)),
    )
    .await
    .unwrap();
    write(
        root.path(),
        "a",
        "/assets/video.bin",
        b"large asset content",
    );
    write(root.path(), "a", "/notes/a.md", b"note");
    a.index("assets", IndexOptions::default()).await.unwrap();
    a.sync(sarua_data_sync::sync::SyncOptions::default())
        .await
        .unwrap();

    let b = Repository::init(options(root.path(), "b", Arc::clone(&cloud)))
        .await
        .unwrap();
    b.configure_asset_downloads_with_policy(
        true,
        root.path().join("b-state.cbor"),
        "scope-b",
        Some(Arc::new(DeferAssets)),
    )
    .await
    .unwrap();
    let outcome = b
        .sync(sarua_data_sync::sync::SyncOptions::default())
        .await
        .unwrap();
    assert_eq!(outcome.conflict_count(), 0);
    assert_eq!(
        fs::read(root.path().join("b/data/notes/a.md")).unwrap(),
        b"note"
    );
    assert!(!root.path().join("b/data/assets/video.bin").exists());
    let deferred = b.deferred_assets().await.unwrap();
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].path.as_str(), "/assets/video.bin");
    assert!(b.has_incomplete_snapshots().await.unwrap());

    // Scope changes are refused while assets are deferred.
    let error = b
        .configure_asset_downloads_with_policy(
            true,
            root.path().join("b-state.cbor"),
            "other-scope",
            Some(Arc::new(DeferAssets)),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, sarua_data_sync::Error::AssetState(_)));

    // Indexing must not drop the logical asset version when its local file is
    // absent, and it must not hash any placeholder content.
    let indexed = b
        .index("after sync", IndexOptions::default())
        .await
        .unwrap();
    assert!(!indexed.created);
    assert_eq!(b.deferred_assets().await.unwrap().len(), 1);

    let asset = b.ensure_asset("/assets/video.bin").await.unwrap();
    assert_eq!(asset.files.len(), 1);
    assert_eq!(
        fs::read(root.path().join("b/data/assets/video.bin")).unwrap(),
        b"large asset content"
    );
    assert!(b.deferred_assets().await.unwrap().is_empty());
    assert!(!b.has_incomplete_snapshots().await.unwrap());

    let recovery = b.recover_asset_downloads().await.unwrap().unwrap();
    assert_eq!(
        Some(recovery.clone()),
        b.asset_download_changes().await.unwrap()
    );
    assert!(
        b.acknowledge_asset_download_changes("00000000000000000000000000000000")
            .await
            .is_err()
    );
    b.acknowledge_asset_download_changes(recovery.id)
        .await
        .unwrap();
    assert!(b.asset_download_changes().await.unwrap().is_none());

    b.clear_asset_download_state().await.unwrap();
    assert!(b.deferred_assets().await.unwrap().is_empty());
}

#[tokio::test]
async fn missing_state_with_marker_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(
        root.path(),
        "a",
        Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap()),
    ))
    .await
    .unwrap();
    let state_path = root.path().join("state.cbor");
    // Use a no-op policy: the state must still be created and protected.
    repo.configure_asset_downloads(false, &state_path, "scope")
        .await
        .unwrap();
    // A safe scope transition is allowed when nothing is deferred or pending.
    repo.configure_asset_downloads(false, &state_path, "scope-2")
        .await
        .unwrap();
    fs::remove_file(&state_path).unwrap();
    let error = repo
        .configure_asset_downloads(false, &state_path, "scope-2")
        .await
        .unwrap_err();
    assert!(matches!(error, sarua_data_sync::Error::AssetState(_)));
    let _ = NoopAssetPolicy;
}
