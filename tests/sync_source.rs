use std::fs;
use std::sync::Arc;

use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::error::Error;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncMode, SyncOptions};

fn device(id: &str) -> DeviceInfo {
    DeviceInfo::new(id, id, "linux").unwrap()
}

fn options(
    root: &std::path::Path,
    name: &str,
    cloud: Arc<dyn CloudStore>,
    device_id: &str,
) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        device(device_id),
        RepoKey::from_bytes([7; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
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

fn read(root: &std::path::Path, repo: &str, relative: &str) -> Vec<u8> {
    fs::read(
        root.join(repo)
            .join("data")
            .join(relative.trim_start_matches('/')),
    )
    .unwrap()
}

fn exists(root: &std::path::Path, repo: &str, relative: &str) -> bool {
    root.join(repo)
        .join("data")
        .join(relative.trim_start_matches('/'))
        .exists()
}

async fn seeded_cloud(root: &std::path::Path, cloud: Arc<dyn CloudStore>) -> Repository {
    let publisher = Repository::init(options(root, "publisher", cloud, "publisher"))
        .await
        .unwrap();
    write(root, "publisher", "/notes/from-cloud.md", b"cloud");
    publisher
        .index("seed", IndexOptions::default())
        .await
        .unwrap();
    publisher.sync(SyncOptions::default()).await.unwrap();
    publisher
}

#[tokio::test]
async fn matching_source_downloads_and_updates_the_baseline() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let publisher = seeded_cloud(root.path(), Arc::clone(&cloud)).await;
    let cloud_id = publisher.latest().unwrap().unwrap().id;

    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    local.configure_sync_source("source-a").await.unwrap();

    let outcome = local
        .sync_download_from("download", "source-a")
        .await
        .unwrap();
    assert_eq!(outcome.mode, SyncMode::DownloadOnly);
    assert_eq!(read(root.path(), "local", "/notes/from-cloud.md"), b"cloud");

    let binding = local.sync_source_binding().unwrap().unwrap();
    assert_eq!(binding.source, "source-a");
    assert_eq!(binding.baseline, Some(cloud_id));
    assert!(!local.sync_source_changed().unwrap());
}

#[tokio::test]
async fn mismatched_source_is_rejected_before_local_mutation() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    seeded_cloud(root.path(), Arc::clone(&cloud)).await;

    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    local.configure_sync_source("source-a").await.unwrap();

    let error = local
        .sync_download_from("download", "source-b")
        .await
        .unwrap_err();
    assert!(matches!(error, Error::SyncSourceChanged));
    assert!(!exists(root.path(), "local", "/notes/from-cloud.md"));
    assert!(local.latest().unwrap().is_none());
}

#[tokio::test]
async fn explicit_source_without_a_binding_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    seeded_cloud(root.path(), Arc::clone(&cloud)).await;

    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    let error = local
        .sync_download_from("download", "source-a")
        .await
        .unwrap_err();
    assert!(matches!(error, Error::SyncSourceChanged));
    assert!(!exists(root.path(), "local", "/notes/from-cloud.md"));
}

#[tokio::test]
async fn baseline_drift_after_two_way_sync_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let local = Repository::init(options(root.path(), "local", Arc::clone(&cloud), "local"))
        .await
        .unwrap();
    write(root.path(), "local", "/notes/local.md", b"first");
    local.index("first", IndexOptions::default()).await.unwrap();
    local.sync(SyncOptions::default()).await.unwrap();
    local.configure_sync_source("source-a").await.unwrap();
    assert!(!local.sync_source_changed().unwrap());

    write(root.path(), "local", "/notes/local.md", b"second");
    local
        .index("second", IndexOptions::default())
        .await
        .unwrap();
    local.sync(SyncOptions::default()).await.unwrap();
    assert!(local.sync_source_changed().unwrap());

    let error = local.sync_download("download").await.unwrap_err();
    assert!(matches!(error, Error::SyncSourceChanged));
}

#[tokio::test]
async fn legacy_binding_sets_the_baseline_and_allows_download() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let local = Repository::init(options(root.path(), "local", Arc::clone(&cloud), "local"))
        .await
        .unwrap();
    write(root.path(), "local", "/notes/local.md", b"local");
    local.index("local", IndexOptions::default()).await.unwrap();
    local.sync(SyncOptions::default()).await.unwrap();
    let baseline = local.latest_sync().unwrap().unwrap().id;

    local.bind_legacy_sync_source().await.unwrap();
    let binding = local.sync_source_binding().unwrap().unwrap();
    assert_eq!(binding.baseline, Some(baseline));
    assert_eq!(binding.source.len(), 64);
    assert!(
        binding
            .source
            .chars()
            .all(|character| character.is_ascii_hexdigit() && !character.is_ascii_uppercase())
    );

    let publisher = Repository::init(options(root.path(), "publisher", cloud, "publisher"))
        .await
        .unwrap();
    publisher.sync(SyncOptions::default()).await.unwrap();
    write(root.path(), "publisher", "/notes/from-publisher.md", b"new");
    publisher
        .index("publish", IndexOptions::default())
        .await
        .unwrap();
    publisher.sync(SyncOptions::default()).await.unwrap();

    local
        .sync_download_from("download", binding.source.clone())
        .await
        .unwrap();
    assert_eq!(
        read(root.path(), "local", "/notes/from-publisher.md"),
        b"new"
    );
    assert!(!local.sync_source_changed().unwrap());
}

#[tokio::test]
async fn preview_reports_incoming_overwrites_without_mutating() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let publisher = seeded_cloud(root.path(), Arc::clone(&cloud)).await;
    let cloud_id = publisher.cloud_latest(false).await.unwrap().unwrap().id;

    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    let preview = local.preview_sync_source(cloud_id).await.unwrap();
    assert_eq!(preview.cloud_id, cloud_id);
    assert!(preview.local_id.is_none());
    assert_eq!(preview.local_files, 0);
    assert_eq!(preview.cloud_files, 1);
    assert_eq!(preview.overwrite_files, 1);
    assert_eq!(preview.remove_files, 0);
    assert_eq!(preview.conflict_files, 0);
    assert!(preview.source.is_none());
    assert!(preview.baseline.is_none());

    assert!(!exists(root.path(), "local", "/notes/from-cloud.md"));
    assert!(local.latest().unwrap().is_none());
    assert!(local.latest_sync().unwrap().is_none());
}

#[tokio::test]
async fn download_only_with_empty_cloud_does_not_publish_or_advance_baseline() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    write(root.path(), "local", "/notes/local.md", b"local");
    let snapshot = local.index("local", IndexOptions::default()).await.unwrap();
    assert!(local.latest_sync().unwrap().is_none());

    let outcome = local.sync_download("download").await.unwrap();
    assert_eq!(outcome.mode, SyncMode::DownloadOnly);
    assert_eq!(outcome.resulting_id, Some(snapshot.index.id));
    assert!(local.cloud_latest(false).await.unwrap().is_none());
    assert!(local.latest_sync().unwrap().is_none());
    assert_eq!(read(root.path(), "local", "/notes/local.md"), b"local");
}

#[tokio::test]
async fn explicit_reconfiguration_switches_the_accepted_source() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    seeded_cloud(root.path(), Arc::clone(&cloud)).await;

    let local = Repository::init(options(root.path(), "local", cloud, "local"))
        .await
        .unwrap();
    local.configure_sync_source("source-a").await.unwrap();
    let error = local
        .sync_download_from("download", "source-b")
        .await
        .unwrap_err();
    assert!(matches!(error, Error::SyncSourceChanged));

    local.configure_sync_source("source-b").await.unwrap();
    let binding = local.sync_source_binding().unwrap().unwrap();
    assert_eq!(binding.source, "source-b");
    local
        .sync_download_from("download", "source-b")
        .await
        .unwrap();
    assert_eq!(read(root.path(), "local", "/notes/from-cloud.md"), b"cloud");
}
