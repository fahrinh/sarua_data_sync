use std::fs;
use std::sync::Arc;

use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn options(root: &std::path::Path, name: &str, cloud: Arc<dyn CloudStore>) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        DeviceInfo::new(name, name, "linux").unwrap(),
        RepoKey::from_bytes([81; 32]),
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

#[tokio::test]
async fn cloud_logs_tags_backup_and_purge() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let a = Repository::init(options(root.path(), "a", Arc::clone(&cloud)))
        .await
        .unwrap();
    write(root.path(), "a", "/a.txt", b"first");
    let first = a.index("first", IndexOptions::default()).await.unwrap();
    a.add_tag(first.index.id, "keep").await.unwrap();
    a.sync(Default::default()).await.unwrap();
    a.upload_tag("keep").await.unwrap();

    write(root.path(), "a", "/a.txt", b"second");
    a.index("second", IndexOptions::default()).await.unwrap();
    a.sync(Default::default()).await.unwrap();

    let logs = a.cloud_logs(1, 10).await.unwrap();
    assert_eq!(logs.total, 2);
    let tags = a.cloud_tag_logs().await.unwrap();
    assert_eq!(tags.len(), 1);
    assert_eq!(tags[0].tag.as_deref(), Some("keep"));
    let repos = a.cloud_repos().await.unwrap();
    assert_eq!(repos.len(), 1);
    let usage = a.cloud_usage().await.unwrap();
    assert!(usage.objects > 0);
    let report = a.check_cloud().await.unwrap();
    assert!(report.missing_objects.is_empty());
    assert!(report.check_count > 0);

    // Download the tagged snapshot into a fresh repository.
    let b = Repository::init(options(root.path(), "b", Arc::clone(&cloud)))
        .await
        .unwrap();
    b.download_tag("keep").await.unwrap();
    assert_eq!(b.get_tag("keep").unwrap(), first.index.id);
    assert_eq!(
        b.open_file(
            &b.get_file(b.get_index(first.index.id).unwrap().files[0])
                .unwrap()
        )
        .unwrap(),
        b"first"
    );

    // Removing the cloud tag makes the old index unreachable.
    a.remove_cloud_tag("keep").await.unwrap();
    let purged = a.purge_cloud().await.unwrap();
    assert!(purged.indexes >= 1);
    let logs = a.cloud_logs(1, 10).await.unwrap();
    assert_eq!(logs.total, 1);
    let latest = a.cloud_latest(false).await.unwrap().unwrap();
    assert_eq!(logs.items[0].id, latest.id);
    let report = a.check_cloud().await.unwrap();
    assert!(report.missing_objects.is_empty());
}
