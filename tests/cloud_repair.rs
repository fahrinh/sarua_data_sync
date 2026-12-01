use std::fs;
use std::path::Path;
use std::sync::Arc;

use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::{ObjectKind, RepoLayout};

fn options(root: &Path, cloud: Arc<dyn CloudStore>) -> RepoOptions {
    let base = root.join("a");
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        DeviceInfo::new("a", "a", "linux").unwrap(),
        RepoKey::from_bytes([91; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
    options
}

fn write(root: &Path, relative: &str, content: &[u8]) {
    let path = root
        .join("a")
        .join("data")
        .join(relative.trim_start_matches('/'));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

async fn seeded_repository(root: &Path, cloud: Arc<dyn CloudStore>) -> Repository {
    let repository = Repository::init(options(root, cloud)).await.unwrap();
    write(root, "/notes/a.md", b"hello cloud repair");
    repository
        .index("initial", IndexOptions::default())
        .await
        .unwrap();
    repository.sync(Default::default()).await.unwrap();
    repository
}

#[tokio::test]
async fn repair_restores_a_missing_cloud_chunk_without_moving_latest_ref() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let repository = seeded_repository(root.path(), Arc::clone(&cloud)).await;

    let index = repository.cloud_latest(false).await.unwrap().unwrap();
    let file = repository.get_file(index.files[0]).unwrap();
    let chunk = file.chunks[0];
    let key = RepoLayout::object_key(ObjectKind::Chunk, chunk);
    cloud.delete("shared", &key, None).await.unwrap();

    let report = repository.check_cloud().await.unwrap();
    assert!(report.missing_objects.contains(&chunk));

    let repaired = repository.repair_cloud().await.unwrap();
    assert!(repaired.missing_objects.is_empty());
    assert_eq!(repaired.fix_count, 1);
    assert!(cloud.get("shared", &key).await.is_ok());

    let report = repository.check_cloud().await.unwrap();
    assert!(report.missing_objects.is_empty());
    assert_eq!(report.fix_count, 0);

    let latest = repository.cloud_latest(false).await.unwrap().unwrap();
    assert_eq!(latest.id, index.id);
}

#[tokio::test]
async fn repair_restores_a_missing_cloud_file_manifest() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let repository = seeded_repository(root.path(), Arc::clone(&cloud)).await;

    let index = repository.cloud_latest(false).await.unwrap().unwrap();
    let file_id = index.files[0];
    let key = RepoLayout::object_key(ObjectKind::File, file_id);
    cloud.delete("shared", &key, None).await.unwrap();

    let report = repository.check_cloud().await.unwrap();
    assert!(report.missing_objects.contains(&file_id));

    let repaired = repository.repair_cloud().await.unwrap();
    assert!(repaired.missing_objects.is_empty());
    assert_eq!(repaired.fix_count, 1);
    assert!(cloud.get("shared", &key).await.is_ok());

    assert!(
        repository
            .check_cloud()
            .await
            .unwrap()
            .missing_objects
            .is_empty()
    );
}

#[tokio::test]
async fn repair_restores_a_missing_cloud_index() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let repository = seeded_repository(root.path(), Arc::clone(&cloud)).await;

    let index = repository.cloud_latest(false).await.unwrap().unwrap();
    let key = RepoLayout::object_key(ObjectKind::Index, index.id);
    cloud.delete("shared", &key, None).await.unwrap();

    let report = repository.check_cloud().await.unwrap();
    assert_eq!(report.check_count, 1);
    assert_eq!(report.missing_objects, vec![index.id]);

    let repaired = repository.repair_cloud().await.unwrap();
    assert!(repaired.missing_objects.is_empty());
    assert_eq!(repaired.fix_count, 1);
    assert!(cloud.get("shared", &key).await.is_ok());

    assert!(
        repository
            .check_cloud()
            .await
            .unwrap()
            .missing_objects
            .is_empty()
    );
}

#[tokio::test]
async fn repair_reports_a_chunk_missing_from_cloud_and_local_store() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let repository = seeded_repository(root.path(), Arc::clone(&cloud)).await;

    let index = repository.cloud_latest(false).await.unwrap().unwrap();
    let file = repository.get_file(index.files[0]).unwrap();
    let chunk = file.chunks[0];

    let cloud_key = RepoLayout::object_key(ObjectKind::Chunk, chunk);
    cloud.delete("shared", &cloud_key, None).await.unwrap();
    let local_path = RepoLayout::new(repository.repo_path()).object_path(ObjectKind::Chunk, chunk);
    fs::remove_file(local_path).unwrap();

    let report = repository.check_cloud().await.unwrap();
    assert!(report.missing_objects.contains(&chunk));

    let repaired = repository.repair_cloud().await.unwrap();
    assert!(repaired.missing_objects.contains(&chunk));
    assert_eq!(repaired.fix_count, 0);
    assert!(cloud.get("shared", &cloud_key).await.is_err());
}
