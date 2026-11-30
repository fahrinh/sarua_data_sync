use std::sync::Arc;

use bytes::Bytes;
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::cloud::{GetResult, PutCondition, PutResult};

#[tokio::test]
async fn local_cloud_crud_and_conditional_writes() {
    let directory = tempfile::tempdir().unwrap();
    let cloud = LocalCloud::new(directory.path().join("cloud")).unwrap();
    cloud.create_repo("demo").await.unwrap();

    let first = cloud
        .put(
            "demo",
            "objects/chunks/aa/value",
            Bytes::from_static(b"one"),
            PutCondition::IfAbsent,
        )
        .await
        .unwrap();
    assert!(matches!(
        first,
        sarua_data_sync::cloud::PutResult::Written { .. }
    ));
    let second = cloud
        .put(
            "demo",
            "objects/chunks/aa/value",
            Bytes::from_static(b"two"),
            PutCondition::IfAbsent,
        )
        .await
        .unwrap();
    assert_eq!(second, sarua_data_sync::cloud::PutResult::NotModified);

    let current = cloud.get("demo", "objects/chunks/aa/value").await.unwrap();
    assert_eq!(current.as_ref(), b"one");

    let version = match cloud
        .get_versioned("demo", "objects/chunks/aa/value", None)
        .await
        .unwrap()
    {
        GetResult::Data { version, .. } => version.unwrap(),
        GetResult::NotModified => panic!("expected data"),
    };
    let updated = cloud
        .put(
            "demo",
            "objects/chunks/aa/value",
            Bytes::from_static(b"two"),
            PutCondition::IfVersion(version.clone()),
        )
        .await
        .unwrap();
    let new_version = match updated {
        sarua_data_sync::cloud::PutResult::Written {
            version: Some(version),
        } => version,
        other => panic!("expected written version, got {other:?}"),
    };
    assert!(matches!(
        cloud
            .get_versioned("demo", "objects/chunks/aa/value", Some(&new_version))
            .await
            .unwrap(),
        GetResult::NotModified
    ));

    let objects = cloud.list("demo", "objects/").await.unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].path, "objects/chunks/aa/value");

    let usage = cloud.repo_usage("demo").await.unwrap();
    assert_eq!(usage.objects, 1);
    assert_eq!(usage.bytes, 3);

    let repos = cloud.list_repos().await.unwrap();
    assert_eq!(repos.len(), 1);
    assert_eq!(repos[0].name, "demo");

    cloud
        .delete("demo", "objects/chunks/aa/value", None)
        .await
        .unwrap();
    assert!(cloud.get("demo", "objects/chunks/aa/value").await.is_err());

    cloud.delete_repo("demo").await.unwrap();
    assert!(cloud.list_repos().await.unwrap().is_empty());
}

#[tokio::test]
async fn local_cloud_conditional_writes_serialize_concurrent_writers() {
    let directory = tempfile::tempdir().unwrap();
    let cloud = Arc::new(LocalCloud::new(directory.path().join("cloud")).unwrap());
    cloud.create_repo("shared").await.unwrap();
    let first = {
        let cloud = Arc::clone(&cloud);
        tokio::spawn(async move {
            cloud
                .put(
                    "shared",
                    "refs/latest",
                    Bytes::from_static(
                        b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    ),
                    PutCondition::IfAbsent,
                )
                .await
        })
    };
    let second = {
        let cloud = Arc::clone(&cloud);
        tokio::spawn(async move {
            cloud
                .put(
                    "shared",
                    "refs/latest",
                    Bytes::from_static(
                        b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    ),
                    PutCondition::IfAbsent,
                )
                .await
        })
    };
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    let written = usize::from(matches!(first, PutResult::Written { .. }))
        + usize::from(matches!(second, PutResult::Written { .. }));
    let not_modified = usize::from(matches!(first, PutResult::NotModified))
        + usize::from(matches!(second, PutResult::NotModified));
    assert_eq!(written, 1);
    assert_eq!(not_modified, 1);
}

#[tokio::test]
async fn local_cloud_is_usable_as_a_trait_object() {
    let directory = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> =
        Arc::new(LocalCloud::new(directory.path().join("cloud")).unwrap());
    cloud.create_repo("trait").await.unwrap();
    assert_eq!(cloud.name(), "local");
    assert_eq!(cloud.concurrency(), 1);
}
