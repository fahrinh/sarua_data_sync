//! Checkout benchmark (100 x 4 KiB files).

use std::fs;
use std::time::Instant;

use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn options(root: &std::path::Path) -> RepoOptions {
    RepoOptions::new(
        root.join("data"),
        root.join("repo"),
        root.join("history"),
        root.join("tmp"),
        DeviceInfo::new("bench", "Bench", "linux").unwrap(),
        RepoKey::from_bytes([73; 32]),
    )
}

fn main() -> sarua_data_sync::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let root = tempfile::tempdir()?;
    fs::create_dir_all(root.path().join("data"))?;
    for index in 0..100 {
        fs::write(
            root.path().join(format!("data/file-{index}.bin")),
            vec![u8::try_from(index % 251).unwrap_or(0); 4096],
        )?;
    }
    runtime.block_on(async {
        let repo = Repository::init(options(root.path())).await?;
        let index = repo.index("bench", IndexOptions::default()).await?;
        let iterations = 20;
        let start = Instant::now();
        for _ in 0..iterations {
            let outcome = repo.checkout(index.index.id, Default::default()).await?;
            std::hint::black_box(outcome.upserts.len());
        }
        let elapsed = start.elapsed();
        println!(
            "checkout: {} iterations in {:?} ({:.2} ms/iter, 100 files)",
            iterations,
            elapsed,
            elapsed.as_secs_f64() * 1000.0 / f64::from(iterations)
        );
        Ok(())
    })
}
