//! Test/manual command-line interface for `sarua_data_sync`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::hash::ObjectId;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncMode, SyncOptions};
use serde_json::json;

#[cfg(feature = "s3")]
use sarua_data_sync::cloud::s3::{S3Cloud, S3Config};
#[cfg(feature = "webdav")]
use sarua_data_sync::cloud::webdav::{WebDavCloud, WebDavConfig};

#[derive(Parser, Debug)]
#[command(
    name = "sarua-sync",
    version,
    about = "Sarua data snapshot and sync tool"
)]
struct Cli {
    /// Emit machine-readable JSON.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Generate a new repository key.
    Keygen {
        #[arg(long, default_value = "sarua.key")]
        out: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Create or open a repository.
    Init(RepoArgs),
    /// Create a snapshot of the workspace.
    Index {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long, default_value = "")]
        memo: String,
        #[arg(long)]
        full_check: bool,
    },
    /// List or inspect snapshots.
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
    /// Restore a snapshot by ID or tag.
    Checkout {
        #[command(flatten)]
        repo: RepoArgs,
        target: String,
    },
    /// Manage tags.
    Tag {
        #[command(subcommand)]
        command: TagCommand,
    },
    /// Diff two snapshots.
    Diff {
        #[command(flatten)]
        repo: RepoArgs,
        left: String,
        right: String,
    },
    /// Search file paths or names across snapshots.
    Search {
        #[command(flatten)]
        repo: RepoArgs,
        keyword: String,
        #[arg(long)]
        name: bool,
        #[arg(long, default_value_t = 1)]
        page: usize,
        #[arg(long, default_value_t = 20)]
        page_size: usize,
    },
    /// Verify repository integrity.
    Check {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long)]
        cloud: bool,
        /// Re-upload missing cloud objects from the local store.
        #[arg(long)]
        repair: bool,
        #[command(flatten)]
        cloud_args: CloudArgs,
    },
    /// Remove unreferenced repository data.
    Purge {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long = "retain")]
        retain: Vec<String>,
        #[arg(long)]
        cloud: bool,
        #[command(flatten)]
        cloud_args: CloudArgs,
    },
    /// Synchronize with a cloud repository.
    Sync {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
        #[arg(long)]
        download: bool,
        #[arg(long)]
        upload: bool,
        #[arg(long)]
        preview: bool,
        #[arg(long, default_value = "")]
        memo: String,
    },
    /// Inspect the configured cloud repository.
    Cloud {
        #[command(subcommand)]
        command: CloudCommand,
    },
    /// Upload or download a tag and its snapshot.
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    /// Manage on-demand assets.
    Asset {
        #[command(subcommand)]
        command: AssetCommand,
    },
    /// LAN sync status.
    Lan {
        #[command(subcommand)]
        command: LanCommand,
    },
    /// Verify local and cloud repository data.
    Verify {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
    },
    /// Clean up stale checkout temporary files.
    Clean {
        #[command(flatten)]
        repo: RepoArgs,
    },
}

#[derive(Subcommand, Debug)]
enum SnapshotCommand {
    /// List snapshot logs.
    List {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long, default_value_t = 1)]
        page: usize,
        #[arg(long, default_value_t = 20)]
        page_size: usize,
    },
    /// Show a snapshot and its files.
    Show {
        #[command(flatten)]
        repo: RepoArgs,
        target: String,
    },
}

#[derive(Subcommand, Debug)]
enum TagCommand {
    Add {
        #[command(flatten)]
        repo: RepoArgs,
        id: String,
        tag: String,
    },
    Remove {
        #[command(flatten)]
        repo: RepoArgs,
        tag: String,
    },
    List {
        #[command(flatten)]
        repo: RepoArgs,
    },
}

#[derive(Subcommand, Debug)]
enum CloudCommand {
    /// List repositories.
    Repos {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
    },
    /// Show usage of the configured repository.
    Stat {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
    },
    /// List cloud snapshot logs.
    Logs {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
        #[arg(long, default_value_t = 1)]
        page: usize,
        #[arg(long, default_value_t = 20)]
        page_size: usize,
    },
    /// List cloud tags.
    Tags {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
    },
}

#[derive(Subcommand, Debug)]
#[allow(clippy::enum_variant_names)]
enum BackupCommand {
    UploadTag {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
        tag: String,
    },
    DownloadTag {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
        tag: String,
    },
    RemoveTag {
        #[command(flatten)]
        repo: RepoArgs,
        #[command(flatten)]
        cloud: CloudArgs,
        tag: String,
    },
}

#[derive(Subcommand, Debug)]
enum AssetCommand {
    Configure {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long)]
        state: PathBuf,
        #[arg(long, default_value = "default")]
        scope: String,
        #[arg(long)]
        on_demand: bool,
    },
    List {
        #[command(flatten)]
        repo: RepoArgs,
    },
    Ensure {
        #[command(flatten)]
        repo: RepoArgs,
        path: String,
    },
    EnsureAll {
        #[command(flatten)]
        repo: RepoArgs,
    },
    Recover {
        #[command(flatten)]
        repo: RepoArgs,
    },
    Ack {
        #[command(flatten)]
        repo: RepoArgs,
        id: String,
    },
    Clear {
        #[command(flatten)]
        repo: RepoArgs,
    },
    Chunks {
        #[command(flatten)]
        repo: RepoArgs,
    },
}

#[derive(Subcommand, Debug)]
enum LanCommand {
    /// Report compiled LAN support and default identity settings.
    Status {
        #[arg(long)]
        identity: Option<PathBuf>,
        #[arg(long, default_value = "default")]
        scope: String,
    },
}

#[derive(Args, Debug, Clone, Default)]
struct CloudArgs {
    /// Local-folder cloud root.
    #[arg(long, env = "SARUA_CLOUD")]
    cloud: Option<PathBuf>,
    /// Cloud repository name.
    #[arg(long, default_value = "shared", env = "SARUA_CLOUD_REPO")]
    cloud_repo: String,
    /// S3 endpoint URL.
    #[arg(long, env = "SARUA_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    /// S3 bucket.
    #[arg(long, env = "SARUA_S3_BUCKET")]
    s3_bucket: Option<String>,
    /// S3 region.
    #[arg(long, default_value = "us-east-1", env = "SARUA_S3_REGION")]
    s3_region: String,
    /// S3 key prefix.
    #[arg(long, default_value = "", env = "SARUA_S3_PREFIX")]
    s3_prefix: String,
    /// S3 access key.
    #[arg(long, env = "SARUA_S3_ACCESS_KEY")]
    s3_access_key: Option<String>,
    /// S3 secret key.
    #[arg(long, env = "SARUA_S3_SECRET_KEY")]
    s3_secret_key: Option<String>,
    /// Use path-style S3 addressing.
    #[arg(long)]
    s3_path_style: bool,
    /// Accept invalid S3 TLS certificates.
    #[arg(long)]
    s3_insecure: bool,
    /// WebDAV collection URL.
    #[arg(long, env = "SARUA_WEBDAV_ENDPOINT")]
    webdav_endpoint: Option<String>,
    /// WebDAV username.
    #[arg(long, env = "SARUA_WEBDAV_USERNAME")]
    webdav_username: Option<String>,
    /// WebDAV password.
    #[arg(long, env = "SARUA_WEBDAV_PASSWORD")]
    webdav_password: Option<String>,
    /// Accept invalid WebDAV TLS certificates.
    #[arg(long)]
    webdav_insecure: bool,
}

impl CloudArgs {
    fn backend_count(&self) -> usize {
        usize::from(self.cloud.is_some())
            + usize::from(self.s3_bucket.is_some())
            + usize::from(self.webdav_endpoint.is_some())
    }

    fn build(&self) -> sarua_data_sync::Result<Arc<dyn CloudStore>> {
        if self.backend_count() > 1 {
            return Err(sarua_data_sync::Error::Protocol(
                "choose exactly one cloud backend (local, S3, or WebDAV)".to_owned(),
            ));
        }
        if let Some(root) = &self.cloud {
            return Ok(Arc::new(LocalCloud::new(root)?));
        }
        if self.s3_bucket.is_some() {
            #[cfg(feature = "s3")]
            {
                return Ok(Arc::new(S3Cloud::new(S3Config {
                    endpoint: self.s3_endpoint.clone(),
                    region: self.s3_region.clone(),
                    bucket: self.s3_bucket.clone().unwrap_or_default(),
                    prefix: self.s3_prefix.clone(),
                    access_key: self.s3_access_key.clone().unwrap_or_default(),
                    secret_key: self.s3_secret_key.clone().unwrap_or_default(),
                    path_style: self.s3_path_style,
                    skip_tls_verify: self.s3_insecure,
                    ..S3Config::default()
                })?));
            }
            #[cfg(not(feature = "s3"))]
            return Err(sarua_data_sync::Error::Protocol(
                "S3 support is not compiled in; rebuild with --features s3".to_owned(),
            ));
        }
        if self.webdav_endpoint.is_some() {
            #[cfg(feature = "webdav")]
            {
                return Ok(Arc::new(WebDavCloud::new(WebDavConfig {
                    endpoint: self.webdav_endpoint.clone().unwrap_or_default(),
                    username: self.webdav_username.clone().unwrap_or_default(),
                    password: self.webdav_password.clone().unwrap_or_default(),
                    skip_tls_verify: self.webdav_insecure,
                    ..WebDavConfig::default()
                })?));
            }
            #[cfg(not(feature = "webdav"))]
            return Err(sarua_data_sync::Error::Protocol(
                "WebDAV support is not compiled in; rebuild with --features webdav".to_owned(),
            ));
        }
        Err(sarua_data_sync::Error::Protocol(
            "no cloud backend configured (use --cloud, --s3-bucket, or --webdav-endpoint)"
                .to_owned(),
        ))
    }
}

#[derive(Args, Debug)]
struct RepoArgs {
    #[arg(long, env = "SARUA_DATA")]
    data: PathBuf,
    #[arg(long, env = "SARUA_REPO")]
    repo: PathBuf,
    #[arg(long, env = "SARUA_HISTORY")]
    history: Option<PathBuf>,
    #[arg(long, env = "SARUA_TEMP")]
    temp: Option<PathBuf>,
    #[arg(long, default_value = "local")]
    device_id: String,
    #[arg(long, default_value = "Sarua device")]
    device_name: String,
    #[arg(long, default_value = "unknown")]
    device_os: String,
    #[arg(long, env = "SARUA_KEY")]
    key: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(exit_code(&error))
        }
    }
}

async fn run(cli: Cli) -> sarua_data_sync::Result<()> {
    let json_mode = cli.json;
    match cli.command {
        Command::Keygen { out, force } => {
            if out.exists() && !force {
                return Err(sarua_data_sync::Error::Protocol(format!(
                    "key file already exists: {} (use --force to replace it)",
                    out.display()
                )));
            }
            let key = RepoKey::generate()?;
            sarua_data_sync::fsutil::atomic_write(
                &out,
                format!("{}\n", key.to_hex()).as_bytes(),
                Some(0o600),
            )?;
            if json_mode {
                println!("{}", json!({ "key_file": out.display().to_string() }));
            } else {
                println!("wrote key to {}", out.display());
            }
            Ok(())
        }
        Command::Init(args) => {
            let repo = open_repo(&args).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "data": repo.data_path().display().to_string(),
                        "repo": repo.repo_path().display().to_string(),
                    })
                );
            } else {
                println!(
                    "repository ready: data={} repo={}",
                    repo.data_path().display(),
                    repo.repo_path().display()
                );
            }
            Ok(())
        }
        Command::Index {
            repo,
            memo,
            full_check,
        } => {
            let repository = open_repo(&repo).await?;
            let outcome = repository
                .index(
                    memo,
                    IndexOptions {
                        full_check,
                        check_chunks: true,
                    },
                )
                .await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "created": outcome.created,
                        "id": outcome.index.id.to_hex(),
                        "count": outcome.index.count,
                        "size": outcome.index.size,
                    })
                );
            } else {
                println!(
                    "{} {} (files={}, size={})",
                    if outcome.created {
                        "created"
                    } else {
                        "unchanged"
                    },
                    outcome.index.id,
                    outcome.index.count,
                    outcome.index.size
                );
            }
            Ok(())
        }
        Command::Snapshot { command } => run_snapshot(command, json_mode).await,
        Command::Checkout { repo, target } => {
            let repository = open_repo(&repo).await?;
            let id = resolve_target(&repository, &target)?;
            let outcome = repository.checkout(id, Default::default()).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "id": id.to_hex(),
                        "upserts": outcome.upserts.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "removes": outcome.removes.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                    })
                );
            } else {
                println!(
                    "checked out {} (upserts={}, removes={})",
                    id,
                    outcome.upserts.len(),
                    outcome.removes.len()
                );
            }
            Ok(())
        }
        Command::Tag { command } => run_tag(command, json_mode).await,
        Command::Diff { repo, left, right } => {
            let repository = open_repo(&repo).await?;
            let left = resolve_target(&repository, &left)?;
            let right = resolve_target(&repository, &right)?;
            let diff = repository.diff_index(left, right).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "left": diff.left.id.to_hex(),
                        "right": diff.right.id.to_hex(),
                        "adds_left": diff.adds_left.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "updates_left": diff.updates_left.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "updates_right": diff.updates_right.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "removes_right": diff.removes_right.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                    })
                );
            } else {
                println!(
                    "left={} right={} adds_left={} updates_left={} updates_right={} removes_right={}",
                    diff.left.id,
                    diff.right.id,
                    diff.adds_left.len(),
                    diff.updates_left.len(),
                    diff.updates_right.len(),
                    diff.removes_right.len()
                );
            }
            Ok(())
        }
        Command::Search {
            repo,
            keyword,
            name,
            page,
            page_size,
        } => {
            let repository = open_repo(&repo).await?;
            let result = if name {
                repository.search_by_name(&keyword, page, page_size)?
            } else {
                repository.search(&keyword, page, page_size)?
            };
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "page": page,
                        "pages": result.pages,
                        "total": result.total,
                        "files": result.files,
                        "index_ids": result.index_ids.iter().map(|id| id.to_hex()).collect::<Vec<_>>(),
                    })
                );
            } else {
                for (file, index) in result.files.iter().zip(result.index_ids.iter()) {
                    println!("{}  {}  {} bytes", index, file.path.as_str(), file.size);
                }
                println!("page {}/{} (total {})", page, result.pages, result.total);
            }
            Ok(())
        }
        Command::Check {
            repo,
            cloud,
            repair,
            cloud_args,
        } => {
            if repair && !cloud {
                return Err(sarua_data_sync::Error::Protocol(
                    "check --repair requires --cloud".to_owned(),
                ));
            }
            let repository = if cloud {
                let backend = cloud_args.build()?;
                open_repo_with_cloud(&repo, backend, &cloud_args.cloud_repo).await?
            } else {
                open_repo(&repo).await?
            };
            let report = if repair {
                repository.repair_cloud().await?
            } else if cloud {
                repository.check_cloud().await?
            } else {
                repository.check().await?
            };
            if json_mode {
                println!("{}", serde_json::to_string(&report).unwrap_or_default());
            } else {
                println!(
                    "checked={} missing={} fixed={}",
                    report.check_count,
                    report.missing_objects.len(),
                    report.fix_count
                );
                for id in report.missing_objects {
                    println!("missing {id}");
                }
            }
            Ok(())
        }
        Command::Purge {
            repo,
            retain,
            cloud,
            cloud_args,
        } => {
            let repository = if cloud {
                let backend = cloud_args.build()?;
                open_repo_with_cloud(&repo, backend, &cloud_args.cloud_repo).await?
            } else {
                open_repo(&repo).await?
            };
            let stat = if cloud {
                repository.purge_cloud().await?
            } else {
                let retention = retain
                    .iter()
                    .map(|value| parse_id(value))
                    .collect::<sarua_data_sync::Result<Vec<_>>>()?;
                repository.purge(retention).await?
            };
            if json_mode {
                println!("{}", serde_json::to_string(&stat).unwrap_or_default());
            } else {
                println!(
                    "purged indexes={} objects={} size={}",
                    stat.indexes, stat.objects, stat.size
                );
            }
            Ok(())
        }
        Command::Sync {
            repo,
            cloud,
            download,
            upload,
            preview,
            memo,
        } => {
            if download && upload {
                return Err(sarua_data_sync::Error::Protocol(
                    "choose either --download or --upload".to_owned(),
                ));
            }
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            if preview {
                let preview = repository.preview_sync().await?;
                if json_mode {
                    println!("{}", serde_json::to_string(&preview).unwrap_or_default());
                } else {
                    println!(
                        "preview local={:?} ({} files) upload={} overwrite={} remove={}",
                        preview.local_id,
                        preview.local_files,
                        preview.upload_files,
                        preview.overwrite_files,
                        preview.remove_files
                    );
                }
                return Ok(());
            }
            let mode = if download {
                SyncMode::DownloadOnly
            } else if upload {
                SyncMode::UploadOnly
            } else {
                SyncMode::TwoWay
            };
            let outcome = repository.sync(SyncOptions { mode, memo }).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "mode": format!("{mode:?}"),
                        "local_id": outcome.local_id.map(|id| id.to_hex()),
                        "cloud_id": outcome.cloud_id.map(|id| id.to_hex()),
                        "resulting_id": outcome.resulting_id.map(|id| id.to_hex()),
                        "conflicts": outcome.conflict_count(),
                        "upserts": outcome.upserts.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "removes": outcome.removes.iter().map(|file| file.path.as_str()).collect::<Vec<_>>(),
                        "history": outcome.history_paths.iter().map(RelPath::as_str).collect::<Vec<_>>(),
                        "traffic": outcome.traffic,
                    })
                );
            } else {
                println!(
                    "synced mode={:?} local={:?} cloud={:?} result={:?} conflicts={} upserts={} removes={}",
                    outcome.mode,
                    outcome.local_id,
                    outcome.cloud_id,
                    outcome.resulting_id,
                    outcome.conflict_count(),
                    outcome.upserts.len(),
                    outcome.removes.len()
                );
                for path in outcome.history_paths {
                    println!("history {path}");
                }
            }
            Ok(())
        }
        Command::Cloud { command } => run_cloud(command, json_mode).await,
        Command::Backup { command } => run_backup(command, json_mode).await,
        Command::Asset { command } => run_asset(command, json_mode).await,
        Command::Lan { command } => run_lan(command, json_mode),
        Command::Verify { repo, cloud } => {
            if cloud.backend_count() == 0 {
                let repository = open_repo(&repo).await?;
                let local = repository.check().await?;
                if json_mode {
                    println!("{}", json!({ "local": local }));
                } else {
                    println!(
                        "local checked={} missing={}",
                        local.check_count,
                        local.missing_objects.len()
                    );
                }
                return Ok(());
            }
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            let local = repository.check().await?;
            let remote = repository.check_cloud().await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "local": local,
                        "cloud": remote,
                    })
                );
            } else {
                println!(
                    "local checked={} missing={} cloud checked={} missing={}",
                    local.check_count,
                    local.missing_objects.len(),
                    remote.check_count,
                    remote.missing_objects.len()
                );
            }
            Ok(())
        }
        Command::Clean { repo } => {
            let repository = open_repo(&repo).await?;
            let released = repository.cleanup_checkout_temps().await?;
            if json_mode {
                println!("{}", json!({ "released_bytes": released }));
            } else {
                println!("released {released} bytes");
            }
            Ok(())
        }
    }
}

async fn run_snapshot(command: SnapshotCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        SnapshotCommand::List {
            repo,
            page,
            page_size,
        } => {
            let repository = open_repo(&repo).await?;
            let result = repository.index_logs(page, page_size)?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "page": result.page,
                        "pages": result.pages,
                        "total": result.total,
                        "items": result.items,
                    })
                );
            } else {
                for log in result.items {
                    println!(
                        "{}  {}  files={}  size={}  memo={}",
                        log.id, log.created, log.count, log.size_human, log.memo
                    );
                }
                println!(
                    "page {}/{} (total {})",
                    result.page, result.pages, result.total
                );
            }
            Ok(())
        }
        SnapshotCommand::Show { repo, target } => {
            let repository = open_repo(&repo).await?;
            let id = resolve_target(&repository, &target)?;
            let index = repository.get_index(id)?;
            let files = repository.get_files(&index)?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "index": index.as_ref(),
                        "files": files.iter().map(|file| file.as_ref()).collect::<Vec<_>>(),
                    })
                );
            } else {
                println!(
                    "{} {} files={} size={}",
                    index.id, index.memo, index.count, index.size
                );
                for file in files {
                    println!("{}  {} bytes", file.path.as_str(), file.size);
                }
            }
            Ok(())
        }
    }
}

async fn run_tag(command: TagCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        TagCommand::Add { repo, id, tag } => {
            let repository = open_repo(&repo).await?;
            let id = parse_id(&id)?;
            repository.add_tag(id, tag.clone()).await?;
            if json_mode {
                println!("{}", json!({ "id": id.to_hex(), "tag": tag }));
            }
            Ok(())
        }
        TagCommand::Remove { repo, tag } => {
            let repository = open_repo(&repo).await?;
            repository.remove_tag(tag.clone()).await?;
            if json_mode {
                println!("{}", json!({ "removed": tag }));
            }
            Ok(())
        }
        TagCommand::List { repo } => {
            let repository = open_repo(&repo).await?;
            let logs = repository.tag_logs()?;
            if json_mode {
                println!("{}", json!(logs));
            } else {
                for log in logs {
                    println!(
                        "{}  {}  memo={}  tag={}",
                        log.id,
                        log.created,
                        log.memo,
                        log.tag.unwrap_or_default()
                    );
                }
            }
            Ok(())
        }
    }
}

async fn run_cloud(command: CloudCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        CloudCommand::Repos { repo, cloud } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            let repos = repository.cloud_repos().await?;
            if json_mode {
                println!("{}", json!(repos));
            } else {
                for repo in repos {
                    println!("{}  {} bytes", repo.name, repo.size);
                }
            }
            Ok(())
        }
        CloudCommand::Stat { repo, cloud } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            let usage = repository.cloud_usage().await?;
            if json_mode {
                println!("{}", json!(usage));
            } else {
                println!(
                    "objects={} indexes={} bytes={}",
                    usage.objects, usage.indexes, usage.bytes
                );
            }
            Ok(())
        }
        CloudCommand::Logs {
            repo,
            cloud,
            page,
            page_size,
        } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            let result = repository.cloud_logs(page, page_size).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "page": result.page,
                        "pages": result.pages,
                        "total": result.total,
                        "items": result.items,
                    })
                );
            } else {
                for log in result.items {
                    println!(
                        "{}  {}  files={}  size={}  memo={}",
                        log.id, log.created, log.count, log.size_human, log.memo
                    );
                }
                println!(
                    "page {}/{} (total {})",
                    result.page, result.pages, result.total
                );
            }
            Ok(())
        }
        CloudCommand::Tags { repo, cloud } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            let logs = repository.cloud_tag_logs().await?;
            if json_mode {
                println!("{}", json!(logs));
            } else {
                for log in logs {
                    println!(
                        "{}  {}  memo={}  tag={}",
                        log.id,
                        log.created,
                        log.memo,
                        log.tag.unwrap_or_default()
                    );
                }
            }
            Ok(())
        }
    }
}

async fn run_backup(command: BackupCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        BackupCommand::UploadTag { repo, cloud, tag } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            repository.upload_tag(tag.clone()).await?;
            if json_mode {
                println!("{}", json!({ "uploaded_tag": tag }));
            }
            Ok(())
        }
        BackupCommand::DownloadTag { repo, cloud, tag } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            repository.download_tag(tag.clone()).await?;
            if json_mode {
                println!("{}", json!({ "downloaded_tag": tag }));
            }
            Ok(())
        }
        BackupCommand::RemoveTag { repo, cloud, tag } => {
            let backend = cloud.build()?;
            let repository = open_repo_with_cloud(&repo, backend, &cloud.cloud_repo).await?;
            repository.remove_cloud_tag(tag.clone()).await?;
            if json_mode {
                println!("{}", json!({ "removed_cloud_tag": tag }));
            }
            Ok(())
        }
    }
}

async fn run_asset(command: AssetCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        AssetCommand::Configure {
            repo,
            state,
            scope,
            on_demand,
        } => {
            let repository = open_repo(&repo).await?;
            repository
                .configure_asset_downloads(on_demand, state.clone(), scope.clone())
                .await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "state": state.display().to_string(),
                        "scope": scope,
                        "on_demand": on_demand,
                    })
                );
            } else {
                println!("asset mode configured: {}", state.display());
            }
            Ok(())
        }
        AssetCommand::List { repo } => {
            let repository = open_repo(&repo).await?;
            let assets = repository.deferred_assets().await?;
            if json_mode {
                println!("{}", json!(assets));
            } else {
                for asset in assets {
                    println!("{}  {} bytes", asset.path.as_str(), asset.size);
                }
            }
            Ok(())
        }
        AssetCommand::Ensure { repo, path } => {
            let repository = open_repo(&repo).await?;
            let outcome = repository.ensure_asset(path).await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "recovery_id": outcome.recovery_id,
                        "files": outcome.files,
                        "downloaded_chunks": outcome.downloaded_chunks,
                        "downloaded_bytes": outcome.downloaded_bytes,
                    })
                );
            } else {
                println!(
                    "materialized {} file(s), downloaded {} chunk(s) ({} bytes)",
                    outcome.files.len(),
                    outcome.downloaded_chunks,
                    outcome.downloaded_bytes
                );
            }
            Ok(())
        }
        AssetCommand::EnsureAll { repo } => {
            let repository = open_repo(&repo).await?;
            let outcome = repository.ensure_all_assets().await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "recovery_id": outcome.recovery_id,
                        "files": outcome.files,
                        "downloaded_chunks": outcome.downloaded_chunks,
                        "downloaded_bytes": outcome.downloaded_bytes,
                    })
                );
            } else {
                println!(
                    "materialized {} file(s), downloaded {} chunk(s) ({} bytes)",
                    outcome.files.len(),
                    outcome.downloaded_chunks,
                    outcome.downloaded_bytes
                );
            }
            Ok(())
        }
        AssetCommand::Recover { repo } => {
            let repository = open_repo(&repo).await?;
            let recovery = repository.recover_asset_downloads().await?;
            if json_mode {
                println!("{}", json!(recovery));
            } else if let Some(recovery) = recovery {
                println!("recovery {}: {} file(s)", recovery.id, recovery.files.len());
            } else {
                println!("no asset recovery required");
            }
            Ok(())
        }
        AssetCommand::Ack { repo, id } => {
            let repository = open_repo(&repo).await?;
            repository
                .acknowledge_asset_download_changes(id.clone())
                .await?;
            if json_mode {
                println!("{}", json!({ "acknowledged": id }));
            }
            Ok(())
        }
        AssetCommand::Clear { repo } => {
            let repository = open_repo(&repo).await?;
            repository.clear_asset_download_state().await?;
            if json_mode {
                println!("{}", json!({ "cleared": true }));
            }
            Ok(())
        }
        AssetCommand::Chunks { repo } => {
            let repository = open_repo(&repo).await?;
            let outcome = repository.ensure_all_snapshot_chunks().await?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "downloaded_chunks": outcome.downloaded_chunks,
                        "downloaded_bytes": outcome.downloaded_bytes,
                    })
                );
            } else {
                println!(
                    "downloaded {} chunk(s) ({} bytes)",
                    outcome.downloaded_chunks, outcome.downloaded_bytes
                );
            }
            Ok(())
        }
    }
}

fn run_lan(command: LanCommand, json_mode: bool) -> sarua_data_sync::Result<()> {
    match command {
        LanCommand::Status { identity, scope } => {
            let identity = identity.unwrap_or_else(|| PathBuf::from("sarua-lan-identity.cbor"));
            #[cfg(feature = "lan")]
            let enabled = true;
            #[cfg(not(feature = "lan"))]
            let enabled = false;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "lan_enabled": enabled,
                        "identity_path": identity.display().to_string(),
                        "scope": scope,
                    })
                );
            } else {
                println!(
                    "lan={} identity={} scope={}",
                    if enabled { "enabled" } else { "disabled" },
                    identity.display(),
                    scope
                );
            }
            Ok(())
        }
    }
}

async fn open_repo(args: &RepoArgs) -> sarua_data_sync::Result<Repository> {
    let key = read_key(&args.key)?;
    let history = args
        .history
        .clone()
        .unwrap_or_else(|| args.data.join("../history"));
    let temp = args
        .temp
        .clone()
        .unwrap_or_else(|| args.data.join("../tmp"));
    let options = RepoOptions::new(
        &args.data,
        &args.repo,
        history,
        temp,
        DeviceInfo::new(&args.device_id, &args.device_name, &args.device_os)?,
        key,
    );
    Repository::init(options).await
}

async fn open_repo_with_cloud(
    args: &RepoArgs,
    cloud: Arc<dyn CloudStore>,
    cloud_repo: &str,
) -> sarua_data_sync::Result<Repository> {
    let key = read_key(&args.key)?;
    let history = args
        .history
        .clone()
        .unwrap_or_else(|| args.data.join("../history"));
    let temp = args
        .temp
        .clone()
        .unwrap_or_else(|| args.data.join("../tmp"));
    let mut options = RepoOptions::new(
        &args.data,
        &args.repo,
        history,
        temp,
        DeviceInfo::new(&args.device_id, &args.device_name, &args.device_os)?,
        key,
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = cloud_repo.to_owned();
    Repository::init(options).await
}

fn read_key(path: &Path) -> sarua_data_sync::Result<RepoKey> {
    let value = if path.is_file() {
        fs::read_to_string(path)?
    } else {
        path.to_string_lossy().into_owned()
    };
    RepoKey::from_hex(value.trim())
}

fn resolve_target(repository: &Repository, value: &str) -> sarua_data_sync::Result<ObjectId> {
    if ObjectId::is_canonical_str(value) {
        return ObjectId::from_hex(value);
    }
    repository.get_tag(value)
}

fn parse_id(value: &str) -> sarua_data_sync::Result<ObjectId> {
    if ObjectId::is_canonical_str(value) {
        ObjectId::from_hex(value)
    } else {
        Err(sarua_data_sync::Error::InvalidId(format!(
            "expected 64 lowercase hex characters, got {value:?}"
        )))
    }
}

fn exit_code(error: &sarua_data_sync::Error) -> u8 {
    match error {
        sarua_data_sync::Error::NotFoundIndex(_) | sarua_data_sync::Error::NotFoundObject(_) => 3,
        sarua_data_sync::Error::CloudLocked
        | sarua_data_sync::Error::Cloud(_)
        | sarua_data_sync::Error::Checkout(_)
        | sarua_data_sync::Error::AssetApplyPending
        | sarua_data_sync::Error::LockFailed(_) => 4,
        sarua_data_sync::Error::RepoFatal(_)
        | sarua_data_sync::Error::InvalidId(_)
        | sarua_data_sync::Error::InvalidPath(_)
        | sarua_data_sync::Error::InvalidKey
        | sarua_data_sync::Error::InvalidKeyCheck
        | sarua_data_sync::Error::DecryptFailed
        | sarua_data_sync::Error::AssetState(_)
        | sarua_data_sync::Error::AssetNotDownloaded(_) => 5,
        _ => 1,
    }
}
