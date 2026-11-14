# PLAN — Port dejavu into the `sarua_data_sync` Rust library

| Field | Value |
|---|---|
| Status | Draft for implementation |
| Date | 2026-11-14 |
| Task | `TASK.md` item 1 — “Build and port `sarua_data_sync` Rust library from `../dejavu`” |
| Reference source | `../dejavu` at commit `e0cb9a7` (`siyuan-note/dejavu`, AGPL-3.0) |
| Target | Clean-slate, async-first Rust library with dejavu feature parity |
| Compatibility | **No** dejavu/SiYuan wire, repo, or cloud compatibility |
| License | AGPL-3.0-only |

---

## 1. Executive summary

Build a new Rust library, `sarua_data_sync`, that reimplements the capabilities of the Go `dejavu` data snapshot/sync engine without preserving its byte formats or protocols. The library will provide:

- content-addressed chunk/file storage with SHA-256 IDs, FastCDC chunking, zstd compression, and AES-256-GCM encryption;
- git-like snapshots, refs, tags, diffs, checkout, search, logs, purge, and crash-safe repository state;
- bidirectional three-way sync, one-way download/upload modes, conflict copies/history, cloud locking, and reference compare-and-swap;
- local-folder, S3-compatible, WebDAV, and LAN peer sync backends;
- on-demand asset deferral/recovery with application-provided policy hooks;
- a test/manual CLI, full scenario/property/fault-injection test coverage, and Linux/macOS/Windows CI.

The port intentionally excludes the proprietary SiYuan cloud backend and SiYuan-specific document/notebook/petal logic. Those concerns are exposed through extension traits so Sarua can implement them outside the core library.

The implementation is sized as a multi-phase project. Phases 0–4 produce a working, fully tested local + cloud-sync library. Phases 5–8 add the standard cloud backends, LAN sync, on-demand assets, CLI, and hardening.

---

## 2. Discovery Log

Every scope decision was confirmed with the user before this plan was written.

| # | Question | Options presented | User’s answer |
|---|---|---|---|
| 1 | How compatible must the Rust port be with existing dejavu repositories and cloud data? | `1.a` Full wire compatibility; `1.b` On-disk only; `1.c` Clean-slate Rust format | **1.c Clean-slate Rust format** |
| 2 | Which capability set should the first implementation plan cover? | `2.a` Core + local sync; `2.b` Full dejavu parity; `2.c` Snapshot engine only | **2.b Full dejavu parity** |
| 3 | What should the library’s public API and async model be? | `3.a` Async-first Tokio; `3.b` Blocking API like dejavu; `3.c` Dual sync + async facade | **3.a Async-first Tokio** |
| 4 | Who will consume this library, and which bindings must the plan include? | `4.a` Rust-only + test CLI; `4.b` Rust + UniFFI; `4.c` Rust + C ABI; `4.d` CLI-first product | **4.a Rust-only + test CLI** |
| 5 | Which storage/sync backends must the full-parity plan include? | `5.a` All including SiYuan cloud; `5.b` Standards + LAN, skip SiYuan cloud; `5.c` Standards only, defer LAN | **5.b Local, S3, WebDAV, LAN; skip SiYuan cloud** |
| 6 | How much SiYuan-specific application logic should be ported? | `6.a` Generic engine + extension hooks; `6.b` Exact SiYuan behavior; `6.c` Generic engine only | **6.a Generic engine + extension hooks** |
| 7 | Which low-level formats/algorithms should the clean-slate implementation use? | `7.a` Modern defaults; `7.b` Mirror dejavu algorithms; `7.c` Pluggable algorithms | **7.a SHA-256, zstd, AES-256-GCM, FastCDC, CBOR** |
| 8 | What license should the Rust port use? | `8.a` AGPL-3.0; `8.b` Dual MIT/Apache-2.0; `8.c` Private/unlicensed for now | **8.a AGPL-3.0** |
| 9 | Which platforms and toolchain baseline must be supported? | `9.a` Linux/macOS/Windows, stable Rust; `9.b` Linux-first; `9.c` Desktop + mobile | **9.a Linux/macOS/Windows, stable Rust, MSRV 1.85, edition 2024** |
| 10 | How should local metadata, caches, and sync state be persisted? | `10.a` File-based, transparent; `10.b` Embedded SQLite; `10.c` Hybrid | **10.a File-based, transparent** |
| 11 | How thorough should testing and validation be? | `11.a` Port scenarios + property/fault tests; `11.b` Unit + integration; `11.c` Smoke tests | **11.a Port scenarios + property/fault tests** |
| 12 | Should known dejavu bugs/quirks be reproduced or fixed? | `12.a` Fix known issues; `12.b` Bug-for-bug parity; `12.c` Safety only | **12.a Fix known issues** |

No open questions remain. Later changes to these decisions should be recorded as amendments in this file.

---

## 3. Goals and non-goals

### 3.1 Goals

1. **Feature parity** with dejavu’s generic engine: snapshots, refs/tags, diff, checkout, search, logs, purge, local/cloud backup, bidirectional and one-way sync, conflict handling, cloud locks, integrity checks, on-demand assets, and LAN peer object sources.
2. **Clean-slate formats**: SHA-256 object IDs, canonical CBOR manifests, zstd compression, AES-256-GCM encryption, FastCDC chunking, and a transparent file-based repository layout.
3. **Crash safety**: objects are written before manifests, manifests before refs; every write uses temp file + fsync + atomic rename; refs only point to complete, authenticated indexes.
4. **Data safety**: authenticate every downloaded object, validate paths and IDs, never silently overwrite unknown local changes, preserve losing versions as conflict copies/history, and never advance the sync baseline after a partial apply.
5. **Async-first API**: Tokio orchestration, `spawn_blocking` for hashing/compression/file I/O, bounded concurrency, cancellation tokens, typed progress events.
6. **Cross-platform**: Linux, macOS, and Windows on stable Rust, edition 2024, MSRV 1.85.
7. **Extensibility**: hooks for app-specific ignore rules, asset policy, structured merge, conflict resolution, checkout preflight/progress, and observation.
8. **Verifiability**: port dejavu’s JSON scenario cases, add property/fault-injection tests, and test every backend against real protocol mocks.

### 3.2 Non-goals (explicit)

- Byte-for-byte compatibility with dejavu repositories, cloud layouts, encryption formats, or sync protocols.
- SiYuan official cloud (Qiniu-based token API). Only local, S3, WebDAV, and LAN are supported.
- SiYuan `.sy` document parsing, lute/dataparser, notebook/petal synchronization, or SiYuan asset-path heuristics. These are supplied by the host application through hooks.
- FFI, UniFFI, C ABI, mobile bindings, GUI, or a hosted server.
- Synchronizing directories as entities, POSIX permission attributes, ACLs, or symbolic links (same limitation as dejavu).
- Multiple independent writers on the same local repository. An advisory repo lock serializes one process; cross-process concurrent writers are unsupported.
- Supporting dejavu’s “full-latest” msgpack format or its S3 sequence-ref workaround. Equivalent durable functionality is implemented with native formats and conditional writes.

---

## 4. Architecture

### 4.1 Crate strategy

Use **one library crate** (`sarua_data_sync`) with feature-gated backend modules and one optional binary. This keeps publishing and testing simple; heavy cloud/LAN dependencies are opt-in.

```toml
[package]
name = "sarua_data_sync"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"
license = "AGPL-3.0-only"

[features]
default = ["local"]
local = []
s3 = ["dep:aws-config", "dep:aws-sdk-s3", "dep:aws-smithy-types"]
webdav = ["dep:reqwest", "dep:quick-xml", "dep:url"]
lan = ["dep:axum", "dep:tokio-rustls", "dep:rustls", "dep:rcgen", "dep:mdns-sd"]
cli = ["dep:clap", "dep:tracing-subscriber"]
full = ["s3", "webdav", "lan"]

[[bin]]
name = "sarua-sync"
path = "src/bin/sarua-sync.rs"
required-features = ["cli"]
```

`full` is the supported parity configuration; `default = ["local"]` keeps the minimal library build light. CI tests `--no-default-features`, default, and `--all-features`.

### 4.2 Module/file layout

```text
Cargo.toml
Cargo.lock                         # committed for reproducible CI/CLI
LICENSE                            # AGPL-3.0
NOTICE                             # upstream attribution
README.md
deny.toml
rustfmt.toml
.github/workflows/ci.yml

src/
  lib.rs                           # public facade, re-exports
  error.rs                         # Error, CloudError, CheckoutError, Result
  options.rs                       # RepoOptions, Concurrency, limits
  hooks.rs                         # AppPolicy, ContentMerger, ConflictResolver
  events.rs                        # SyncEvent, ProgressEvent, TrafficStats, SyncObserver
  fsutil.rs                        # atomic writes, fsync, locks, path safety, disk space
  hash.rs                          # ObjectId, domain-separated SHA-256
  ignore.rs                        # gitignore syntax + structural exclusions
  model/
    mod.rs
    chunk.rs
    file.rs                        # FileManifest
    index.rs                       # SnapshotIndex, CheckIndex, CheckReport
    reference.rs                   # Ref, Tag, SyncSourceBinding
    log.rs                         # SnapshotLog
    diff.rs                        # IndexDiff, FileDelta
    cloud.rs                       # CloudRepoInfo, CloudObject, Capabilities
  store/
    mod.rs                         # ObjectStore public API
    codec.rs                       # envelope, zstd, AES-256-GCM
    layout.rs                      # local repo paths
    atomic.rs                      # temp+fsync+rename helpers
    cache.rs                       # LRU caches, full-latest cache
  repo/
    mod.rs                         # Repository + RepoInner
    open.rs                        # open/init/validate/reset
    scan.rs                        # workspace walk, stamping, diagnostics
    index.rs                       # snapshot creation
    snapshot.rs                    # check snapshot, memo, latest cache
    refs.rs                        # latest/latest-sync/tags
    diff.rs                        # index/workspace diffs
    checkout.rs                    # apply/remove, preflight, temp cleanup
    purge.rs                       # local mark-and-sweep
    search.rs                      # file search across snapshots
    logs.rs                        # local/cloud snapshot logs
    file_state.rs                  # stat cache, mark_file_changed
    check.rs                       # integrity checks
    reset.rs                       # repo reset
  cloud/
    mod.rs                         # CloudStore trait, CloudRepo facade
    capabilities.rs                # conditional write/listing capabilities
    local.rs                       # local-folder backend
    s3.rs                          # S3-compatible backend (feature = "s3")
    webdav.rs                      # WebDAV backend (feature = "webdav")
    snapshot_cache.rs              # cloud log/snapshot listing cache
  sync/
    mod.rs                         # SyncMode, SyncOutcome
    plan.rs                        # three-way planner
    merge.rs                       # decisions, conflicts, content merger hook
    download.rs                    # index/file/chunk download + verify
    upload.rs                      # chunk/file/index/ref upload
    cloud_repo.rs                  # refs/tags/indexes/check/stats over CloudStore
    cloud_lock.rs                  # lease lock + refresh task
    source.rs                      # ObjectSource/ChunkSource, sync-source binding
    backup.rs                      # tag upload/download, cloud repo management
    check.rs                       # check index, missing-object repair
    purge.rs                       # cloud purge
    traffic.rs                     # byte/API counters
    retry.rs                       # retry/backoff policy
  assets/
    mod.rs                         # on-demand asset facade
    state.rs                       # encrypted state file + schema
    policy.rs                      # AssetPolicy trait
    ensure.rs                      # ensure asset/chunks/all assets
    recovery.rs                    # pending apply + recovery/ack
  lan/
    mod.rs                         # Manager facade
    identity.rs                    # Ed25519 key + self-signed cert
    discovery.rs                   # mDNS + manual peers + private-IP checks
    protocol.rs                    # HKDF/HMAC proofs, request/response types
    server.rs                      # axum TLS server
    client.rs                      # peer sessions and downloads
    source.rs                      # ObjectSource adapter + fallback
  bin/
    sarua-sync.rs                  # test/manual CLI

tests/
  common/mod.rs                    # temp repos, cloud fixtures, scenario harness
  scenarios/testdata/*.json        # ported/adapted dejavu cases
  scenarios.rs
  repo_index_checkout.rs
  repo_purge_search_logs.rs
  sync_two_way.rs
  sync_one_way.rs
  sync_conflicts.rs
  cloud_local.rs
  cloud_s3.rs                      # feature-gated, MinIO
  cloud_webdav.rs                  # feature-gated, in-process mock
  lan.rs                           # feature-gated, loopback
  assets.rs
  fault_injection.rs
  property.rs
  path_safety.rs
  cancellation.rs

benches/
  index.rs
  sync_plan.rs
  checkout.rs

fuzz/
  Cargo.toml
  fuzz_targets/decode_object.rs
  fuzz_targets/parse_manifest.rs
  fuzz_targets/path_validation.rs
```

### 4.3 Core principles

1. **Immutable objects, mutable refs.** Chunks, file manifests, indexes, and check indexes are content-addressed and immutable. Only refs/tags, the cloud lock, and local derived state are mutable.
2. **Publish after persistence.** Write all chunks, then file manifests, then the index, then update refs. A ref must never point at a partially written object.
3. **Authenticate before storing.** Verify object IDs/hashes and AEAD tags on every read; verify file size and chunk list before checkout; verify ref IDs before use.
4. **No global mutable state.** `Repository` owns `Arc<RepoInner>`; locks and caches live inside; tests can create independent repos.
5. **Async orchestration, blocking CPU/disk.** Network operations are async; hashing, zstd, encryption, and filesystem walking/reading run in `spawn_blocking` with a bounded worker count. Avoid `tokio::fs` for hot paths.
6. **One local writer.** A repo-wide advisory lock (`fs4`) plus an async mutex serializes index/checkout/sync/purge/asset mutations.
7. **Feature parity, not bug parity.** Known dejavu quirks documented in `../dejavu/test/TODO.zh-CN.md` are fixed where safe: same content with different mtime converges without conflict; metadata-only changes do not create conflicts; structured merge is a hook, not a hard-coded `.sy` special case.

---

## 5. Data formats and repository layout

### 5.1 IDs and hashing

All IDs are 32-byte SHA-256 digests rendered as lowercase 64-character hex strings in public APIs and paths.

| Entity | Hash input | Notes |
|---|---|---|
| Chunk | `sha256("sarua/chunk/v1\0" || plaintext_bytes)` | Dedup across files and devices sharing the key |
| File manifest | `sha256("sarua/file/v1\0" || canonical_cbor(FileManifest))` | Includes path, size, mtime, chunk IDs; preserves dejavu-like version semantics |
| Snapshot index | `sha256("sarua/index/v1\0" || canonical_cbor(IndexBody))` | `memo` is mutable metadata and excluded from the ID |
| Check index | `sha256("sarua/check/v1\0" || canonical_cbor(CheckIndexBody))` | Maps index ID to file/chunk IDs |
| Asset recovery batch | random 16-byte ID via `getrandom` | Used to acknowledge recovery changes |

Canonical CBOR uses fixed struct field order, no maps for hashed content, and `ciborium` serialization. A future format change must bump the domain string and/or the envelope version.

### 5.2 Data structures

```rust
pub struct DeviceInfo {
    pub id: String,
    pub name: String,
    pub os: String,
}

pub struct FileManifest {
    pub version: u8,          // 1
    pub path: String,         // "/notes/a.md", normalized, no ".."
    pub size: u64,
    pub updated_ms: i64,
    pub chunks: Vec<ObjectId>,
}

pub struct SnapshotIndex {
    pub version: u8,          // 1
    pub id: ObjectId,         // derived, not hashed as part of id
    pub memo: String,         // mutable, excluded from index ID
    pub created_ms: i64,
    pub files: Vec<ObjectId>,
    pub count: u64,
    pub size: u64,
    pub device: DeviceInfo,
    pub key_check: [u8; 16],  // HMAC-SHA256(key, "sarua/key-check/v1")[..16]
}

pub struct CheckIndex {
    pub version: u8,
    pub index_id: ObjectId,
    pub files: Vec<CheckIndexFile>, // file ID + chunk IDs
}

pub struct SyncSourceBinding {
    pub version: u8,          // 1
    pub source: String,       // opaque caller digest
    pub baseline: Option<ObjectId>,
}
```

`updated_ms` participates in the file ID so that metadata-only changes create a new file version, matching dejavu’s ability to distinguish versions. Merge logic treats equal chunk lists as content-equivalent and resolves metadata without a conflict.

### 5.3 Stored object envelope

Every repository/cloud object (chunks, file manifests, indexes, check indexes, asset state) uses one envelope:

```text
offset  size  field
0       4     magic = "SDS1"
4       1     kind (1=chunk, 2=file, 3=index, 4=check, 5=asset-state)
5       1     compression (0=none, 1=zstd)
6       1     cipher (0=none, 1=AES-256-GCM)
7       12    nonce (random; zero when cipher=0)
19      ..    payload (compressed plaintext, then encrypted if cipher=1)
```

- **Compression:** zstd level 3, checksum disabled, 512 KiB window, skip compression when the compressed output is not smaller.
- **Encryption:** AES-256-GCM with a 12-byte random nonce; 16-byte authentication tag appended by the AEAD. AAD = `magic || kind || compression || cipher`.
- **Plaintext:** canonical CBOR for structured objects; raw bytes for chunks.
- **Limits:** max chunk 8 MiB; max decoded manifest 1 GiB (configurable); reject oversized/non-finite lengths before allocation.
- **Key:** exactly 32 bytes. `RepoKey` uses `zeroize` on drop. A missing/wrong key yields `Error::DecryptFailed` or `Error::InvalidKey`, never a silent empty object.
- **Integrity:** after decoding, recompute the expected ID from the plaintext and compare with the requested/stored ID. Cloud objects are never trusted because their path says so.

Indexes are encrypted too. This is a deliberate privacy improvement over dejavu (which compresses indexes in plaintext); the client always has the repo key, and cloud listing only needs object keys.

### 5.4 Local repository layout

```text
<repo>/
  format                          # "sarua-repo-v1\n"
  objects/
    chunks/<aa>/<rest>            # 64-hex ID split after 2 chars
    files/<aa>/<rest>
  indexes/<index-id>
  check/indexes/<index-id>
  refs/
    latest                        # 64-hex index ID, no newline required
    latest-sync                   # last successfully synced baseline
    tags/<tag>                    # 64-hex index ID
  sync-source.cbor                # SyncSourceBinding
  state/
    file-state-v1.cbor            # local stat observation cache
    full-latest-v1.cbor           # cache of latest index file manifests
  lock                            # repo-wide advisory lock
  tmp/                            # atomic-write staging; cleaned on open
```

- Paths are normalized to `/` for stored manifests; host paths are converted at the boundary.
- Repo files are created with `0600` where they contain metadata/state; directories `0700`; checked-out data files preserve default `0644` (permissions are not synchronized).
- `format` is validated on open; unknown versions fail with `Error::UnsupportedRepoVersion`.
- Temporary files are named with a repo-specific prefix and cleaned only if owned by this repo (never delete arbitrary user `.tmp` files).

### 5.5 Cloud repository layout

```text
<cloud-root>/
  repos/<repo-name>/
    format
    objects/
      chunks/<aa>/<rest>
      files/<aa>/<rest>
    indexes/<index-id>
    check/indexes/<index-id>
    refs/
      latest
      latest-sync
      tags/<tag>
    lock                          # lease object
```

- Local backend: `<cloud-root>` is a directory.
- S3: bucket + optional prefix; keys are relative to `<cloud-root>/`.
- WebDAV: collection URL.
- Repo names: `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`, no `..`, no separators, no empty names.
- `latest-sync` is normally local-only; it is included in cloud layout only if a caller explicitly chooses to publish it. The default is not to publish the baseline.

### 5.6 Refs and tags

- Ref values are exactly 64 lowercase hex characters; optional trailing whitespace is tolerated on read.
- Tag names: `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`; reject separators, `.`/`..`, control characters, and platform-reserved Windows names.
- Tag writes are atomic; tag deletion is idempotent.
- Ref updates on the cloud use conditional writes (see §7.3). Local ref writes use temp+fsync+rename under the repo lock.

---

## 6. Public API design

### 6.1 Top-level types

```rust
pub struct Repository { /* Arc<RepoInner> */ }

pub struct RepoOptions {
    pub data_path: PathBuf,
    pub repo_path: PathBuf,
    pub history_path: PathBuf,
    pub temp_path: PathBuf,
    pub device: DeviceInfo,
    pub key: RepoKey,
    pub ignore_lines: Vec<String>,
    pub ignore_rule_path: Option<String>,
    pub hidden_directory_names: Vec<String>,
    pub concurrency: Concurrency,
    pub cloud: Option<Arc<dyn CloudStore>>,
    pub app_policy: Option<Arc<dyn AppPolicy>>,
    pub clock: Option<Arc<dyn Clock>>, // test injection
}
```

`Repository::open` validates/initializes the repo and cloud configuration. `Repository::init` is an explicit constructor for new repositories; `open` never silently resets a malformed repo.

### 6.2 Repository operations

| dejavu operation | Rust API (all `async` unless noted) |
|---|---|
| `NewRepo` / `NewRepoWithOptions` | `Repository::open(RepoOptions)` / `Repository::init(RepoOptions)` |
| `Latest` | `latest() -> Result<Option<Arc<SnapshotIndex>>>` |
| `Index` / `IndexWithOptions` | `index(IndexOptions) -> Result<IndexOutcome>` |
| `IndexWithResult*` | `index(IndexOptions)` returns `IndexOutcome { index, created: bool }` |
| `CheckSnapshot` | `check_snapshot() -> Result<SnapshotCheck>` |
| `SetSnapshotMemo` | `set_snapshot_memo(id, memo)` |
| `GetIndex` / `PutIndex` | `get_index(id)` / `put_index(index)` |
| `GetFile` / `GetFiles` / `GetFilesIter` | `get_file(id)`, `get_files(&index)`, `get_files_iter(&index, handler)` |
| `OpenFile` | `open_file(&FileManifest) -> Result<Vec<u8>>` |
| `Checkout` | `checkout(id, CheckoutOptions) -> Result<CheckoutOutcome>` |
| `CheckoutFilesFromCloud` | `checkout_files_from_cloud(files)` |
| `CleanupCheckoutTemps` | `cleanup_checkout_temps() -> Result<u64>` |
| `DiffIndex` | `diff_index(left, right) -> Result<IndexDiff>` |
| `SearchFile` / `SearchFileByName` | `search(keyword, page)`, `search_by_name(name, page)` |
| `GetTag` / `AddTag` / `RemoveTag` | `get_tag`, `add_tag`, `remove_tag` |
| `GetIndexes` / `GetIndexesIter` | `indexes(page, page_size)`, `indexes_iter(...)` |
| `GetIndexLogs` / `GetTagLogs` | `index_logs(page, page_size)`, `tag_logs()` |
| `CountIndexes` | `count_indexes()` |
| `Purge` / `PurgeCloud` / `Reset` | `purge(retention)`, `purge_cloud()`, `reset()` |
| `SetChunkSource` | `set_object_source(Arc<dyn ObjectSource>)` |
| `MarkFileChanged` | `mark_file_changed(path)` (static/associated) |
| `SetCheckoutHooks` | `checkout` accepts `Arc<dyn CheckoutHooks>` |

### 6.3 Sync operations

| dejavu operation | Rust API |
|---|---|
| `Sync` | `sync(SyncOptions) -> Result<SyncOutcome>` |
| `SyncDownload` | `sync_download(SyncOptions)` |
| `SyncUpload` | `sync_upload(SyncOptions)` |
| `GetCloudLatest` / `GetCloudLatestFast` | `cloud_latest(fast: bool)` |
| `GetSyncCloudFiles*` | `fetch_sync_files(index)` |
| `PreviewSyncSource` | `preview_sync_source(index)` |
| `ConfigureSyncSource` | `configure_sync_source(source)` |
| `BindLegacySyncSource` | `bind_legacy_sync_source()` (kept for older clean-slate repos) |
| `SyncSourceChanged` | `sync_source_changed()` |
| `DownloadIndex` / `DownloadTagIndex` | `download_index(id)`, `download_tag_index(tag)` |
| `UploadTagIndex` | `upload_tag_index(tag, id)` |
| `GetCloudRepoLogs` / `GetCloudRepoTagLogs` | `cloud_logs(page)`, `cloud_tag_logs()` |
| cloud repo CRUD/stat/tags | `create_cloud_repo`, `remove_cloud_repo`, `cloud_repos`, `cloud_stat`, `remove_cloud_tag` |
| `NewCloudRepoLogLoader` | `cloud_log_loader(cache)` |

`SyncOutcome` extends dejavu’s `MergeResult` with typed fields:

```rust
pub struct SyncOutcome {
    pub time: OffsetDateTime,
    pub upserts: Vec<FileManifest>,
    pub removes: Vec<FileManifest>,
    pub conflicts: Vec<FileManifest>,          // copies the caller may materialize
    pub conflict_details: Vec<ConflictDetail>,
    pub history_paths: Vec<RelPath>,
    pub traffic: TrafficStats,
}
```

Accessors `conflict_count`, `conflict_paths`, `conflict_copy_files`, `data_changed`, `has_history` mirror dejavu semantics.

### 6.4 Extension hooks

```rust
pub trait AppPolicy: Send + Sync {
    fn ignore(&self, path: &RelPath, meta: &FsMeta) -> IgnoreDecision;
    fn is_asset_path(&self, path: &RelPath) -> bool;
    fn should_defer_asset(&self, path: &RelPath, file: &FileManifest, local: Option<&FsMeta>) -> bool;
    fn allow_structured_merge(&self, path: &RelPath) -> bool;
    fn hidden_directory_names(&self) -> &[String];
}

#[async_trait]
pub trait ContentMerger: Send + Sync {
    async fn merge(&self, ctx: &MergeContext<'_>) -> Result<MergeContent>;
}

#[async_trait]
pub trait ConflictResolver: Send + Sync {
    async fn resolve(&self, ctx: &ConflictContext<'_>) -> Result<ConflictDecision>;
}

pub trait CheckoutHooks: Send + Sync {
    fn apply(&self) -> Result<()>;
    fn applied(&self);
    fn preflight(&self, plan: &CheckoutPlan) -> Result<()>;
    fn before(&self, files: &[FileManifest]) -> Result<()>;
    fn progress(&self, progress: &CheckoutProgress);
    fn committed(&self, file: &FileManifest);
    fn removed(&self, file: &FileManifest);
    fn cleaned(&self, bytes: u64);
}

pub trait SyncObserver: Send + Sync {
    fn on_event(&self, event: &SyncEvent);
}
```

- `CheckoutPlan::read_file(path)` reads authenticated content for preflight only; it is invalid after the callback returns.
- `CheckoutHooks` callbacks must not re-enter the repository; this is documented and enforced by a re-entrancy guard in debug builds.
- `ContentMerger` is invoked for both-changed files when `AppPolicy::allow_structured_merge` returns true. The default is no content merge.
- `ConflictResolver` can override the default winner, but the library still records/history-archives the losing version unless the resolver explicitly marks it as intentionally discarded with a reason.
- All callbacks must be cancellation-safe and must not block the async runtime; slow work should be offloaded by the host.

### 6.5 Errors, cancellation, and observability

- `Error` is a `thiserror` enum with typed variants: `RepoFatal`, `EmptyIndex`, `IndexFileChanged`, `SnapshotScanIncomplete`, `NotFoundIndex`, `NotFoundObject`, `InvalidId`, `InvalidPath`, `PathCollision`, `DecryptFailed`, `InvalidKey`, `AssetNotDownloaded`, `AssetApplyPending`, `AssetState`, `CloudLocked`, `LockFailed`, `SyncSourceChanged`, `SyncSourcePreviewChanged`, `CloudStorageLimit`, `CloudBackupLimit`, `Checkout(CheckoutError)`, `Cloud(CloudError)`, `Cancelled`, `Io`, `Serde`, `Protocol`.
- `CloudError` distinguishes `NotFound`, `Auth`, `Forbidden`, `RateLimited`, `Unavailable`, `Conflict`, `TimeSkew`, `Protocol`, `Other`, and carries a `retryable` flag.
- All long operations accept a `CancellationToken` (`tokio-util`). Cancellation is checked before each file write, each network chunk, and each batch; completed work remains, the baseline is not advanced, and temp files are cleaned on the next open.
- `tracing` spans cover repo open, scan, chunk, upload, download, merge, apply, and purge. Never log keys, credentials, file contents, or full signed URLs.
- `SyncObserver` receives typed events for scan/index progress, checkout progress, lock acquisition, download/upload counts, merge planning, conflict decisions, and completion. A `NoopObserver` and a channel-backed observer are provided.
- `TrafficStats` mirrors dejavu’s counters: download/upload files, chunks, bytes, peer bytes/fallback, API GET/PUT, plus operation timings.

---

## 7. Sync engine

### 7.1 Model and baseline

- `refs/latest` = latest local snapshot.
- `refs/latest-sync` = last successfully synchronized snapshot (baseline).
- `refs/latest` on the cloud = latest published snapshot.
- The baseline is updated only after the merged local state and cloud ref are durable and consistent.
- `SyncSourceBinding` (`sync-source.cbor`) binds a one-way sync to an opaque source digest and baseline. A changed source or baseline mismatch fails with `ErrSyncSourceChanged` unless the caller explicitly reconfigures after previewing.

### 7.2 Three-way merge

For every path, load base (latest-sync), local (latest), and cloud (cloud latest) versions. Classify each side as unchanged, metadata-only, upsert, or remove.

Decision rules, in order:

1. **Equal content** (same size and chunk list): converged. Pick the newer `updated_ms` metadata for local application; no conflict. This fixes dejavu’s known “same content/different mtime” conflict.
2. **Only metadata changed** (same chunks, different mtime): pick the newer metadata; no conflict, no conflict copy.
3. **One side content-changed**: the changed side wins. If the winner is older than the other side by more than `clock_skew_tolerance` (default 7 minutes), the other side wins and the older version is archived to history.
4. **Both sides content-changed**: conflict. The newer version wins; the loser is returned as a conflict copy and archived to history. `ConflictResolver` may override the winner; the loser is still archived unless explicitly discarded.
5. **Delete vs modify**: the modifying side wins, the deleted side is archived (if it has content), and the winner is published. This matches dejavu’s safety-oriented behavior and preserves recoverability.
6. **Cloud `.tmp` file**: never apply a cloud `.tmp`; local wins, and the cloud version is recorded as history if it was a conflict.
7. **Ignored/remove filtering**: if a cloud ignore rule is newer, materialize it, compile it, and filter removes so ignored local files are not deleted. The ignore rule path is caller-configurable (no hard-coded `.siyuan/syncignore`).
8. **Structured merge**: for both-changed files where the app allows it, call `ContentMerger`; a successful merge becomes the new local content and is published. Failure/decline falls back to rule 4.

Conflict copies/history:

- Archive losing versions under `<history>/<timestamp>-sync/<path>` using authenticated content.
- Return conflict manifests in `SyncOutcome.conflicts` so the host can write conflict copies in its own naming scheme.
- `history_paths` lists paths archived. A history failure aborts before applying that batch and returns `ErrCloudGenerateConflictHistory`-equivalent.

### 7.3 Cloud refs, conditional writes, and locking

`CloudRepo` wraps a `CloudStore` and implements repository-level operations:

- `read_ref`, `write_ref` (CAS with bounded retry), `list_tags`, `read_tag`, `write_tag`, `delete_tag`;
- `read_index`, `write_index`, `index_exists`, `list_index_ids`;
- `read_file`, `write_file`, `file_exists`;
- `check_index` upload/download;
- `stats` (object count/size, snapshot count) and repo listing/creation/deletion;
- `acquire_lock`, `refresh_lock`, `release_lock`.

**Ref update protocol:**

1. Read current ref and its version (ETag/content hash/version token).
2. If unchanged, write the new ref with `IfVersion(current)`.
3. On conflict, re-read and re-plan/merge; retry up to 3 times, then return `Error::Cloud(CloudError::Conflict)`.
4. Never overwrite a ref with an unknown/foreign version.

**Cloud lock:**

- Object `lock` containing `{ version, device_id, nonce, acquired_at_ms, expires_at_ms }`.
- Acquire with `IfAbsent`; if present and expired or owned by this device, replace with `IfVersion(current)`.
- TTL 65 seconds; refresh every 30 seconds using the same CAS; release with `IfVersion(current)`.
- Retry acquire every 5 seconds up to 3 attempts (cancellable); return `ErrCloudLocked` after exhaustion.
- If a backend lacks conditional writes, use the capability fallback: acquire the lock, read/verify the ref, write, re-read/verify, and release. This is documented as weaker consistency; S3 and local backends must support true CAS.

### 7.4 Sync flows

**Two-way `sync`:**

1. Acquire local repo lock and cloud lock.
2. Load local latest and cloud latest (fast path: reuse local index if IDs match).
3. Download missing cloud indexes/files/chunks (verify each).
4. Plan three-way merge; optionally re-index/re-plan if `CheckoutHooks::apply` pauses host writes.
5. Apply local upserts/removes (preflight, temp+rename, cancellation-aware).
6. Upload local changes: chunks → files → index → cloud ref (CAS) → check index/tags.
7. Update local `latest-sync` and `sync-source.cbor`; release locks.
8. Return `SyncOutcome` with conflicts/history/traffic.

**Download-only `sync_download`:** same fetch/plan/apply steps; never upload local-only changes; never advance the cloud ref; still updates the local sync baseline for the downloaded snapshot after a successful apply. One-way source checks apply.

**Upload-only `sync_upload`:** index local state if requested, upload chunks/files/index/ref; do not apply cloud changes; update local baseline only if the uploaded index becomes the verified cloud latest.

**Empty cloud:** treat as “no cloud changes”, not as a cloud-side deletion of everything. The first sync uploads the local snapshot and publishes `latest`.

**Recovery:** on open/sync, verify `refs/latest` points to a complete, decryptable index. If missing locally but present in cloud, download/recover it; if the ref is invalid or the index is corrupt, return `ErrRepoFatal` and require explicit repair/reset. Orphan objects are safe and cleaned by purge.

### 7.5 Integrity checks and purge

- `check` verifies local indexes/files/chunks and reports missing/corrupt objects without network access by default.
- `check_index` (cloud) lists referenced file/chunk IDs so a client can detect and repair missing cloud objects.
- Upload-missing-objects pass repairs cloud gaps before publishing a ref.
- Local purge: mark reachable indexes from `latest`, `latest-sync`, and all tags (plus explicit retention IDs); delete unreferenced indexes/check indexes/objects; return `PurgeStat`.
- Cloud purge: list cloud refs/tags/indexes/objects, mark reachable, delete unreferenced objects; never delete a ref/tag that is being published (take the cloud lock).
- Purge is cancellation-aware and aborts without partial ref changes on malformed refs.

---

## 8. Cloud backends

### 8.1 `CloudStore` trait

```rust
#[async_trait]
pub trait CloudStore: Send + Sync + std::fmt::Debug {
    fn name(&self) -> &str;
    fn concurrency(&self) -> usize;
    async fn probe(&self) -> Result<CloudCapabilities>;

    async fn create_repo(&self, name: &str) -> Result<()>;
    async fn delete_repo(&self, name: &str) -> Result<()>;
    async fn list_repos(&self) -> Result<Vec<CloudRepoInfo>>;
    async fn repo_usage(&self, name: &str) -> Result<CloudUsage>;

    async fn put(&self, repo: &str, key: &str, data: Bytes, cond: PutCondition) -> Result<PutResult>;
    async fn put_file(&self, repo: &str, key: &str, path: &Path, cond: PutCondition) -> Result<PutResult>;
    async fn get(&self, repo: &str, key: &str) -> Result<Bytes>;
    async fn get_versioned(&self, repo: &str, key: &str, known: Option<&Version>) -> Result<GetResult>;
    async fn delete(&self, repo: &str, key: &str, cond: Option<&Version>) -> Result<()>;
    async fn list(&self, repo: &str, prefix: &str) -> Result<Vec<CloudObject>>;
}
```

- `PutCondition`: `Any`, `IfAbsent`, `IfVersion(Version)`.
- `Version`: opaque backend token (S3 ETag, WebDAV ETag, local content hash + mtime).
- `CloudCapabilities`: conditional writes, ETags, prefix listing, atomic delete, server-side copy/rename (optional).
- `CloudRepo` provides all higher-level repository behavior so backends only implement dumb object storage.
- All backends implement bounded concurrency, timeouts, retries with jitter for retryable errors, and cancellation.

### 8.2 Local backend (`cloud/local.rs`)

- Root directory + repo name → `<root>/repos/<name>/...`.
- `put` uses `create_new` for `IfAbsent`, temp+fsync+rename for `Any`/`IfVersion`; `IfVersion` compares a content hash token under an advisory file lock.
- `list` walks the prefix, returning path/size/modified/version.
- `repo_usage` walks the repo directory; `list_repos` lists directories under `repos/`.
- Repo-wide advisory lock prevents two local processes from corrupting a cloud-local repo.
- Integration tests cover create/list/put/get/delete/CAS/conflict/atomicity.

### 8.3 S3 backend (`cloud/s3.rs`, feature `s3`)

Config:

```rust
pub struct S3Config {
    pub endpoint: Option<String>,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub access_key: String,
    pub secret_key: String,
    pub path_style: bool,
    pub skip_tls_verify: bool,
    pub timeout: Duration,
    pub concurrency: usize,
}
```

- Use `aws-config`/`aws-sdk-s3` with `BehaviorVersion::latest()`, rustls, custom endpoint, path-style addressing, static credentials.
- Conditional writes: `If-None-Match: *` for create, `If-Match: <etag>` for update; treat 412 as `Conflict`.
- If a provider rejects conditional headers (501/400), mark the capability unsupported and use the lock+CAS fallback; log a warning once.
- Listing uses paginators with prefix/delimiter; object metadata includes ETag, size, last-modified.
- `put_file` streams from a file path; chunks are ≤8 MiB so multipart is unnecessary.
- Retry policy: retry 5xx, throttling, timeouts, and connection errors with exponential backoff + jitter; never retry auth, 403, 404 (except explicit repair), or decryption errors.
- `CloudSnapshotCache` validates cloud log listings with object versions/ETags and uses single-flight to avoid duplicate metadata downloads.
- Tests: MinIO via `testcontainers` (optional env-gated) + mock `CloudStore` for sync tests; cover conditional conflict, pagination, retry, and missing objects.

### 8.4 WebDAV backend (`cloud/webdav.rs`, feature `webdav`)

Config:

```rust
pub struct WebDavConfig {
    pub endpoint: String,
    pub username: String,
    pub password: String,
    pub skip_tls_verify: bool,
    pub timeout: Duration,
    pub concurrency: usize,
}
```

- `reqwest` with rustls, basic auth by default; optional digest auth via `digest_auth` (feature-gated) for servers that require it.
- Operations: `PUT`, `GET`, `DELETE`, `HEAD`, `MKCOL`, `PROPFIND` (Depth: 1), `OPTIONS`.
- Create parent collections before `PUT`; preserve collection URL trailing slash.
- Use `If-Match` / `If-None-Match` when advertised; otherwise fall back to repo lock + read/write/verify.
- Parse `207 Multi-Status` with `quick-xml`; handle namespace prefixes, URL-encoded hrefs, absolute vs relative hrefs, and ETag/length/modified properties.
- Treat non-collection/non-repo responses as `ErrWebDavInvalidResponse`; do not silently create a repo over arbitrary content.
- Tests: in-process axum WebDAV mock with auth, PROPFIND, MKCOL, conditional headers, and failure injection; optional Nextcloud integration env.

---

## 9. LAN sync

LAN sync is a read-only peer object source used to avoid cloud downloads. It never publishes refs or mutates a peer’s repo.

### 9.1 Identity and cryptography

- Persist an Ed25519 identity key and a self-signed X.509 certificate (`rcgen`) in `IdentityPath` with restrictive permissions.
- Device ID = lowercase hex SHA-256 of the public key (stable across restarts).
- Derive keys from the repo key with HKDF-SHA256:
  - `discovery_key = HKDF(repo_key, "sarua/lan/discovery/v1")`
  - `auth_key = HKDF(repo_key, "sarua/lan/auth/v1")`
  - `session_key = HKDF(repo_key, "sarua/lan/session/v1")`
- Discovery tag = base64url(HMAC-SHA256(discovery_key, scope_id || time_window)[..16]); time window = 5 minutes. Peers accept current ±1 window.
- TLS 1.3 with rustls; the client does not trust a CA. Instead, both sides prove possession of the repo key with HMAC over:
  `role || protocol_version || scope_id || client_nonce || server_nonce || client_cert_hash || server_cert_hash`.
- Session tokens are random 32-byte values, stored hashed, bound to device/scope, TTL 10 minutes, and required for all data endpoints.
- Reject peers whose address is not loopback/private/link-local; reject non-canonical IDs, oversized bodies, too many IDs per request, and replayed nonces.

### 9.2 Discovery

- mDNS service type: `_sarua-sync._tcp.local.`
- TXT records: `v=1`, `did=<device-id>`, `scope=<hash>`, `tag=<discovery-tag>`, `proto=1`.
- Use `mdns-sd`; also support `add_peer(address)`/`remove_peer` for environments where mDNS is blocked.
- `IPsProvider` callback supplies local interface addresses; refresh advertisements when addresses change.
- Stale peers are removed after a timeout; connection attempts are bounded and jittered.

### 9.3 Protocol endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/v1/identity?nonce=...` | Return protocol/object versions, server nonce, server proof |
| POST | `/v1/session` | Verify client proof + device info; return session token + server proof |
| POST | `/v1/has` | Given chunk/file IDs, return which exist |
| GET | `/v1/objects/chunks/{id}` | Return stored (encrypted/compressed) chunk bytes |
| GET | `/v1/objects/files/{id}` | Return stored file manifest bytes |
| POST | `/v1/commit` | Optional commit hint so peers refresh latest |

- Request/response bodies are CBOR/JSON with strict size limits (default 1 MiB metadata, 8 MiB chunk payload).
- All IDs validated as 64-hex before path construction.
- Peer manager implements `ObjectSource`/`ChunkSource`:
  - query peers concurrently for missing IDs;
  - download with bounded concurrency;
  - validate decrypted content against the requested ID;
  - on mismatch/auth/network failure, mark the peer degraded and fall back to the cloud;
  - never trust a peer’s “has” response without validating downloaded content.
- `NotifyCloudCommit` sends commit hints after a successful cloud ref update.
- Tests: loopback peer transfer, wrong-key/wrong-proof rejection, replayed nonce rejection, private-IP guard, oversized request rejection, peer fallback, cancellation, and mDNS-disabled manual peers.

---

## 10. On-demand assets and recovery

Assets are files whose content may be deferred until the host explicitly requests them (e.g., large media). The core implements the state machine and policy hooks; the host supplies path policy.

### 10.1 Policy

```rust
pub trait AssetPolicy: Send + Sync {
    fn is_asset_path(&self, path: &RelPath) -> bool;
    fn should_defer(&self, path: &RelPath, file: &FileManifest, local: Option<&FsMeta>) -> bool;
}
```

The default policy defers nothing. `AppPolicy` can provide asset behavior.

### 10.2 State file

The state file is supplied by the caller (`state_path`) and encrypted with the repo key using the object envelope (kind 5). Schema:

```rust
pub struct AssetStateV1 {
    pub version: u8,                       // 1
    pub scope: String,                     // caller identity/source digest
    pub deferred: BTreeMap<RelPath, FileManifest>,
    pub pending: Option<AssetApply>,
    pub recovery: Option<AssetRecovery>,
}

pub struct AssetApply {
    pub source: Option<String>,
    pub index: SnapshotIndex,
    pub base: Option<SnapshotIndex>,
    pub deferred: BTreeMap<RelPath, FileManifest>,
    pub upserts: Vec<FileManifest>,
    pub removes: Vec<FileManifest>,
    pub before: BTreeMap<RelPath, FileManifest>,
}

pub struct AssetRecovery {
    pub id: String,
    pub files: Vec<FileManifest>,
}
```

- Write the state file atomically with `0600`; use a separate state-file lock so path resolution does not block a full sync.
- A repo marker file (`state/asset-downloads-v1`) records that asset mode was enabled; if the state file disappears while the marker exists, return `ErrAssetState` instead of silently treating assets as fully downloaded.
- Scope changes are allowed only when no deferred entries, no pending apply, no recovery, and all retained snapshots have complete chunks; otherwise return `ErrAssetState`/`ErrAssetNotDownloaded`.

### 10.3 Operations and state flow

1. `configure_asset_downloads(on_demand, state_path, scope)` loads/validates state, verifies deferred manifests against the store, writes the marker.
2. Indexing: deferred files are included in snapshots as logical versions, but their chunks are not required locally. `append_deferred_assets` merges prior deferred entries.
3. `ensure_asset(path)`:
   - resolve the current logical version from latest;
   - download missing chunks via cloud/LAN;
   - write the file with preflight and temp+rename;
   - before applying, persist `pending` with target/base/upserts/removes/before;
   - after applying, clear pending and record `recovery` with the changed files;
   - the host calls `asset_download_changes()` and then `acknowledge_asset_download_changes(id)` after updating its own indexes/caches.
4. `ensure_all_assets`, `ensure_file_chunks(file)`, and `ensure_all_snapshot_chunks()` fill missing content; the latter is required before changing source/key.
5. `deferred_assets()` returns logical versions not yet materialized.
6. `has_incomplete_snapshots()` checks retained snapshots without network access.
7. `recover_asset_downloads()` handles a crash:
   - `pending` present → recover the apply boundary, preserve extra local edits, then produce changes;
   - `recovery` present → report unacknowledged changes;
   - no state → no recovery.
8. `clear_asset_download_state()` only succeeds when all assets and retained snapshots are complete.
9. `acknowledge_asset_download_changes(id)` requires the exact recovery ID; mismatch returns `ErrAssetApplyPending`.

- Sync integrates asset policy: when on-demand mode is active, deferred assets participate in merge decisions as logical files but are not downloaded unless needed for the local apply or the winning version. Ignored/deferred assets are not removed from the workspace accidentally.
- Tests cover: defer/ensure/ack, crash before/after write, state corruption/wrong key, scope change refusal, incomplete historical snapshot, concurrent ensure/sync serialization, and recovery idempotence.

---

## 11. CLI (`sarua-sync`)

The CLI is a test/manual interface, not the primary product. It uses the same public API and is feature-gated behind `cli`.

Commands:

```text
sarua-sync keygen [--out key]
sarua-sync init --repo <dir> --data <dir> [--history <dir>] [--temp <dir>] --key <file|hex>
sarua-sync index --repo <dir> [--memo TEXT] [--full-check]
sarua-sync snapshot list|show <id|tag>
sarua-sync checkout <id|tag> --repo <dir>
sarua-sync tag add|remove|list
sarua-sync diff <left> <right>
sarua-sync search <keyword> [--name]
sarua-sync check [--cloud]
sarua-sync purge [--cloud] [--retain <id>...]
sarua-sync sync [--download|--upload] [--preview]
sarua-sync cloud repos|stat|logs|tags
sarua-sync backup upload-tag|download-tag
sarua-sync asset list|ensure <path>|ensure-all|recover|ack <id>
sarua-sync lan status
sarua-sync verify
```

- Config can also be supplied via env vars (`SARUA_REPO`, `SARUA_DATA`, `SARUA_KEY`, etc.).
- Never print keys or credentials. JSON output via `--json` for test harnesses.
- Exit codes: 0 success, 2 usage, 3 not found, 4 conflict/locked, 5 corrupt/invalid state, 1 other.
- Integration tests invoke the CLI for smoke coverage; library tests remain the primary verification.

---

## 12. Implementation phases

Do not start a phase until the previous phase’s gate passes.

### Phase 0 — Scaffold and conventions (S)

- Update `Cargo.toml` with package metadata, features, lints, and MSRV.
- Add `LICENSE` (AGPL-3.0), `NOTICE`, `README.md`, `rustfmt.toml`, `deny.toml`, CI skeleton.
- Replace `src/lib.rs` demo with module declarations and public re-exports.
- Implement `error.rs`, `options.rs`, `events.rs`, `hash.rs`, `fsutil.rs` basics.
- Add `.github/workflows/ci.yml` for fmt, clippy, test, docs, MSRV, `cargo-deny`.

**Gate:** `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`, `cargo doc --no-deps` pass on Linux/macOS/Windows.

### Phase 1 — Core primitives and object store (M)

- `model/*` with canonical CBOR serialization and ID derivation.
- `store/codec.rs` envelope, zstd, AES-256-GCM, size limits, tamper tests.
- `store/layout.rs`, `store/atomic.rs`, `store/cache.rs`.
- `chunker.rs` (FastCDC min 512 KiB / avg 1 MiB / max 8 MiB, streaming).
- `ignore.rs` (gitignore syntax + structural exclusions + path safety).
- `repo/file_state.rs` stat cache and `mark_file_changed`.
- Unit + property tests for roundtrip, determinism, path safety, dedupe, chunk reassembly.

**Gate:** property tests pass; fuzz targets compile; no unsafe; object tamper/wrong-key tests return typed errors.

### Phase 2 — Local repository engine (L)

- `repo/open.rs`: init/open/validate/reset, repo lock, format/version checks.
- `repo/scan.rs`: workspace walk, stamps, ignore rules, symlink/non-regular skip, scan diagnostics/retry.
- `repo/index.rs`: snapshot creation, chunking, dedupe, file/index persistence, full-check, file-change retry (7 attempts).
- `repo/refs.rs`, `repo/tags.rs`, `repo/diff.rs`, `repo/snapshot.rs`, `repo/logs.rs`, `repo/search.rs`, `repo/purge.rs`, `repo/check.rs`.
- `repo/checkout.rs`: diff workspace, preflight hooks, temp+rename apply, remove, cleanup, file-state update, cancellation.
- Port dejavu scenario cases for index/checkout/diff/purge/search/tags where applicable.
- Add `tests/repo_*`, `tests/path_safety.rs`, `tests/fault_injection.rs` (interrupted writes/refs).

**Gate:** local repo scenarios pass; crash-injection tests show refs never point to incomplete indexes; checkout preserves completed files on cancellation; purge respects refs/tags/retention.

### Phase 3 — Cloud abstraction, local backend, cloud repo facade, lock (M)

- `cloud/mod.rs`: `CloudStore`, versions, conditions, capabilities, retry/backoff.
- `cloud/local.rs`: local-folder backend with CAS and atomicity.
- `sync/cloud_repo.rs`: refs/tags/indexes/files/check indexes/stats/repo CRUD.
- `sync/cloud_lock.rs`: lease, refresh task, expiry, cancellation, typed errors.
- `cloud/snapshot_cache.rs`: version-validated cloud log listing cache with single-flight.
- `sync/source.rs`: `ObjectSource`/`ChunkSource` traits and sync-source binding.
- Integration tests: two local repos sharing a local cloud; ref CAS conflict; lock expiry/retry; repo management; snapshot cache invalidation.

**Gate:** local-cloud sync primitives pass; CAS conflicts are detected and retried; stale locks expire; no ref is lost under concurrent writers.

### Phase 4 — Sync engine (XL)

- `sync/plan.rs` + `sync/merge.rs`: three-way classification, decision rules, conflicts/history, content-merge hook, ignore filtering, `.tmp` handling, known-bug fixes.
- `sync/download.rs` + `sync/upload.rs`: chunk/file/index/ref transfer with verification, missing-object repair, check indexes.
- `sync/mod.rs`: `sync`, `sync_download`, `sync_upload`, fast cloud latest, previews, one-way source enforcement, traffic stats, observer events.
- `sync/purge.rs`, `sync/check.rs`, `sync/backup.rs`.
- Port all dejavu JSON sync scenarios and adapt expectations for decision 12.a.
- Add property tests for merge invariants and fault-injection tests for partial uploads/apply/recovery.

**Gate:** two-repo two-way sync converges; one-way modes never leak changes in the wrong direction; conflict copies/history are correct; cancellation leaves a resumable, non-advanced baseline; scenario suite passes.

### Phase 5 — S3 and WebDAV backends (L each, parallelizable)

- `cloud/s3.rs`: config, conditional writes, pagination, retries, TLS, snapshot cache integration, MinIO tests.
- `cloud/webdav.rs`: config, basic/digest auth, PROPFIND/MKCOL/PUT/GET/DELETE, conditional-write capability probe/fallback, in-process mock tests.
- Add feature-gated CI jobs; document credentials/env for optional integration tests.

**Gate:** both backends pass CRUD/CAS/list/retry/missing-object tests; sync scenario suite passes against each backend; no credentials in logs.

### Phase 6 — LAN sync (L)

- `lan/identity.rs`, `discovery.rs`, `protocol.rs`, `server.rs`, `client.rs`, `source.rs`.
- Integrate peer source into download fallback and commit hints.
- Security tests: proof validation, replay, wrong key, private-IP guard, request limits, oversized chunk rejection.
- Loopback integration test with mDNS disabled and manual peers.

**Gate:** peer transfer works with validated content; invalid peers are rejected; cloud fallback works; no LAN server starts on a non-private interface.

### Phase 7 — On-demand assets and recovery (L)

- `assets/state.rs`, `policy.rs`, `ensure.rs`, `recovery.rs`.
- Integrate with index/checkout/sync/checkout hooks and history.
- Port dejavu asset download/recovery tests and add crash-injection cases.

**Gate:** defer/ensure/ack/recover state machine passes; crash at each boundary is recoverable; scope/key/source changes refuse unsafe transitions; sync respects deferred assets.

### Phase 8 — CLI, docs, hardening, release (M)

- Implement `src/bin/sarua-sync.rs` and integration smoke tests.
- Add README usage, architecture/format docs, security notes, AGPL/NOTICE, examples.
- Add benchmarks, fuzz targets, `cargo-deny`, coverage reporting, cross-platform CI, MSRV job.
- Run a full code review against the parity matrix and close gaps.

**Gate:** all acceptance criteria in §15 pass; `cargo test --all-features` green on three OSes; docs build; no high/critical advisory; benchmarks recorded.

Dependency graph:

```text
Phase 0 -> Phase 1 -> Phase 2 -> Phase 3 -> Phase 4
                                      \-> Phase 5 (S3/WebDAV)
                                      \-> Phase 6 (LAN)
Phase 4 -> Phase 7 (assets) -> Phase 8
Phase 5/6 -> Phase 8
```

---

## 13. Parity matrix (dejavu → Rust)

| dejavu source | Rust location | Phase | Status/notes |
|---|---|---|---|
| `entity/chunk.go`, `file.go`, `index.go`, `stat.go` | `model/*` | 1 | SHA-256/CBOR equivalents |
| `store.go` | `store/*` | 1 | Envelope adds version/AAD; all objects encrypted |
| `repo.go` (index/checkout/search/purge) | `repo/*` | 2 | Split by responsibility |
| `snapshot.go`, `snapshot_scan.go` | `repo/snapshot.rs`, `scan.rs` | 2 | Scan retry/diagnostics preserved |
| `diff.go` | `repo/diff.rs` | 2 | Content-equality improvements |
| `ref.go` | `repo/refs.rs` | 2 | Mutable memo excluded from index ID |
| `log.go` | `repo/logs.rs` | 2/4 | Typed logs; host formats |
| `file_state.go` | `repo/file_state.rs` | 2 | CBOR stat cache |
| `ignore.go` | `ignore.rs` | 1 | Gitignore syntax + hooks |
| `index_file.go` | `repo/index.rs` | 2 | Reused-timestamp collision handling |
| `checkout_*.go` | `repo/checkout.rs`, `hooks.rs`, `error.rs` | 2 | Preflight/progress/cancellation |
| `backup.go` | `sync/backup.rs` | 4 | Tag upload/download |
| `sync.go` | `sync/{plan,download,upload,mod}.rs` | 4 | Three-way merge |
| `sync_manual.go` | `sync/mod.rs` | 4 | Download/upload-only |
| `sync_merge.go` | `sync/merge.rs` | 4 | Fixes known conflict quirks |
| `sync_download.go` | `sync/retry.rs` | 4 | Index download retry/validation |
| `sync_lock.go` | `sync/cloud_lock.rs` | 3 | Lease with CAS |
| `sync_source*.go` | `sync/source.rs` | 3/4 | Binding/preview/enforcement |
| `chunk_source.go` | `sync/source.rs` | 3 | ObjectSource/ChunkSource |
| `log_cloud_cache.go` | `cloud/snapshot_cache.rs` | 3 | Version-validated cache |
| `options.go` | `options.rs` | 0 | Async options + hooks |
| `cloud/cloud.go` | `cloud/{mod,capabilities}.rs` | 3 | Low-level store + facade |
| `cloud/local.go` | `cloud/local.rs` | 3 | Local folder |
| `cloud/s3*.go` | `cloud/s3.rs` | 5 | Conditional writes, retry |
| `cloud/webdav.go` | `cloud/webdav.rs` | 5 | PROPFIND/auth/CAS |
| `cloud/siyuan.go` | — | — | **Non-goal** |
| `asset_download.go`, `asset_recovery.go` | `assets/*` | 7 | Generic policy/state machine |
| `lansync/*.go` | `lan/*` | 6 | New secure protocol |
| `util/hash.go`, `util/disk.go` | `hash.rs`, `fsutil.rs` | 0/1 | SHA-256 + disk checks |
| `options.go` hooks/eventbus | `hooks.rs`, `events.rs` | 0 | Typed callbacks/observer |

Operation parity is tracked in §6.2/§6.3. Any operation not listed there is out of scope or supplied by the host.

---

## 14. Testing and validation

### 14.1 Unit tests

- Hash/ID domain separation and hex parsing.
- CBOR canonical encoding determinism; manifest/index roundtrip; unknown version rejection.
- Envelope: zstd/AES roundtrip, wrong key, tampered header/ciphertext, truncated input, oversized allocation guard.
- FastCDC: deterministic boundaries, min/max/avg bounds, empty/small/large files, reassembly equality.
- Path safety: absolute paths, `..`, NUL, Windows separators/drive letters, trailing dots/spaces, case collisions.
- Ignore rules: gitignore syntax, negation, directory pruning, rule-file ancestors, hidden dirs.
- File-state cache: hit/miss, invalidation on index/data/device change, write-epoch marking.
- Merge classifier: every delta combination, content equality, metadata-only, skew tolerance, delete/modify, `.tmp`.
- Refs/tags: validation, atomicity, malformed refs, unknown IDs.
- Cloud lock: acquire/refresh/expire/release, ownership, CAS conflict.
- Asset state: schema validation, deferred/pending/recovery transitions, corrupted/wrong-key state.

### 14.2 Property-based tests (`proptest`)

1. Chunking any byte sequence then concatenating chunks reproduces the input; chunk IDs are stable across runs.
2. Encoding/decoding any manifest/index/codec payload is identity; IDs recompute correctly.
3. Deduplication: adding the same content twice creates one chunk; different content creates different IDs (modulo hash collision, not tested).
4. Merge invariants:
   - one-sided change always wins and is published;
   - equal content never creates a conflict;
   - every path is decided exactly once;
   - no decision loses both versions: winner is applied, loser is in history/conflict copies (unless explicitly discarded).
5. Purge safety: any object reachable from retained refs/tags is never deleted.
6. Checkout: applying an index then checking out it again produces no changes; interrupted apply never reports success.
7. Path normalization: normalized paths roundtrip and never escape the data root.
8. Cloud ref CAS: concurrent writers cannot both commit the same version; one retries or fails.

### 14.3 Fault injection

- Crash/interrupt after chunk write, file manifest write, index write, ref write, cloud upload, and checkout temp write.
- Corrupt/truncate/wrong-key index, file, chunk, check index, asset state.
- Missing local index while cloud ref exists; missing cloud object; missing chunk referenced by a file.
- Partial checkout (some files applied, then error/cancel); temp cleanup on next open.
- Cloud network timeout, 429/5xx, auth failure, conditional-write conflict, lock expiry during sync, lock release failure.
- S3 eventual consistency simulation (stale list/ETag) and WebDAV missing conditional support.
- LAN peer returns wrong content, disconnects, replays a nonce, or advertises a bad proof.
- Asset crash before pending write, after pending before apply, after apply before recovery, before ack.

The expected invariant in every case: no silent data loss, no ref points to an incomplete index, no baseline advance after a partial apply, and the next operation can recover or reports a typed fatal error.

### 14.4 Scenario tests

Port the JSON-driven harness from `../dejavu/test/sync/sync_scenario_test.go` and cases from `../dejavu/test/sync/testdata/cases`:

- `basic`: seed, two clients, index, sync, converge, checkout.
- `edge`: empty cloud, first sync, same content/different mtime, `.tmp`, missing objects.
- `sync-download`: one-way download, preview, source change rejection, local-only preservation.
- `known-conflicts`: adapt expectations per decision 12.a:
  - same content/different timestamp → no conflict;
  - structured merge candidate → conflict by default, no conflict when a test `ContentMerger` is supplied;
  - explicit conflict copies/history assertions remain.

The harness lives in `tests/common/mod.rs`; cases are JSON files under `tests/scenarios/testdata/`. It supports operations: seed file/dir, index, sync/download/upload, checkout, tag, remove, advance clock, configure source, and assert final file contents/missing files/sources/conflicts.

### 14.5 Backend integration

- **Local cloud:** temp directories; CAS, atomicity, concurrent writers, crash simulation.
- **S3:** MinIO via `testcontainers` or `S3_TEST_ENDPOINT`; conditional writes, pagination, 404/403/5xx/429, retry, missing-object repair.
- **WebDAV:** in-process axum server implementing PROPFIND/MKCOL/PUT/GET/DELETE, basic auth, ETags, and optional conditional headers; failure injection.
- **LAN:** loopback TLS server/client, manual peers (mDNS disabled), proof/replay/private-IP tests, peer fallback, cancellation.
- **CLI:** smoke tests for init/index/sync/checkout/tag/purge/sync/preview using a local cloud.

### 14.6 CI matrix

| Job | Command | Notes |
|---|---|---|
| fmt | `cargo fmt --all --check` | All OSes |
| clippy | `cargo clippy --all-targets --all-features -- -D warnings` | Linux primary |
| test default | `cargo test` | Linux/macOS/Windows |
| test all features | `cargo test --all-features` | Linux/macOS/Windows |
| no default features | `cargo test --no-default-features` | Ensures core stays independent |
| MSRV | `cargo +1.85 check --all-features` | If a backend dependency raises MSRV, isolate/document |
| docs | `cargo doc --no-deps --all-features` | `RUSTDOCFLAGS="-D warnings"` |
| deny | `cargo deny check` | Licenses/advisories/bans |
| fuzz build | `cargo fuzz build` | Nightly job, short run |
| coverage | `cargo llvm-cov --all-features` | Report core/backends |
| S3 integration | env-gated MinIO job | Not required for PRs without secrets |
| WebDAV integration | in-process, always | No external service |
| benchmarks | `cargo bench --no-run` + weekly run | Regression tracking |

Coverage targets: core ≥80% line coverage, backends ≥70%, all security rejection branches covered, all state-machine transitions covered.

### 14.7 Fuzzing

- `decode_object`: arbitrary bytes into the envelope decoder; must never panic/OOM; typed errors only.
- `parse_manifest`: arbitrary CBOR into manifest/index; reject invalid sizes/IDs/paths.
- `path_validation`: arbitrary strings into path normalization; ensure no traversal/escape.
- Optional LAN request decoder fuzz target with size limits.

### 14.8 Benchmarks

- Index: 10k small files (4 KiB), 1k medium files (1 MiB), one 4 GiB file (chunking/dedup).
- Sync plan: 100k files, 10% changed.
- Checkout: 10k files.
- Encode/decode: 1 MiB chunk zstd+AES.
- Record baseline and fail CI on >25% regression for key benchmarks (non-blocking advisory first).

---

## 15. Acceptance criteria / definition of done

1. `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`, and `cargo doc --no-deps` pass on Linux, macOS, and Windows.
2. The parity matrix in §13 has no unimplemented generic feature; non-goals are documented in README.
3. All ported scenario cases in §14.4 pass, including adapted `known-conflicts` expectations.
4. Two independent repos sync through local cloud, S3 (MinIO), and WebDAV with:
   - correct create/update/delete propagation;
   - conflict copies/history;
   - one-way mode enforcement;
   - no lost updates under CAS conflicts;
   - recovery after interrupted upload/apply.
5. LAN loopback transfer works and rejects wrong-key, replayed, oversized, and non-private peers.
6. Asset defer/ensure/recover/ack survives crashes at every state boundary.
7. Fault-injection suite passes with no silent data loss and no refs to incomplete objects.
8. No high/critical `cargo-deny` advisories; licenses are compatible with AGPL-3.0-only.
9. README documents architecture, formats, security model, feature flags, CLI usage, and non-goals; `NOTICE` credits dejavu/upstream dependencies.
10. Benchmarks recorded and no unbounded memory/concurrency behavior under 100k-file scenarios.

---

## 16. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Scope is large (~24k Go LOC + tests) | Schedule overrun, incomplete parity | Phased gates; parity matrix; Phase 4 is the functional core; backends/asset/LAN isolated |
| Async cancellation leaves partial state | Data loss/corruption | Cancellation checks at write boundaries; temp+rename; baseline only after success; fault tests |
| Cloud conditional writes are inconsistent across providers | Lost refs/locks | CAS-first design; capability probe; lock+verify fallback; MinIO/WebDAV tests; typed conflict errors |
| Encryption/AAD mistakes | Undetectable tampering or decrypt failures | Versioned envelope; domain-separated AAD; tamper/wrong-key tests; fuzz decoder; key zeroization |
| Path handling on Windows | Traversal/case collisions/data overwrite | Strict path normalization; forbidden chars/drive/UNC; case-collision detection; Windows CI tests |
| FastCDC streaming bug | Incorrect chunk boundaries/reassembly | Property tests; compare streaming vs in-memory on random data; fuzz |
| File-state cache stale | Missed changes or unnecessary conflict | Index ID/data/device scoping; write-epoch; full-check option; fault tests |
| WebDAV server variance | Upload/list failures | Capability probe; fallback paths; mock covering namespace/href variants; optional Nextcloud test |
| mDNS/firewall issues | LAN discovery fails | Manual peers; bounded discovery; fallback to cloud; document network requirements |
| LAN security flaw | Unauthorized data access | TLS + HMAC proof + session tokens + private-IP guard + replay/size tests; no trust in “has” responses |
| Asset state machine complexity | Stuck/duplicated downloads or lost edits | Explicit pending/recovery states; idempotent ack; crash tests at each boundary |
| Performance regressions | Poor UX on large repos | Bounded spawn_blocking, LRU/full-latest cache, zstd, dedupe, benchmarks with thresholds |
| AGPL obligations | Distribution/compliance risk | AGPL-3.0-only license, NOTICE, README attribution; `cargo-deny` |
| MSRV conflicts from heavy deps | Build failures on 1.85 | Feature-gate backends; MSRV CI; if a backend requires newer Rust, document a higher MSRV for `full` and keep core at 1.85 |
| No SiYuan cloud/app logic | Some dejavu users cannot migrate | Explicit non-goal; hooks for app behavior; clean-slate means no migration expectation |
| Multi-writer local repo | Corruption | Advisory repo lock; document one-writer rule; detect lock contention with typed error |

---

## 17. Documentation deliverables

- `README.md`: overview, feature flags, quick start (init/index/sync/checkout), security model, supported backends, non-goals, MSRV.
- `docs/architecture.md` (optional but recommended): object model, repo/cloud layouts, sync state machine, crash-consistency guarantees.
- `docs/formats.md`: canonical CBOR, envelope, ID domains, encryption, asset state schema, versioning policy.
- `docs/security.md`: key handling, encryption, CAS/locks, LAN threat model, path safety, known limitations.
- Rustdoc for every public item; examples for open/index/sync/checkout/hooks.
- `NOTICE`: dejavu and dependency attribution (AGPL-3.0; include upstream copyright).

---

## 18. Out-of-scope follow-ups (future plans)

These are explicitly deferred and should not block this plan:

- SiYuan official cloud backend or dejavu wire compatibility.
- UniFFI/C ABI/mobile bindings and background scheduling.
- Content-aware structured merge for specific document formats (the hook exists; Sarua implements it).
- Multi-writer local repository support or a local daemon.
- Global dedupe across repositories or key rotation/re-encryption tooling.
- S3 multipart upload for objects >8 MiB (chunks are capped, so not needed now).
- Cross-repo search index/database.
- Web UI/cloud dashboard.

---

## 19. First implementation step

Start with Phase 0 and Phase 1 only:

1. Update `Cargo.toml` with metadata/features and add `LICENSE`, `NOTICE`, `README.md`, CI.
2. Implement `error.rs`, `options.rs`, `events.rs`, `hash.rs`, `fsutil.rs`.
3. Implement `model/*`, `store/{codec,layout,atomic,cache}.rs`, and `chunker.rs`.
4. Add property/fuzz/tamper tests and make `cargo test --all-features` pass.

Do not begin repository/index/sync code until the object codec, IDs, path safety, and chunker property tests are green; every later phase depends on those invariants.
