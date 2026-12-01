# sarua_data_sync

A clean-slate, content-addressed data snapshot and sync library written in Rust.

This project is a Rust port of the generic engine in [dejavu](https://github.com/siyuan-note/dejavu). It intentionally does **not** preserve dejavu/SiYuan wire formats or cloud protocols; it uses modern defaults:

- domain-separated SHA-256 content IDs
- canonical CBOR manifests
- zstd compression
- AES-256-GCM encryption
- streaming FastCDC chunking
- file-based, transparent repository state

## Status

Implemented:

- typed errors, options, keys, events, and extension hooks
- path validation and traversal protection
- atomic file writes, directory fsync, advisory locks
- content-addressed local object store with deduplication
- encrypted/compressed object envelope with tamper detection
- chunk/file/index/check-index models and ID derivation
- streaming FastCDC chunker
- gitignore-style and structural ignore policy
- file-state stat cache
- local repository open/index/check-snapshot/checkout/diff/tags/logs/search/purge/check/reset
- local-folder, S3-compatible, and WebDAV cloud backends with conditional writes and version tokens
- two-way sync, download-only sync, upload-only sync, cloud lease lock, conflicts and history
- one-way sync-source binding with preview, legacy adoption, and baseline enforcement
- LAN peer sync with authenticated TLS, mDNS/manual discovery, and cloud fallback
- on-demand assets with encrypted state, deferred snapshots, recovery, and acknowledgement
- tagged cloud backup upload/download and cloud integrity/purge/stat helpers
- cloud missing-object repair that re-uploads local chunks, manifests, and indexes
- feature-gated `sarua-sync` manual/test CLI with JSON output
- architecture, format, and security documentation
- benchmarks, fuzz targets, and a cross-platform CI matrix

Non-goals (see `PLAN_port_from_dejavu.md` §3.2):

- dejavu/SiYuan wire, repository, or cloud compatibility
- the proprietary SiYuan cloud backend
- SiYuan document parsing or notebook/petal synchronization
- FFI/mobile bindings, a GUI, or a hosted server
- symlink, ACL, or POSIX permission synchronization
- multiple concurrent writers on one local repository

## Quick start (library)

```rust
use sarua_data_sync::chunker::{ChunkerConfig, chunk_bytes};
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::hash::hash_chunk;

let data = b"hello world";
let chunks = chunk_bytes(data, ChunkerConfig::default()).unwrap();
assert_eq!(chunks.len(), 1);
assert_eq!(hash_chunk(data), hash_chunk(b"hello world"));

let path = RelPath::parse("/notes/a.md").unwrap();
assert_eq!(path.as_str(), "/notes/a.md");
```

## Quick start (CLI)

```bash
cargo build --features cli
./target/debug/sarua-sync keygen --out sarua.key
./target/debug/sarua-sync init --data ./data --repo ./repo --key sarua.key
./target/debug/sarua-sync index --data ./data --repo ./repo --key sarua.key --memo "first snapshot"
./target/debug/sarua-sync snapshot list --data ./data --repo ./repo --key sarua.key
```

Sync two local workspaces through a shared folder:

```bash
./target/debug/sarua-sync sync \
  --data ./data-a --repo ./repo-a --key sarua.key \
  --cloud ./cloud --cloud-repo shared
```

Sync through S3 (MinIO or AWS):

```bash
cargo build --features "cli s3"
./target/debug/sarua-sync sync \
  --data ./data --repo ./repo --key sarua.key \
  --s3-endpoint http://127.0.0.1:9000 --s3-bucket sarua \
  --s3-access-key minio --s3-secret-key minio123 --s3-path-style \
  --cloud-repo shared
```

Sync through WebDAV:

```bash
cargo build --features "cli webdav"
./target/debug/sarua-sync sync \
  --data ./data --repo ./repo --key sarua.key \
  --webdav-endpoint https://dav.example.test/root \
  --webdav-username user --webdav-password "$WEBDAV_PASSWORD" \
  --cloud-repo shared
```

Common commands:

```bash
sarua-sync snapshot show <id|tag>
sarua-sync checkout <id|tag>
sarua-sync tag add <id> v1
sarua-sync tag list
sarua-sync diff <left> <right>
sarua-sync search "notes/" --name
sarua-sync check [--cloud] [--repair]
sarua-sync purge [--cloud] [--retain <id>...]
sarua-sync sync [--download|--upload] [--preview]
sarua-sync cloud repos|stat|logs|tags
sarua-sync backup upload-tag|download-tag <tag>
sarua-sync asset configure|list|ensure|ensure-all|recover|ack|clear|chunks
sarua-sync lan status
sarua-sync verify
```

Configuration can also be supplied through environment variables such as
`SARUA_REPO`, `SARUA_DATA`, `SARUA_KEY`, `SARUA_CLOUD`, `SARUA_CLOUD_REPO`,
`SARUA_S3_*`, and `SARUA_WEBDAV_*`. Add `--json` for machine-readable output.
Exit codes are `0` success, `2` usage, `3` not found, `4` conflict/locked,
`5` corrupt/invalid state, and `1` other failures.

## Feature flags

- `local` (default): core primitives and local functionality.
- `s3`: S3-compatible backend with SigV4 and conditional writes.
- `webdav`: WebDAV backend with PROPFIND/MKCOL and conditional writes.
- `lan`: authenticated TLS peer sync, mDNS/manual discovery, and object source fallback.
- `cli`: builds the `sarua-sync` test/manual CLI.
- `full`: `s3` + `webdav` + `lan`.

## Documentation

- `docs/architecture.md` — object model, repository/cloud layout, sync state machine.
- `docs/formats.md` — ID domains, envelope, canonical CBOR, asset state.
- `docs/security.md` — key handling, encryption, CAS/locks, LAN threat model, path safety.

## Testing

```bash
cargo test --no-default-features
cargo test
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --all --check
cargo bench --no-run
```

## Security notes

- The repository key is 32 bytes and is zeroized on drop; `Debug` output redacts it.
- Every object is encrypted and authenticated; wrong keys and tampered objects fail with typed errors.
- Stored paths are normalized and validated against traversal, Windows reserved names, and case collisions.
- Cloud refs use compare-and-swap with bounded retry; cloud mutations hold a lease lock.
- LAN peers use TLS plus HMAC proofs derived from the repository key; peers are rejected unless they
  are on loopback/private/link-local addresses and prove possession of the key.
- Do not log or persist repository keys in plaintext.

## License

AGPL-3.0-only. See `LICENSE` and `NOTICE`.
