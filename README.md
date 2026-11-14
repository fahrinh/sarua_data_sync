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

Implemented so far:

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
- local-folder cloud backend with conditional writes and version tokens
- two-way sync, download-only sync, upload-only sync, cloud lease lock, conflicts and history
- feature-gated `sarua-sync` manual/test CLI

Not implemented yet:

- S3 and WebDAV backends (Phase 5)
- LAN sync (Phase 6)
- on-demand assets/recovery (Phase 7)
- full release hardening, S3/WebDAV/LAN integration tests, benchmarks, and fuzzing in CI (Phase 8)

See `PLAN_port_from_dejavu.md` for the full parity matrix and phased gates.

## Quick start (library)

```rust
use sarua_data_sync::chunker::{chunk_bytes, ChunkerConfig};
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
./target/debug/sarua-sync index \
  --data ./data --repo ./repo --key sarua.key --memo "first snapshot"
./target/debug/sarua-sync snapshot \
  --data ./data --repo ./repo --key sarua.key
```

Sync two local workspaces through a shared folder:

```bash
./target/debug/sarua-sync sync \
  --data ./data-a --repo ./repo-a --key sarua.key \
  --cloud ./cloud --cloud-repo shared
```

## Feature flags

- `local` (default): core primitives and local functionality.
- `s3`, `webdav`, `lan`: reserved for the corresponding backends.
- `cli`: builds the `sarua-sync` test/manual CLI.
- `full`: `s3` + `webdav` + `lan`.

## Testing

```bash
cargo test --no-default-features
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --all --check
```

## Security notes

- The repository key is 32 bytes and is zeroized on drop; `Debug` output redacts it.
- Every object is encrypted and authenticated; wrong keys and tampered objects fail with typed errors.
- Stored paths are normalized and validated against traversal, Windows reserved names, and case collisions.
- Do not log or persist repository keys in plaintext.

## License

AGPL-3.0-only. See `LICENSE` and `NOTICE`.
