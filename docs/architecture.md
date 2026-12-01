# Architecture

`sarua_data_sync` separates immutable content objects from mutable references.
The public facade is `Repository`; cloud protocols are hidden behind the
`CloudStore` trait, and LAN peers are hidden behind `ObjectSource`.

## Layers

| Layer | Responsibility |
|---|---|
| `model` | Chunk, file manifest, snapshot index, check index, diff, logs |
| `store` | Content-addressed object store, envelope codec, layout, caches |
| `repo` | Workspace scan/index/checkout/diff/tags/search/purge/check/reset |
| `cloud` | Local-folder, S3, and WebDAV object storage |
| `sync` | Three-way merge, transfer, refs, lock, cloud operations, source traits |
| `assets` | Deferred asset state, materialization, crash recovery |
| `lan` | TLS peer server/client, discovery, peer object source |

CPU and disk work runs in `spawn_blocking` through `Repository::run`. Async
calls are used only for network I/O and Tokio coordination. A repository-wide
advisory lock plus an in-process mutex serialize local mutations.

## Object model

- **Chunks** are FastCDC boundaries over file bytes.
- **File manifests** contain path, size, modification time, and ordered chunk IDs.
- **Snapshot indexes** contain sorted file-manifest IDs, totals, device info, a
  key-check value, and a mutable memo excluded from the derived ID.
- **Check indexes** map one snapshot to the file and chunk IDs needed for cloud
  integrity checks.
- **Refs** (`latest`, `latest-sync`, tags) are mutable text files containing one
  canonical lowercase hexadecimal object ID.

Every object is encrypted and authenticated. Local readers recompute the
expected ID after decoding; cloud objects are never trusted because their key
says so.

## Local repository layout

```text
<repo>/
  format
  objects/chunks/<aa>/<rest>
  objects/files/<aa>/<rest>
  indexes/<index-id>
  check/indexes/<index-id>
  refs/latest
  refs/latest-sync
  refs/tags/<tag>
  sync-source.cbor
  state/file-state-v1.cbor
  state/full-latest-v1.cbor
  state/asset-downloads-v1        # marker when asset mode was enabled
  lock
  tmp/
```

Atomic writes use a same-directory temporary file, `fsync`, and rename.
Directories are fsynced on Unix. Refs only advance after every referenced
object is durable and authenticated.

## Cloud layout

```text
<cloud-root>/
  repos/<repo-name>/
    format
    objects/chunks/<aa>/<rest>
    objects/files/<aa>/<rest>
    indexes/<index-id>
    check/indexes/<index-id>
    refs/latest
    refs/latest-sync
    refs/tags/<tag>
    lock
```

The local backend implements conditional writes by comparing content-hash
version tokens under a file lock. S3 uses `If-None-Match`/`If-Match` and ETags.
WebDAV uses `If-None-Match`/`If-Match` where available and a read/verify fallback
when a server does not return ETags. Higher-level ref, tag, index, and lock
semantics live in `CloudRepo`, not the backends.

## Sync state machine

1. Acquire the local repository lock and the cloud lease.
2. Load local `refs/latest`, cloud `refs/latest`, and local `refs/latest-sync`.
3. Download missing cloud indexes, file manifests, and chunks (authenticated).
4. Classify every path against the three versions and plan a merge.
5. Apply local upserts/removes with atomic file replacement.
6. Build and persist the merged index.
7. Upload chunks, file manifests, index, and finally the cloud ref.
8. Advance `refs/latest-sync` only after the merged state is durable.
9. Release the cloud lease.

Uploads verify every chunk and file manifest before writing the index, and the
index is read back before `refs/latest` advances. `check --cloud --repair`
re-uploads missing chunks, file manifests, and indexes from the local store;
objects missing locally are reported without advancing any ref.

Equal content with different timestamps converges without a conflict.
Metadata-only changes choose the newer metadata. Both-changed content creates a
conflict; the losing version is returned to the caller and archived under
`<history>/<timestamp>-sync/`. A delete-versus-modify race keeps the modifying
side.

`latest-sync` is the baseline. A partial apply never advances it, so the next
sync can resume. Temporary checkout files are named `.sarua-tmp-*` and cleaned
separately.

Download-only sync can be bound to an opaque source digest in
`sync-source.cbor`. The binding also records the baseline snapshot. Before a
bound download starts, the requested source and the local baseline must still
match the binding. A mismatch returns `SyncSourceChanged` before any cloud or
workspace mutation. A successful download advances the binding baseline. Use
`preview_sync_source` before explicit reconfiguration and
`bind_legacy_sync_source` when adopting a repository that predates the binding.

## On-demand assets

Asset mode keeps logical file versions in snapshots while allowing their chunks
to be absent locally. The caller supplies an encrypted state file and a scope.
Deferred entries are merged into new snapshots, excluded from local
materialization, and updated when cloud versions change. `ensure_asset`
downloads missing chunks, records a pending apply boundary, writes the file,
then records a recovery batch. The host must acknowledge the batch ID before
the state is considered settled.

## LAN peers

A LAN manager serves raw encrypted chunk/file objects over TLS. Peers derive
discovery, authentication, and session keys from the repository key with HKDF.
Both sides prove possession of the authentication key with HMACs bound to
nonces and certificate hashes; session tokens are stored hashed with an expiry.
The client validates every downloaded object after decryption and falls back to
the cloud on any peer error. LAN is read-only and never publishes refs.
