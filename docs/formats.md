# Formats

All formats are versioned and private to `sarua_data_sync`. They are **not**
compatible with dejavu or SiYuan.

## Identifiers

IDs are 32-byte SHA-256 digests rendered as 64 lowercase hexadecimal
characters. Hashing is domain-separated:

| Entity | Hash input |
|---|---|
| Chunk | `sha256("sarua/chunk/v1\0" || plaintext)` |
| File manifest | `sha256("sarua/file/v1\0" || canonical_cbor(FileManifest))` |
| Snapshot index | `sha256("sarua/index/v1\0" || canonical_cbor(IndexBody))` |
| Check index | `sha256("sarua/check/v1\0" || canonical_cbor(CheckIndexBody))` |
| Asset recovery batch | 16 random bytes, lowercase hex |

The snapshot index `memo` is excluded from `IndexBody`. All other index fields,
including `created_ms`, file IDs, counts, size, device, and key check,
participate in the ID.

## Canonical CBOR

Structured objects use `ciborium` encoding of Rust structs in fixed field order.
Maps are not used for hashed content. A format change must bump the domain
string and/or the envelope version. Unknown object/index versions are rejected
with `UnsupportedObjectVersion`.

`ObjectId` serializes as CBOR bytes; `RelPath` serializes as a normalized
string beginning with `/`.

## Object envelope

Every stored object, including chunks, manifests, indexes, check indexes, and
asset state, uses:

```text
offset  size  field
0       4     magic "SDS1"
4       1     kind (1=chunk, 2=file, 3=index, 4=check, 5=asset-state)
5       1     compression (0=none, 1=zstd)
6       1     cipher (0=none, 1=AES-256-GCM)
7       12    nonce
19      ..    payload
```

- Compression is zstd level 3, checksum disabled, 512 KiB window. Payloads are
  left uncompressed when compression is not smaller.
- Encryption is AES-256-GCM. AAD is the first 7 header bytes. The 16-byte tag is
  appended by the AEAD.
- The default maximum decoded plaintext is 1 GiB; encoded local objects are
  capped at 2 GiB. Chunks are limited by the chunker to 8 MiB.
- The key is exactly 32 bytes. `RepoKey` zeroizes on drop and redacts `Debug`.

## Refs and tags

Ref files contain exactly one canonical ID. Trailing whitespace is tolerated on
read. Tags use `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` and reject control
characters, separators, `.`/`..`, and Windows reserved names.

Cloud refs are replaced with compare-and-swap: read the current ID and version,
write with `IfVersion`/`If-Match` or `IfAbsent`, and retry up to three times on
conflict.

## Sync-source binding

`sync-source.cbor` stores:

```text
version: u8            // 1
source: string         // opaque caller digest, 1..4096 chars
baseline: ObjectId?    // last synchronized snapshot
```

The binding never contains keys or credentials. A bound download-only sync
rejects a changed source or a baseline that no longer matches `latest-sync` with
`SyncSourceChanged`. A successful bound download rewrites the baseline. The file
is atomic and mode `0600`.

## Asset state

The caller supplies the state path; it is encrypted with kind 5. Schema:

```text
version: u8
scope: string
deferred: map<RelPath, FileManifest>
pending: AssetApply?
recovery: AssetRecovery?

AssetApply:
  source: string?
  index: SnapshotIndex
  base: SnapshotIndex?
  deferred: map<RelPath, FileManifest>
  upserts: [FileManifest]
  removes: [FileManifest]
  before: map<RelPath, FileManifest>

AssetRecovery:
  id: 32 lowercase hex chars
  files: [FileManifest]
```

State files are written atomically with mode `0600` and guarded by a separate
lock file. A repository marker (`state/asset-downloads-v1`) detects a deleted
state file instead of silently treating assets as downloaded.

## Versioning policy

- Repository format: `sarua-repo-v1` in `<repo>/format`.
- Envelope magic: `SDS1`.
- Object kinds are stable integers.
- Domain strings include `/v1/`.
- Breaking changes require a new repository format or domain version; readers
  reject unknown versions rather than guessing.
