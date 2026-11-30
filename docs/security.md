# Security

## Keys

- The repository key is exactly 32 bytes. `RepoKey` zeroizes on drop and its
  `Debug` implementation prints `RepoKey([REDACTED])`.
- Never log, commit, or synchronize the key in plaintext. The CLI writes keys
  with mode `0600` and refuses to overwrite an existing key without `--force`.
- The key check stored in indexes is `HMAC-SHA256(key, "sarua/key-check/v1")[..16]`.
  It distinguishes a wrong key from corrupt data without revealing the key.
- Every object is encrypted and authenticated. Wrong keys, tampered headers,
  truncated payloads, and swapped object kinds return typed errors.

## Object integrity

- Local object IDs are recomputed after decryption and compared with the
  requested ID.
- Cloud file manifests and chunks are verified before being stored locally.
- LAN objects are decrypted and verified by the client; a peer's `has` response
  is never trusted.
- Ref values must be canonical lowercase hexadecimal.

## Path safety

Stored paths are normalized to `/`, must start with `/`, and reject `..`, `.`,
empty components, NUL, control characters, colons, trailing dots/spaces, and
Windows reserved device names. Case-insensitive collisions are rejected before
checkout. Checkout paths are resolved under the workspace root and reject
symlink escapes.

## Atomicity and locking

- Metadata writes use same-directory temp files, `fsync`, and atomic rename.
- Refs are written only after the referenced objects are durable.
- A repository-wide advisory lock serializes local writers. The library
  intentionally supports one writer per local repository.
- Cloud mutations hold a lease (`lock` object) with a 65-second TTL, refreshed
  every 30 seconds in long operations. Ref updates use conditional writes.
- If a conditional write capability is unavailable, WebDAV falls back to
  read/verify/write; this is weaker and is documented as such.

## LAN threat model

LAN sync is a read-only object source. It requires:

- TLS 1.3 transport with an ephemeral self-signed peer certificate;
- HKDF-SHA256 subkeys derived from the repository key;
- mutual HMAC proofs bound to protocol version, scope, both nonces, and both
  certificate hashes;
- a server-issued bearer token bound to a short expiry;
- one-use challenge nonces to reject replays;
- loopback/private/link-local peer address checks;
- bounded request bodies, ID counts, and object sizes.

The client does not trust a CA or a server certificate directly; the HMAC proof
proves possession of the repository key. A peer without the key cannot produce a
valid proof even if it intercepts a TLS connection. mDNS is only a discovery
hint: resolved peers still go through the full proof and object verification.
Cloud fallback is used on any peer failure.

## Limits and denial of service

- Default decoded object limit: 1 GiB.
- Chunk size: at most 8 MiB.
- LAN identity endpoint nonce TTL: 5 minutes.
- LAN session token TTL: 10 minutes.
- LAN metadata body limit: 1 MiB.
- LAN object response limit: 64 MiB.
- Directory nesting depth: 256.

## Known limitations

- No multi-writer support on one local repository.
- No symlink, ACL, or POSIX permission synchronization.
- No protection against a compromised host or a leaked repository key.
- Cloud provider clocks and eventual consistency can affect lock behavior;
  bounded retries and conditional writes reduce, but cannot eliminate, these
  risks.
