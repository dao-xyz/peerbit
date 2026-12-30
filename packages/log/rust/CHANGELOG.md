# Changelog

## 1.2.0

### Minor Changes

- [#1627](https://github.com/dao-xyz/peerbit/pull/1627) [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop remembering which peers already have which entries. When ranges change, entries are offered to the peers that lead them, and those answer which ones they lack. When every replicator covers everything, a peer that joins or leaves moves no entry, so the rows are no longer read to find that out. `addPeersToGidPeerHistory` and the `clearCache` option of `rebalanceAll` are gone, and so are the engine functions that reported the graph ids of trimmed entries.

### Patch Changes

- [#1614](https://github.com/dao-xyz/peerbit/pull/1614) [`cfc17d7`](https://github.com/dao-xyz/peerbit/commit/cfc17d79a3573042f6416fa8de034339306289c8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Grow the memory of the WebAssembly modules by at least an eighth at a time instead of 64 KiB. Once a module used more than 64 MiB, V8 answered almost every growth with a full garbage collection, which took most of the CPU time of devices with large logs.

- [#1647](https://github.com/dao-xyz/peerbit/pull/1647) [`2ef9fec`](https://github.com/dao-xyz/peerbit/commit/2ef9fec0e3f8a2309bb9529c0278f1d31ce9aed1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Enable CPU-accelerated SHA-2 for native Rust log and backbone builds on Apple Silicon Macs. WebAssembly builds and the entry format are unchanged.

## 1.1.6

### Patch Changes

- [#1547](https://github.com/dao-xyz/peerbit/pull/1547) [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

## 1.1.5

### Patch Changes

- [#1451](https://github.com/dao-xyz/peerbit/pull/1451) [`ea1739c`](https://github.com/dao-xyz/peerbit/commit/ea1739c1a7a7b8d35b2c1ec9f83b37c4d0ed9146) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use existing reverse-edge and head membership indexes to avoid unrelated CUT-head scans during native log join planning. Retain the amortized batch scan when estimated relevant adjacency work is larger. Preserve exact tombstone coverage and join decisions without removing history or changing storage or wire formats.

## 1.1.4

### Patch Changes

- [#1326](https://github.com/dao-xyz/peerbit/pull/1326) [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound shared-log gid peer history after trimming by carrying compact removed-gid facts through general native append transactions and reclaiming dead rows in bounded batches. Specialized document-index facts fallbacks remain unchanged for a follow-up slice.

## 1.1.3

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

## 1.1.2

### Patch Changes

- [#1001](https://github.com/dao-xyz/peerbit/pull/1001) [`8e672ca`](https://github.com/dao-xyz/peerbit/commit/8e672ca92fd2b2d42a407b0947d04508ae5166eb) Thanks [@Faolain](https://github.com/Faolain)! - Serialize wasm init to fix a double-init race under concurrent loads (browser use-after-free).

- [#1002](https://github.com/dao-xyz/peerbit/pull/1002) [`5ae64b2`](https://github.com/dao-xyz/peerbit/commit/5ae64b2b95c6638f8f034df5f7a80343a26e5949) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Harden the entry codec against hostile length prefixes: bound the next-hash count read from untrusted `EntryV0` meta bytes against the input actually remaining before allocating. Previously a malformed entry declaring a huge count could trigger a multi-gigabyte allocation and abort a native node (remote DoS); it now returns a catchable error. No change to valid decoding and the wasm API is byte-identical.

## 1.1.1

### Patch Changes

- [#998](https://github.com/dao-xyz/peerbit/pull/998) [`6646c8b`](https://github.com/dao-xyz/peerbit/commit/6646c8b43c8f9b919c333a6c93a462bac55cc4b1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Refactor the crate into native-safe cores with a thin wasm surface: core logic now returns a real `LogError` type instead of `Result<_, JsValue>`, so error paths (malformed entries, CID mismatches, bad signatures) return catchable errors on native targets instead of aborting the process. The published wasm API and all error messages reaching JS are byte-identical.

## 1.1.0

### Minor Changes

- Native performance stack: Rust/WASM-backed log append and sync kernel.

  Adds an optional native execution path that offloads hot log, sync, and
  document code paths to Rust/WASM backends while keeping the existing
  JavaScript implementations as the default. The change is fully additive —
  no wire-format, storage-format, or existing public API changes — so nodes
  running the JS path and nodes running the native path remain interoperable.

  New packages:
  - `@peerbit/native-backbone` — shared native (Rust/WASM) runtime backbone
    used by the log/shared-log/document native paths.
  - `@peerbit/shared-log-rust` — Rust-backed shared-log sync/replication kernel.
  - `@peerbit/document-rust` — Rust-backed document indexing/transform helpers.
  - `@peerbit/any-store-rust` — Rust-backed `any-store` batch storage backend.

  Additive public API on existing packages:
  - `@peerbit/log-rust` — large additive native-entry API surface (batch
    Ed25519 verification, EntryV0 encode/prepare helpers, `NativeLogBlockStore`,
    raw-CID batch helpers, native head/join entry types).
  - `@peerbit/log` — new exported entry types (`CanAppend`, `PreparedAppendFacts`,
    `PreparedNativeLogEntry`, `ShallowOrFullEntry`) and optional native
    prepare/append options plus batched block hooks (`putMany`/`rmMany`).
  - `@peerbit/shared-log` — new optional native-backbone options (deferred/
    batched signature verification, native prepare hooks) on the existing
    public option types.
  - `@peerbit/document` — new `policy` and `transform` public exports.
  - `peerbit` — new `./rust` subpath export wiring the native client path;
    optional native package dependencies.
  - `@peerbit/blocks-interface` — new optional batch methods on the `Blocks`
    interface (`putMany`, `putKnown`, `putKnownMany`, `hasMany`, `getMany`).
  - `@peerbit/blocks` — `DirectBlock` now implements the batch block methods
    (`putMany`, `putKnown`, `putKnownMany`, `getMany`).
  - `@peerbit/cache` — new `addMany` batch-insert method on `Cache`.
  - `@peerbit/test-utils` — new optional `storage` factory options on the
    test session for pluggable block/keychain/indexer stores.

  Internal changes:
  - `@peerbit/crypto` — `DecryptedThing.getValue` now memoizes the deserialized
    value and treats `undefined` correctly.
  - `@peerbit/indexer-rust` — internal storage/planner refactor (no public API
    change).

## 1.0.0 (2026-05-26)

### Features

- add rust log graph index package ([b22ca0b](https://github.com/dao-xyz/peerbit/commit/b22ca0b9f818756497ec6b2af508110cbd7b4eac))
