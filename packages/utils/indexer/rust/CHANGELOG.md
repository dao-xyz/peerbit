# Changelog

## 2.0.0

### Major Changes

- [#1622](https://github.com/dao-xyz/peerbit/pull/1622) [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.
  - When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
  - A document that can not be transformed or stored does not keep the others of a message out of the index.
  - Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
  - `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
  - `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.

- [#1624](https://github.com/dao-xyz/peerbit/pull/1624) [`e753a67`](https://github.com/dao-xyz/peerbit/commit/e753a67b17f76114651bc0bfb535c1dd5c274d97) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove a document only together with the entry that it shows.

  When an entry left the log, because of `trim` or `log.remove`, the document store loaded the entry, took the id from its content and deleted the document with that id. That was wrong in several cases, which are fixed:
  - A document disappeared when an old version of it was trimmed or removed, although a newer version was still in the log.
  - A document that was deleted and put again disappeared when the old delete was trimmed.
  - `del` failed when it made the log drop entries that were too old, because they could not be loaded any more.
  - In native mode documents stayed behind when a delete pushed their entries out of the log, and with a change listener also when a batch did.

  Now the store deletes the rows that show one of the removed entries, and never loads those entries. The lookups that the old way needed are gone from `DocumentIndex` (`del`, `delMany`, `delManyMaybe` and the ones that find a key or a document by head) and from the Rust index (`getByContextHeadBatch`, `getIdByContextHead`).

- [#1623](https://github.com/dao-xyz/peerbit/pull/1623) [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove `scanKeyPrimitives`, an inventory of all keys that every write had to invalidate. The synchronizers that used it are gone.

### Patch Changes

- [#1614](https://github.com/dao-xyz/peerbit/pull/1614) [`cfc17d7`](https://github.com/dao-xyz/peerbit/commit/cfc17d79a3573042f6416fa8de034339306289c8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Grow the memory of the WebAssembly modules by at least an eighth at a time instead of 64 KiB. Once a module used more than 64 MiB, V8 answered almost every growth with a full garbage collection, which took most of the CPU time of devices with large logs.

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555)]:
  - @peerbit/indexer-interface@4.0.0

## 1.0.17

### Patch Changes

- [#1524](https://github.com/dao-xyz/peerbit/pull/1524) [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Implement bounded key-only inventory pages through the existing `scanKeyPrimitives` capability. Scans invalidate on admitted writes or lifecycle changes and release cursor resources on completion, cancellation, or failure. SQLite uses primary-key seeks; Rust visits native keys directly without decoding documents or retaining a whole-inventory key set. SQLite multi-root schemas and non-authoritative Rust backbone mirrors remain unsupported. This is an inventory primitive, not a replication-completeness or durability guarantee.

- [#1501](https://github.com/dao-xyz/peerbit/pull/1501) [`fcc9ac7`](https://github.com/dao-xyz/peerbit/commit/fcc9ac73bea472c1b751ef41a888fda414f8713e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Read all OFFSET pages of one iterator `next()` or `pending()` call without awaiting between them. A mutation queued during the call could land between two page reads and shift the rows under the offset, so `next()` could skip a row and `pending()` could miss or double count one. A call whose page read or result cloning throws no longer consumes rows it did not return; before, a failed later page lost the earlier pages of the call, and a cloning failure on the ordinary path advanced the cursor past its rows. Iterators still see mutations committed between calls.

- [#1537](https://github.com/dao-xyz/peerbit/pull/1537) [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add `delIdIfContextHead`, which removes a native backbone document only while its context head is the named head. The head is checked when the document is removed: in the same step, or inside the queued write when the index persists to a snapshot file, so a put queued ahead of the delete is checked, not removed. Without a native document context it returns `undefined` and leaves the delete to the caller.

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084)]:
  - @peerbit/logger@2.0.4
  - @peerbit/indexer-interface@3.1.2

## 1.0.16

### Patch Changes

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/logger@2.0.3
  - @peerbit/indexer-interface@3.1.1

## 1.0.15

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0

## 1.0.14

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/indexer-interface@3.0.13

## 1.0.13

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12

## 1.0.12

### Patch Changes

- [#1324](https://github.com/dao-xyz/peerbit/pull/1324) [`be42386`](https://github.com/dao-xyz/peerbit/commit/be423862c5978a146fed5ea09cf2bf7260f3ce83) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Store singleton native query postings inline to reduce WASM heap growth on large index restores.

- [#1323](https://github.com/dao-xyz/peerbit/pull/1323) [`f4ed121`](https://github.com/dao-xyz/peerbit/commit/f4ed1211653c3c0809400c3d35da63eec38384f2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reuse checksum-validated V1 snapshot and journal bytes when rebuilding native-compatible indexes to avoid serializing every restored document a second time.

## 1.0.11

### Patch Changes

- [#1321](https://github.com/dao-xyz/peerbit/pull/1321) [`02d8054`](https://github.com/dao-xyz/peerbit/commit/02d8054f6551beac1a9c3c225d82a289d23d4dd3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reserve native index capacity before hydrating durable restores.

## 1.0.10

### Patch Changes

- [#1314](https://github.com/dao-xyz/peerbit/pull/1314) [`274b8b0`](https://github.com/dao-xyz/peerbit/commit/274b8b013fca2ed0b3736c46e196791297b77ad8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve encoded native runtime failures instead of masking them with a fallback mutation, while retaining the field-encoder fallback for ordinary bridge extraction rejections. Failed durable restores now reject concurrent initializers, evict the partial index, and allow a clean retry.

## 1.0.9

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11

## 1.0.8

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/logger@2.0.2
  - @peerbit/indexer-interface@3.0.10

## 1.0.7

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies []:
  - @peerbit/indexer-interface@3.0.9

## 1.0.6

### Patch Changes

- Updated dependencies []:
  - @peerbit/indexer-interface@3.0.8

## 1.0.5

### Patch Changes

- [#1063](https://github.com/dao-xyz/peerbit/pull/1063) [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Require native local-append acknowledgements to wait for their durable block mirror. Durable mirror failures now raise a typed, unsafe-to-retry error and poison further mutations on that program instance.

  Propagate native trim deletions to the durable mirror with staged tombstones and same-CID generation guards. Failed old-block deletion remains retryable cleanup debt so a fully durable replacement can publish one coherent new index/head state, while ownership-aware compensation preserves acknowledged, restored, shared, and otherwise uncertain content-addressed bytes. Retained orphans remain part of physical store size and therefore continue to count toward hard storage budgets until cleanup succeeds.

  Publish strict native lower-index facts through an operation-scoped generation token before consuming trim results. An index write failure now retracts only that append, cancels its deferred publication, and restores the authoritative graph, document, and coordinate state without erasing concurrent same-CID facts.

  Serialize lower-log close and drop with native append finalizers, retry incomplete rollback/index teardown stages, and erase blocks only after acknowledgements or compensation settle. Uncontended native hash mutation leases retain the synchronous commit-only fast path without recursive public bookkeeping.

  Close and drop now fail before changing lifecycle state while an internal or user mutation callback is still running; callers must retry after that callback completes.

  Advertise whether an indexer preserves rows across stop/start so ordinary close avoids duplicating every block hash for persistent or data-preserving backends, while destructive and unknown backends retain the exact drop set before stopping.

  Persist strict native recovery intent in alternating checksummed generations so an interrupted journal write cannot erase the last recoverable state. A committed lower marker remains authoritative, later mutations are blocked until failed intent retirement is recovered, and committed trim block cleanup resumes from the durable intent after restart.

  Make native coordinate, document, and signer acknowledgements wait for an explicit physical durability barrier, retain pending records after failures, reject torn or corrupt recovered WAL tails, and fail closed after ambiguous or short appends. Node barriers require `FileHandle.sync`; OPFS barriers require sync-access `flush`; buffered/custom adapters without the capability fail before a durable acknowledgement.

  Native persistence drop is now tombstone-backed and resumable, with explicit underlying-removal and terminal-drop capabilities checked before lower state is mutated. Hydration, recovery, validation, and native loads share one lifecycle queue so close waits and drop rejects before erasure. Ordinary custom close is never invoked after terminal drop, and unsafe custom compaction thresholds are rejected even on memory-only nodes. Built-in snapshot compaction remains disabled until it can use a crash-atomic generation protocol.

- Updated dependencies [[`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33)]:
  - @peerbit/indexer-interface@3.0.7

## 1.0.4

### Patch Changes

- [#957](https://github.com/dao-xyz/peerbit/pull/957) [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep paginated sorted iterators complete and duplicate-free when indexed rows are inserted, updated, or deleted between pages.

  After observing a mutation, an iterator keeps the ids it has already yielded and rescans the current result set. This costs O(N) query work per subsequent page and O(yielded ids) memory; consuming a large changing result set in many small pages can therefore approach O(N²) work.

  Allow live-query layers to mark externally delivered ids as yielded so mutable index iterators do not count or emit the same update twice.

- Updated dependencies [[`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/indexer-interface@3.0.6

## 1.0.3

### Patch Changes

- [#1019](https://github.com/dao-xyz/peerbit/pull/1019) [`c917835`](https://github.com/dao-xyz/peerbit/commit/c9178355cef55c3af983f8bf3b8abe11cf8af4e0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Restart cached indices on reopen (close -> reopen lifecycle fix)

  The node-level indexer `Indices` scope is cached per node and outlives a program close. When a program closed it stopped its own indices (state -> "closed") while the scope stayed alive; on reopen, `Indices.init` hit the existing-index early-return branch and handed back the still-stopped index without restarting it. The next synchronous read on open (e.g. shared-log's `replicationIndex.count(...)` / `iterate(...)` during hydrate) then threw `NotStartedError`.

  `init`'s existing-index branch now calls `index.start()` (idempotent; no-op when already open) before returning the cached index whenever the scope is open, mirroring the restart the freshly-created path already performs. This matches the sqlite3 backend, which already recovers because its `scope()` restarts cached indices via a start cascade before `init` runs.

  Fixes `@peerbit/indexer-rust` (`RustIndices`) and the same latent gap in `@peerbit/indexer-simple` (`HashmapIndices`); sqlite3 was already correct and is unchanged.

## 1.0.2

### Patch Changes

- [#1001](https://github.com/dao-xyz/peerbit/pull/1001) [`8e672ca`](https://github.com/dao-xyz/peerbit/commit/8e672ca92fd2b2d42a407b0947d04508ae5166eb) Thanks [@Faolain](https://github.com/Faolain)! - Serialize wasm init to fix a double-init race under concurrent loads (browser use-after-free).

## 1.0.1

### Patch Changes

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

- Updated dependencies []:
  - @peerbit/indexer-interface@3.0.5

## 1.0.0 (2026-05-26)

### Bug Fixes

- **indexer-rust:** honor closed lifecycle contract ([0c3fc07](https://github.com/dao-xyz/peerbit/commit/0c3fc0775d63275aa280fde208fe8090e1af5e37))
- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.4
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.4
