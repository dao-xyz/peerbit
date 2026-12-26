# Changelog

## 4.0.0

### Major Changes

- [#1622](https://github.com/dao-xyz/peerbit/pull/1622) [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.
  - When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
  - A document that can not be transformed or stored does not keep the others of a message out of the index.
  - Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
  - `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
  - `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.

- [#1623](https://github.com/dao-xyz/peerbit/pull/1623) [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove `scanKeyPrimitives`, an inventory of all keys that every write had to invalidate. The synchronizers that used it are gone.

## 3.1.2

### Patch Changes

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c)]:
  - @peerbit/crypto@3.1.8

## 3.1.1

### Patch Changes

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7

## 3.1.0

### Minor Changes

- [#1454](https://github.com/dao-xyz/peerbit/pull/1454) [`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add optional bounded raw-key inventory scanning to the in-memory index, with direct capability forwarding through the cache wrapper. Scans fail closed on observed mutation, partial write failure, cancellation, or lifecycle replacement instead of treating mutable query pages as a complete inventory. Existing query iteration is unchanged.

  This inventories one backend owner's canonical key primitives, not typed keys, document values, durable log closure, or a revocation checkpoint. Cursor bookkeeping and page item counts are bounded; key sizes and caller retention are not. SQLite, Rust, and custom engines remain unsupported unless they explicitly implement the capability. Callers must close abandoned scans and must not emulate the capability with ordinary iteration.

## 3.0.13

### Patch Changes

- [#1357](https://github.com/dao-xyz/peerbit/pull/1357) [`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add session-bound persisted delivery receipts so document and shared-log writers
  can wait for an exact entry to be crash-safe on a requested number of current
  remote replicas before retiring. Level-backed block stores and SQLite index
  stores now expose the durability barriers required to issue these receipts;
  backends without the complete barrier set fail closed. Independent
  payload-only append batches also retain their replication metadata, so remote
  peers can admit and persist every entry in the batch. Persisted delivery also
  reuses one native full-replica routing plan across gid-independent batches.
  Multi-block provider discovery now publishes one renewable log-wide lease while
  retaining batched, wire-compatible per-CID announcements for mixed-version
  readers.

## 3.0.12

### Patch Changes

- [#1340](https://github.com/dao-xyz/peerbit/pull/1340) [`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add bounded ordered index write sessions with successful-prefix and cross-scope isolation guarantees.

## 3.0.11

### Patch Changes

- [#1309](https://github.com/dao-xyz/peerbit/pull/1309) [`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an explicit iterator consistency option. In-memory index iteration keeps
  snapshot consistency by default, while unsorted callers can opt into lazy,
  bounded paging with `consistency: "weak"`. Weak cursors remain finite while
  allowing unvisited deletes and replacements to be observed.

## 3.0.10

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6

## 3.0.9

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5

## 3.0.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4

## 3.0.7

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

- [#1056](https://github.com/dao-xyz/peerbit/pull/1056) [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Raise vulnerable direct runtime dependency floors and replace the legacy
  elliptic secp256k1 implementation with the maintained noble-curves
  implementation. Raw (`PreHash.NONE`) secp256k1 signing and recovery now require
  an exact 32-byte prepared digest; verification rejects every other length.
  The package's direct `@noble/curves` edge stays on the secure Node 18-compatible
  1.9.7 line. The wider libp2p graph still carries an upstream transitive noble
  2.0.1 engine constraint; removing that separate dependency debt is outside this
  direct crypto replacement.

  Repository development-tool pins are scoped to their compatible parent lines.
  Those root `pnpm` overrides are not published, so applications upgrading these
  packages should refresh their own lockfiles to pick up the patched transitive
  versions.

- Updated dependencies [[`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33)]:
  - @peerbit/crypto@3.1.3

## 3.0.6

### Patch Changes

- [#957](https://github.com/dao-xyz/peerbit/pull/957) [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep paginated sorted iterators complete and duplicate-free when indexed rows are inserted, updated, or deleted between pages.

  After observing a mutation, an iterator keeps the ids it has already yielded and rescans the current result set. This costs O(N) query work per subsequent page and O(yielded ids) memory; consuming a large changing result set in many small pages can therefore approach O(N²) work.

  Allow live-query layers to mark externally delivered ids as yielded so mutable index iterators do not count or emit the same update twice.

## 3.0.5

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v3.0.3...indexer-interface-v3.0.4) (2026-05-26)

### Bug Fixes

- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))
- **indexer:** distinguish closing from closed APIs ([c59300f](https://github.com/dao-xyz/peerbit/commit/c59300f3e47c5c390ff63b14d1a4d8edbba1bf68))

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v3.0.2...indexer-interface-v3.0.3) (2026-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v3.0.1...indexer-interface-v3.0.2) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v3.0.0...indexer-interface-v3.0.1) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.1.1...indexer-interface-v3.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.1.0...indexer-interface-v2.1.1) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.14...indexer-interface-v2.1.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([bf96e60](https://github.com/dao-xyz/peerbit/commit/bf96e609250ff47d4854e73e7ee252d1495aa736))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.0

## [2.0.14](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.13...indexer-interface-v2.0.14) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13

## [2.0.13](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.12...indexer-interface-v2.0.13) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- clearup vfs pool on drop ([e5a07a4](https://github.com/dao-xyz/peerbit/commit/e5a07a403330656ab1210b460dbf04596eff5257))
- rever preserveDbFile flag ([4dac27a](https://github.com/dao-xyz/peerbit/commit/4dac27ad0d31fba0b31a0f53d734ad1d38ad5e3b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.12

## [2.0.12](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.11...indexer-interface-v2.0.12) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.10 to ^2.3.11

## [2.0.11](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.10...indexer-interface-v2.0.11) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.9 to ^2.3.10

## [2.0.10](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.9...indexer-interface-v2.0.10) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.8 to ^2.3.9

## [2.0.9](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.8...indexer-interface-v2.0.9) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.7 to ^2.3.8

## [2.0.8](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.7...indexer-interface-v2.0.8) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.6 to ^2.3.7

## [2.0.7](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.6...indexer-interface-v2.0.7) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.5 to ^2.3.6

## [2.0.6](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.5...indexer-interface-v2.0.6) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.4 to ^2.3.5

## [2.0.5](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.4...indexer-interface-v2.0.5) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.3 to ^2.3.4

## [2.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.3...indexer-interface-v2.0.4) (2025-01-23)

### Bug Fixes

- add toSort utility method for construction sort object ([c0815d4](https://github.com/dao-xyz/peerbit/commit/c0815d47712ef30d5f22950e7d7e35a37cd2cb33))

## [2.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.2...indexer-interface-v2.0.3) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.2 to ^2.3.3

## [2.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.1...indexer-interface-v2.0.2) (2024-12-28)

### Bug Fixes

- rm comment ([e5f6c17](https://github.com/dao-xyz/peerbit/commit/e5f6c17f09764f0b54c3376ec9d42944a7654789))

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v2.0.0...indexer-interface-v2.0.1) (2024-11-08)

### Bug Fixes

- revert i64 -&gt; u64 shifting changes ([4d7d8ba](https://github.com/dao-xyz/peerbit/commit/4d7d8ba0a90e147ed1c8bffbf55219db521dc853))

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.1.1...indexer-interface-v2.0.0) (2024-11-07)

### ⚠ BREAKING CHANGES

- support u64 integer keys

### Features

- support u64 integer keys ([b0ef425](https://github.com/dao-xyz/peerbit/commit/b0ef4251c727eca8ab93155b0d458a5853667bf4))

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.1.0...indexer-interface-v1.1.1) (2024-10-19)

### Bug Fixes

- make sure IndexIterator generic value extends Record ([451b9f2](https://github.com/dao-xyz/peerbit/commit/451b9f2f77c3d7efb532fa80bd25adc881548666))

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.0.3...indexer-interface-v1.1.0) (2024-10-11)

### Features

- skip calculating iterator sizes on next calls ([a87469d](https://github.com/dao-xyz/peerbit/commit/a87469d4cadb8b8ec988e609ea39f97e40033c4e))

### Bug Fixes

- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.1 to ^2.3.2

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.0.2...indexer-interface-v1.0.3) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.0 to ^2.3.1

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.0.1...indexer-interface-v1.0.2) (2024-08-12)

### Bug Fixes

- add documentaion for Nested experimental query ([61d3cec](https://github.com/dao-xyz/peerbit/commit/61d3cec4ed802ac59f3c77482855a6cb9b8360b5))

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-interface-v1.0.0...indexer-interface-v1.0.1) (2024-08-12)

### Bug Fixes

- revert AbstractSearchRequest variants to v6 ([88b54af](https://github.com/dao-xyz/peerbit/commit/88b54af1f946e96d696d76b387d44cb173548e9b))
- rm unused import ([fe71c8e](https://github.com/dao-xyz/peerbit/commit/fe71c8efbf40edd591c9ddef986561db3b8c1191))

## 1.0.0 (2024-07-20)

### ⚠ BREAKING CHANGES

- add indexer implementations

### Features

- add indexer implementations ([b53c08a](https://github.com/dao-xyz/peerbit/commit/b53c08a01bcf24cf1832619b469b0f9f564f669d))

### Bug Fixes

- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- set default fetch size to 10 ([aa77510](https://github.com/dao-xyz/peerbit/commit/aa77510ff232ae850523335907e92b40e5d75c56))
- simply toIdeable ([aa0b5b0](https://github.com/dao-xyz/peerbit/commit/aa0b5b0ebca0818fe12d4c5175ef6565b83d7604))
- toIdeable handle unint8array correctly ([e7b31fe](https://github.com/dao-xyz/peerbit/commit/e7b31feeef12a79337d5fa4ea814c066877fc906))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.2.0 to ^2.3.0
