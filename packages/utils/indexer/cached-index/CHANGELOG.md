# Changelog

## 0.4.0

### Minor Changes

- [#1622](https://github.com/dao-xyz/peerbit/pull/1622) [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.
  - When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
  - A document that can not be transformed or stored does not keep the others of a message out of the index.
  - Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
  - `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
  - `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.

- [#1623](https://github.com/dao-xyz/peerbit/pull/1623) [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove `scanKeyPrimitives`, an inventory of all keys that every write had to invalidate. The synchronizers that used it are gone.

### Patch Changes

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555)]:
  - @peerbit/indexer-interface@4.0.0

## 0.3.3

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/time@3.0.2

## 0.3.2

### Patch Changes

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/indexer-interface@3.1.2

## 0.3.1

### Patch Changes

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/indexer-interface@3.1.1

## 0.3.0

### Minor Changes

- [#1454](https://github.com/dao-xyz/peerbit/pull/1454) [`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add optional bounded raw-key inventory scanning to the in-memory index, with direct capability forwarding through the cache wrapper. Scans fail closed on observed mutation, partial write failure, cancellation, or lifecycle replacement instead of treating mutable query pages as a complete inventory. Existing query iteration is unchanged.

  This inventories one backend owner's canonical key primitives, not typed keys, document values, durable log closure, or a revocation checkpoint. Cursor bookkeeping and page item counts are bounded; key sizes and caller retention are not. SQLite, Rust, and custom engines remain unsupported unless they explicitly implement the capability. Callers must close abandoned scans and must not emulate the capability with ordinary iteration.

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0

## 0.2.16

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/indexer-interface@3.0.13

## 0.2.15

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12

## 0.2.14

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11

## 0.2.13

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/indexer-interface@3.0.10

## 0.2.12

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-interface@3.0.9

## 0.2.11

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/indexer-interface@3.0.8

## 0.2.10

### Patch Changes

- Updated dependencies [[`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1

## 0.2.9

### Patch Changes

- [#957](https://github.com/dao-xyz/peerbit/pull/957) [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep paginated sorted iterators complete and duplicate-free when indexed rows are inserted, updated, or deleted between pages.

  After observing a mutation, an iterator keeps the ids it has already yielded and rescans the current result set. This costs O(N) query work per subsequent page and O(yielded ids) memory; consuming a large changing result set in many small pages can therefore approach O(N²) work.

  Allow live-query layers to mark externally delivered ids as yielded so mutable index iterators do not count or emit the same update twice.

- Updated dependencies [[`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/indexer-interface@3.0.6

## 0.2.8

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2
  - @peerbit/indexer-interface@3.0.5

## [0.2.7](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.6...indexer-cache-v0.2.7) (2026-05-26)

### Bug Fixes

- **document:** start temporary hashmap indexes ([aebbe20](https://github.com/dao-xyz/peerbit/commit/aebbe20284654d82f65f3f28c8969d149ae21cdb))
- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.4
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.7

## [0.2.6](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.5...indexer-cache-v0.2.6) (2026-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/indexer-interface bumped to 3.0.3
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.6

## [0.2.5](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.4...indexer-cache-v0.2.5) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/indexer-interface bumped to 3.0.2
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.5

## [0.2.4](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.3...indexer-cache-v0.2.4) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/indexer-interface bumped to 3.0.1
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.4

## [0.2.3](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.2...indexer-cache-v0.2.3) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.3

## [0.2.2](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.1...indexer-cache-v0.2.2) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/indexer-interface bumped to 2.1.1
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.2

## [0.2.1](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.2.0...indexer-cache-v0.2.1) (2025-12-23)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-simple bumped to 1.2.1

## [0.2.0](https://github.com/dao-xyz/peerbit/compare/indexer-cache-v0.1.0...indexer-cache-v0.2.0) (2025-11-26)

### Features

- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- relase config and restore versions ([04ba9f6](https://github.com/dao-xyz/peerbit/commit/04ba9f6942a8aed24fc8c7f26637599c0595d621))
