# Changelog

## 4.0.0

### Major Changes

- [#1622](https://github.com/dao-xyz/peerbit/pull/1622) [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.
  - When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
  - A document that can not be transformed or stored does not keep the others of a message out of the index.
  - Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
  - `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
  - `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.

### Patch Changes

- [#1613](https://github.com/dao-xyz/peerbit/pull/1613) [`1121f51`](https://github.com/dao-xyz/peerbit/commit/1121f51c8310995e14fd5502cd3d9b845f2823b3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Check that every indexer returns stored values unchanged, including nested, optional and polymorphic ones.

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555)]:
  - @peerbit/indexer-interface@4.0.0

## 3.0.17

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/time@3.0.2

## 3.0.16

### Patch Changes

- [#1537](https://github.com/dao-xyz/peerbit/pull/1537) [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a conformance test for deletes with several predicates: a delete removes a row only while every predicate still matches it.

- [#1490](https://github.com/dao-xyz/peerbit/pull/1490) [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep polymorphism setup inside its suite, register scope-test fixtures with per-test cleanup, and await the iterator-completion assertion. This prevents indexer conformance tests from leaking resources or completing before their assertions settle.

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/indexer-interface@3.1.2

## 3.0.15

### Patch Changes

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/indexer-interface@3.1.1

## 3.0.14

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0

## 3.0.13

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/indexer-interface@3.0.13

## 3.0.12

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12

## 3.0.11

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11

## 3.0.10

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/indexer-interface@3.0.10

## 3.0.9

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-interface@3.0.9

## 3.0.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/indexer-interface@3.0.8

## 3.0.7

### Patch Changes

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

- Updated dependencies [[`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1

## 3.0.6

### Patch Changes

- Updated dependencies [[`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/indexer-interface@3.0.6

## 3.0.5

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2
  - @peerbit/indexer-interface@3.0.5

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v3.0.3...indexer-tests-v3.0.4) (2026-05-26)

### Bug Fixes

- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))
- **indexer:** distinguish closing from closed APIs ([c59300f](https://github.com/dao-xyz/peerbit/commit/c59300f3e47c5c390ff63b14d1a4d8edbba1bf68))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.4

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v3.0.2...indexer-tests-v3.0.3) (2026-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/crypto bumped to 3.1.1

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v3.0.1...indexer-tests-v3.0.2) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/crypto bumped to 3.1.0

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v3.0.0...indexer-tests-v3.0.1) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/crypto bumped to 3.0.1

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v2.0.1...indexer-tests-v3.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/time bumped to 3.0.0

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v2.0.0...indexer-tests-v2.0.1) (2025-12-30)

### Bug Fixes

- force libsodium 0.7.15 tmp ([663c997](https://github.com/dao-xyz/peerbit/commit/663c997100237cebcfc28bd782cd4057ab22e8d6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/crypto bumped to 2.4.1

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.2.0...indexer-tests-v2.0.0) (2025-12-23)

### ⚠ BREAKING CHANGES

- force variant on classes to prevent undefined behaviour when classnames get minified

### Features

- force variant on classes to prevent undefined behaviour when classnames get minified ([cba3a28](https://github.com/dao-xyz/peerbit/commit/cba3a281ecca2f6be0eec4c76f562659ddb8cd45))

## [1.2.0](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.20...indexer-tests-v1.2.0) (2025-11-25)

### Features

- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/time bumped to 2.3.0

## [1.1.20](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.19...indexer-tests-v1.1.20) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/crypto bumped to 2.3.13

## [1.1.19](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.18...indexer-tests-v1.1.19) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- clearup vfs pool on drop ([e5a07a4](https://github.com/dao-xyz/peerbit/commit/e5a07a403330656ab1210b460dbf04596eff5257))
- rever preserveDbFile flag ([4dac27a](https://github.com/dao-xyz/peerbit/commit/4dac27ad0d31fba0b31a0f53d734ad1d38ad5e3b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/crypto bumped to 2.3.12

## [1.1.18](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.17...indexer-tests-v1.1.18) (2025-08-26)

### Bug Fixes

- correctly handle put/del race condition with nested documents and arrays ([90b1269](https://github.com/dao-xyz/peerbit/commit/90b12699a0ae6d5bf7b7258b2f0758e693cdc831))

## [1.1.17](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.16...indexer-tests-v1.1.17) (2025-08-19)

### Bug Fixes

- support deeply nested inlining ([5e3fbc8](https://github.com/dao-xyz/peerbit/commit/5e3fbc8881346a1a0bdf23d258aab2c596d9aacd))

## [1.1.16](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.15...indexer-tests-v1.1.16) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.11 to ^2.0.12

## [1.1.15](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.14...indexer-tests-v1.1.15) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.10 to ^2.0.11

## [1.1.14](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.13...indexer-tests-v1.1.14) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.9 to ^2.0.10

## [1.1.13](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.12...indexer-tests-v1.1.13) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.8 to ^2.0.9

## [1.1.12](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.11...indexer-tests-v1.1.12) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.7 to ^2.0.8

## [1.1.11](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.10...indexer-tests-v1.1.11) (2025-03-29)

### Bug Fixes

- ensure open is not called on db unecessarely ([87d8ff6](https://github.com/dao-xyz/peerbit/commit/87d8ff6355f8fae9f8be268fd4db4dd81d49a1a2))

## [1.1.10](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.9...indexer-tests-v1.1.10) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.6 to ^2.0.7

## [1.1.9](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.8...indexer-tests-v1.1.9) (2025-03-10)

### Bug Fixes

- add test for counting for multi-condition and number array matching ([df500bc](https://github.com/dao-xyz/peerbit/commit/df500bc9c3f6271514a6cf12637a351aff19a468))

## [1.1.8](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.7...indexer-tests-v1.1.8) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.5 to ^2.0.6

## [1.1.7](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.6...indexer-tests-v1.1.7) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.4 to ^2.0.5

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.5...indexer-tests-v1.1.6) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.3 to ^2.0.4

## [1.1.5](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.4...indexer-tests-v1.1.5) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.2 to ^2.0.3

## [1.1.4](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.3...indexer-tests-v1.1.4) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.1 to ^2.0.2

## [1.1.3](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.2...indexer-tests-v1.1.3) (2024-11-08)

### Bug Fixes

- revert i64 -&gt; u64 shifting changes ([4d7d8ba](https://github.com/dao-xyz/peerbit/commit/4d7d8ba0a90e147ed1c8bffbf55219db521dc853))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.0 to ^2.0.1

## [1.1.2](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.1...indexer-tests-v1.1.2) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.1 to ^2.0.0

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.1.0...indexer-tests-v1.1.1) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.0 to ^1.1.1

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.0.4...indexer-tests-v1.1.0) (2024-10-11)

### Features

- skip calculating iterator sizes on next calls ([a87469d](https://github.com/dao-xyz/peerbit/commit/a87469d4cadb8b8ec988e609ea39f97e40033c4e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.3 to ^1.1.0

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.0.3...indexer-tests-v1.0.4) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.2 to ^1.0.3

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.0.2...indexer-tests-v1.0.3) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.1 to ^1.0.2

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.0.1...indexer-tests-v1.0.2) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.0 to ^1.0.1

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-tests-v1.0.0...indexer-tests-v1.0.1) (2024-08-11)

### Bug Fixes

- support polymorphism at root level ([99834e5](https://github.com/dao-xyz/peerbit/commit/99834e501009cb22455bba663f6d42b9a28b018e))

## 1.0.0 (2024-07-20)

### ⚠ BREAKING CHANGES

- add indexer implementations

### Features

- add indexer implementations ([b53c08a](https://github.com/dao-xyz/peerbit/commit/b53c08a01bcf24cf1832619b469b0f9f564f669d))

### Bug Fixes

- add test for fixed size uint8arrays ([eadb881](https://github.com/dao-xyz/peerbit/commit/eadb881c7d3f2a3cf5cdf7269462547c574ba5f3))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^0.0.1 to ^1.0.0
