# Changelog

## 2.2.22

### Patch Changes

- [#1580](https://github.com/dao-xyz/peerbit/pull/1580) [`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use LevelDB's native bulk presence check when supported so block stores can check multiple keys without loading their values.

## 2.2.21

### Patch Changes

- [#1558](https://github.com/dao-xyz/peerbit/pull/1558) [`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239) Thanks [@peerbit-org](https://github.com/peerbit-org)! - LevelStore gains putMany, which writes many keys as one synced LevelDB write batch (split at 4 MiB of values) instead of one synced write per key. Block stores on LevelDB use it when they store several blocks at once.

## 2.2.20

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/any-store-interface@1.1.5
  - @peerbit/any-store-opfs@1.1.18

## 2.2.19

### Patch Changes

- Updated dependencies []:
  - @peerbit/any-store-opfs@1.1.17

## 2.2.18

### Patch Changes

- Updated dependencies []:
  - @peerbit/any-store-opfs@1.1.16

## 2.2.17

### Patch Changes

- [#1373](https://github.com/dao-xyz/peerbit/pull/1373) [`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an opt-in crash-safe atomic-replacement capability and a scope-bound, checksummed two-slot checkpoint helper for ClassicLevel-backed stores.

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store-interface@1.1.4
  - @peerbit/any-store-opfs@1.1.15

## 2.2.16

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
- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/any-store-interface@1.1.3
  - @peerbit/any-store-opfs@1.1.14

## 2.2.15

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/logger@2.0.2
  - @peerbit/any-store-opfs@1.1.13

## 2.2.14

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/any-store-opfs@1.1.12

## 2.2.13

### Patch Changes

- [#1115](https://github.com/dao-xyz/peerbit/pull/1115) [`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Track insertion-time MemoryStore byte size during mutations so repeated size checks stay constant-time, reject aggregate counter overflow atomically, and document AnyStore's backend-accounted size contract, including caller-owned buffers that are later resized or detached.

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store-interface@1.1.2
  - @peerbit/any-store-opfs@1.1.11

## 2.2.12

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/any-store-opfs@1.1.10

## 2.2.11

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

- Updated dependencies [[`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/any-store-interface@1.1.1
  - @peerbit/any-store-opfs@1.1.9
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1

## 2.2.10

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2
  - @peerbit/any-store-opfs@1.1.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.2 to ^2.1.3
    - @peerbit/time bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.4 to ^2.1.5
    - @peerbit/time bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.5 to ^2.1.6
    - @peerbit/time bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.6 to ^2.1.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.7 to ^2.2.0

## [2.2.9](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.8...any-store-v2.2.9) (2026-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/any-store-opfs bumped to 1.1.7

## [2.2.8](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.7...any-store-v2.2.8) (2026-03-27)

### Bug Fixes

- anchor aegir root lookup to config path ([708a7bc](https://github.com/dao-xyz/peerbit/commit/708a7bc9ba5c2d3ce3830ce1c52382bb5f3a9239))
- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))
- support file and directory git roots in aegir ([20b8404](https://github.com/dao-xyz/peerbit/commit/20b84044710a92633d14df4c2e6bb13b1a11a7f8))
- support git worktrees in aegir configs ([6e184da](https://github.com/dao-xyz/peerbit/commit/6e184da2528df6bbf216fc688176ea91a47c761a))

## [2.2.7](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.6...any-store-v2.2.7) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/any-store-opfs bumped to 1.1.6

## [2.2.6](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.5...any-store-v2.2.6) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/any-store-opfs bumped to 1.1.5

## [2.2.5](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.4...any-store-v2.2.5) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/any-store-opfs bumped to 1.1.4
    - @peerbit/time bumped to 3.0.0

## [2.2.4](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.3...any-store-v2.2.4) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/any-store-opfs bumped to 1.1.3

## [2.2.3](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.2...any-store-v2.2.3) (2025-12-23)

### Bug Fixes

- bundling assets ([8e11eec](https://github.com/dao-xyz/peerbit/commit/8e11eec115ad37139c3172016c975043d7dd3b6a))

## [2.2.2](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.1...any-store-v2.2.2) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store-opfs bumped to 1.1.2

## [2.2.1](https://github.com/dao-xyz/peerbit/compare/any-store-v2.2.0...any-store-v2.2.1) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store-opfs bumped to 1.1.1

## [2.2.0](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.16...any-store-v2.2.0) (2025-11-25)

### Features

- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/any-store-opfs bumped to 1.1.0
    - @peerbit/any-store-interface bumped to 1.1.0
    - @peerbit/time bumped to 2.3.0
    - @peerbit/build-assets bumped to 1.1.0

## [2.1.16](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.15...any-store-v2.1.16) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/any-store-opfs bumped to 1.0.15

## [2.1.15](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.14...any-store-v2.1.15) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/any-store-opfs bumped to 1.0.14
    - @peerbit/any-store-interface bumped to 1.0.1
    - @peerbit/build-assets bumped to 1.0.0

## [2.1.14](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.13...any-store-v2.1.14) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.3 to 1.0.4
    - @peerbit/any-store-opfs bumped from ^1.0.12 to ^1.0.13

## [2.1.13](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.12...any-store-v2.1.13) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.10 to ^2.3.11
    - @peerbit/any-store-opfs bumped from ^1.0.11 to ^1.0.12

## [2.1.12](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.11...any-store-v2.1.12) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.9 to ^2.3.10
    - @peerbit/any-store-opfs bumped from ^1.0.10 to ^1.0.11
    - @peerbit/time bumped from 2.1.0 to 2.2.0

## [2.1.11](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.10...any-store-v2.1.11) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.8 to ^2.3.9
    - @peerbit/any-store-opfs bumped from ^1.0.9 to ^1.0.10

## [2.1.10](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.9...any-store-v2.1.10) (2025-04-30)

### Bug Fixes

- types ([a762412](https://github.com/dao-xyz/peerbit/commit/a7624121bb0d2af9801ce07f1ce6dd4d372b8018))

## [2.1.9](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.8...any-store-v2.1.9) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.7 to ^2.3.8
    - @peerbit/any-store-opfs bumped from ^1.0.8 to ^1.0.9

## [2.1.8](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.7...any-store-v2.1.8) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.6 to ^2.3.7
    - @peerbit/any-store-opfs bumped from ^1.0.7 to ^1.0.8
    - @peerbit/time bumped from 2.0.8 to 2.1.0

## [2.1.7](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.6...any-store-v2.1.7) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.5 to ^2.3.6
    - @peerbit/any-store-opfs bumped from ^1.0.6 to ^1.0.7

## [2.1.6](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.5...any-store-v2.1.6) (2025-02-25)

### Bug Fixes

- make sure size caches are calcualted in multi-level scenarios ([6dbebf0](https://github.com/dao-xyz/peerbit/commit/6dbebf0cc092663b1c5a367ebbdfe066fbe1861c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store-opfs bumped from ^1.0.5 to ^1.0.6

## [2.1.5](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.4...any-store-v2.1.5) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.4 to ^2.3.5
    - @peerbit/any-store-opfs bumped from ^1.0.4 to ^1.0.5
    - @peerbit/time bumped from 2.0.7 to 2.0.8

## [2.1.4](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.3...any-store-v2.1.4) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.3 to ^2.3.4
    - @peerbit/any-store-opfs bumped from ^1.0.3 to ^1.0.4

## [2.1.3](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.2...any-store-v2.1.3) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.2 to ^2.3.3
    - @peerbit/any-store-opfs bumped from ^1.0.2 to ^1.0.3

## [2.1.2](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.1...any-store-v2.1.2) (2024-10-11)

### Bug Fixes

- update uuid ([5f7f16b](https://github.com/dao-xyz/peerbit/commit/5f7f16bc9e0c8b769e4d3c7bd1050701f58c1187))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.1 to ^2.3.2
    - @peerbit/any-store-opfs bumped from ^1.0.1 to ^1.0.2

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/any-store-v2.1.0...any-store-v2.1.1) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.3.0 to ^2.3.1
    - @peerbit/any-store-opfs bumped from ^1.0.0 to ^1.0.1

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/any-store-v2.0.2...any-store-v2.1.0) (2024-07-20)

### Features

- add api for determining if persistant ([bc9e218](https://github.com/dao-xyz/peerbit/commit/bc9e218651a086ded8e7eaebaf15f3ce0db176d0))

### Bug Fixes

- disable flaky concurrency test ([5662d3e](https://github.com/dao-xyz/peerbit/commit/5662d3e6a1844f7ecf672d4ddbfdad71c4a61759))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- rm debug parameter ([3135994](https://github.com/dao-xyz/peerbit/commit/3135994abc4ce7256671b9e91457ddacd4c8fe57))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.2.0 to ^2.3.0
    - @peerbit/logger bumped from 1.0.2 to 1.0.3
    - @peerbit/any-store-opfs bumped from ^2.0.2 to ^1.0.0
    - @peerbit/any-store-interface bumped from ^2.0.2 to ^1.0.0
    - @peerbit/time bumped from 2.0.6 to 2.0.7

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/any-store-v2.0.0...any-store-v2.0.1) (2024-02-02)

### Bug Fixes

- prevent vite optimizeDeps from optimizing worker path ([1630244](https://github.com/dao-xyz/peerbit/commit/1630244a4aa45a3582d5c5ddb146ed8766abcd44))

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.15...any-store-v2.0.0) (2024-02-02)

### ⚠ BREAKING CHANGES

- This will make AnyStore in the browser only work with Vite builds as default

### Bug Fixes

- import worker url with vite url format ([8770b91](https://github.com/dao-xyz/peerbit/commit/8770b91b66a3023400dfed57bc3f87e602403966))

## [1.0.15](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.14...any-store-v1.0.15) (2024-02-02)

### Bug Fixes

- set sizeCache to 0 before initialization ([38dd8d2](https://github.com/dao-xyz/peerbit/commit/38dd8d2884e5bf17d53aae5530963d73374c9790))

## [1.0.14](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.13...any-store-v1.0.14) (2024-02-02)

### Bug Fixes

- cache size calculations ([39b4a4e](https://github.com/dao-xyz/peerbit/commit/39b4a4e15c1d2352c8ef8fd9597a3e4de5d3f761))

## [1.0.12](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.11...any-store-v1.0.12) (2024-01-24)

### Bug Fixes

- create a webworker for each OPFSStore directory ([1b9c17a](https://github.com/dao-xyz/peerbit/commit/1b9c17ae52299c73d1935203e0860024858ede08))

## [1.0.11](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.10...any-store-v1.0.11) (2024-01-23)

### Bug Fixes

- opfs open in a non-root directory ([bb5570b](https://github.com/dao-xyz/peerbit/commit/bb5570be627b0cd1635006bd62b339bfe26d7edd))

## [1.0.8](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.7...any-store-v1.0.8) (2024-01-16)

### Bug Fixes

- move movering average tracker to time package ([0376928](https://github.com/dao-xyz/peerbit/commit/0376928b6929e97366e993ca3e927348d804ae32))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.3 to ^2.1.4
    - @peerbit/time bumped from 2.0.3 to 2.0.4

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.5...any-store-v1.0.6) (2024-01-12)

### Bug Fixes

- don't reuse existing vite server ([7cbb34e](https://github.com/dao-xyz/peerbit/commit/7cbb34eb099fb5f34233ce3fbb99f32acf2e47bb))
- exclude any-store from optimizeDeps ([a14751e](https://github.com/dao-xyz/peerbit/commit/a14751e6e8ede7a96537ca353af6be416958029a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.1 to ^2.1.2
    - @peerbit/time bumped from 2.0.1 to 2.0.2

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.4...any-store-v1.0.5) (2024-01-08)

### Bug Fixes

- OPFS disable createWritable ([a6d2a00](https://github.com/dao-xyz/peerbit/commit/a6d2a009165943d844aa11fe07bb90b3ab2fe5bc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.1.0 to ^2.1.1
    - @peerbit/time bumped from 2.0.0 to 2.0.1

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.3...any-store-v1.0.4) (2024-01-03)

### Bug Fixes

- make OPFS worker compatible with Safari ([8b11a44](https://github.com/dao-xyz/peerbit/commit/8b11a44f29e61f429ccea5928b1aad1d909b6f11))
- OPFS use createWritable when available ([c18a930](https://github.com/dao-xyz/peerbit/commit/c18a930bb58886c1c8e3d1b0fad4dcc593fe7339))

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.2...any-store-v1.0.3) (2024-01-02)

### Bug Fixes

- OPFS allow concurrent put ([e833b02](https://github.com/dao-xyz/peerbit/commit/e833b02e129c8f74981877ec764743452ff2c37e))

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.1...any-store-v1.0.2) (2024-01-01)

### Bug Fixes

- correctly espace illegal filename characters for OPFS ([5592761](https://github.com/dao-xyz/peerbit/commit/5592761d7b33b824655fd5a0b6deaae88eb11ccd))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^2.0.0 to ^2.1.0

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/any-store-v1.0.0...any-store-v1.0.1) (2023-12-31)

### Bug Fixes

- add wildcard dependency on test lib ([17ee002](https://github.com/dao-xyz/peerbit/commit/17ee002b7417e45a7c45dba280d02d07e5a14c27))
- remove keychain dep ([73f622f](https://github.com/dao-xyz/peerbit/commit/73f622f9a766bb562eb427cce5fc6c6c10e47bce))

## 1.0.0 (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- get store size function ([87931ca](https://github.com/dao-xyz/peerbit/commit/87931ca9d20f2316426c01ee83d8ef4dd21197c1))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- 'lazy-level' to 'any-store' ([ef97f4d](https://github.com/dao-xyz/peerbit/commit/ef97f4d0f9f4c6c0684126938983d030ef04d1a0))
- update imports ([94e4f93](https://github.com/dao-xyz/peerbit/commit/94e4f93449a15e76b8d03a6459a7304ab4257ec4))
- update vite ([371bb8b](https://github.com/dao-xyz/peerbit/commit/371bb8b089873df36ff9e591b67046a7e8dab6ea))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from ^1.0.10 to ^2.0.0
    - @peerbit/logger bumped from 1.0.1 to 1.0.2
    - @peerbit/time bumped from 1.0.4 to 2.0.0
