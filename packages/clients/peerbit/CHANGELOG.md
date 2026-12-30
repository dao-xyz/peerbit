# Changelog

## 5.4.17

### Patch Changes

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`01306eb`](https://github.com/dao-xyz/peerbit/commit/01306eb9bf77e371eaad47ace34b28a5f866f0c6), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f), [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`c4aec88`](https://github.com/dao-xyz/peerbit/commit/c4aec88f7f59e94540b001efcab45d1f46aca527), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555), [`d4b12d0`](https://github.com/dao-xyz/peerbit/commit/d4b12d0cd045973063236360f645de9d03599b8f), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74), [`7fdd363`](https://github.com/dao-xyz/peerbit/commit/7fdd36356d42957b60d1d1a27d4fa31cfe559b1e), [`1121f51`](https://github.com/dao-xyz/peerbit/commit/1121f51c8310995e14fd5502cd3d9b845f2823b3), [`bbe75c6`](https://github.com/dao-xyz/peerbit/commit/bbe75c63fc0dde267b223e153d93b9b755a2805e), [`497a414`](https://github.com/dao-xyz/peerbit/commit/497a414ac79b2cc71b0e0b2203aa64bdb3d8e20e), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74), [`7e5463d`](https://github.com/dao-xyz/peerbit/commit/7e5463d4377a218b40de69a869e7000c15563d0f)]:
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/indexer-simple@2.0.0
  - @peerbit/indexer-sqlite3@4.0.0
  - @peerbit/blocks@4.3.9
  - @peerbit/any-store@2.2.22
  - @peerbit/program@6.0.74
  - @peerbit/pubsub@5.4.18
  - @peerbit/stream@5.2.8
  - @peerbit/keychain@1.2.22

## 5.4.16

### Patch Changes

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/any-store@2.2.21
  - @peerbit/blocks@4.3.8
  - @peerbit/keychain@1.2.21
  - @peerbit/program@6.0.73

## 5.4.15

### Patch Changes

- Updated dependencies [[`08adbc1`](https://github.com/dao-xyz/peerbit/commit/08adbc1bb97d5736d6e879c2ed7eb89fde26a080)]:
  - @peerbit/indexer-sqlite3@3.0.26

## 5.4.14

### Patch Changes

- [#1548](https://github.com/dao-xyz/peerbit/pull/1548) [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Writes no longer wait for best-effort provider announcements. `put`, `putMany`, `putKnown` and `putKnownMany` (and so `SharedLog.append` and document puts) resolve once the blocks are stored locally, so a peer whose only bootstrap never answers no longer waits up to the 2-second bootstrap dial budget on every write. `onPut`/`onPutMany` now run afterwards as bounded background work, and `stop()` discards waiting CIDs and aborts running hooks through a `signal` passed as their new optional second argument. Closing a peer or a log therefore no longer waits for an unanswered provider dial or a congested control send, but a writer that stops right after writing may announce nothing.

  `RemoteBlocks` and `DirectBlock` (in a peerbit client, `peer.services.blocks`) add `waitForStoredNotifications()`, which waits for the announcements of earlier writes; call it before `stop()` when they matter. Constructing either with `awaitPutHooks: true` keeps the previous behaviour of awaiting the hooks inside each write; `Peerbit.create()` does not offer that option. SharedLog and document stores expose neither yet: a SharedLog's block store is `sharedLog.log.blocks`, typed as `Blocks`.

  Duplicate CIDs coalesce, and a write's new CIDs are queued together while fewer than 4096 CIDs wait, so one large write is announced in full. When a write arrives while 4096 or more CIDs wait, its new CIDs are not announced (any that were already waiting still are) and are counted as `dropped` in `getStoredNotificationTelemetry()`. The first overflow of each store generation is logged in the `peerbit:transport:blocks:stored-notifications:warn` scope, and each later overflow once at debug.

  Unless `awaitPutHooks` is set, stores with an `onPutMany` hook, such as the peerbit client's block service and SharedLog block stores, now run one announcement at a time: blocks stored while one runs are announced together by the next call, and an announcement that waits on a congested tracker holds back the rest until it settles or the store stops. `onPutMany` also receives `batch`: true when its CIDs include a write of several blocks, false when they come only from writes of one block each (writes that queued behind a running announcement, or a lone write when `onPutMany` is the only hook). A SharedLog starts its log-wide provider lease only for batches, so whether a writer that does not replicate advertises the whole log no longer depends on whether its single appends happened to queue together. A native document batch is announced as one write.

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`20c3a4d`](https://github.com/dao-xyz/peerbit/commit/20c3a4d4a626534251e8d248442b797e4a631a2f), [`48b0bf1`](https://github.com/dao-xyz/peerbit/commit/48b0bf11d426d99c507fd928c780d173dca8a02a)]:
  - @peerbit/blocks@4.3.7
  - @peerbit/pubsub@5.4.17
  - @peerbit/indexer-sqlite3@3.0.25
  - @peerbit/program@6.0.72

## 5.4.13

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/build-assets@1.1.1
  - @peerbit/time@3.0.2
  - @peerbit/program@6.0.71
  - @peerbit/blocks@4.3.6
  - @peerbit/pubsub@5.4.16
  - @peerbit/any-store@2.2.20
  - @peerbit/any-store-opfs@1.1.18
  - @peerbit/stream@5.2.7
  - @peerbit/indexer-sqlite3@3.0.24
  - @peerbit/keychain@1.2.20
  - @peerbit/indexer-simple@1.3.2

## 5.4.12

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`27cdf2f`](https://github.com/dao-xyz/peerbit/commit/27cdf2f61d1e1ac8d5c501f293237a2a7fb0dba0), [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa), [`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`3e54d21`](https://github.com/dao-xyz/peerbit/commit/3e54d211601c402724064f13417a26423d450f14), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`abd53f2`](https://github.com/dao-xyz/peerbit/commit/abd53f2f09ae4cf4fe7fea57760edd17fff13ad7), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9)]:
  - @peerbit/indexer-simple@1.3.2
  - @peerbit/indexer-sqlite3@3.0.23
  - @peerbit/program@6.0.70
  - @peerbit/pubsub@5.4.15
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - @peerbit/keychain@1.2.19
  - @peerbit/logger@2.0.4
  - @peerbit/stream@5.2.6
  - @peerbit/stream-interface@6.0.18
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/any-store-opfs@1.1.17
  - @peerbit/any-store@2.2.19

## 5.4.11

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221), [`d666bc6`](https://github.com/dao-xyz/peerbit/commit/d666bc6de100c49333323d5a7981a77affcc4d32), [`04d6450`](https://github.com/dao-xyz/peerbit/commit/04d6450c01ecaef4c23c5a299d7e4feb6d2eaf58), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/keychain@1.2.18
  - @peerbit/logger@2.0.3
  - @peerbit/program@6.0.69
  - @peerbit/stream@5.2.5
  - @peerbit/stream-interface@6.0.17
  - @peerbit/any-store-opfs@1.1.16
  - @peerbit/indexer-interface@3.1.1
  - @peerbit/indexer-sqlite3@3.0.22
  - @peerbit/indexer-simple@1.3.1
  - @peerbit/any-store@2.2.18

## 5.4.10

### Patch Changes

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359)]:
  - @peerbit/pubsub@5.4.13
  - @peerbit/program@6.0.68

## 5.4.9

### Patch Changes

- Updated dependencies [[`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/pubsub@5.4.12
  - @peerbit/program@6.0.67

## 5.4.8

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11
  - @peerbit/program@6.0.66

## 5.4.7

### Patch Changes

- Updated dependencies [[`9e23a57`](https://github.com/dao-xyz/peerbit/commit/9e23a570147e7efaafba19d998c05a6a101dd1be), [`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/stream@5.2.4
  - @peerbit/pubsub@5.4.10
  - @peerbit/program@6.0.65
  - @peerbit/blocks@4.3.3

## 5.4.6

### Patch Changes

- Updated dependencies [[`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/pubsub@5.4.9
  - @peerbit/program@6.0.64

## 5.4.5

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0
  - @peerbit/indexer-simple@1.3.0
  - @peerbit/program@6.0.63
  - @peerbit/indexer-sqlite3@3.0.21

## 5.4.4

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8
  - @peerbit/program@6.0.62

## 5.4.3

### Patch Changes

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/pubsub@5.4.7
  - @peerbit/stream@5.2.3
  - @peerbit/program@6.0.61
  - @peerbit/blocks@4.3.2

## 5.4.2

### Patch Changes

- Updated dependencies [[`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b), [`284f5c0`](https://github.com/dao-xyz/peerbit/commit/284f5c026574983dea2f7a041b96b9f14fd45251)]:
  - @peerbit/stream@5.2.2
  - @peerbit/pubsub@5.4.6
  - @peerbit/program@6.0.60
  - @peerbit/blocks@4.3.1

## 5.4.1

## 5.4.0

### Minor Changes

- [#1416](https://github.com/dao-xyz/peerbit/pull/1416) [`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an opt-in, crash-safe scoped-reference namespace for physical block
  reclamation on Peerbit's built-in persistent Node store. Managed blocks remain
  isolated from legacy raw blocks, unsupported stores fail closed, and public
  health and limit metadata let callers verify the capability before use.

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks@4.3.0
  - @peerbit/program@6.0.59

## 5.3.38

### Patch Changes

- [#1405](https://github.com/dao-xyz/peerbit/pull/1405) [`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose immutable local block-store ownership and reclamation metadata through
  `peer.services.blocks`. Built-in stores identify their node-wide block-service
  reference domain, while custom stores fail closed as unknown unless their
  caller supplies an explicit truthful declaration.
- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015), [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b)]:
  - @peerbit/blocks@4.2.16
  - @peerbit/pubsub@5.4.5
  - @peerbit/program@6.0.58

## 5.3.37

### Patch Changes

- Updated dependencies [[`7e50719`](https://github.com/dao-xyz/peerbit/commit/7e50719f87b39ca10bb6fc6e66f1f0e68ff52c5e)]:
  - @peerbit/indexer-sqlite3@3.0.20

## 5.3.36

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store@2.2.17
  - @peerbit/program@6.0.57
  - @peerbit/blocks@4.2.15
  - @peerbit/pubsub@5.4.4
  - @peerbit/any-store-opfs@1.1.15
  - @peerbit/keychain@1.2.17

## 5.3.35

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/any-store@2.2.16
  - @peerbit/indexer-interface@3.0.13
  - @peerbit/indexer-sqlite3@3.0.19
  - @peerbit/blocks@4.2.14
  - @peerbit/pubsub@5.4.3
  - @peerbit/program@6.0.56
  - @peerbit/any-store-opfs@1.1.14
  - @peerbit/keychain@1.2.16
  - @peerbit/indexer-simple@1.2.17

## 5.3.34

### Patch Changes

- [#1345](https://github.com/dao-xyz/peerbit/pull/1345) [`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Widen forced block-provider refreshes past attempted stale hints and prioritize newly discovered candidates in the bounded request set.

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13
  - @peerbit/program@6.0.55

## 5.3.33

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12
  - @peerbit/indexer-sqlite3@3.0.18
  - @peerbit/program@6.0.54
  - @peerbit/indexer-simple@1.2.16

## 5.3.32

### Patch Changes

- Updated dependencies [[`b53f77c`](https://github.com/dao-xyz/peerbit/commit/b53f77cca577b17d19f3e67cc1610c7fa6c69a9f)]:
  - @peerbit/indexer-sqlite3@3.0.17

## 5.3.31

### Patch Changes

- [#1330](https://github.com/dao-xyz/peerbit/pull/1330) [`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prioritize freshly resolved and currently reachable block providers ahead of stale cached or historical replication candidates.

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - @peerbit/blocks@4.2.12
  - @peerbit/program@6.0.53

## 5.3.30

## 5.3.29

## 5.3.28

## 5.3.27

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11
  - @peerbit/indexer-simple@1.2.15
  - @peerbit/program@6.0.52
  - @peerbit/indexer-sqlite3@3.0.16

## 5.3.26

## 5.3.25

### Patch Changes

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51

## 5.3.24

### Patch Changes

- [#1263](https://github.com/dao-xyz/peerbit/pull/1263) [`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Refresh the libp2p stack to a single deduplicated resolution.

  The lockfile held every libp2p package at the floor of its own caret range, so
  `@libp2p/interface` sat at 3.1.1 while the current stack is on 3.2.5. Updating
  the family in one resolution moves `libp2p` to 3.3.8, `@libp2p/webrtc` to
  6.0.29, and `@libp2p/interface` to a single 3.2.5 copy, which removes the
  duplicate branded `Transport` type that made an isolated webrtc bump fail.

  `uint8arraylist` and `it-length-prefixed` move to their v3/v11 lines to match,
  and the `node-datachannel` override is dropped: webrtc 6.0.29 requires a
  prebuilt `^0.32.3` on its own, so the workspace now resolves what a consumer of
  the published manifests already resolved.

  No source or public API changes.

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/blocks@4.2.11
  - @peerbit/crypto@3.1.6
  - @peerbit/keychain@1.2.15
  - @peerbit/logger@2.0.2
  - @peerbit/program@6.0.50
  - @peerbit/pubsub@5.4.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/stream@5.2.1
  - @peerbit/any-store@2.2.15
  - @peerbit/any-store-opfs@1.1.13
  - @peerbit/indexer-interface@3.0.10
  - @peerbit/indexer-sqlite3@3.0.15
  - @peerbit/indexer-simple@1.2.14

## 5.3.23

### Patch Changes

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub@5.4.1
  - @peerbit/program@6.0.49

## 5.3.22

### Patch Changes

- Updated dependencies [[`be89e5f`](https://github.com/dao-xyz/peerbit/commit/be89e5f0b00d19b5ac495aec7fc3442273110b0e)]:
  - @peerbit/indexer-sqlite3@3.0.14

## 5.3.21

### Patch Changes

- Updated dependencies [[`4f1d192`](https://github.com/dao-xyz/peerbit/commit/4f1d1924c37d2f2a179576df1af24c606d06f176)]:
  - @peerbit/indexer-sqlite3@3.0.13

## 5.3.20

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/blocks@4.2.10
  - @peerbit/pubsub@5.4.0
  - @peerbit/stream@5.2.0
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-sqlite3@3.0.12
  - @peerbit/program@6.0.48
  - @peerbit/stream-interface@6.0.15
  - @peerbit/any-store@2.2.14
  - @peerbit/any-store-opfs@1.1.12
  - @peerbit/indexer-interface@3.0.9
  - @peerbit/keychain@1.2.14
  - @peerbit/indexer-simple@1.2.13

## 5.3.19

### Patch Changes

- Updated dependencies [[`2a59f05`](https://github.com/dao-xyz/peerbit/commit/2a59f05cfd40b4f9b05d7ef200b256597877cb91)]:
  - @peerbit/stream@5.1.6
  - @peerbit/blocks@4.2.9
  - @peerbit/pubsub@5.3.12
  - @peerbit/program@6.0.47

## 5.3.18

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11
  - @peerbit/program@6.0.46

## 5.3.17

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10
  - @peerbit/program@6.0.45

## 5.3.16

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub@5.3.9
  - @peerbit/program@6.0.44

## 5.3.15

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8
  - @peerbit/program@6.0.43

## 5.3.14

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/stream@5.1.5
  - @peerbit/pubsub@5.3.7
  - @peerbit/program@6.0.42
  - @peerbit/blocks@4.2.8

## 5.3.13

### Patch Changes

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973)]:
  - @peerbit/pubsub@5.3.6
  - @peerbit/program@6.0.41

## 5.3.12

## 5.3.11

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store@2.2.13
  - @peerbit/blocks@4.2.7
  - @peerbit/keychain@1.2.13
  - @peerbit/program@6.0.40
  - @peerbit/pubsub@5.3.5
  - @peerbit/any-store-opfs@1.1.11

## 5.3.10

### Patch Changes

- [#1100](https://github.com/dao-xyz/peerbit/pull/1100) [`82c3e80`](https://github.com/dao-xyz/peerbit/commit/82c3e802b713426f51a1884c370a582fa1b6eba1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Negotiate a Peerbit Yamux profile with a 4 MiB initial stream window between
  updated peers, while retaining standard Yamux fallback for older peers. This
  removes repeated flow-control stalls during concurrent large block responses
  without breaking mixed-version connections.

- [#1099](https://github.com/dao-xyz/peerbit/pull/1099) [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose a validated `pubsubUploadLimitBps` runtime option through `Peerbit.create` and the browser node `PeerProvider`, applying it to root and node pubsub shard channels and as the overridable default for opted-in SharedLog fanout channels.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`8fce4d2`](https://github.com/dao-xyz/peerbit/commit/8fce4d2c4e188590ebde4cc3c88c1005715c6e0f), [`562b6d7`](https://github.com/dao-xyz/peerbit/commit/562b6d7519854249e3a69d139cbc421cc134e356), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/stream@5.1.4
  - @peerbit/pubsub@5.3.4
  - @peerbit/program@6.0.39

## 5.3.9

### Patch Changes

- [#1077](https://github.com/dao-xyz/peerbit/pull/1077) [`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Require Node.js 22 or newer to match the supported runtime dependency graph.

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - @peerbit/stream@5.1.3
  - @peerbit/blocks@4.2.5
  - @peerbit/pubsub@5.3.3
  - @peerbit/program@6.0.38

## 5.3.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/program@6.0.37
  - @peerbit/blocks@4.2.4
  - @peerbit/pubsub@5.3.2
  - @peerbit/stream@5.1.2
  - @peerbit/stream-interface@6.0.13
  - @peerbit/any-store@2.2.12
  - @peerbit/any-store-opfs@1.1.10
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/indexer-sqlite3@3.0.11
  - @peerbit/keychain@1.2.12
  - @peerbit/indexer-simple@1.2.12

## 5.3.7

### Patch Changes

- [#1048](https://github.com/dao-xyz/peerbit/pull/1048) [`019cc7a`](https://github.com/dao-xyz/peerbit/commit/019cc7a270e51c4aaf83ac23bcad7e169f78e0b6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Validate public bootstrap lists and fall back to the canonical repository source when the custom discovery endpoint is unavailable.

- [#1053](https://github.com/dao-xyz/peerbit/pull/1053) [`c57de9d`](https://github.com/dao-xyz/peerbit/commit/c57de9d4fbf5045f7a3ccbf9855ef34d6485a71a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in automatic bootstrap recovery with single-flight attempts, bounded
  exponential backoff and jitter, browser online wakeups, refreshed default
  bootstrap discovery, and lifecycle-safe teardown. Recovery remains disabled by
  default so creating a client does not introduce unexpected network activity.

- [#1067](https://github.com/dao-xyz/peerbit/pull/1067) [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Make program graph open, close, drop, and handler stop race-safe and retryable
  after partial failures; preserve parent/child ownership through rollback; fence
  concurrent initialization and teardown; and retain cleanup ownership until all
  terminal work completes. Lifecycle `onClose` and `onDrop` callbacks now run after
  base child teardown and the closed-state transition, are awaited, and retry when
  they reject; subclass cleanup performed after awaiting `super.close()` or
  `super.drop()` can still follow those callbacks. Immediate reentry into the
  owning handler stop or current terminal method now rejects, while synchronous
  delegation to a captured pre-replacement wrapper is unwrapped safely only for the
  same operation and owner. Cross-operation, changed-owner, and after-yield stale
  wrapper cycles reject before mutation. Parent teardown also restores missing
  inverse ownership edges and recognizes only validated stale-edge repair as
  progress. After lifecycle code has yielded, it must schedule stop or terminal
  work from its external owner rather than await its own teardown. SharedLog, RPC,
  and StringIndex now preserve their resources for non-terminal owner releases and
  invalid owners. RPC also becomes network-inert after a committed base close or
  drop error and checkpoints subscription and listener cleanup for exact retry.
  Interrupted native persistence drops can now resume their durable tombstone on
  the same adapter generation. A markerless failed drop keeps ordinary native
  persistence work fenced while still permitting destructive retry, and close
  retries resume the first incomplete flush/store-close stage without flushing a
  generation already admitted for drop.
- Updated dependencies [[`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`7f0805a`](https://github.com/dao-xyz/peerbit/commit/7f0805a523ddaa3bea7f0a11d4abb47e391997e9), [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - @peerbit/pubsub@5.3.1
  - @peerbit/stream@5.1.1
  - @peerbit/program@6.0.36
  - @peerbit/blocks@4.2.3
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/indexer-simple@1.2.11
  - @peerbit/indexer-sqlite3@3.0.10
  - @peerbit/any-store@2.2.11
  - @peerbit/any-store-opfs@1.1.9
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/keychain@1.2.11
  - @peerbit/stream-interface@6.0.12

## 5.3.6

### Patch Changes

- Updated dependencies [[`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/blocks@4.2.2
  - @peerbit/indexer-sqlite3@3.0.9
  - @peerbit/indexer-interface@3.0.6
  - @peerbit/program@6.0.35
  - @peerbit/indexer-simple@1.2.10

## 5.3.5

### Patch Changes

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4), [`c917835`](https://github.com/dao-xyz/peerbit/commit/c9178355cef55c3af983f8bf3b8abe11cf8af4e0)]:
  - @peerbit/program@6.0.34
  - @peerbit/indexer-simple@1.2.9

## 5.3.4

## 5.3.3

### Patch Changes

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1
  - @peerbit/program@6.0.33

## 5.3.2

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.0

## 5.3.1

## 5.3.0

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

- [#988](https://github.com/dao-xyz/peerbit/pull/988) [`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Native network plane: Rust/WASM-backed stream, pubsub, and block-exchange path.

  Adds an optional native execution path that offloads the hot network code
  paths (direct-stream routing, fanout-tree/topic control, block exchange, and
  fused send/receive) to a Rust/WASM backbone while keeping the existing
  JavaScript implementations as the default. The native path is opt-in and
  defaults off; with it disabled every flag-off TS path, wire format, protocol
  id, and observable behavior is byte- and semantics-identical, so JS-path and
  native-path nodes remain interoperable.

  New package:
  - `@peerbit/network-rust` — Rust/WASM network backbone (`peerbit_wire` crate):
    native direct-stream, fanout-tree, topic-control, and block-exchange kernels
    with their TS bindings, consumed via the new `rustCore` option on the
    transport packages.

  Additive public API on existing packages:
  - `@peerbit/native-backbone` — new `NativeBackboneWireSyncSession` receive-fusion
    session plus wire-sync counter/meta types and native raw-receive / sync-send
    wire helpers.
  - `@peerbit/shared-log` — new fused send/receive path and sync capability
    handshake: exported `SyncCapabilitiesMessage` and `RawExchangeHeadsMessage`,
    a `SharedLogNativeDefaults` type, and additive `nativeBackbone` / `nativeGraph`
    / raw-exchange `sync` options. Also routes `onChange` dispatch through the
    fused receive path.
  - `@peerbit/pubsub` — rust-core `TopicControlPlane` and `FanoutTree` via a new
    `FanoutWireCodec` seam (`fanoutWire` / `fanoutParentUpgrade` exports); the
    native directory adoption and `subscribeShouldReplace` route through the
    native core when `rustCore` is enabled.
  - `@peerbit/stream` — new `rustCore` option and exported `RustCoreStream` /
    `PushableLanes` types, plus public `routes` and `wireCounters` surface for the
    native lane scheduler and out-of-band envelope verification.
  - `@peerbit/blocks` — `DirectBlock` gains an optional `rustCore` option and a
    `getBlockResponsePayload` hook so block exchange can run through the native
    core.
  - `@peerbit/rpc` — new optional `resolveRequest` hook that lets a caller supply
    a pre-resolved request (used by the native path), falling back to decode when
    it is absent or throws.
  - `peerbit` — new `NativeNetworkRuntime` client wiring (`nativeNetwork` option)
    for selecting the native network preset.
  - `@peerbit/log` — new `Entry.prepareMultihashBytesLazy` static that defers
    materializing prepared entry-block bytes, so the native commit path does not
    force stash-backed heads to build block bytes it never reads.
  - `@peerbit/test-utils` — new optional `nativeWire` option on the test session
    `CreateOptions`, threaded into the DirectStream setup for native-path tests.

### Patch Changes

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - @peerbit/blocks@4.2.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/stream@5.1.0
  - @peerbit/program@6.0.32
  - @peerbit/stream-interface@6.0.11
  - @peerbit/any-store@2.2.10
  - @peerbit/any-store-opfs@1.1.8
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/indexer-sqlite3@3.0.8
  - @peerbit/keychain@1.2.10
  - @peerbit/indexer-simple@1.2.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.0-alpha1 to 1.0.1-alpha1
  - devDependencies
    - @peerbit/document bumped from 1.0.0-alpha1 to 1.0.1-alpha1
    - @peerbit/test-utils bumped from 1.0.0-alpha1 to 1.0.1-alpha1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.0 to 1.0.1
    - @peerbit/program bumped from 1.0.0 to 1.0.1
    - @peerbit/pubsub bumped from ^1.0.0 to ^1.0.1
    - @peerbit/blocks bumped from ^1.0.0 to ^1.0.1
    - @peerbit/uint8arrays bumped from 1.0.0 to 2.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.0.3 to ^1.0.4
    - @peerbit/blocks bumped from ^1.0.3 to ^1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.4 to 1.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.2 to 1.0.3
    - @peerbit/program bumped from 2.2.0 to 2.2.1
    - @peerbit/blocks bumped from ^1.0.8 to ^1.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.1.0 to 1.1.1
    - @peerbit/program bumped from 2.2.3 to 2.2.4
    - @peerbit/blocks bumped from ^1.0.11 to ^1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.4 to 2.2.5
    - @peerbit/pubsub bumped from ^1.1.2 to ^1.1.3
    - @peerbit/blocks bumped from ^1.0.12 to ^1.0.13

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.1.3 to ^1.1.4
    - @peerbit/blocks bumped from ^1.0.13 to ^1.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.1.1 to 1.2.0
    - @peerbit/crypto bumped from 1.0.6 to 1.0.7
    - @peerbit/program bumped from 2.2.5 to 2.3.0
    - @peerbit/pubsub bumped from ^1.1.4 to ^1.1.5
    - @peerbit/blocks bumped from ^1.0.14 to ^1.1.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.1.6 to ^1.1.7
    - @peerbit/blocks bumped from ^1.1.1 to ^1.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.1.9 to ^1.1.10
    - @peerbit/blocks bumped from ^1.1.4 to ^1.1.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.1.10 to ^1.1.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.9 to 1.0.10
    - @peerbit/program bumped from 2.3.2 to 2.4.0
    - @peerbit/pubsub bumped from ^1.1.11 to ^1.1.12
    - @peerbit/blocks bumped from ^1.1.5 to ^1.1.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.0 to 2.4.1
    - @peerbit/pubsub bumped from ^1.1.12 to ^1.1.13
    - @peerbit/blocks bumped from ^1.1.6 to ^1.1.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.1 to 2.4.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.0 to ^1.0.1
    - @peerbit/program bumped from 3.0.0 to 3.0.1
    - @peerbit/pubsub bumped from ^2.0.0 to ^2.0.1
    - @peerbit/blocks bumped from ^2.0.0 to ^2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.1 to ^1.0.2
    - @peerbit/crypto bumped from 2.0.0 to 2.1.0
    - @peerbit/program bumped from 3.0.2 to 3.0.3
    - @peerbit/pubsub bumped from ^2.0.1 to ^2.0.2
    - @peerbit/blocks bumped from ^2.0.1 to ^2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.2 to ^1.0.3
    - @peerbit/program bumped from 3.0.3 to 3.0.4
    - @peerbit/blocks bumped from ^2.0.2 to ^2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^2.0.2 to ^2.0.3
    - @peerbit/blocks bumped from ^2.0.3 to ^2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.4 to ^1.0.5
    - @peerbit/crypto bumped from 2.1.0 to 2.1.1
    - @peerbit/program bumped from 3.0.5 to 3.0.6
    - @peerbit/pubsub bumped from ^2.0.4 to ^2.0.5
    - @peerbit/blocks bumped from ^2.0.5 to ^2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^2.0.5 to ^2.0.6
    - @peerbit/blocks bumped from ^2.0.6 to ^2.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.6 to 3.0.7
    - @peerbit/pubsub bumped from ^2.0.6 to ^2.0.7
    - @peerbit/blocks bumped from ^2.0.7 to ^2.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.5 to ^1.0.6
    - @peerbit/crypto bumped from 2.1.1 to 2.1.2
    - @peerbit/program bumped from 3.0.7 to 3.0.8
    - @peerbit/pubsub bumped from ^2.0.7 to ^2.0.8
    - @peerbit/blocks bumped from ^2.0.8 to ^2.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.6 to ^1.0.7
    - @peerbit/crypto bumped from 2.1.2 to 2.1.3
    - @peerbit/program bumped from 3.0.8 to 3.0.9
    - @peerbit/pubsub bumped from ^2.0.8 to ^2.0.9
    - @peerbit/blocks bumped from ^2.0.9 to ^2.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.7 to ^1.0.8
    - @peerbit/crypto bumped from 2.1.3 to 2.1.4
    - @peerbit/program bumped from 3.0.9 to 3.0.10
    - @peerbit/pubsub bumped from ^2.0.9 to ^2.0.10
    - @peerbit/blocks bumped from ^2.0.10 to ^2.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.11 to 3.0.12
    - @peerbit/pubsub bumped from ^2.0.11 to ^2.0.12
    - @peerbit/blocks bumped from ^2.0.12 to ^2.0.13

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.9 to ^1.0.10
    - @peerbit/crypto bumped from 2.1.5 to 2.1.6
    - @peerbit/program bumped from 3.0.12 to 3.0.13
    - @peerbit/pubsub bumped from ^2.0.12 to ^2.0.13
    - @peerbit/blocks bumped from ^2.0.13 to ^2.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^2.0.14 to ^2.0.15
    - @peerbit/blocks bumped from ^2.0.15 to ^2.0.16

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.14 to 3.0.15
    - @peerbit/pubsub bumped from ^2.0.15 to ^2.0.16
    - @peerbit/blocks bumped from ^2.0.16 to ^2.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.10 to ^1.0.11
    - @peerbit/program bumped from 3.0.15 to 3.0.16
    - @peerbit/blocks bumped from ^2.0.17 to ^2.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.11 to ^1.0.12
    - @peerbit/program bumped from 3.0.16 to 3.0.17
    - @peerbit/blocks bumped from ^2.0.18 to ^2.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.18 to 3.0.19
    - @peerbit/pubsub bumped from ^2.0.17 to ^2.0.18
    - @peerbit/blocks bumped from ^2.0.20 to ^2.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^2.0.20 to ^2.0.21
    - @peerbit/blocks bumped from ^2.0.23 to ^2.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.13 to ^1.0.14
    - @peerbit/program bumped from 4.0.1 to 4.0.2
    - @peerbit/pubsub bumped from ^3.0.1 to ^3.0.2
    - @peerbit/blocks bumped from ^2.0.26 to ^2.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.14 to ^1.0.15
    - @peerbit/program bumped from 4.0.2 to 4.0.3
    - @peerbit/pubsub bumped from ^3.0.2 to ^3.0.3
    - @peerbit/blocks bumped from ^2.0.27 to ^2.0.28

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.15 to ^2.0.0
    - @peerbit/program bumped from 4.0.3 to 4.0.4
    - @peerbit/blocks bumped from ^2.0.28 to ^2.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.0 to ^2.0.1
    - @peerbit/program bumped from 4.0.4 to 4.0.5
    - @peerbit/blocks bumped from ^2.0.29 to ^2.0.30

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.1 to ^2.0.2
    - @peerbit/crypto bumped from 2.1.7 to 2.2.0
    - @peerbit/program bumped from 4.0.6 to 4.0.7
    - @peerbit/pubsub bumped from ^3.0.4 to ^3.0.5
    - @peerbit/blocks bumped from ^2.0.31 to ^2.0.32

## [5.2.20](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.19...peerbit-v5.2.20) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.31

## [5.2.19](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.18...peerbit-v5.2.19) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/indexer-simple bumped to 1.2.7
    - @peerbit/indexer-sqlite3 bumped to 3.0.7
    - @peerbit/program bumped to 6.0.30
    - @peerbit/pubsub bumped to 5.2.11
    - @peerbit/stream-interface bumped to 6.0.10

## [5.2.18](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.17...peerbit-v5.2.18) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
    - @peerbit/program bumped to 6.0.29
    - @peerbit/pubsub bumped to 5.2.10

## [5.2.17](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.16...peerbit-v5.2.17) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
    - @peerbit/program bumped to 6.0.28
    - @peerbit/pubsub bumped to 5.2.9

## [5.2.16](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.15...peerbit-v5.2.16) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
    - @peerbit/program bumped to 6.0.27
    - @peerbit/pubsub bumped to 5.2.8

## [5.2.15](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.14...peerbit-v5.2.15) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
    - @peerbit/program bumped to 6.0.26
    - @peerbit/pubsub bumped to 5.2.7

## [5.2.14](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.13...peerbit-v5.2.14) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/program bumped to 6.0.25
    - @peerbit/pubsub bumped to 5.2.6
    - @peerbit/stream-interface bumped to 6.0.9

## [5.2.13](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.12...peerbit-v5.2.13) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.24
    - @peerbit/pubsub bumped to 5.2.5

## [5.2.12](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.11...peerbit-v5.2.12) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.23
    - @peerbit/pubsub bumped to 5.2.4

## [5.2.11](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.10...peerbit-v5.2.11) (2026-04-30)

### Bug Fixes

- **stream:** materialize list-like message payloads ([#749](https://github.com/dao-xyz/peerbit/issues/749)) ([2464485](https://github.com/dao-xyz/peerbit/commit/246448591b7437c4597ae712cdce0eb00eff20dc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/program bumped to 6.0.22
    - @peerbit/pubsub bumped to 5.2.3
    - @peerbit/stream-interface bumped to 6.0.8

## [5.2.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.9...peerbit-v5.2.10) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.21
    - @peerbit/pubsub bumped to 5.2.2

## [5.2.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.8...peerbit-v5.2.9) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/program bumped to 6.0.20
    - @peerbit/pubsub bumped to 5.2.1

## [5.2.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.7...peerbit-v5.2.8) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1
    - @peerbit/program bumped to 6.0.19

## [5.2.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.6...peerbit-v5.2.7) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
    - @peerbit/program bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.2.0

## [5.2.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.5...peerbit-v5.2.6) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.6

## [5.2.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.4...peerbit-v5.2.5) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.9
    - @peerbit/any-store-opfs bumped to 1.1.7
    - @peerbit/blocks bumped to 4.0.11
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/indexer-simple bumped to 1.2.6
    - @peerbit/indexer-sqlite3 bumped to 3.0.6
    - @peerbit/keychain bumped to 1.2.9
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/program bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.5
    - @peerbit/stream-interface bumped to 6.0.7

## [5.2.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.3...peerbit-v5.2.4) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.15
    - @peerbit/pubsub bumped to 5.1.4

## [5.2.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.2...peerbit-v5.2.3) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.14
    - @peerbit/pubsub bumped to 5.1.3

## [5.2.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.1...peerbit-v5.2.2) (2026-03-27)

### Bug Fixes

- anchor aegir root lookup to config path ([708a7bc](https://github.com/dao-xyz/peerbit/commit/708a7bc9ba5c2d3ce3830ce1c52382bb5f3a9239))
- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))
- support file and directory git roots in aegir ([20b8404](https://github.com/dao-xyz/peerbit/commit/20b84044710a92633d14df4c2e6bb13b1a11a7f8))
- support git worktrees in aegir configs ([6e184da](https://github.com/dao-xyz/peerbit/commit/6e184da2528df6bbf216fc688176ea91a47c761a))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.8
    - @peerbit/keychain bumped to 1.2.8
    - @peerbit/indexer-sqlite3 bumped to 3.0.5
    - @peerbit/program bumped to 6.0.13
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/pubsub bumped to 5.1.2

## [5.2.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.2.0...peerbit-v5.2.1) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.12
    - @peerbit/blocks bumped to 4.0.9
    - @peerbit/pubsub bumped to 5.1.1

## [5.2.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.1.2...peerbit-v5.2.0) (2026-03-18)

### Features

- **pubsub:** resolve shard roots through dialed peers ([#683](https://github.com/dao-xyz/peerbit/issues/683)) ([881a0a3](https://github.com/dao-xyz/peerbit/commit/881a0a312b3b5b29f0226f154176c58e8152169f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 3.0.4
    - @peerbit/program bumped to 6.0.11
    - @peerbit/pubsub bumped to 5.1.0

## [5.1.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.1.1...peerbit-v5.1.2) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.10
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/pubsub bumped to 5.0.8
    - @peerbit/stream-interface bumped to 6.0.6

## [5.1.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.1.0...peerbit-v5.1.1) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.7
    - @peerbit/any-store-opfs bumped to 1.1.6
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/keychain bumped to 1.2.7
    - @peerbit/indexer-simple bumped to 1.2.5
    - @peerbit/indexer-sqlite3 bumped to 3.0.3
    - @peerbit/program bumped to 6.0.9
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/pubsub bumped to 5.0.7
    - @peerbit/stream-interface bumped to 6.0.5

## [5.1.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.11...peerbit-v5.1.0) (2026-03-16)

### Features

- **react:** surface partial bootstrap failures as warnings ([46378d3](https://github.com/dao-xyz/peerbit/commit/46378d3a888fdfcbdc091e95d18604ed0816dbd8))

### Bug Fixes

- **ci:** remap coverage per file ([170de3e](https://github.com/dao-xyz/peerbit/commit/170de3ead1dae51ee9b7b1d938edd27638dea554))
- **react:** require bootstrap peer before suppressing errors ([094f550](https://github.com/dao-xyz/peerbit/commit/094f5500b13f3670329cd9f6be205e0bccce21bf))
- **react:** suppress stale bootstrap failures ([3aab097](https://github.com/dao-xyz/peerbit/commit/3aab097ee956b1ddb219f26a47b1b734a988df2c))

### Refactors

- **bootstrap:** parse peer ids with multiaddr components ([83426b5](https://github.com/dao-xyz/peerbit/commit/83426b5f2d1a77e25094b0889a2c1e5e2486c49f))
- **bootstrap:** trim warning failure payload ([dd01fb3](https://github.com/dao-xyz/peerbit/commit/dd01fb34adc138dd598370d4ce1b7819d62b269b))

## [5.0.11](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.10...peerbit-v5.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.8
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/pubsub bumped to 5.0.6
    - @peerbit/stream-interface bumped to 6.0.4

## [5.0.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.9...peerbit-v5.0.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.6
    - @peerbit/any-store-opfs bumped to 1.1.5
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/keychain bumped to 1.2.6
    - @peerbit/indexer-simple bumped to 1.2.4
    - @peerbit/indexer-sqlite3 bumped to 3.0.2
    - @peerbit/program bumped to 6.0.7
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/pubsub bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.3

## [5.0.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.8...peerbit-v5.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.6
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/pubsub bumped to 5.0.4
    - @peerbit/stream-interface bumped to 6.0.2

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.7...peerbit-v5.0.8) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 3.0.1

## [5.0.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.6...peerbit-v5.0.7) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.5
    - @peerbit/pubsub bumped to 5.0.3

## [5.0.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.5...peerbit-v5.0.6) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.4
    - @peerbit/blocks bumped to 4.0.3

## [5.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.4...peerbit-v5.0.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.3
    - @peerbit/blocks bumped to 4.0.2

## [5.0.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.3...peerbit-v5.0.4) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.2
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/pubsub bumped to 5.0.2
    - @peerbit/stream-interface bumped to 6.0.1

## [5.0.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.2...peerbit-v5.0.3) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.1
    - @peerbit/pubsub bumped to 5.0.1

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.1...peerbit-v5.0.2) (2026-03-05)

### Bug Fixes

- **peerbit:** make bootstrap dial connection-only ([bba7de4](https://github.com/dao-xyz/peerbit/commit/bba7de4bd93f3a5d184c0636db2ea91660f999e1))

## [5.0.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v5.0.0...peerbit-v5.0.1) (2026-03-04)

### Bug Fixes

- **peerbit:** default bootstrap resolver to v5 list ([c28cd68](https://github.com/dao-xyz/peerbit/commit/c28cd682bf445ba74997fb26700bc16e0f111863))
- **peerbit:** default bootstrap to v5 list and lock with tests ([b712c6b](https://github.com/dao-xyz/peerbit/commit/b712c6b6527f9d3c21ddca0cb3a7a90e3d906011))

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.19...peerbit-v5.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))
- **peerbit:** define dial readiness semantics for fanout ([#613](https://github.com/dao-xyz/peerbit/issues/613)) ([c485a73](https://github.com/dao-xyz/peerbit/commit/c485a737fd037ee4c12ba99f1d47560c5993da70))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.5
    - @peerbit/any-store-opfs bumped to 1.1.4
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/time bumped to 3.0.0
    - @peerbit/keychain bumped to 1.2.5
    - @peerbit/indexer-simple bumped to 1.2.3
    - @peerbit/indexer-sqlite3 bumped to 3.0.0
    - @peerbit/program bumped to 6.0.0
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/pubsub bumped to 5.0.0
    - @peerbit/stream-interface bumped to 6.0.0

## [4.4.19](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.18...peerbit-v4.4.19) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.6.3

## [4.4.18](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.17...peerbit-v4.4.18) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.6.2
    - @peerbit/blocks bumped to 3.1.8

## [4.4.17](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.16...peerbit-v4.4.17) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.1.2

## [4.4.16](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.15...peerbit-v4.4.16) (2026-01-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.1.1
    - @peerbit/program bumped to 5.6.1
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/pubsub bumped to 4.1.4
    - @peerbit/stream-interface bumped to 5.4.0

## [4.4.15](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.14...peerbit-v4.4.15) (2026-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.1.0
    - @peerbit/program bumped to 5.6.0

## [4.4.14](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.13...peerbit-v4.4.14) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.5.2
    - @peerbit/blocks bumped to 3.1.6
    - @peerbit/pubsub bumped to 4.1.3

## [4.4.13](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.12...peerbit-v4.4.13) (2026-01-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.0.2

## [4.4.12](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.11...peerbit-v4.4.12) (2025-12-30)

### Bug Fixes

- force libsodium 0.7.15 tmp ([663c997](https://github.com/dao-xyz/peerbit/commit/663c997100237cebcfc28bd782cd4057ab22e8d6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.4
    - @peerbit/any-store-opfs bumped to 1.1.3
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/keychain bumped to 1.2.4
    - @peerbit/indexer-simple bumped to 1.2.2
    - @peerbit/indexer-sqlite3 bumped to 2.0.1
    - @peerbit/program bumped to 5.5.1
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/pubsub bumped to 4.1.2
    - @peerbit/stream-interface bumped to 5.3.1

## [4.4.11](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.10...peerbit-v4.4.11) (2025-12-30)

### Bug Fixes

- prevent users from passing peerId in favor of privateKey on client construction (libp2p v3 compat.) ([19a0baf](https://github.com/dao-xyz/peerbit/commit/19a0baff70271818ce01b03b81f1de1b5f3b5546))

## [4.4.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.9...peerbit-v4.4.10) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.5.0

## [4.4.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.8...peerbit-v4.4.9) (2025-12-23)

### Bug Fixes

- bundling assets ([8e11eec](https://github.com/dao-xyz/peerbit/commit/8e11eec115ad37139c3172016c975043d7dd3b6a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.3
    - @peerbit/keychain bumped to 1.2.3
    - @peerbit/indexer-simple bumped to 1.2.1
    - @peerbit/indexer-sqlite3 bumped to 2.0.0
    - @peerbit/program bumped to 5.4.5
    - @peerbit/blocks bumped to 3.1.4

## [4.4.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.7...peerbit-v4.4.8) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 1.3.2

## [4.4.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.6...peerbit-v4.4.7) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 1.3.1

## [4.4.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.5...peerbit-v4.4.6) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.4.4

## [4.4.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.4...peerbit-v4.4.5) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.2
    - @peerbit/any-store-opfs bumped to 1.1.2
    - @peerbit/keychain bumped to 1.2.2
    - @peerbit/program bumped to 5.4.3
    - @peerbit/blocks bumped to 3.1.3

## [4.4.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.3...peerbit-v4.4.4) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.4.2
    - @peerbit/blocks bumped to 3.1.2
    - @peerbit/pubsub bumped to 4.1.1

## [4.4.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.2...peerbit-v4.4.3) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.1
    - @peerbit/any-store-opfs bumped to 1.1.1
    - @peerbit/keychain bumped to 1.2.1
    - @peerbit/program bumped to 5.4.1
    - @peerbit/blocks bumped to 3.1.1

## [4.4.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.1...peerbit-v4.4.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.4.0

## [4.4.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.4.0...peerbit-v4.4.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 1.1.0

## [4.4.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.10...peerbit-v4.4.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.0
    - @peerbit/any-store-opfs bumped to 1.1.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/time bumped to 2.3.0
    - @peerbit/build-assets bumped to 1.1.0
    - @peerbit/keychain bumped to 1.2.0
    - @peerbit/indexer-simple bumped to 1.2.0
    - @peerbit/indexer-sqlite3 bumped to 1.3.0
    - @peerbit/program bumped to 1.0.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/pubsub bumped to 4.1.0
    - @peerbit/stream-interface bumped to 5.3.0

## [4.3.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.9...peerbit-v4.3.10) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.3.6

## [4.3.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.8...peerbit-v4.3.9) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.16
    - @peerbit/any-store-opfs bumped to 1.0.15
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/keychain bumped to 1.1.2
    - @peerbit/indexer-simple bumped to 1.1.21
    - @peerbit/indexer-sqlite3 bumped to 1.2.30
    - @peerbit/program bumped to 5.3.5
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/pubsub bumped to 4.0.18
    - @peerbit/stream-interface bumped to 5.2.10

## [4.3.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.7...peerbit-v4.3.8) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- migrate to libp2p v3 ([566e674](https://github.com/dao-xyz/peerbit/commit/566e6740c90c5820c3d48008601d3d792abd3159))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.15
    - @peerbit/any-store-opfs bumped to 1.0.14
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/build-assets bumped to 1.0.0
    - @peerbit/keychain bumped to 1.1.1
    - @peerbit/indexer-simple bumped to 1.1.20
    - @peerbit/indexer-sqlite3 bumped to 1.2.29
    - @peerbit/program bumped to 5.3.4
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/pubsub bumped to 4.0.17
    - @peerbit/stream-interface bumped to 5.2.9

## [4.3.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.6...peerbit-v4.3.7) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^4.0.15 to ^4.0.16
    - @peerbit/blocks bumped from ^3.0.12 to ^3.0.13

## [4.3.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.5...peerbit-v4.3.6) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.27 to ^1.2.28

## [4.3.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.4...peerbit-v4.3.5) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.2 to 5.3.3
    - @peerbit/pubsub bumped from ^4.0.14 to ^4.0.15
    - @peerbit/blocks bumped from ^3.0.11 to ^3.0.12

## [4.3.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.3...peerbit-v4.3.4) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.1 to 5.3.2
    - @peerbit/pubsub bumped from ^4.0.13 to ^4.0.14
    - @peerbit/blocks bumped from ^3.0.10 to ^3.0.11

## [4.3.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.2...peerbit-v4.3.3) (2025-09-24)

### Bug Fixes

- tmp disable webrtc direct ([d25431a](https://github.com/dao-xyz/peerbit/commit/d25431a71d35fa55c51b00194248d329f3edaa70))
- update bootstrap method to accept optional addresses ([94a82ff](https://github.com/dao-xyz/peerbit/commit/94a82ffb057c634053da38cf450a8b15b72aeb4b))
- update for new waitFor behaviour ([9781c65](https://github.com/dao-xyz/peerbit/commit/9781c65cd68700f19dbddf7ae25cc88933ab8c10))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.0 to 5.3.1
    - @peerbit/pubsub bumped from ^4.0.12 to ^4.0.13
    - @peerbit/blocks bumped from ^3.0.9 to ^3.0.10

## [4.3.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.1...peerbit-v4.3.2) (2025-09-19)

### Bug Fixes

- disable reconnections by default ([4a6b62b](https://github.com/dao-xyz/peerbit/commit/4a6b62b92d72713ff37db390f3c78afd28ecdff3))

## [4.3.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.3.0...peerbit-v4.3.1) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^4.0.11 to ^4.0.12
    - @peerbit/blocks bumped from ^3.0.8 to ^3.0.9

## [4.3.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.2.0...peerbit-v4.3.0) (2025-09-18)

### Features

- add stats endpoint to retrieve connection and dial queue information ([5d4e53c](https://github.com/dao-xyz/peerbit/commit/5d4e53c2f4ed68975b260a1792112522b4e26f70))

## [4.2.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.49...peerbit-v4.2.0) (2025-09-16)

### Features

- add webrtc direct support ([ec49bca](https://github.com/dao-xyz/peerbit/commit/ec49bca97650b46c6ab412544c7c1af44b4914c5))
- make keychain libp2p compatible ([00aecf1](https://github.com/dao-xyz/peerbit/commit/00aecf1be807368b11800948cbc92ca03f8eb5c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.17 to 5.3.0

## [4.1.49](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.48...peerbit-v4.1.49) (2025-09-15)

### Bug Fixes

- replace TextEncoder with Uint8Array for SELF_IDENTITY_KEY_ID initialization ([1189d78](https://github.com/dao-xyz/peerbit/commit/1189d78950443b5b7f885bc52bd10b2f9c4298d4))

## [4.1.48](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.47...peerbit-v4.1.48) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^4.0.10 to ^4.0.11
    - @peerbit/blocks bumped from ^3.0.7 to ^3.0.8

## [4.1.47](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.46...peerbit-v4.1.47) (2025-09-09)

### Bug Fixes

- bump libp2p ([48b50ce](https://github.com/dao-xyz/peerbit/commit/48b50ce26c19c12fcda0b099587e801d196dce54))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.16 to 5.2.17
    - @peerbit/pubsub bumped from ^4.0.9 to ^4.0.10
    - @peerbit/blocks bumped from ^3.0.6 to ^3.0.7

## [4.1.46](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.45...peerbit-v4.1.46) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.13 to ^2.1.14
    - @peerbit/logger bumped from 1.0.3 to 1.0.4
    - @peerbit/program bumped from 5.2.15 to 5.2.16
    - @peerbit/pubsub bumped from ^4.0.8 to ^4.0.9
    - @peerbit/blocks bumped from ^3.0.5 to ^3.0.6

## [4.1.45](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.44...peerbit-v4.1.45) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.18 to ^1.1.19
    - @peerbit/indexer-sqlite3 bumped from ^1.2.26 to ^1.2.27

## [4.1.44](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.43...peerbit-v4.1.44) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.17 to ^1.1.18
    - @peerbit/indexer-sqlite3 bumped from ^1.2.25 to ^1.2.26

## [4.1.43](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.42...peerbit-v4.1.43) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.12 to ^2.1.13
    - @peerbit/crypto bumped from 2.3.10 to 2.3.11
    - @peerbit/program bumped from 5.2.14 to 5.2.15
    - @peerbit/pubsub bumped from ^4.0.7 to ^4.0.8
    - @peerbit/blocks bumped from ^3.0.4 to ^3.0.5
    - @peerbit/indexer-simple bumped from ^1.1.16 to ^1.1.17
    - @peerbit/indexer-sqlite3 bumped from ^1.2.24 to ^1.2.25

## [4.1.42](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.41...peerbit-v4.1.42) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.23 to ^1.2.24

## [4.1.41](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.40...peerbit-v4.1.41) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.11 to ^2.1.12
    - @peerbit/crypto bumped from 2.3.9 to 2.3.10
    - @peerbit/program bumped from 5.2.13 to 5.2.14
    - @peerbit/pubsub bumped from ^4.0.6 to ^4.0.7
    - @peerbit/blocks bumped from ^3.0.3 to ^3.0.4
    - @peerbit/indexer-simple bumped from ^1.1.15 to ^1.1.16
    - @peerbit/indexer-sqlite3 bumped from ^1.2.22 to ^1.2.23

## [4.1.40](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.39...peerbit-v4.1.40) (2025-06-17)

### Bug Fixes

- stop libp2p on close ([aac6618](https://github.com/dao-xyz/peerbit/commit/aac6618b445aa2330a1866a7d7ef7863df9d2ee4))

## [4.1.39](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.38...peerbit-v4.1.39) (2025-06-17)

### Bug Fixes

- correctly stop libp2p when closing the client when libp2p client was provided externally ([0d629e5](https://github.com/dao-xyz/peerbit/commit/0d629e534621b8d47ed9a2b808392f631ddbed10))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.12 to 5.2.13
    - @peerbit/pubsub bumped from ^4.0.5 to ^4.0.6
    - @peerbit/blocks bumped from ^3.0.2 to ^3.0.3
    - @peerbit/indexer-sqlite3 bumped from ^1.2.21 to ^1.2.22

## [4.1.38](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.37...peerbit-v4.1.38) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.10 to ^2.1.11
    - @peerbit/crypto bumped from 2.3.8 to 2.3.9
    - @peerbit/program bumped from 5.2.11 to 5.2.12
    - @peerbit/pubsub bumped from ^4.0.4 to ^4.0.5
    - @peerbit/blocks bumped from ^3.0.1 to ^3.0.2
    - @peerbit/indexer-simple bumped from ^1.1.14 to ^1.1.15
    - @peerbit/indexer-sqlite3 bumped from ^1.2.20 to ^1.2.21

## [4.1.37](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.36...peerbit-v4.1.37) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.19 to ^1.2.20

## [4.1.36](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.35...peerbit-v4.1.36) (2025-04-30)

### Bug Fixes

- types ([a762412](https://github.com/dao-xyz/peerbit/commit/a7624121bb0d2af9801ce07f1ce6dd4d372b8018))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.9 to ^2.1.10
    - @peerbit/program bumped from 5.2.10 to 5.2.11
    - @peerbit/blocks bumped from ^3.0.0 to ^3.0.1

## [4.1.35](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.34...peerbit-v4.1.35) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.9 to 5.2.10
    - @peerbit/pubsub bumped from ^4.0.3 to ^4.0.4

## [4.1.34](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.33...peerbit-v4.1.34) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.8 to 5.2.9

## [4.1.33](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.32...peerbit-v4.1.33) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.7 to 5.2.8
    - @peerbit/pubsub bumped from ^4.0.2 to ^4.0.3
    - @peerbit/blocks bumped from ^2.3.4 to ^3.0.0
    - @peerbit/indexer-sqlite3 bumped from ^1.2.18 to ^1.2.19

## [4.1.32](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.31...peerbit-v4.1.32) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.8 to ^2.1.9
    - @peerbit/crypto bumped from 2.3.7 to 2.3.8
    - @peerbit/program bumped from 5.2.6 to 5.2.7
    - @peerbit/pubsub bumped from ^4.0.1 to ^4.0.2
    - @peerbit/blocks bumped from ^2.3.3 to ^2.3.4
    - @peerbit/indexer-simple bumped from ^1.1.13 to ^1.1.14
    - @peerbit/indexer-sqlite3 bumped from ^1.2.17 to ^1.2.18

## [4.1.31](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.30...peerbit-v4.1.31) (2025-04-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.5 to 5.2.6

## [4.1.30](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.29...peerbit-v4.1.30) (2025-04-14)

### Bug Fixes

- update libp2p ([c842f92](https://github.com/dao-xyz/peerbit/commit/c842f9282c6697dd864b731d7c333abcaf16023d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.4 to 5.2.5
    - @peerbit/pubsub bumped from ^4.0.0 to ^4.0.1
    - @peerbit/blocks bumped from ^2.3.2 to ^2.3.3

## [4.1.29](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.28...peerbit-v4.1.29) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.3 to 5.2.4

## [4.1.28](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.27...peerbit-v4.1.28) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.2 to 5.2.3

## [4.1.27](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.26...peerbit-v4.1.27) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.7 to ^2.1.8
    - @peerbit/crypto bumped from 2.3.6 to 2.3.7
    - @peerbit/program bumped from 5.2.1 to 5.2.2
    - @peerbit/pubsub bumped from ^3.1.0 to ^4.0.0
    - @peerbit/blocks bumped from ^2.3.1 to ^2.3.2
    - @peerbit/indexer-simple bumped from ^1.1.12 to ^1.1.13
    - @peerbit/indexer-sqlite3 bumped from ^1.2.16 to ^1.2.17

## [4.1.26](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.25...peerbit-v4.1.26) (2025-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.0 to 5.2.1
    - @peerbit/blocks bumped from ^2.3.0 to ^2.3.1

## [4.1.25](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.24...peerbit-v4.1.25) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.10 to 5.2.0

## [4.1.24](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.23...peerbit-v4.1.24) (2025-03-29)

### Bug Fixes

- open indexer once on client ([48b4568](https://github.com/dao-xyz/peerbit/commit/48b45685e09dda68dce0cb0e03e88096a4a36609))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.9 to 5.1.10
    - @peerbit/blocks bumped from ^2.2.8 to ^2.3.0
    - @peerbit/indexer-simple bumped from ^1.1.11 to ^1.1.12
    - @peerbit/indexer-sqlite3 bumped from ^1.2.15 to ^1.2.16

## [4.1.23](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.22...peerbit-v4.1.23) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.8 to 5.1.9
    - @peerbit/pubsub bumped from ^3.0.23 to ^3.1.0
    - @peerbit/blocks bumped from ^2.2.7 to ^2.2.8

## [4.1.22](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.21...peerbit-v4.1.22) (2025-03-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.14 to ^1.2.15

## [4.1.21](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.20...peerbit-v4.1.21) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.7 to 5.1.8

## [4.1.20](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.19...peerbit-v4.1.20) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.6 to ^2.1.7
    - @peerbit/crypto bumped from 2.3.5 to 2.3.6
    - @peerbit/program bumped from 5.1.6 to 5.1.7
    - @peerbit/pubsub bumped from ^3.0.22 to ^3.0.23
    - @peerbit/blocks bumped from ^2.2.6 to ^2.2.7
    - @peerbit/indexer-simple bumped from ^1.1.10 to ^1.1.11
    - @peerbit/indexer-sqlite3 bumped from ^1.2.13 to ^1.2.14

## [4.1.19](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.18...peerbit-v4.1.19) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.12 to ^1.2.13

## [4.1.18](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.17...peerbit-v4.1.18) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.9 to ^1.1.10
    - @peerbit/indexer-sqlite3 bumped from ^1.2.11 to ^1.2.12

## [4.1.17](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.16...peerbit-v4.1.17) (2025-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.10 to ^1.2.11

## [4.1.16](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.15...peerbit-v4.1.16) (2025-02-27)

### Bug Fixes

- rm empty import ([51c8640](https://github.com/dao-xyz/peerbit/commit/51c8640d3111ee392d04748a314b788823d87d7d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.9 to ^1.2.10

## [4.1.15](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.14...peerbit-v4.1.15) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.8 to ^1.2.9

## [4.1.14](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.13...peerbit-v4.1.14) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.5 to ^2.1.6
    - @peerbit/program bumped from 5.1.5 to 5.1.6
    - @peerbit/blocks bumped from ^2.2.5 to ^2.2.6

## [4.1.13](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.12...peerbit-v4.1.13) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^3.0.21 to ^3.0.22
    - @peerbit/blocks bumped from ^2.2.4 to ^2.2.5

## [4.1.12](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.11...peerbit-v4.1.12) (2025-02-21)

### Bug Fixes

- bump libp2p ([41cc3d3](https://github.com/dao-xyz/peerbit/commit/41cc3d3bc98f0bac7c56f6489d9c706dcb2e98c5))
- increate negotiation timeout by defualt ([8cae2b9](https://github.com/dao-xyz/peerbit/commit/8cae2b9f34a2b4aefab9bb7e4ca3191c03bfa7f6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.4 to 5.1.5
    - @peerbit/pubsub bumped from ^3.0.20 to ^3.0.21
    - @peerbit/blocks bumped from ^2.2.3 to ^2.2.4

## [4.1.11](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.10...peerbit-v4.1.11) (2025-02-20)

### Bug Fixes

- disable abortConnectionOnPingFailure by default ([58dee0c](https://github.com/dao-xyz/peerbit/commit/58dee0c62ad08a6c22d243551a0c8d41365c4cbf))

## [4.1.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.9...peerbit-v4.1.10) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.4 to ^2.1.5
    - @peerbit/crypto bumped from 2.3.4 to 2.3.5
    - @peerbit/program bumped from 5.1.3 to 5.1.4
    - @peerbit/pubsub bumped from ^3.0.19 to ^3.0.20
    - @peerbit/blocks bumped from ^2.2.2 to ^2.2.3
    - @peerbit/indexer-simple bumped from ^1.1.8 to ^1.1.9
    - @peerbit/indexer-sqlite3 bumped from ^1.2.7 to ^1.2.8

## [4.1.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.8...peerbit-v4.1.9) (2025-02-20)

### Bug Fixes

- update libp2p ([8911d7f](https://github.com/dao-xyz/peerbit/commit/8911d7fb8d4329f32bbaf9d6872a2761ffb1d80e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.3 to ^2.1.4
    - @peerbit/crypto bumped from 2.3.3 to 2.3.4
    - @peerbit/program bumped from 5.1.2 to 5.1.3
    - @peerbit/pubsub bumped from ^3.0.18 to ^3.0.19
    - @peerbit/blocks bumped from ^2.2.1 to ^2.2.2
    - @peerbit/indexer-simple bumped from ^1.1.7 to ^1.1.8
    - @peerbit/indexer-sqlite3 bumped from ^1.2.6 to ^1.2.7

## [4.1.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.7...peerbit-v4.1.8) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.1 to 5.1.2
    - @peerbit/pubsub bumped from ^3.0.17 to ^3.0.18
    - @peerbit/blocks bumped from ^2.2.0 to ^2.2.1

## [4.1.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.6...peerbit-v4.1.7) (2025-02-06)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^3.0.16 to ^3.0.17
    - @peerbit/indexer-sqlite3 bumped from ^1.2.5 to ^1.2.6

## [4.1.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.5...peerbit-v4.1.6) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.4 to ^1.2.5

## [4.1.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.4...peerbit-v4.1.5) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.6 to ^1.1.7
    - @peerbit/indexer-sqlite3 bumped from ^1.2.3 to ^1.2.4

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.3...peerbit-v4.1.4) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.2 to ^2.1.3
    - @peerbit/crypto bumped from 2.3.2 to 2.3.3
    - @peerbit/program bumped from 5.1.0 to 5.1.1
    - @peerbit/pubsub bumped from ^3.0.15 to ^3.0.16
    - @peerbit/blocks bumped from ^2.1.10 to ^2.2.0
    - @peerbit/indexer-simple bumped from ^1.1.5 to ^1.1.6
    - @peerbit/indexer-sqlite3 bumped from ^1.2.2 to ^1.2.3

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.2...peerbit-v4.1.3) (2025-01-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.2.1 to ^1.2.2

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.1...peerbit-v4.1.2) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^3.0.14 to ^3.0.15
    - @peerbit/blocks bumped from ^2.1.9 to ^2.1.10

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.1.0...peerbit-v4.1.1) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.4 to ^1.1.5
    - @peerbit/indexer-sqlite3 bumped from ^1.2.0 to ^1.2.1

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.27...peerbit-v4.1.0) (2024-12-28)

### Features

- hangup ([f877a73](https://github.com/dao-xyz/peerbit/commit/f877a7301a1fef7f21649ef6e4bd0038fa36d9c6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.8 to 5.1.0
    - @peerbit/pubsub bumped from ^3.0.13 to ^3.0.14
    - @peerbit/blocks bumped from ^2.1.8 to ^2.1.9
    - @peerbit/indexer-simple bumped from ^1.1.3 to ^1.1.4
    - @peerbit/indexer-sqlite3 bumped from ^1.1.4 to ^1.2.0

## [4.0.27](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.26...peerbit-v4.0.27) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.2 to ^1.1.3
    - @peerbit/indexer-sqlite3 bumped from ^1.1.3 to ^1.1.4

## [4.0.26](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.25...peerbit-v4.0.26) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.1 to ^1.1.2
    - @peerbit/indexer-sqlite3 bumped from ^1.1.2 to ^1.1.3

## [4.0.25](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.24...peerbit-v4.0.25) (2024-10-28)

### Bug Fixes

- update bootstrap address to peerbit.org ([8bec89f](https://github.com/dao-xyz/peerbit/commit/8bec89f6398dca66872828414cb7d2aa5a6552a3))
- update libp2p ([c679a0d](https://github.com/dao-xyz/peerbit/commit/c679a0df22e2c2927421f16ff7ddd061e514a28a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.7 to 5.0.8
    - @peerbit/pubsub bumped from ^3.0.12 to ^3.0.13
    - @peerbit/blocks bumped from ^2.1.7 to ^2.1.8

## [4.0.24](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.23...peerbit-v4.0.24) (2024-10-28)

### Bug Fixes

- update bootstrap address ([1a3d976](https://github.com/dao-xyz/peerbit/commit/1a3d9762a240c9e189c69c1003d5a1c7a314c359))

## [4.0.23](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.22...peerbit-v4.0.23) (2024-10-28)

### Bug Fixes

- update libp2p ([c577601](https://github.com/dao-xyz/peerbit/commit/c577601f95d1db6de37a40c5367806ad6dbe15f7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.6 to 5.0.7
    - @peerbit/pubsub bumped from ^3.0.11 to ^3.0.12
    - @peerbit/blocks bumped from ^2.1.6 to ^2.1.7
    - @peerbit/indexer-sqlite3 bumped from ^1.1.1 to ^1.1.2

## [4.0.22](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.21...peerbit-v4.0.22) (2024-10-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.5 to 5.0.6
    - @peerbit/blocks bumped from ^2.1.5 to ^2.1.6

## [4.0.21](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.20...peerbit-v4.0.21) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.4 to 5.0.5
    - @peerbit/pubsub bumped from ^3.0.10 to ^3.0.11
    - @peerbit/blocks bumped from ^2.1.4 to ^2.1.5

## [4.0.20](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.19...peerbit-v4.0.20) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.0 to ^1.1.1
    - @peerbit/indexer-sqlite3 bumped from ^1.1.0 to ^1.1.1

## [4.0.19](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.18...peerbit-v4.0.19) (2024-10-13)

### Bug Fixes

- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.3 to 5.0.4
    - @peerbit/pubsub bumped from ^3.0.9 to ^3.0.10
    - @peerbit/blocks bumped from ^2.1.3 to ^2.1.4

## [4.0.18](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.17...peerbit-v4.0.18) (2024-10-11)

### Bug Fixes

- update libp2p ([d24f5e1](https://github.com/dao-xyz/peerbit/commit/d24f5e17adcd0ba5e8230ca02bcd86f3960c7bc6))
- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.1 to ^2.1.2
    - @peerbit/crypto bumped from 2.3.1 to 2.3.2
    - @peerbit/program bumped from 5.0.2 to 5.0.3
    - @peerbit/pubsub bumped from ^3.0.8 to ^3.0.9
    - @peerbit/blocks bumped from ^2.1.2 to ^2.1.3
    - @peerbit/indexer-simple bumped from ^1.0.4 to ^1.1.0
    - @peerbit/indexer-sqlite3 bumped from ^1.0.7 to ^1.1.0

## [4.0.17](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.16...peerbit-v4.0.17) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.0.6 to ^1.0.7

## [4.0.16](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.15...peerbit-v4.0.16) (2024-09-01)

### Bug Fixes

- bump libp2p ([b064d22](https://github.com/dao-xyz/peerbit/commit/b064d228eaf7da2ef9da3dff95616dc00a31d9de))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.0 to ^2.1.1
    - @peerbit/crypto bumped from 2.3.0 to 2.3.1
    - @peerbit/program bumped from 5.0.1 to 5.0.2
    - @peerbit/pubsub bumped from ^3.0.7 to ^3.0.8
    - @peerbit/blocks bumped from ^2.1.1 to ^2.1.2
    - @peerbit/indexer-simple bumped from ^1.0.3 to ^1.0.4
    - @peerbit/indexer-sqlite3 bumped from ^1.0.5 to ^1.0.6

## [4.0.15](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.14...peerbit-v4.0.15) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.0.2 to ^1.0.3
    - @peerbit/indexer-sqlite3 bumped from ^1.0.4 to ^1.0.5

## [4.0.14](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.13...peerbit-v4.0.14) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.0.1 to ^1.0.2
    - @peerbit/indexer-sqlite3 bumped from ^1.0.3 to ^1.0.4

## [4.0.13](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.12...peerbit-v4.0.13) (2024-08-11)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.0.0 to ^1.0.1
    - @peerbit/indexer-sqlite3 bumped from ^1.0.2 to ^1.0.3

## [4.0.12](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.11...peerbit-v4.0.12) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^3.0.6 to ^3.0.7
    - @peerbit/blocks bumped from ^2.1.0 to ^2.1.1

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.10...peerbit-v4.0.11) (2024-07-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.0 to 5.0.1

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.9...peerbit-v4.0.10) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.0.1 to ^1.0.2

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.8...peerbit-v4.0.9) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped from ^1.0.0 to ^1.0.1

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.7...peerbit-v4.0.8) (2024-07-20)

### Bug Fixes

- add persistant api ([396c4ab](https://github.com/dao-xyz/peerbit/commit/396c4abc7839cdc2762c25cf2b190fc963331b0e))
- allow to provide a custom indexer ([ba924c5](https://github.com/dao-xyz/peerbit/commit/ba924c5317a32c7a85ace963a92ba3c1965d52f9))
- bump dependencies ([6b22a32](https://github.com/dao-xyz/peerbit/commit/6b22a320da7b43d1b81ba3bd6893806faae920e8))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- handle indexer lifecycle ([5f011c1](https://github.com/dao-xyz/peerbit/commit/5f011c117de502871e25ca8b42c4100a52eb34be))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- types ([da3c98d](https://github.com/dao-xyz/peerbit/commit/da3c98d69f73ed834c8c979cb00a7ec680297be1))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))
- update types for libp2p ([962d267](https://github.com/dao-xyz/peerbit/commit/962d2679f2dff59cee1f5cc97d0a2f7ea0b6014f))
- use sqlite for transient indexer by default ([1e50e9c](https://github.com/dao-xyz/peerbit/commit/1e50e9cc8565052a2728f2806f1e75a4e482e645))

### Documentation

- comment ([59a0ded](https://github.com/dao-xyz/peerbit/commit/59a0ded025bfa01fed94f498835a2c4a363815d0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.2 to ^2.1.0
    - @peerbit/crypto bumped from 2.2.0 to 2.3.0
    - @peerbit/logger bumped from 1.0.2 to 1.0.3
    - @peerbit/program bumped from 4.0.7 to 5.0.0
    - @peerbit/pubsub bumped from ^3.0.5 to ^3.0.6
    - @peerbit/blocks bumped from ^2.0.32 to ^2.1.0
    - @peerbit/indexer-simple bumped from ^0.0.1 to ^1.0.0
    - @peerbit/indexer-sqlite3 bumped from ^0.0.1 to ^1.0.0

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.5...peerbit-v4.0.6) (2024-02-10)

### Bug Fixes

- update libp2p ([46bfe1b](https://github.com/dao-xyz/peerbit/commit/46bfe1bf513c5932eee8428f9390509978e09f43))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.5 to 4.0.6
    - @peerbit/pubsub bumped from ^3.0.3 to ^3.0.4
    - @peerbit/blocks bumped from ^2.0.30 to ^2.0.31

## [4.0.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v4.0.0...peerbit-v4.0.1) (2024-02-01)

### Bug Fixes

- update default bootstrap addresses lookup address ([67f9313](https://github.com/dao-xyz/peerbit/commit/67f9313e405ff56bb0954a75e2aeff0861b92010))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.0 to 4.0.1
    - @peerbit/pubsub bumped from ^3.0.0 to ^3.0.1
    - @peerbit/blocks bumped from ^2.0.25 to ^2.0.26

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.25...peerbit-v4.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- rename node "memory" property to "storage"

### Bug Fixes

- rename node "memory" property to "storage" ([815f30c](https://github.com/dao-xyz/peerbit/commit/815f30c9250768acfd384e0249f9c5133bf1c7e1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.20 to 4.0.0
    - @peerbit/pubsub bumped from ^2.0.21 to ^3.0.0
    - @peerbit/blocks bumped from ^2.0.24 to ^2.0.25

## [3.0.24](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.23...peerbit-v3.0.24) (2024-01-28)

### Bug Fixes

- allow bad addresses in bootstrap list ([085854a](https://github.com/dao-xyz/peerbit/commit/085854a1bda1140d1a8e3c142fce98fe086e77dc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^2.0.19 to ^2.0.20
    - @peerbit/blocks bumped from ^2.0.22 to ^2.0.23

## [3.0.23](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.22...peerbit-v3.0.23) (2024-01-27)

### Bug Fixes

- use yamux only ([dfd1652](https://github.com/dao-xyz/peerbit/commit/dfd16520fdd02fa21334cad3b6a5c0e5b33d2040))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.19 to 3.0.20
    - @peerbit/pubsub bumped from ^2.0.18 to ^2.0.19
    - @peerbit/blocks bumped from ^2.0.21 to ^2.0.22

## [3.0.21](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.20...peerbit-v3.0.21) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.12 to ^1.0.13
    - @peerbit/crypto bumped from 2.1.6 to 2.1.7
    - @peerbit/program bumped from 3.0.17 to 3.0.18
    - @peerbit/pubsub bumped from ^2.0.16 to ^2.0.17
    - @peerbit/blocks bumped from ^2.0.19 to ^2.0.20

## [3.0.16](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.15...peerbit-v3.0.16) (2024-01-20)

### Bug Fixes

- rm signaturePolicy property ([003556c](https://github.com/dao-xyz/peerbit/commit/003556c1475a6a68dda08fc1560d70dde1f5ad17))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.13 to 3.0.14
    - @peerbit/pubsub bumped from ^2.0.13 to ^2.0.14
    - @peerbit/blocks bumped from ^2.0.14 to ^2.0.15

## [3.0.13](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.12...peerbit-v3.0.13) (2024-01-17)

### Bug Fixes

- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.8 to ^1.0.9
    - @peerbit/crypto bumped from 2.1.4 to 2.1.5
    - @peerbit/program bumped from 3.0.10 to 3.0.11
    - @peerbit/pubsub bumped from ^2.0.10 to ^2.0.11
    - @peerbit/blocks bumped from ^2.0.11 to ^2.0.12

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.5...peerbit-v3.0.6) (2024-01-03)

### Bug Fixes

- test can relay be default ([d0ca05a](https://github.com/dao-xyz/peerbit/commit/d0ca05aee64b2e816210a1e3d0a7dd32147d25da))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.3 to ^1.0.4
    - @peerbit/program bumped from 3.0.4 to 3.0.5
    - @peerbit/pubsub bumped from ^2.0.3 to ^2.0.4
    - @peerbit/blocks bumped from ^2.0.4 to ^2.0.5

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v3.0.1...peerbit-v3.0.2) (2024-01-01)

### Bug Fixes

- re-enable bootstrap tests ([96ca266](https://github.com/dao-xyz/peerbit/commit/96ca266ea0443b71ef18afa88192a42cc737b9ff))
- simply OpenOptions generics ([8f83c7d](https://github.com/dao-xyz/peerbit/commit/8f83c7db577f5c10a672c7603e78e40c5123d522))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.1 to 3.0.2

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.15...peerbit-v3.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- add connection pruner in pubsub ([8b4c095](https://github.com/dao-xyz/peerbit/commit/8b4c095b6073ebb454be3370420d372ab77dcaf9))
- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- program types and argument type inference ([309b7b3](https://github.com/dao-xyz/peerbit/commit/309b7b3db0d903e3be5e7882d14dc4acce2f62fa))
- update dial test ([4a698f2](https://github.com/dao-xyz/peerbit/commit/4a698f2274422da349a8947073d8663fc45dedbb))
- update libp2p ([d555de1](https://github.com/dao-xyz/peerbit/commit/d555de1e3c3f306277cb1cdc22b69a9c3ffd3f86))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- update tests to work with the RemoteBlocks abstraction ([fba99b6](https://github.com/dao-xyz/peerbit/commit/fba99b61b87953367785ffdc4b228e0a0bd4e3f9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^0.0.1 to ^1.0.0
    - @peerbit/crypto bumped from 1.0.10 to 2.0.0
    - @peerbit/logger bumped from 1.0.1 to 1.0.2
    - @peerbit/program bumped from 2.4.2 to 3.0.0
    - @peerbit/pubsub bumped from ^1.1.13 to ^2.0.0
    - @peerbit/blocks bumped from ^1.1.7 to ^2.0.0

## [2.0.10](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.9...peerbit-v2.0.10) (2023-09-12)

### Bug Fixes

- rm redundant limitSigning options ([1384047](https://github.com/dao-xyz/peerbit/commit/138404782f86fc06fa7c2fa020623dff33b117e3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped from ^1.1.8 to ^1.1.9
    - @peerbit/blocks bumped from ^1.1.3 to ^1.1.4

## [2.0.9](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.8...peerbit-v2.0.9) (2023-09-10)

### Bug Fixes

- add yamux as optional stream muxer ([4191318](https://github.com/dao-xyz/peerbit/commit/4191318dc8c949097a4bd4c224c3a1e80477b8d0))
- listen on webrtc ([c29ba77](https://github.com/dao-xyz/peerbit/commit/c29ba77c429c3ead28b8641328c8c62a374d9c05))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.2.0 to 1.2.1
    - @peerbit/crypto bumped from 1.0.8 to 1.0.9
    - @peerbit/program bumped from 2.3.1 to 2.3.2
    - @peerbit/pubsub bumped from ^1.1.7 to ^1.1.8
    - @peerbit/blocks bumped from ^1.1.2 to ^1.1.3

## [2.0.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.6...peerbit-v2.0.7) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.7 to 1.0.8
    - @peerbit/program bumped from 2.3.0 to 2.3.1
    - @peerbit/pubsub bumped from ^1.1.5 to ^1.1.6
    - @peerbit/blocks bumped from ^1.1.0 to ^1.1.1

## [2.0.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.1...peerbit-v2.0.2) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.3 to 1.1.0
    - @peerbit/crypto bumped from 1.0.5 to 1.0.6
    - @peerbit/program bumped from 2.2.2 to 2.2.3
    - @peerbit/pubsub bumped from ^1.1.1 to ^1.1.2
    - @peerbit/blocks bumped from ^1.0.10 to ^1.0.11

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v2.0.0...peerbit-v2.0.1) (2023-08-24)

### Bug Fixes

- make sure cache is re-opened on re-start ([05a7ebd](https://github.com/dao-xyz/peerbit/commit/05a7ebd7ff8af2d24e0b390249eee3bcdb074dec))
- re-enable bootstrap tests ([f711b5e](https://github.com/dao-xyz/peerbit/commit/f711b5e55f87bd0168faa95fe20f57206cdad4fc))

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.3.1...peerbit-v2.0.0) (2023-08-18)

### ⚠ BREAKING CHANGES

- update @dao-xyz/noise with corrected shared key computation

### Bug Fixes

- update @dao-xyz/noise with corrected shared key computation ([cbb303f](https://github.com/dao-xyz/peerbit/commit/cbb303fcbed7a090592919ca4c9bdd74247a8049))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.1 to 2.2.2
    - @peerbit/pubsub bumped from ^1.1.0 to ^1.1.1
    - @peerbit/blocks bumped from ^1.0.9 to ^1.0.10

## [1.3.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.2.0...peerbit-v1.3.0) (2023-08-06)

### Features

- add options to simply start as a replicator ([2f7d7f2](https://github.com/dao-xyz/peerbit/commit/2f7d7f2ccb066d3a2436b25bad1d652d6c61f96d))

### Bug Fixes

- remove unused minReplicas arg ([159a2f5](https://github.com/dao-xyz/peerbit/commit/159a2f5545a00fcba760c2ba367049b447052898))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.4 to 1.0.5
    - @peerbit/program bumped from 2.1.0 to 2.2.0
    - @peerbit/pubsub bumped from ^1.0.7 to ^1.1.0
    - @peerbit/blocks bumped from ^1.0.7 to ^1.0.8

## [1.2.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.7...peerbit-v1.2.0) (2023-07-28)

### Features

- add bootstrap function ([52517ad](https://github.com/dao-xyz/peerbit/commit/52517ad655036ca30a17136d56cb35e3ec691256))
- cli support program management ([67cc32c](https://github.com/dao-xyz/peerbit/commit/67cc32cb20883da226342d059a6ad49184b84ba2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.0.0 to 2.1.0
    - @peerbit/pubsub bumped from ^1.0.6 to ^1.0.7
    - @peerbit/blocks bumped from ^1.0.6 to ^1.0.7

## [1.1.7](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.6...peerbit-v1.1.7) (2023-07-18)

### Bug Fixes

- update for SimpleLevel functional status ([1a1893a](https://github.com/dao-xyz/peerbit/commit/1a1893af2001e27bb6613c20c5ceada5fe0d7427))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.1 to 1.0.2
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
    - @peerbit/program bumped from 1.0.6 to 2.0.0
    - @peerbit/pubsub bumped from ^1.0.5 to ^1.0.6
    - @peerbit/blocks bumped from ^1.0.5 to ^1.0.6

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.5...peerbit-v1.1.6) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.0 to 1.0.1
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
    - @peerbit/logger bumped from 1.0.0 to 1.0.1
    - @peerbit/program bumped from 1.0.5 to 1.0.6
    - @peerbit/pubsub bumped from ^1.0.4 to ^1.0.5
    - @peerbit/blocks bumped from ^1.0.4 to ^1.0.5
    - @peerbit/uint8arrays bumped from 3.0.0 to 3.0.1

## [1.1.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.4...peerbit-v1.1.5) (2023-07-03)

### Bug Fixes

- add path-browserify dependency ([9e20ff1](https://github.com/dao-xyz/peerbit/commit/9e20ff11935428c687cadea538bd98211db43310))

## [1.1.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.3...peerbit-v1.1.4) (2023-07-03)

### Bug Fixes

- prevent deadlock when program opens other programs ([91e6e8f](https://github.com/dao-xyz/peerbit/commit/91e6e8f69a086b2aea158fdddf6ef91e6198d1ea))

## [1.1.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.1...peerbit-v1.1.2) (2023-07-02)

### Bug Fixes

- allow open to reuse existing program ([a953070](https://github.com/dao-xyz/peerbit/commit/a9530705bdfb69dc4c27c5b94b01ef7c34590636))

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.1.0...peerbit-v1.1.1) (2023-07-02)

### Bug Fixes

- invalid program rejection on reopen ([fe0f634](https://github.com/dao-xyz/peerbit/commit/fe0f6345fd0012f817f6deab1edc0ac6e512d7ca))

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.5...peerbit-v1.1.0) (2023-07-02)

### Features

- support for replacing programs on open ([8d41e7e](https://github.com/dao-xyz/peerbit/commit/8d41e7ef2eb44746125419a3df2fb0b3094933c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.3 to 1.0.4

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.3...peerbit-v1.0.4) (2023-06-29)

### Bug Fixes

- use keychain cache by default ([8609eca](https://github.com/dao-xyz/peerbit/commit/8609ecad4285bc85edc49a1e1290f1b15f76f649))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.2 to 1.0.3
    - @peerbit/pubsub bumped from ^1.0.2 to ^1.0.3
    - @peerbit/blocks bumped from ^1.0.2 to ^1.0.3

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.2...peerbit-v1.0.3) (2023-06-28)

### Bug Fixes

- add missing libp2p dependencies ([8f201e8](https://github.com/dao-xyz/peerbit/commit/8f201e85ea40661c6bb00a9974f8312fb008811a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.1 to 1.0.2
    - @peerbit/program bumped from 1.0.1 to 1.0.2
    - @peerbit/pubsub bumped from ^1.0.1 to ^1.0.2
    - @peerbit/blocks bumped from ^1.0.1 to ^1.0.2
    - @peerbit/uint8arrays bumped from 2.0.0 to 3.0.0

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.1...peerbit-v1.0.2) (2023-06-28)

### Bug Fixes

- add missing datastore-level dependency ([aec526d](https://github.com/dao-xyz/peerbit/commit/aec526d003a4f02bb4333e665f454ca5450db668))

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- client abstraction

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))

### Bug Fixes

- remove uneccessary interface module ([1a24f62](https://github.com/dao-xyz/peerbit/commit/1a24f62f77fe6777628512fbb719bd78ad9080af))
- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 0.0.9 to 1.0.0
    - @peerbit/crypto bumped from 1.0.4 to 1.0.0
    - @peerbit/program bumped from 1.0.4 to 1.0.0
    - @peerbit/pubsub bumped from ^1.0.4 to ^1.0.0
    - @peerbit/blocks bumped from ^1.0.4 to ^1.0.0

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.4...peerbit-v1.0.5) (2023-06-16)

### Bug Fixes

- refactor tests ([9b989ad](https://github.com/dao-xyz/peerbit/commit/9b989ad5bba963c62f59cb24d0b4718199748719))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @dao-xyz/peerbit-document bumped from 1.0.4 to 1.0.5

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.4...peerbit-v1.0.5) (2023-06-16)

### Bug Fixes

- refactor tests ([9b989ad](https://github.com/dao-xyz/peerbit/commit/9b989ad5bba963c62f59cb24d0b4718199748719))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @dao-xyz/peerbit-document bumped from 1.0.4 to 1.0.5

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.3...peerbit-v1.0.4) (2023-06-15)

### Bug Fixes

- bump dependencies ([8a8fd44](https://github.com/dao-xyz/peerbit/commit/8a8fd440149a966337382db77afe1071141e5c74))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 0.0.8 to 0.0.9
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
    - @peerbit/logger bumped from 0.0.7 to 1.0.0
    - @peerbit/program bumped from 1.0.3 to 1.0.4
    - @peerbit/uint8arrays bumped from 0.0.4 to 1.0.0
  - devDependencies
    - @peerbit/document bumped from 1.0.3 to 1.0.4
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/peerbit-v1.0.1-alpha1...peerbit-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
    - @peerbit/program bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/document bumped from 1.0.2 to 1.0.3
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- Default encryption keypair is the same the libp2p PeerId
- only allow Ed25519 PeerIds
- remove disconnect fn
- indexBy as dynamic property of document store
- program identity derived from libp2p
- simplify role names
- simplified identity handling

### Features

- Default encryption keypair is the same the libp2p PeerId ([43a3711](https://github.com/dao-xyz/peerbit/commit/43a3711525ceb1f24c10e1d8924c15cddb5928bc))
- indexBy as dynamic property of document store ([b239d70](https://github.com/dao-xyz/peerbit/commit/b239d70bae1f6fd004ce9154238f58b8face1ad6))
- only allow Ed25519 PeerIds ([532c8b3](https://github.com/dao-xyz/peerbit/commit/532c8b35bc4e85719669db47639ec5ffd11c8eab))
- program identity derived from libp2p ([e7802f8](https://github.com/dao-xyz/peerbit/commit/e7802f816eb3e06c14cc57b193d2bde2b5005cef))
- remove disconnect fn ([58e0cea](https://github.com/dao-xyz/peerbit/commit/58e0cea6df27c1d14a7edeb9b05050b1036e1db4))
- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))

### Bug Fixes

- refactor loop ([cf25045](https://github.com/dao-xyz/peerbit/commit/cf250453dbfe4dd64dbabe9ed922bdde12b92864))
- rm import ([ddfc873](https://github.com/dao-xyz/peerbit/commit/ddfc873b532ea8bb32b482f40916d0f2f0e2c9a2))
- simplify role names ([f2bfd65](https://github.com/dao-xyz/peerbit/commit/f2bfd65422d0d7066cbc34693bfeafecb508004d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 0.1.16 to 1.0.0-alpha1
    - @peerbit/program bumped from 0.9.1 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/document bumped from 0.9.1 to 1.0.0-alpha1
    - @peerbit/test-utils bumped from 0.4.3 to 1.0.0-alpha1

## peerbit [0.9.1](https://github.com/dao-xyz/peerbit/compare/peerbit@0.9.0...peerbit@0.9.1) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/lazy-level:** upgraded to 0.0.8
- **@peerbit/crypto:** upgraded to 0.1.16
- **peerbit-keystore:** upgraded to 0.2.12
- **@peerbit/logger:** upgraded to 0.0.7
- **@peerbit/program:** upgraded to 0.9.1
- **@peerbit/uint8arrays:** upgraded to 0.0.4
- **@peerbit/document:** upgraded to 0.9.1
- **@peerbit/test-utils:** upgraded to 0.4.3
