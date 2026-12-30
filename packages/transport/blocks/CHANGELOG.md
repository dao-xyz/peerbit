# Changelog

## 4.3.9

### Patch Changes

- [#1646](https://github.com/dao-xyz/peerbit/pull/1646) [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Report failed block-store shutdown and native rollback even when the adapter rejects without a reason. Retry failed shutdown instead of treating it as complete.

- [#1579](https://github.com/dao-xyz/peerbit/pull/1579) [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Share lookup, provider discovery and optional replication for repeated CIDs in a remote getMany batch. Preserve input order and return independent bytes for repeated hits.

- Updated dependencies [[`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f), [`d4b12d0`](https://github.com/dao-xyz/peerbit/commit/d4b12d0cd045973063236360f645de9d03599b8f), [`7e5463d`](https://github.com/dao-xyz/peerbit/commit/7e5463d4377a218b40de69a869e7000c15563d0f)]:
  - @peerbit/any-store@2.2.22
  - @peerbit/stream@5.2.8

## 4.3.8

### Patch Changes

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/any-store@2.2.21

## 4.3.7

### Patch Changes

- [#1548](https://github.com/dao-xyz/peerbit/pull/1548) [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Writes no longer wait for best-effort provider announcements. `put`, `putMany`, `putKnown` and `putKnownMany` (and so `SharedLog.append` and document puts) resolve once the blocks are stored locally, so a peer whose only bootstrap never answers no longer waits up to the 2-second bootstrap dial budget on every write. `onPut`/`onPutMany` now run afterwards as bounded background work, and `stop()` discards waiting CIDs and aborts running hooks through a `signal` passed as their new optional second argument. Closing a peer or a log therefore no longer waits for an unanswered provider dial or a congested control send, but a writer that stops right after writing may announce nothing.

  `RemoteBlocks` and `DirectBlock` (in a peerbit client, `peer.services.blocks`) add `waitForStoredNotifications()`, which waits for the announcements of earlier writes; call it before `stop()` when they matter. Constructing either with `awaitPutHooks: true` keeps the previous behaviour of awaiting the hooks inside each write; `Peerbit.create()` does not offer that option. SharedLog and document stores expose neither yet: a SharedLog's block store is `sharedLog.log.blocks`, typed as `Blocks`.

  Duplicate CIDs coalesce, and a write's new CIDs are queued together while fewer than 4096 CIDs wait, so one large write is announced in full. When a write arrives while 4096 or more CIDs wait, its new CIDs are not announced (any that were already waiting still are) and are counted as `dropped` in `getStoredNotificationTelemetry()`. The first overflow of each store generation is logged in the `peerbit:transport:blocks:stored-notifications:warn` scope, and each later overflow once at debug.

  Unless `awaitPutHooks` is set, stores with an `onPutMany` hook, such as the peerbit client's block service and SharedLog block stores, now run one announcement at a time: blocks stored while one runs are announced together by the next call, and an announcement that waits on a congested tracker holds back the rest until it settles or the store stops. `onPutMany` also receives `batch`: true when its CIDs include a write of several blocks, false when they come only from writes of one block each (writes that queued behind a running announcement, or a lone write when `onPutMany` is the only hook). A SharedLog starts its log-wide provider lease only for batches, so whether a writer that does not replicate advertises the whole log no longer depends on whether its single appends happened to queue together. A native document batch is announced as one write.

## 4.3.6

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/any-store-interface@1.1.5
  - @peerbit/cache@3.1.2
  - @peerbit/time@3.0.2
  - @peerbit/any-store@2.2.20
  - @peerbit/stream@5.2.7

## 4.3.5

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`abd53f2`](https://github.com/dao-xyz/peerbit/commit/abd53f2f09ae4cf4fe7fea57760edd17fff13ad7)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/logger@2.0.4
  - @peerbit/stream@5.2.6
  - @peerbit/stream-interface@6.0.18
  - @peerbit/blocks-interface@2.2.3
  - @peerbit/any-store@2.2.19

## 4.3.4

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221), [`d666bc6`](https://github.com/dao-xyz/peerbit/commit/d666bc6de100c49333323d5a7981a77affcc4d32), [`04d6450`](https://github.com/dao-xyz/peerbit/commit/04d6450c01ecaef4c23c5a299d7e4feb6d2eaf58), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/logger@2.0.3
  - @peerbit/stream@5.2.5
  - @peerbit/stream-interface@6.0.17
  - @peerbit/blocks-interface@2.2.2
  - @peerbit/any-store@2.2.18

## 4.3.3

### Patch Changes

- Updated dependencies [[`9e23a57`](https://github.com/dao-xyz/peerbit/commit/9e23a570147e7efaafba19d998c05a6a101dd1be)]:
  - @peerbit/stream@5.2.4
  - @peerbit/blocks-interface@2.2.1

## 4.3.2

### Patch Changes

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/stream@5.2.3

## 4.3.1

### Patch Changes

- Updated dependencies [[`dcd06c8`](https://github.com/dao-xyz/peerbit/commit/dcd06c8368a1773b5a475205637bb3a05fd2700f), [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b), [`284f5c0`](https://github.com/dao-xyz/peerbit/commit/284f5c026574983dea2f7a041b96b9f14fd45251)]:
  - @peerbit/blocks-interface@2.2.1
  - @peerbit/stream@5.2.2

## 4.3.0

### Minor Changes

- [#1416](https://github.com/dao-xyz/peerbit/pull/1416) [`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an opt-in, crash-safe scoped-reference namespace for physical block
  reclamation on Peerbit's built-in persistent Node store. Managed blocks remain
  isolated from legacy raw blocks, unsupported stores fail closed, and public
  health and limit metadata let callers verify the capability before use.

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks-interface@2.2.0

## 4.2.16

### Patch Changes

- [#1405](https://github.com/dao-xyz/peerbit/pull/1405) [`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose immutable local block-store ownership and reclamation metadata through
  `peer.services.blocks`. Built-in stores identify their node-wide block-service
  reference domain, while custom stores fail closed as unknown unless their
  caller supplies an explicit truthful declaration.
- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015)]:
  - @peerbit/blocks-interface@2.1.8

## 4.2.15

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store-interface@1.1.4
  - @peerbit/any-store@2.2.17

## 4.2.14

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
  - @peerbit/any-store@2.2.16
  - @peerbit/blocks-interface@2.1.7

## 4.2.13

### Patch Changes

- [#1345](https://github.com/dao-xyz/peerbit/pull/1345) [`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Widen forced block-provider refreshes past attempted stale hints and prioritize newly discovered candidates in the bounded request set.

## 4.2.12

### Patch Changes

- [#1330](https://github.com/dao-xyz/peerbit/pull/1330) [`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prioritize freshly resolved and currently reachable block providers ahead of stale cached or historical replication candidates.

## 4.2.11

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
  - @peerbit/crypto@3.1.6
  - @peerbit/logger@2.0.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/blocks-interface@2.1.6
  - @peerbit/stream@5.2.1
  - @peerbit/any-store@2.2.15

## 4.2.10

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/stream@5.2.0
  - @peerbit/crypto@3.1.5
  - @peerbit/blocks-interface@2.1.5
  - @peerbit/stream-interface@6.0.15
  - @peerbit/any-store@2.2.14

## 4.2.9

### Patch Changes

- Updated dependencies [[`2a59f05`](https://github.com/dao-xyz/peerbit/commit/2a59f05cfd40b4f9b05d7ef200b256597877cb91)]:
  - @peerbit/stream@5.1.6

## 4.2.8

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/stream@5.1.5
  - @peerbit/blocks-interface@2.1.4

## 4.2.7

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store@2.2.13
  - @peerbit/any-store-interface@1.1.2

## 4.2.6

### Patch Changes

- [#1108](https://github.com/dao-xyz/peerbit/pull/1108) [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound unsolicited raw direct-block responses by retained and pending entries
  and bytes, copy only the block range, and require CID integrity validation
  before cache admission or provider learning. Decoding codecs such as DAG-CBOR
  remain on the requested-read path and are never eagerly materialized. Add
  matching TypeScript/rust-core accounting and TTL behavior plus local telemetry.
  SharedLog now leaves eager retention off unless callers explicitly enable it;
  the requested-read path and wire protocol are unchanged.

- [#1095](https://github.com/dao-xyz/peerbit/pull/1095) [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve foreground read priority through queued, coalesced, and proxied remote block requests while reserving bounded provider capacity for demand reads.

- [#1103](https://github.com/dao-xyz/peerbit/pull/1103) [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Persist verified remote block responses with their known CID, avoiding a redundant full-block hash while retaining response integrity validation.

- [#1104](https://github.com/dao-xyz/peerbit/pull/1104) [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Only learn block response senders as providers after their payload validates against the requested CID.

- [#1107](https://github.com/dao-xyz/peerbit/pull/1107) [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Verify remote block bytes against their CID without decoding DAG-CBOR in the transport.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`8fce4d2`](https://github.com/dao-xyz/peerbit/commit/8fce4d2c4e188590ebde4cc3c88c1005715c6e0f), [`562b6d7`](https://github.com/dao-xyz/peerbit/commit/562b6d7519854249e3a69d139cbc421cc134e356), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253)]:
  - @peerbit/stream@5.1.4
  - @peerbit/cache@3.1.1
  - @peerbit/blocks-interface@2.1.3

## 4.2.5

### Patch Changes

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - @peerbit/stream@5.1.3

## 4.2.4

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/blocks-interface@2.1.2
  - @peerbit/stream@5.1.2
  - @peerbit/stream-interface@6.0.13
  - @peerbit/any-store@2.2.12

## 4.2.3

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

- Updated dependencies [[`7f0805a`](https://github.com/dao-xyz/peerbit/commit/7f0805a523ddaa3bea7f0a11d4abb47e391997e9), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/stream@5.1.1
  - @peerbit/any-store@2.2.11
  - @peerbit/any-store-interface@1.1.1
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/blocks-interface@2.1.1
  - @peerbit/stream-interface@6.0.12
  - @peerbit/cache@3.1.0

## 4.2.2

### Patch Changes

- [#1033](https://github.com/dao-xyz/peerbit/pull/1033) [`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel active relay proxy lookups when the block transport stops, and reject late provider results before they can start a timeout-backed remote read, so shutdown does not wait for the request timeout.

## 4.2.1

### Patch Changes

- [#1006](https://github.com/dao-xyz/peerbit/pull/1006) [`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-backbone handling of entries with next-dependencies and surface RPC codec failures
  - blocks: RemoteBlocks exposes `putKnownManyColumns` (delegating to its local store) when the local store supports it, so the log's columnar raw-receive fast path keeps engaging through the wrapper.
  - shared-log: always open the log on RemoteBlocks (whose local layer already is the native block store when the backbone is active). A replicate:false observer previously got the raw native store, which drops the remote options joins rely on — syncing a head whose parents were not local reported "sync OK" while persisting nothing, so a subsequent `log.get(head)` missed and document resolution returned null (hit by any `remote: { replicate: true }` document query for a head with `meta.next`, e.g. file-share ready-manifests).
  - log: prepared native entries built with `cachePreparedEntries: false` now remember their signer, so `entry.publicKeys` works even while payload/signature bytes live only in the native store. Chained puts (`meta: { next: [...] }`) previously crashed with "Missing data" when the document index commit read the hollow entry's public keys.
  - document: the `keep: "self"` predicate now resolves signer keys via `getPublicKeys` (tolerant of prepared native entries) instead of the throwing `signatures` getter, and treats an unknowable signer as not-ours instead of failing the prune evaluation.
  - rpc: BorshErrors past the envelope decode are no longer swallowed as "message for a different namespace" — they are logged with their stage (request decode, response encode/decode) and dispatched as a typed `codecError` event, so payloads that fail to (de)serialize no longer disappear into silent request timeouts.

## 4.2.0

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
  - @peerbit/blocks-interface@2.1.0
  - @peerbit/cache@3.1.0
  - @peerbit/crypto@3.1.2
  - @peerbit/stream@5.1.0
  - @peerbit/stream-interface@6.0.11
  - @peerbit/any-store@2.2.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.0 to 1.0.1
    - @peerbit/blocks-interface bumped from 1.0.0 to 1.0.1
    - @peerbit/crypto bumped from 1.0.0 to 1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.1 to 1.0.2
    - @peerbit/blocks-interface bumped from 1.0.1 to 1.0.2
    - @peerbit/crypto bumped from 1.0.1 to 1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.2 to 1.0.3
    - @peerbit/blocks-interface bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.8 to 1.0.9
    - @peerbit/blocks-interface bumped from 1.0.6 to 1.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.1.0 to 1.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.11 to 1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.14 to 1.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.2.0 to 1.2.1
    - @peerbit/stream bumped from 1.0.15 to 1.0.16
    - @peerbit/blocks-interface bumped from 1.1.1 to 1.1.2
    - @peerbit/crypto bumped from 1.0.8 to 1.0.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.17 to 1.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.19 to 1.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.0 to ^1.0.1
    - @peerbit/stream bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.1 to ^1.0.2
    - @peerbit/stream bumped from 2.0.1 to 2.0.2
    - @peerbit/blocks-interface bumped from 1.2.0 to 1.2.1
    - @peerbit/crypto bumped from 2.0.0 to 2.1.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.2 to ^1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.3 to ^1.0.4
    - @peerbit/stream bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.4 to ^1.0.5
    - @peerbit/stream bumped from 2.0.4 to 2.0.5
    - @peerbit/blocks-interface bumped from 1.2.1 to 1.2.2
    - @peerbit/crypto bumped from 2.1.0 to 2.1.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.6 to 3.0.0
    - @peerbit/blocks-interface bumped from 1.2.2 to 1.2.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.5 to ^1.0.6
    - @peerbit/stream bumped from 3.0.0 to 3.0.1
    - @peerbit/blocks-interface bumped from 1.2.3 to 1.2.4
    - @peerbit/crypto bumped from 2.1.1 to 2.1.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.6 to ^1.0.7
    - @peerbit/stream bumped from 3.0.1 to 3.0.2
    - @peerbit/blocks-interface bumped from 1.2.4 to 1.2.5
    - @peerbit/crypto bumped from 2.1.2 to 2.1.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.4 to 3.0.5
    - @peerbit/blocks-interface bumped from 1.2.7 to 1.2.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.9 to ^1.0.10
    - @peerbit/stream bumped from 3.0.5 to 3.0.6
    - @peerbit/blocks-interface bumped from 1.2.8 to 1.2.9
    - @peerbit/crypto bumped from 2.1.5 to 2.1.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.7 to 3.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.8 to 3.0.9
    - @peerbit/blocks-interface bumped from 1.2.10 to 1.2.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.10 to ^1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.11 to ^1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.10 to 3.0.11
    - @peerbit/blocks-interface bumped from 1.2.12 to 1.2.13

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.11 to 3.1.0
    - @peerbit/blocks-interface bumped from 1.2.13 to 1.2.14
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.1 to 2.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.0 to 3.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.1 to 3.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.2 to 4.0.0
    - @peerbit/blocks-interface bumped from 1.2.14 to 1.2.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.0 to 4.0.1
    - @peerbit/blocks-interface bumped from 1.2.15 to 1.2.16

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.14 to ^1.0.15
    - @peerbit/stream bumped from 4.0.2 to 4.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.15 to ^2.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.0 to ^2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.1 to ^2.0.2
    - @peerbit/stream bumped from 4.0.4 to 4.0.5
    - @peerbit/blocks-interface bumped from 1.2.18 to 1.2.19
    - @peerbit/crypto bumped from 2.1.7 to 2.2.0

## [4.1.9](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.8...blocks-v4.1.9) (2026-05-26)

### Bug Fixes

- **blocks:** catch LEVEL_DATABASE_NOT_OPEN in put() after stop() ([0449821](https://github.com/dao-xyz/peerbit/commit/0449821346d6bdc43c0793b5a95a0280fdcb5e31))

### Refactors

- **shared-log:** centralize priority semantics ([bd05005](https://github.com/dao-xyz/peerbit/commit/bd05005a50b0e0d98cb12a03d3227f7d6d2ed277))
- **shared-log:** centralize priority semantics ([041c962](https://github.com/dao-xyz/peerbit/commit/041c962be235749d35ca198592341623e9d649b5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.12
    - @peerbit/stream bumped to 5.0.17
    - @peerbit/stream-interface bumped to 6.0.10

## [4.1.8](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.7...blocks-v4.1.8) (2026-05-05)

### Bug Fixes

- improve remote reads under contention ([db27286](https://github.com/dao-xyz/peerbit/commit/db27286a7b91a9ec9d53babb7cd48e2c9e58d0b9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.16

## [4.1.7](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.6...blocks-v4.1.7) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.15

## [4.1.6](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.5...blocks-v4.1.6) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.14

## [4.1.5](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.4...blocks-v4.1.5) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.13

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.3...blocks-v4.1.4) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.11
    - @peerbit/stream bumped to 5.0.12
    - @peerbit/stream-interface bumped to 6.0.9

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.2...blocks-v4.1.3) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.10
    - @peerbit/stream bumped to 5.0.11
    - @peerbit/stream-interface bumped to 6.0.8

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.1...blocks-v4.1.2) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.9
    - @peerbit/stream bumped to 5.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.5

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/blocks-v4.1.0...blocks-v4.1.1) (2026-04-28)

### Bug Fixes

- **blocks:** widen in-flight provider hints ([a4416b7](https://github.com/dao-xyz/peerbit/commit/a4416b752783bb4dd199f72d263916416e49c39f))
- **blocks:** widen in-flight provider hints ([6d55e98](https://github.com/dao-xyz/peerbit/commit/6d55e984442229d7afb814cb24f7e336e8c69362))

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.11...blocks-v4.1.0) (2026-04-14)

### Features

- **blocks:** wake pending gets from provider watches ([ffc0f93](https://github.com/dao-xyz/peerbit/commit/ffc0f9322056d466034c467ebf82a0b08cdd5c93))
- **blocks:** wake pending reads from provider watches ([0720fe5](https://github.com/dao-xyz/peerbit/commit/0720fe5f0c810f0aa256cd97794b171448b2bdcb))

### Bug Fixes

- **blocks:** retry provider discovery sooner for pending gets ([#724](https://github.com/dao-xyz/peerbit/issues/724)) ([8aa1702](https://github.com/dao-xyz/peerbit/commit/8aa1702074204ce11aee94674adc3c4deb3aade5))

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.10...blocks-v4.0.11) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.9
    - @peerbit/blocks-interface bumped to 2.0.8
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/stream bumped to 5.0.9
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.4

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.9...blocks-v4.0.10) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.8
    - @peerbit/stream bumped to 5.0.8
    - @peerbit/blocks-interface bumped to 2.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.3

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.8...blocks-v4.0.9) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.7

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.7...blocks-v4.0.8) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.6
    - @peerbit/stream-interface bumped to 6.0.6
    - @peerbit/blocks-interface bumped to 2.0.6

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.6...blocks-v4.0.7) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.7
    - @peerbit/stream bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.5
    - @peerbit/blocks-interface bumped to 2.0.5
    - @peerbit/crypto bumped to 3.1.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.2

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.5...blocks-v4.0.6) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.4
    - @peerbit/stream-interface bumped to 6.0.4
    - @peerbit/blocks-interface bumped to 2.0.4

## [4.0.5](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.4...blocks-v4.0.5) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.6
    - @peerbit/stream bumped to 5.0.3
    - @peerbit/stream-interface bumped to 6.0.3
    - @peerbit/blocks-interface bumped to 2.0.3
    - @peerbit/crypto bumped to 3.0.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.1

## [4.0.4](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.3...blocks-v4.0.4) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.2
    - @peerbit/stream-interface bumped to 6.0.2
    - @peerbit/blocks-interface bumped to 2.0.2

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.2...blocks-v4.0.3) (2026-03-08)

### Bug Fixes

- stabilize file-share refresh catch-up under churn ([#647](https://github.com/dao-xyz/peerbit/issues/647)) ([cba1bcc](https://github.com/dao-xyz/peerbit/commit/cba1bcc80af7ef5190f6e9154e5c8670db6853e5))

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.1...blocks-v4.0.2) (2026-03-08)

### Bug Fixes

- recover file-share block fetches after refresh churn ([5d63b4f](https://github.com/dao-xyz/peerbit/commit/5d63b4f3c619c1965572ee8bc8d11e0a1c0d0360))
- **shared-log:** widen block retry provider fallbacks ([f0f53b3](https://github.com/dao-xyz/peerbit/commit/f0f53b3753c53e828197c31f0d155dcb28dc5ffc))

## [4.0.1](https://github.com/dao-xyz/peerbit/compare/blocks-v4.0.0...blocks-v4.0.1) (2026-03-08)

### Bug Fixes

- **blocks:** stabilize late joins during active upload ([a7c7b36](https://github.com/dao-xyz/peerbit/commit/a7c7b36d00fba6590a7b5b7451944d1a881762a6))
- **stream:** bound outbound queue backpressure ([73058b3](https://github.com/dao-xyz/peerbit/commit/73058b37117a02242079becc1bd900bf8d889b82))

### Refactors

- **stream:** add request transport context ([e7625b2](https://github.com/dao-xyz/peerbit/commit/e7625b281ec919c18c2ba28724a8eee02a3b3081))
- **stream:** add response publish helper ([0455c79](https://github.com/dao-xyz/peerbit/commit/0455c7991a5e99120b9337774abcf69bbfe2c708))
- **stream:** inherit response transport hints from requests ([cc853c0](https://github.com/dao-xyz/peerbit/commit/cc853c087fd31a7f7b5964f8b05722f500a8d2f2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.1
    - @peerbit/stream-interface bumped to 6.0.1
    - @peerbit/blocks-interface bumped to 2.0.1

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.8...blocks-v4.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.5
    - @peerbit/cache bumped to 3.0.0
    - @peerbit/stream bumped to 5.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
    - @peerbit/blocks-interface bumped to 2.0.0
    - @peerbit/crypto bumped to 3.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.0

## [3.1.8](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.7...blocks-v3.1.8) (2026-01-24)

### Bug Fixes

- **blocks:** handle delivery errors in publish and fetch request handling ([5fdadce](https://github.com/dao-xyz/peerbit/commit/5fdadce6269cd4591131941f27a4b95f2814820e))

## [3.1.7](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.6...blocks-v3.1.7) (2026-01-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 4.6.0
    - @peerbit/stream-interface bumped to 5.4.0
    - @peerbit/blocks-interface bumped to 1.5.2

## [3.1.6](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.5...blocks-v3.1.6) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 4.5.3

## [3.1.5](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.4...blocks-v3.1.5) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.4
    - @peerbit/stream bumped to 4.5.2
    - @peerbit/stream-interface bumped to 5.3.1
    - @peerbit/blocks-interface bumped to 1.5.1
    - @peerbit/crypto bumped to 2.4.1

## [3.1.4](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.3...blocks-v3.1.4) (2025-12-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.3

## [3.1.3](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.2...blocks-v3.1.3) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.2

## [3.1.2](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.1...blocks-v3.1.2) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 4.5.1

## [3.1.1](https://github.com/dao-xyz/peerbit/compare/blocks-v3.1.0...blocks-v3.1.1) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.1

## [3.1.0](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.15...blocks-v3.1.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.0
    - @peerbit/any-store-interface bumped to 1.1.0
    - @peerbit/cache bumped to 2.2.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/stream bumped to 4.5.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/time bumped to 2.3.0
    - @peerbit/blocks-interface bumped to 1.5.0
    - @peerbit/crypto bumped to 2.4.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.2.0

## [3.0.15](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.14...blocks-v3.0.15) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.16
    - @peerbit/stream bumped to 4.4.7
    - @peerbit/stream-interface bumped to 5.2.10
    - @peerbit/blocks-interface bumped to 1.4.14
    - @peerbit/crypto bumped to 2.3.13

## [3.0.14](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.13...blocks-v3.0.14) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- handle missing deps ([1249ff6](https://github.com/dao-xyz/peerbit/commit/1249ff601602d274c3c4bd81ed811667288d3985))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.15
    - @peerbit/any-store-interface bumped to 1.0.1
    - @peerbit/cache bumped to 2.1.5
    - @peerbit/stream bumped to 4.4.6
    - @peerbit/stream-interface bumped to 5.2.9
    - @peerbit/blocks-interface bumped to 1.4.13
    - @peerbit/crypto bumped to 2.3.12
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.1.21

## [3.0.13](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.12...blocks-v3.0.13) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.4 to 4.4.5

## [3.0.12](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.11...blocks-v3.0.12) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.3 to 4.4.4
    - @peerbit/blocks-interface bumped from 1.4.11 to 1.4.12

## [3.0.11](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.10...blocks-v3.0.11) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.2 to 4.4.3
    - @peerbit/blocks-interface bumped from 1.4.10 to 1.4.11

## [3.0.10](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.9...blocks-v3.0.10) (2025-09-24)

### Bug Fixes

- improved waitFor api to handle ([967dd46](https://github.com/dao-xyz/peerbit/commit/967dd46c77f18f2830b0e50813ad974da044b985))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.1 to 4.4.2
    - @peerbit/blocks-interface bumped from 1.4.9 to 1.4.10

## [3.0.9](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.8...blocks-v3.0.9) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.0 to 4.4.1

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.7...blocks-v3.0.8) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.10 to 4.4.0

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.6...blocks-v3.0.7) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.9 to 4.3.10
    - @peerbit/blocks-interface bumped from 1.4.8 to 1.4.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.19 to 2.1.20

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.5...blocks-v3.0.6) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.13 to ^2.1.14
    - @peerbit/stream bumped from 4.3.8 to 4.3.9

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.4...blocks-v3.0.5) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.12 to ^2.1.13
    - @peerbit/stream bumped from 4.3.7 to 4.3.8
    - @peerbit/blocks-interface bumped from 1.4.7 to 1.4.8
    - @peerbit/crypto bumped from 2.3.10 to 2.3.11

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.3...blocks-v3.0.4) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.11 to ^2.1.12
    - @peerbit/stream bumped from 4.3.6 to 4.3.7
    - @peerbit/blocks-interface bumped from 1.4.6 to 1.4.7
    - @peerbit/crypto bumped from 2.3.9 to 2.3.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.18 to 2.1.19

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.2...blocks-v3.0.3) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.5 to 4.3.6
    - @peerbit/blocks-interface bumped from 1.4.5 to 1.4.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.17 to 2.1.18

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.1...blocks-v3.0.2) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.10 to ^2.1.11
    - @peerbit/stream bumped from 4.3.4 to 4.3.5
    - @peerbit/blocks-interface bumped from 1.4.4 to 1.4.5
    - @peerbit/crypto bumped from 2.3.8 to 2.3.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.16 to 2.1.17

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/blocks-v3.0.0...blocks-v3.0.1) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.9 to ^2.1.10

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/blocks-v2.3.4...blocks-v3.0.0) (2025-04-28)

### ⚠ BREAKING CHANGES

- rename earlyBlocks property to eagerBlocks property

### Bug Fixes

- rename earlyBlocks property to eagerBlocks property ([6f83bc9](https://github.com/dao-xyz/peerbit/commit/6f83bc971d32edeee02b01aa6ae4e2131d140368))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.3 to 4.3.4

## [2.3.4](https://github.com/dao-xyz/peerbit/compare/blocks-v2.3.3...blocks-v2.3.4) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.8 to ^2.1.9
    - @peerbit/stream bumped from 4.3.2 to 4.3.3
    - @peerbit/blocks-interface bumped from 1.4.3 to 1.4.4
    - @peerbit/crypto bumped from 2.3.7 to 2.3.8

## [2.3.3](https://github.com/dao-xyz/peerbit/compare/blocks-v2.3.2...blocks-v2.3.3) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.1 to 4.3.2
    - @peerbit/blocks-interface bumped from 1.4.2 to 1.4.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.15 to 2.1.16

## [2.3.2](https://github.com/dao-xyz/peerbit/compare/blocks-v2.3.1...blocks-v2.3.2) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.7 to ^2.1.8
    - @peerbit/stream bumped from 4.3.0 to 4.3.1
    - @peerbit/blocks-interface bumped from 1.4.1 to 1.4.2
    - @peerbit/crypto bumped from 2.3.6 to 2.3.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.14 to 2.1.15

## [2.3.1](https://github.com/dao-xyz/peerbit/compare/blocks-v2.3.0...blocks-v2.3.1) (2025-03-30)

### Bug Fixes

- assign addresses to subprograms and store subprogram in block store if they are opened using a weak reference ([9930e60](https://github.com/dao-xyz/peerbit/commit/9930e60dd6f23bd2473088201dd8ff048521e658))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from 1.4.0 to 1.4.1

## [2.3.0](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.8...blocks-v2.3.0) (2025-03-29)

### Features

- maybePut ([539a323](https://github.com/dao-xyz/peerbit/commit/539a323bf4b77553f26c87451fe4cc1abfaeddbf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from 1.3.14 to 1.4.0

## [2.2.8](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.7...blocks-v2.2.8) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.6 to 4.3.0
    - @peerbit/blocks-interface bumped from 1.3.13 to 1.3.14

## [2.2.7](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.6...blocks-v2.2.7) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.6 to ^2.1.7
    - @peerbit/stream bumped from 4.2.5 to 4.2.6
    - @peerbit/blocks-interface bumped from 1.3.12 to 1.3.13
    - @peerbit/crypto bumped from 2.3.5 to 2.3.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.13 to 2.1.14

## [2.2.6](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.5...blocks-v2.2.6) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.5 to ^2.1.6

## [2.2.5](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.4...blocks-v2.2.5) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.4 to 4.2.5

## [2.2.4](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.3...blocks-v2.2.4) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.3 to 4.2.4
    - @peerbit/blocks-interface bumped from 1.3.11 to 1.3.12
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.12 to 2.1.13

## [2.2.3](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.2...blocks-v2.2.3) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.4 to ^2.1.5
    - @peerbit/stream bumped from 4.2.2 to 4.2.3
    - @peerbit/blocks-interface bumped from 1.3.10 to 1.3.11
    - @peerbit/crypto bumped from 2.3.4 to 2.3.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.11 to 2.1.12

## [2.2.2](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.1...blocks-v2.2.2) (2025-02-20)

### Bug Fixes

- prevent unecessary message publishing when there are no remote recipents ([e6e9b55](https://github.com/dao-xyz/peerbit/commit/e6e9b55304858f1955fecd1195527377dad0dad1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.3 to ^2.1.4
    - @peerbit/stream bumped from 4.2.1 to 4.2.2
    - @peerbit/blocks-interface bumped from 1.3.9 to 1.3.10
    - @peerbit/crypto bumped from 2.3.3 to 2.3.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.10 to 2.1.11

## [2.2.1](https://github.com/dao-xyz/peerbit/compare/blocks-v2.2.0...blocks-v2.2.1) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.0 to 4.2.1

## [2.2.0](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.10...blocks-v2.2.0) (2025-01-17)

### Features

- earlyBlocks options, cache blocks before requesting them ([f5afead](https://github.com/dao-xyz/peerbit/commit/f5afead3ac0508b7a61d72b911fc27a9f9f173ee))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.2 to ^2.1.3
    - @peerbit/stream bumped from 4.1.4 to 4.2.0
    - @peerbit/blocks-interface bumped from 1.3.8 to 1.3.9
    - @peerbit/crypto bumped from 2.3.2 to 2.3.3

## [2.1.10](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.9...blocks-v2.1.10) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.3 to 4.1.4

## [2.1.9](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.8...blocks-v2.1.9) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.2 to 4.1.3
    - @peerbit/blocks-interface bumped from 1.3.7 to 1.3.8
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.9 to 2.1.10

## [2.1.8](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.7...blocks-v2.1.8) (2024-10-28)

### Bug Fixes

- update libp2p ([c679a0d](https://github.com/dao-xyz/peerbit/commit/c679a0df22e2c2927421f16ff7ddd061e514a28a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.1 to 4.1.2
    - @peerbit/blocks-interface bumped from 1.3.6 to 1.3.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.8 to 2.1.9

## [2.1.7](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.6...blocks-v2.1.7) (2024-10-28)

### Bug Fixes

- update libp2p ([c577601](https://github.com/dao-xyz/peerbit/commit/c577601f95d1db6de37a40c5367806ad6dbe15f7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.0 to 4.1.1
    - @peerbit/blocks-interface bumped from 1.3.5 to 1.3.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.7 to 2.1.8

## [2.1.6](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.5...blocks-v2.1.6) (2024-10-21)

### Bug Fixes

- refactor remote fetch settings ([d2c5598](https://github.com/dao-xyz/peerbit/commit/d2c559879144cbd112e614164d1888d6afe79c2e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from 1.3.4 to 1.3.5

## [2.1.5](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.4...blocks-v2.1.5) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.10 to 4.1.0
    - @peerbit/blocks-interface bumped from 1.3.3 to 1.3.4

## [2.1.4](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.3...blocks-v2.1.4) (2024-10-13)

### Bug Fixes

- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.9 to 4.0.10
    - @peerbit/blocks-interface bumped from 1.3.2 to 1.3.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.6 to 2.1.7

## [2.1.3](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.2...blocks-v2.1.3) (2024-10-11)

### Bug Fixes

- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.1 to ^2.1.2
    - @peerbit/stream bumped from 4.0.8 to 4.0.9
    - @peerbit/blocks-interface bumped from 1.3.1 to 1.3.2
    - @peerbit/crypto bumped from 2.3.1 to 2.3.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.5 to 2.1.6

## [2.1.2](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.1...blocks-v2.1.2) (2024-09-01)

### Bug Fixes

- bump libp2p ([b064d22](https://github.com/dao-xyz/peerbit/commit/b064d228eaf7da2ef9da3dff95616dc00a31d9de))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.1.0 to ^2.1.1
    - @peerbit/stream bumped from 4.0.7 to 4.0.8
    - @peerbit/blocks-interface bumped from 1.3.0 to 1.3.1
    - @peerbit/crypto bumped from 2.3.0 to 2.3.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.4 to 2.1.5

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/blocks-v2.1.0...blocks-v2.1.1) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.6 to 4.0.7

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.32...blocks-v2.1.0) (2024-07-20)

### Features

- add api for determining if persistant ([bc9e218](https://github.com/dao-xyz/peerbit/commit/bc9e218651a086ded8e7eaebaf15f3ce0db176d0))

### Bug Fixes

- extract some utility methods to the interface package ([e9cf681](https://github.com/dao-xyz/peerbit/commit/e9cf68180491b09eb490ec95ccc63b0f66b37a96))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))
- update libp2p ([87c3374](https://github.com/dao-xyz/peerbit/commit/87c33746b3fe9643327f7b7229e97c7028b8f844))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^2.0.2 to ^2.1.0
    - @peerbit/stream bumped from 4.0.5 to 4.0.6
    - @peerbit/blocks-interface bumped from 1.2.19 to 1.3.0
    - @peerbit/crypto bumped from 2.2.0 to 2.3.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.3 to 2.1.4

## [2.0.31](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.30...blocks-v2.0.31) (2024-02-10)

### Bug Fixes

- update libp2p ([46bfe1b](https://github.com/dao-xyz/peerbit/commit/46bfe1bf513c5932eee8428f9390509978e09f43))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.3 to 4.0.4
    - @peerbit/blocks-interface bumped from 1.2.17 to 1.2.18
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.2 to 2.1.3

## [2.0.27](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.26...blocks-v2.0.27) (2024-02-02)

### Bug Fixes

- prevent nullpointer when stopping when already stopped ([70b2ad9](https://github.com/dao-xyz/peerbit/commit/70b2ad904e41d92baa84bfa7be72057eb95ae5f1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.13 to ^1.0.14
    - @peerbit/stream bumped from 4.0.1 to 4.0.2
    - @peerbit/blocks-interface bumped from 1.2.16 to 1.2.17

## [2.0.20](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.19...blocks-v2.0.20) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.12 to ^1.0.13
    - @peerbit/stream bumped from 3.0.9 to 3.0.10
    - @peerbit/blocks-interface bumped from 1.2.11 to 1.2.12
    - @peerbit/crypto bumped from 2.1.6 to 2.1.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.0 to 2.1.1

## [2.0.15](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.14...blocks-v2.0.15) (2024-01-20)

### Bug Fixes

- rm signaturePolicy property ([003556c](https://github.com/dao-xyz/peerbit/commit/003556c1475a6a68dda08fc1560d70dde1f5ad17))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.6 to 3.0.7
    - @peerbit/blocks-interface bumped from 1.2.9 to 1.2.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.6 to 2.1.0

## [2.0.12](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.11...blocks-v2.0.12) (2024-01-17)

### Bug Fixes

- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.8 to ^1.0.9
    - @peerbit/stream bumped from 3.0.3 to 3.0.4
    - @peerbit/blocks-interface bumped from 1.2.6 to 1.2.7
    - @peerbit/crypto bumped from 2.1.4 to 2.1.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.4 to 2.0.5

## [2.0.11](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.10...blocks-v2.0.11) (2024-01-16)

### Bug Fixes

- move movering average tracker to time package ([0376928](https://github.com/dao-xyz/peerbit/commit/0376928b6929e97366e993ca3e927348d804ae32))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^1.0.7 to ^1.0.8
    - @peerbit/stream bumped from 3.0.2 to 3.0.3
    - @peerbit/blocks-interface bumped from 1.2.5 to 1.2.6
    - @peerbit/crypto bumped from 2.1.3 to 2.1.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.3 to 2.0.4

## [2.0.4](https://github.com/dao-xyz/peerbit/compare/blocks-v2.0.3...blocks-v2.0.4) (2024-01-02)

### Bug Fixes

- make blocks propagate over hops ([1474397](https://github.com/dao-xyz/peerbit/commit/147439700784d72d4944cfa3960a97dfa900a750))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.2 to 2.0.3

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/blocks-v1.1.7...blocks-v2.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- add size property ([c3c56a2](https://github.com/dao-xyz/peerbit/commit/c3c56a289a1691defbd5bd024490949e2cbbde68))
- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- improve assertions ([6cbceb4](https://github.com/dao-xyz/peerbit/commit/6cbceb4ed68b79c5ba9dc97faf3c459353ac980b))
- refactor remote block retreival ([ee590f9](https://github.com/dao-xyz/peerbit/commit/ee590f96136315777c87406f66df306b91c1ac5b))
- remove level dep ([422822a](https://github.com/dao-xyz/peerbit/commit/422822a8c6a7b6f2ed0ceea53680833b4f81b758))
- rm unused imports ([89837fe](https://github.com/dao-xyz/peerbit/commit/89837fe869ad14e322c74389cdd6a35f4622c4c7))
- update libp2p ([d555de1](https://github.com/dao-xyz/peerbit/commit/d555de1e3c3f306277cb1cdc22b69a9c3ffd3f86))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped from ^0.0.1 to ^1.0.0
    - @peerbit/stream bumped from 1.0.20 to 2.0.0
    - @peerbit/blocks-interface bumped from 1.1.3 to 1.2.0
    - @peerbit/crypto bumped from 1.0.10 to 2.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.8 to 2.0.0

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/blocks-v1.1.5...blocks-v1.1.6) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.18 to 1.0.19
    - @peerbit/blocks-interface bumped from 1.1.2 to 1.1.3
    - @peerbit/crypto bumped from 1.0.9 to 1.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.7 to 1.0.8

## [1.1.4](https://github.com/dao-xyz/peerbit/compare/blocks-v1.1.3...blocks-v1.1.4) (2023-09-12)

### Bug Fixes

- manage joining peers on get before first publish ([8a92549](https://github.com/dao-xyz/peerbit/commit/8a925497fa340acf81a643e89ec43eb4b69be5f3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.16 to 1.0.17

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/blocks-v1.1.0...blocks-v1.1.1) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.13 to 1.0.14
    - @peerbit/blocks-interface bumped from 1.1.0 to 1.1.1
    - @peerbit/crypto bumped from 1.0.7 to 1.0.8

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.14...blocks-v1.1.0) (2023-09-06)

### Features

- store iterator ([63535ab](https://github.com/dao-xyz/peerbit/commit/63535ab252995334b72d6f65d9c04d39ca2065e5))

### Bug Fixes

- update to 0.46.9 ([f6bf439](https://github.com/dao-xyz/peerbit/commit/f6bf4398e4caf7472cdfa4296990d0518c295e4c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.1.1 to 1.2.0
    - @peerbit/stream bumped from 1.0.12 to 1.0.13
    - @peerbit/blocks-interface bumped from 1.0.9 to 1.1.0
    - @peerbit/crypto bumped from 1.0.6 to 1.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.5 to 1.0.6

## [1.0.13](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.12...blocks-v1.0.13) (2023-09-03)

### Bug Fixes

- downgrade to libp2p 0.46.6 ([bd7418e](https://github.com/dao-xyz/peerbit/commit/bd7418e0f36867ea5995abde98ecfd3880ccfaaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.10 to 1.0.11
    - @peerbit/blocks-interface bumped from 1.0.8 to 1.0.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.5

## [1.0.11](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.10...blocks-v1.0.11) (2023-09-02)

### Bug Fixes

- clear fetch queue before stopping ([82e570c](https://github.com/dao-xyz/peerbit/commit/82e570cc0d1bf6da873a1f6726b500535342a9b2))
- queue block fetch request to prevent OOM ([602edf2](https://github.com/dao-xyz/peerbit/commit/602edf264f66e7a898d82bff67126cc77e47dcdd))
- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.3 to 1.1.0
    - @peerbit/stream bumped from 1.0.9 to 1.0.10
    - @peerbit/blocks-interface bumped from 1.0.7 to 1.0.8
    - @peerbit/crypto bumped from 1.0.5 to 1.0.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

## [1.0.8](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.7...blocks-v1.0.8) (2023-08-06)

### Bug Fixes

- await for rm ([aafe9a3](https://github.com/dao-xyz/peerbit/commit/aafe9a31b214e9dc4aa1326a252424fe39578fea))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.7 to 1.0.8
    - @peerbit/blocks-interface bumped from 1.0.5 to 1.0.6
    - @peerbit/crypto bumped from 1.0.4 to 1.0.5

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.5...blocks-v1.0.6) (2023-07-18)

### Bug Fixes

- refactor ([751a3f3](https://github.com/dao-xyz/peerbit/commit/751a3f365f405b332a227203f65d4b3e278ca49d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.1 to 1.0.2
    - @peerbit/stream bumped from 1.0.5 to 1.0.6
    - @peerbit/blocks-interface bumped from 1.0.4 to 1.0.5
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.1 to 1.0.2

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/blocks-v1.0.4...blocks-v1.0.5) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 1.0.0 to 1.0.1
    - @peerbit/stream bumped from 1.0.4 to 1.0.5
    - @peerbit/blocks-interface bumped from 1.0.3 to 1.0.4
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.0 to 1.0.1

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- client abstraction

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))

### Bug Fixes

- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 0.0.9 to 1.0.0
    - @peerbit/stream bumped from 1.0.4 to 1.0.0
    - @peerbit/crypto bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.0

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-block-v1.0.3...libp2p-direct-block-v1.0.4) (2023-06-15)

### Bug Fixes

- bump dependencies ([8a8fd44](https://github.com/dao-xyz/peerbit/commit/8a8fd440149a966337382db77afe1071141e5c74))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from 0.0.8 to 0.0.9
    - @peerbit/stream bumped from 1.0.3 to 1.0.4
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-block-v1.0.0-alpha1...libp2p-direct-block-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))
- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.2 to 1.0.3
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

## [1.0.0-alpha1](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-block-v1.0.0-alpha1...libp2p-direct-block-v1.0.0-alpha1) (2023-06-14)

### Bug Fixes

- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- simplified identity handling

### Features

- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 0.5.3 to 1.0.0-alpha1
    - @peerbit/crypto bumped from 0.1.16 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 0.5.3 to 1.0.0-alpha1

## @peerbit/blocks [0.5.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/blocks@0.5.2...@peerbit/blocks@0.5.3) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/lazy-level:** upgraded to 0.0.8
- **@peerbit/stream:** upgraded to 0.5.3
- **@peerbit/crypto:** upgraded to 0.1.16
- **@peerbit/libp2p-test-utils:** upgraded to 0.5.3
