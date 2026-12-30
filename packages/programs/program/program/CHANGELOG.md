# Changelog

## 6.0.74

### Patch Changes

- [#1639](https://github.com/dao-xyz/peerbit/pull/1639) [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve close and drop failures even when a cleanup promise rejects without a reason. Retrying shutdown no longer flushes unpublished coordinates through an already closed adapter.

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555)]:
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/blocks@4.3.9
  - @peerbit/pubsub@5.4.18
  - @peerbit/keychain@1.2.22

## 6.0.73

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.3.8
  - @peerbit/keychain@1.2.21

## 6.0.72

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b)]:
  - @peerbit/blocks@4.3.7
  - @peerbit/pubsub@5.4.17

## 6.0.71

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/any-store-interface@1.1.5
  - @peerbit/time@3.0.2
  - @peerbit/blocks@4.3.6
  - @peerbit/pubsub@5.4.16
  - @peerbit/keychain@1.2.20

## 6.0.70

### Patch Changes

- [#1489](https://github.com/dao-xyz/peerbit/pull/1489) [`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Forward caller cancellation to the neighbor probes in `Program.waitFor`, preserving the abort reason and skipping subsequent subscriber requests when aborted during those probes. Ordinary neighbor failures remain best-effort; readiness polling and timeout defaults are unchanged.

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27)]:
  - @peerbit/pubsub@5.4.15
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - @peerbit/keychain@1.2.19
  - @peerbit/logger@2.0.4
  - @peerbit/pubsub-interface@5.2.4
  - @peerbit/stream-interface@6.0.18
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/blocks-interface@2.2.3

## 6.0.69

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/keychain@1.2.18
  - @peerbit/logger@2.0.3
  - @peerbit/pubsub-interface@5.2.3
  - @peerbit/stream-interface@6.0.17
  - @peerbit/blocks-interface@2.2.2
  - @peerbit/indexer-interface@3.1.1

## 6.0.68

### Patch Changes

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359)]:
  - @peerbit/pubsub@5.4.13

## 6.0.67

### Patch Changes

- Updated dependencies [[`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/pubsub@5.4.12

## 6.0.66

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11

## 6.0.65

### Patch Changes

- Updated dependencies [[`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/pubsub@5.4.10
  - @peerbit/blocks@4.3.3
  - @peerbit/blocks-interface@2.2.1

## 6.0.64

### Patch Changes

- Updated dependencies [[`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/pubsub@5.4.9

## 6.0.63

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0

## 6.0.62

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8

## 6.0.61

### Patch Changes

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/pubsub@5.4.7
  - @peerbit/blocks@4.3.2

## 6.0.60

### Patch Changes

- Updated dependencies [[`dcd06c8`](https://github.com/dao-xyz/peerbit/commit/dcd06c8368a1773b5a475205637bb3a05fd2700f), [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b)]:
  - @peerbit/blocks-interface@2.2.1
  - @peerbit/pubsub@5.4.6
  - @peerbit/blocks@4.3.1

## 6.0.59

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks-interface@2.2.0
  - @peerbit/blocks@4.3.0

## 6.0.58

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015), [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b)]:
  - @peerbit/blocks-interface@2.1.8
  - @peerbit/blocks@4.2.16
  - @peerbit/pubsub@5.4.5

## 6.0.57

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store-interface@1.1.4
  - @peerbit/blocks@4.2.15
  - @peerbit/pubsub@5.4.4
  - @peerbit/keychain@1.2.17

## 6.0.56

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/any-store-interface@1.1.3
  - @peerbit/indexer-interface@3.0.13
  - @peerbit/blocks-interface@2.1.7
  - @peerbit/blocks@4.2.14
  - @peerbit/pubsub@5.4.3
  - @peerbit/keychain@1.2.16

## 6.0.55

### Patch Changes

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13

## 6.0.54

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12

## 6.0.53

### Patch Changes

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - @peerbit/blocks@4.2.12

## 6.0.52

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11

## 6.0.51

### Patch Changes

- [#1278](https://github.com/dao-xyz/peerbit/pull/1278) [`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix the `NotStartedError: Not started` crash when a `Documents` store is closed while replication is still joining entries.

  `Documents` owns two sub-programs: `log` (a `SharedLog`, the source of changes) and `_index` (a `DocumentIndex`, a view derived from it). `Program` tore all children down concurrently, so `DocumentIndex.close()` -> `indexer.stop()` could finish while a `Log.joinRecursively()` was still in flight. That join dispatches `Documents.handleChanges`, which reads the index (`getLocalIndexedContext`) before it writes, so the read hit an indexer already in state `"closed"` and threw. The existing `NotStartedError && this.closed` guards in `DocumentIndex` all sit on put paths, one call too late. This was previously filed as a benchmark flake; it is a lifecycle bug that any consumer closing a store mid-replication can hit.

  `Program` gains a `terminalChildOrder(child)` hook: children sharing a rank are torn down concurrently exactly as before (the default for every child, so nothing changes for existing programs), while a higher rank waits until every lower rank has _settled_. A failing low rank still opens the gate, so this changes ordering only, never whether a child is torn down, and the existing per-child attempt, retry and cleanup-lease bookkeeping is untouched. `Documents` uses it to rank `_index` behind `log`: `SharedLog.close()` drains its in-flight receives and closes the lower `Log` first, so every change already committed to the log is applied to the index before the index goes away. The change is preserved, not dropped — which matters for a persisted indexer, where a dropped change is a permanent, silently unreconciled divergence between the log and the document index.

  `Documents` reaches the backing indexer directly when reading the prior version of a changed document, bypassing `DocumentIndex`'s guarded wrappers. A new `getLocalIndexedContextForChange` recovers from `NotStartedError` there — but only while the document index is actually closed, matching the existing write-side policy, and covering the paths the ordering does not (notably `drop()`, and a child index closed on its own). An indexer that breaks while the index is open still throws.

  That recovery is deliberately **not** on the shared `getLocalIndexedContext`, which has five callers of which only change delivery may treat a closed index as "no prior version". Putting it there — as an earlier revision did — made `put()` against a closed index return _success_ with the entry committed to the log and silently absent from the index, manufacturing on the public write path exactly the log/index divergence this fix exists to prevent; and it turned `_canAppend`'s delete-history check from REJECT into ALLOW for inbound remote deletes. Those four callers still throw, and a test pins `put()` rejecting with the index closed and the log unchanged.

  `DocumentIndex.delMany`/`delManyMaybe` gain the same narrow guard. The read leg tolerating a closed index while the remove leg did not left `handleChanges`' removal path throwing the very error the read guard was written for, in the same window — a guard covering one direction of an operation reads as covered while not being so.

  Separately, `Log.join` tracked in-flight joins with a bare `p.finally(() => this._joining.delete(hash))`. That expression returns a _new_ promise which rejects with the same reason as `p` and which nothing awaits, so any failing join raised an unhandled rejection even though the caller awaiting `p` had handled it — under Node's default `--unhandled-rejections=throw` that terminated the process. This is why a recoverable index error killed the file-ingest benchmark outright and left a zero-byte result file instead of being swallowed by `SharedLog.onMessage`, which already returns silently on `NotStartedError`. The bookkeeping derivative is now handled; `p` itself is still awaited, so genuine join errors propagate exactly as before.

## 6.0.50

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
  - @peerbit/pubsub@5.4.2
  - @peerbit/pubsub-interface@5.2.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/blocks-interface@2.1.6
  - @peerbit/indexer-interface@3.0.10

## 6.0.49

### Patch Changes

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub@5.4.1
  - @peerbit/pubsub-interface@5.2.1

## 6.0.48

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/blocks@4.2.10
  - @peerbit/pubsub@5.4.0
  - @peerbit/crypto@3.1.5
  - @peerbit/pubsub-interface@5.2.0
  - @peerbit/blocks-interface@2.1.5
  - @peerbit/stream-interface@6.0.15
  - @peerbit/indexer-interface@3.0.9
  - @peerbit/keychain@1.2.14

## 6.0.47

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.9
  - @peerbit/pubsub@5.3.12

## 6.0.46

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11

## 6.0.45

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10

## 6.0.44

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub-interface@5.1.9
  - @peerbit/pubsub@5.3.9

## 6.0.43

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8

## 6.0.42

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/pubsub@5.3.7
  - @peerbit/blocks@4.2.8
  - @peerbit/blocks-interface@2.1.4
  - @peerbit/pubsub-interface@5.1.8

## 6.0.41

### Patch Changes

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973)]:
  - @peerbit/pubsub@5.3.6

## 6.0.40

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store-interface@1.1.2
  - @peerbit/blocks@4.2.7
  - @peerbit/keychain@1.2.13
  - @peerbit/pubsub@5.3.5

## 6.0.39

### Patch Changes

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/blocks-interface@2.1.3
  - @peerbit/pubsub@5.3.4

## 6.0.38

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.5
  - @peerbit/pubsub@5.3.3

## 6.0.37

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/blocks@4.2.4
  - @peerbit/blocks-interface@2.1.2
  - @peerbit/pubsub@5.3.2
  - @peerbit/pubsub-interface@5.1.7
  - @peerbit/stream-interface@6.0.13
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/keychain@1.2.12

## 6.0.36

### Patch Changes

- [#1046](https://github.com/dao-xyz/peerbit/pull/1046) [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Persist remotely loaded program manifests so their addresses can reopen from local storage after providers disconnect.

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
- Updated dependencies [[`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/pubsub@5.3.1
  - @peerbit/blocks@4.2.3
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/any-store-interface@1.1.1
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/keychain@1.2.11
  - @peerbit/blocks-interface@2.1.1
  - @peerbit/pubsub-interface@5.1.6
  - @peerbit/stream-interface@6.0.12

## 6.0.35

### Patch Changes

- Updated dependencies [[`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/blocks@4.2.2
  - @peerbit/indexer-interface@3.0.6

## 6.0.34

### Patch Changes

- [#1016](https://github.com/dao-xyz/peerbit/pull/1016) [`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Durable persistence for native-backbone nodes: a native node started with a storage directory now survives a clean stop/restart with its replication coordinates and entry blocks intact.
  - Auto-derive per-program coordinate persistence from the client `directory` (previously only active if a caller passed `coordinatePersistence` explicitly). Namespaced per program under `<directory>/coordinates/<hex(log.id)>`; Node fs and browser OPFS backends. Backward-compatible: an explicitly-passed config still wins, and memory-only nodes are unchanged.
  - Make the native-backbone block store durable via a write-through wrapper over the wasm hot store and a durable `AnyBlockStore` (the same per-program `storage.sublevel("blocks")` the non-native path uses). The wasm store stays cold on open and is repopulated lazily from durable storage as log reads walk the DAG, preserving the resident-coordinate-state fast path. This closes the gap where entry blocks lived only in wasm memory when the native backbone was active, so a native node could not reopen its program after restart.
  - `@peerbit/program`: expose the optional `directory` on the `Client` interface (already set by `Peerbit`), so shared-log can derive durable per-program paths type-safely.

  Scope note: covers clean stop/restart. Hard-kill crash-consistency (flush ordering across the block store, heads index, and coordinate WAL) is a follow-up.

## 6.0.33

### Patch Changes

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1

## 6.0.32

### Patch Changes

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - @peerbit/blocks-interface@2.1.0
  - @peerbit/blocks@4.2.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/pubsub-interface@5.1.5
  - @peerbit/stream-interface@6.0.11
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/keychain@1.2.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from ^1.0.2 to ^1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.6 to ^1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/lazy-level bumped from ^1.1.0 to ^1.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.8 to ^1.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.8 to 1.0.9
    - @peerbit/blocks-interface bumped from ^1.1.1 to ^1.1.2
    - @peerbit/pubsub-interface bumped from ^1.1.3 to ^1.1.4
    - @peerbit/lazy-level bumped from ^1.2.0 to ^1.2.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^0.0.1 to ^1.0.0
    - @peerbit/any-store bumped from ^1.0.0 to ^1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.0.0 to 2.1.0
    - @peerbit/keychain bumped from ^1.0.0 to ^1.0.1
    - @peerbit/blocks-interface bumped from ^1.2.0 to ^1.2.1
    - @peerbit/pubsub-interface bumped from ^2.0.0 to ^2.0.1
    - @peerbit/any-store bumped from ^1.0.1 to ^1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.1 to ^1.0.2
    - @peerbit/any-store bumped from ^1.0.2 to ^1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.2 to ^1.0.3
    - @peerbit/pubsub-interface bumped from ^2.0.1 to ^2.0.2
    - @peerbit/any-store bumped from ^1.0.3 to ^1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.2 to ^1.2.3
    - @peerbit/pubsub-interface bumped from ^2.0.3 to ^2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.2 to 2.1.3
    - @peerbit/keychain bumped from ^1.0.5 to ^1.0.6
    - @peerbit/blocks-interface bumped from ^1.2.4 to ^1.2.5
    - @peerbit/pubsub-interface bumped from ^2.0.5 to ^2.0.6
    - @peerbit/any-store bumped from ^1.0.6 to ^1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.3 to 2.1.4
    - @peerbit/keychain bumped from ^1.0.6 to ^1.0.7
    - @peerbit/blocks-interface bumped from ^1.2.5 to ^1.2.6
    - @peerbit/pubsub-interface bumped from ^2.0.6 to ^2.0.7
    - @peerbit/any-store bumped from ^1.0.7 to ^1.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.7 to ^1.2.8
    - @peerbit/pubsub-interface bumped from ^2.0.8 to ^2.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.5 to 2.1.6
    - @peerbit/keychain bumped from ^1.0.8 to ^1.0.9
    - @peerbit/blocks-interface bumped from ^1.2.8 to ^1.2.9
    - @peerbit/pubsub-interface bumped from ^2.0.9 to ^2.0.10
    - @peerbit/any-store bumped from ^1.0.9 to ^1.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.9 to ^1.2.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.10 to ^1.2.11
    - @peerbit/pubsub-interface bumped from ^2.0.10 to ^2.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.9 to ^1.0.10
    - @peerbit/any-store bumped from ^1.0.10 to ^1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.10 to ^1.0.11
    - @peerbit/any-store bumped from ^1.0.11 to ^1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.12 to ^1.2.13
    - @peerbit/pubsub-interface bumped from ^2.0.12 to ^2.0.13

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.13 to ^1.2.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.15 to ^1.2.16
    - @peerbit/pubsub-interface bumped from ^3.0.0 to ^3.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.12 to ^1.0.13
    - @peerbit/blocks-interface bumped from ^1.2.16 to ^1.2.17
    - @peerbit/pubsub-interface bumped from ^3.0.1 to ^3.0.2
    - @peerbit/any-store bumped from ^1.0.13 to ^1.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.13 to ^1.0.14
    - @peerbit/any-store bumped from ^1.0.14 to ^1.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.14 to ^1.0.15
    - @peerbit/any-store bumped from ^1.0.15 to ^2.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.15 to ^1.0.16
    - @peerbit/any-store bumped from ^2.0.0 to ^2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.17 to ^1.2.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.7 to 2.2.0
    - @peerbit/keychain bumped from ^1.0.16 to ^1.0.17
    - @peerbit/blocks-interface bumped from ^1.2.18 to ^1.2.19
    - @peerbit/pubsub-interface bumped from ^3.0.2 to ^3.0.3
    - @peerbit/any-store bumped from ^2.0.1 to ^2.0.2

## [6.0.31](https://github.com/dao-xyz/peerbit/compare/program-v6.0.30...program-v6.0.31) (2026-05-28)

### Bug Fixes

- **program:** keep libp2p test utils dev-only ([#945](https://github.com/dao-xyz/peerbit/issues/945)) ([bd83a88](https://github.com/dao-xyz/peerbit/commit/bd83a88ef1564f455a4b6cc8e24bc902bd291bdd))

## [6.0.30](https://github.com/dao-xyz/peerbit/compare/program-v6.0.29...program-v6.0.30) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/blocks-interface bumped to 2.0.12
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/pubsub bumped to 5.2.11
    - @peerbit/pubsub-interface bumped to 5.1.4
    - @peerbit/stream-interface bumped to 6.0.10

## [6.0.29](https://github.com/dao-xyz/peerbit/compare/program-v6.0.28...program-v6.0.29) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
    - @peerbit/pubsub bumped to 5.2.10

## [6.0.28](https://github.com/dao-xyz/peerbit/compare/program-v6.0.27...program-v6.0.28) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
    - @peerbit/pubsub bumped to 5.2.9

## [6.0.27](https://github.com/dao-xyz/peerbit/compare/program-v6.0.26...program-v6.0.27) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
    - @peerbit/pubsub bumped to 5.2.8

## [6.0.26](https://github.com/dao-xyz/peerbit/compare/program-v6.0.25...program-v6.0.26) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
    - @peerbit/pubsub bumped to 5.2.7

## [6.0.25](https://github.com/dao-xyz/peerbit/compare/program-v6.0.24...program-v6.0.25) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/blocks-interface bumped to 2.0.11
    - @peerbit/pubsub bumped to 5.2.6
    - @peerbit/pubsub-interface bumped to 5.1.3
    - @peerbit/stream-interface bumped to 6.0.9

## [6.0.24](https://github.com/dao-xyz/peerbit/compare/program-v6.0.23...program-v6.0.24) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.2.5

## [6.0.23](https://github.com/dao-xyz/peerbit/compare/program-v6.0.22...program-v6.0.23) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.2.4

## [6.0.22](https://github.com/dao-xyz/peerbit/compare/program-v6.0.21...program-v6.0.22) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/blocks-interface bumped to 2.0.10
    - @peerbit/pubsub bumped to 5.2.3
    - @peerbit/pubsub-interface bumped to 5.1.2
    - @peerbit/stream-interface bumped to 6.0.8

## [6.0.21](https://github.com/dao-xyz/peerbit/compare/program-v6.0.20...program-v6.0.21) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.2.2

## [6.0.20](https://github.com/dao-xyz/peerbit/compare/program-v6.0.19...program-v6.0.20) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/blocks-interface bumped to 2.0.9
    - @peerbit/libp2p-test-utils bumped to 3.0.5
    - @peerbit/pubsub bumped to 5.2.1

## [6.0.19](https://github.com/dao-xyz/peerbit/compare/program-v6.0.18...program-v6.0.19) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1

## [6.0.18](https://github.com/dao-xyz/peerbit/compare/program-v6.0.17...program-v6.0.18) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
    - @peerbit/pubsub bumped to 5.2.0

## [6.0.17](https://github.com/dao-xyz/peerbit/compare/program-v6.0.16...program-v6.0.17) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.1.6

## [6.0.16](https://github.com/dao-xyz/peerbit/compare/program-v6.0.15...program-v6.0.16) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.11
    - @peerbit/blocks-interface bumped to 2.0.8
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/keychain bumped to 1.2.9
    - @peerbit/libp2p-test-utils bumped to 3.0.4
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/pubsub bumped to 5.1.5
    - @peerbit/pubsub-interface bumped to 5.1.1
    - @peerbit/stream-interface bumped to 6.0.7

## [6.0.15](https://github.com/dao-xyz/peerbit/compare/program-v6.0.14...program-v6.0.15) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.1.4

## [6.0.14](https://github.com/dao-xyz/peerbit/compare/program-v6.0.13...program-v6.0.14) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.1.3

## [6.0.13](https://github.com/dao-xyz/peerbit/compare/program-v6.0.12...program-v6.0.13) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped to 1.2.8
    - @peerbit/blocks-interface bumped to 2.0.7
    - @peerbit/libp2p-test-utils bumped to 3.0.3
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/pubsub bumped to 5.1.2

## [6.0.12](https://github.com/dao-xyz/peerbit/compare/program-v6.0.11...program-v6.0.12) (2026-03-22)

### Bug Fixes

- **program:** emit joins for snapshot-discovered peers ([0c0603d](https://github.com/dao-xyz/peerbit/commit/0c0603d4f0eb9877e32c5de37b43f52ddf259aaf))
- **program:** preserve explicit peer keys in waitFor ([49103d7](https://github.com/dao-xyz/peerbit/commit/49103d7e9390df2e7ae3f978b10037fd7f416c0a))
- **program:** seed subscriber snapshot in waitFor ([d3e7c35](https://github.com/dao-xyz/peerbit/commit/d3e7c357a8714e4ca231044d3659d24dfe8202e0))

### Refactors

- **program:** clarify waitFor key caching ([d6fd270](https://github.com/dao-xyz/peerbit/commit/d6fd2705d5ba1669998c1d7a1c332474c53fc850))
- **program:** clarify waitFor key caching ([96c6698](https://github.com/dao-xyz/peerbit/commit/96c66985484629c61ed9080bade005396cd839d9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.9
    - @peerbit/pubsub bumped to 5.1.1

## [6.0.11](https://github.com/dao-xyz/peerbit/compare/program-v6.0.10...program-v6.0.11) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.1.0
    - @peerbit/pubsub bumped to 5.1.0

## [6.0.10](https://github.com/dao-xyz/peerbit/compare/program-v6.0.9...program-v6.0.10) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.6
    - @peerbit/pubsub-interface bumped to 5.0.7
    - @peerbit/stream-interface bumped to 6.0.6
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/pubsub bumped to 5.0.8

## [6.0.9](https://github.com/dao-xyz/peerbit/compare/program-v6.0.8...program-v6.0.9) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/keychain bumped to 1.2.7
    - @peerbit/blocks-interface bumped to 2.0.5
    - @peerbit/pubsub-interface bumped to 5.0.6
    - @peerbit/libp2p-test-utils bumped to 3.0.2
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/stream-interface bumped to 6.0.5
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/pubsub bumped to 5.0.7

## [6.0.8](https://github.com/dao-xyz/peerbit/compare/program-v6.0.7...program-v6.0.8) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.4
    - @peerbit/pubsub-interface bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.4
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/pubsub bumped to 5.0.6

## [6.0.7](https://github.com/dao-xyz/peerbit/compare/program-v6.0.6...program-v6.0.7) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/keychain bumped to 1.2.6
    - @peerbit/blocks-interface bumped to 2.0.3
    - @peerbit/pubsub-interface bumped to 5.0.4
    - @peerbit/libp2p-test-utils bumped to 3.0.1
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/stream-interface bumped to 6.0.3
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/pubsub bumped to 5.0.5

## [6.0.6](https://github.com/dao-xyz/peerbit/compare/program-v6.0.5...program-v6.0.6) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.2
    - @peerbit/pubsub-interface bumped to 5.0.3
    - @peerbit/stream-interface bumped to 6.0.2
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/pubsub bumped to 5.0.4

## [6.0.5](https://github.com/dao-xyz/peerbit/compare/program-v6.0.4...program-v6.0.5) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.2
    - @peerbit/pubsub bumped to 5.0.3

## [6.0.4](https://github.com/dao-xyz/peerbit/compare/program-v6.0.3...program-v6.0.4) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.3

## [6.0.3](https://github.com/dao-xyz/peerbit/compare/program-v6.0.2...program-v6.0.3) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.2

## [6.0.2](https://github.com/dao-xyz/peerbit/compare/program-v6.0.1...program-v6.0.2) (2026-03-08)

### Bug Fixes

- **blocks:** stabilize late joins during active upload ([a7c7b36](https://github.com/dao-xyz/peerbit/commit/a7c7b36d00fba6590a7b5b7451944d1a881762a6))
- **stream:** bound outbound queue backpressure ([73058b3](https://github.com/dao-xyz/peerbit/commit/73058b37117a02242079becc1bd900bf8d889b82))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 2.0.1
    - @peerbit/pubsub-interface bumped to 5.0.1
    - @peerbit/stream-interface bumped to 6.0.1
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/pubsub bumped to 5.0.2

## [6.0.1](https://github.com/dao-xyz/peerbit/compare/program-v6.0.0...program-v6.0.1) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub bumped to 5.0.1

## [6.0.0](https://github.com/dao-xyz/peerbit/compare/program-v5.6.3...program-v6.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))
- **peerbit:** define dial readiness semantics for fanout ([#613](https://github.com/dao-xyz/peerbit/issues/613)) ([c485a73](https://github.com/dao-xyz/peerbit/commit/c485a737fd037ee4c12ba99f1d47560c5993da70))

### Bug Fixes

- **shared-log:** harden rebalance repair under churn ([42e98ce](https://github.com/dao-xyz/peerbit/commit/42e98ce55439678bd7dce42efd51ef4b6d97eddb))
- **shared-log:** stabilize repair retries and fanout/test CI ([012387d](https://github.com/dao-xyz/peerbit/commit/012387df987ab0117cdb6fe6b8e43a47d4ae4d6a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/keychain bumped to 1.2.5
    - @peerbit/blocks-interface bumped to 2.0.0
    - @peerbit/pubsub-interface bumped to 5.0.0
    - @peerbit/libp2p-test-utils bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/pubsub bumped to 5.0.0

## [5.6.3](https://github.com/dao-xyz/peerbit/compare/program-v5.6.2...program-v5.6.3) (2026-01-27)

### Bug Fixes

- **program:** handle existing reuse/replace for address opens ([88b12bb](https://github.com/dao-xyz/peerbit/commit/88b12bb97eb068bef59e6fc827c6bc12b5712053))

## [5.6.2](https://github.com/dao-xyz/peerbit/compare/program-v5.6.1...program-v5.6.2) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.8

## [5.6.1](https://github.com/dao-xyz/peerbit/compare/program-v5.6.0...program-v5.6.1) (2026-01-22)

### Bug Fixes

- **program:** cleanup waitFor cancellation ([01ab157](https://github.com/dao-xyz/peerbit/commit/01ab157858dc5fab43f4d1d4b27ecd27f16aaa38))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped to 1.5.2
    - @peerbit/pubsub-interface bumped to 4.1.2
    - @peerbit/stream-interface bumped to 5.4.0
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/pubsub bumped to 4.1.4

## [5.6.0](https://github.com/dao-xyz/peerbit/compare/program-v5.5.2...program-v5.6.0) (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

## [5.5.2](https://github.com/dao-xyz/peerbit/compare/program-v5.5.1...program-v5.5.2) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.6
    - @peerbit/pubsub bumped to 4.1.3

## [5.5.1](https://github.com/dao-xyz/peerbit/compare/program-v5.5.0...program-v5.5.1) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/keychain bumped to 1.2.4
    - @peerbit/blocks-interface bumped to 1.5.1
    - @peerbit/pubsub-interface bumped to 4.1.1
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/stream-interface bumped to 5.3.1
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/pubsub bumped to 4.1.2

## [5.5.0](https://github.com/dao-xyz/peerbit/compare/program-v5.4.5...program-v5.5.0) (2025-12-26)

### Features

- support for cross package instanceOf Program checks ([9b6bccb](https://github.com/dao-xyz/peerbit/commit/9b6bccbcbcb908eaf8e3434e93c5590236192b72))

## [5.4.5](https://github.com/dao-xyz/peerbit/compare/program-v5.4.4...program-v5.4.5) (2025-12-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped to 1.2.3
    - @peerbit/blocks bumped to 3.1.4

## [5.4.4](https://github.com/dao-xyz/peerbit/compare/program-v5.4.3...program-v5.4.4) (2025-12-17)

### Bug Fixes

- correctly handle concurrent subprogram openings ([a49f37b](https://github.com/dao-xyz/peerbit/commit/a49f37b9f31f62395c4e3ac60dd952b73a649be0))

## [5.4.3](https://github.com/dao-xyz/peerbit/compare/program-v5.4.2...program-v5.4.3) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped to 1.2.2
    - @peerbit/blocks bumped to 3.1.3

## [5.4.2](https://github.com/dao-xyz/peerbit/compare/program-v5.4.1...program-v5.4.2) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.2
    - @peerbit/pubsub bumped to 4.1.1

## [5.4.1](https://github.com/dao-xyz/peerbit/compare/program-v5.4.0...program-v5.4.1) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped to 1.2.1
    - @peerbit/blocks bumped to 3.1.1

## [5.4.0](https://github.com/dao-xyz/peerbit/compare/program-v5.3.5...program-v5.4.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- fmt ([5c54079](https://github.com/dao-xyz/peerbit/commit/5c54079ced7f315b33b09fd85bbfa44677d0df2b))
- program version reset ([5543e03](https://github.com/dao-xyz/peerbit/commit/5543e03a819f6034ddfd3713b3a1c95a0f87e4e5))
- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/program-v1.0.0...program-v1.1.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

## 1.0.0 (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/keychain bumped to 1.2.0
    - @peerbit/blocks-interface bumped to 1.5.0
    - @peerbit/pubsub-interface bumped to 4.1.0
    - @peerbit/any-store-interface bumped to 1.1.0
    - @peerbit/libp2p-test-utils bumped to 2.2.0
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/time bumped to 2.3.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/pubsub bumped to 4.1.0

## [5.3.6](https://github.com/dao-xyz/peerbit/compare/program-v5.3.5...program-v5.3.6) (2025-10-04)

### Bug Fixes

- handle missing timeout param ([d34d736](https://github.com/dao-xyz/peerbit/commit/d34d7367ba8ffc038c0efe543effacc2382cbb5e))

## [5.3.5](https://github.com/dao-xyz/peerbit/compare/program-v5.3.4...program-v5.3.5) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/keychain bumped to 1.1.2
    - @peerbit/blocks-interface bumped to 1.4.14
    - @peerbit/pubsub-interface bumped to 4.0.9
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/stream-interface bumped to 5.2.10
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/pubsub bumped to 4.0.18

## [5.3.4](https://github.com/dao-xyz/peerbit/compare/program-v5.3.3...program-v5.3.4) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- handle missing deps ([1249ff6](https://github.com/dao-xyz/peerbit/commit/1249ff601602d274c3c4bd81ed811667288d3985))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/keychain bumped to 1.1.1
    - @peerbit/blocks-interface bumped to 1.4.13
    - @peerbit/pubsub-interface bumped to 4.0.8
    - @peerbit/any-store-interface bumped to 1.0.1
    - @peerbit/libp2p-test-utils bumped to 2.1.21
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/stream-interface bumped to 5.2.9
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/pubsub bumped to 4.0.17

## [5.3.3](https://github.com/dao-xyz/peerbit/compare/program-v5.3.2...program-v5.3.3) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.11 to ^1.4.12
    - @peerbit/pubsub-interface bumped from ^4.0.6 to ^4.0.7

## [5.3.2](https://github.com/dao-xyz/peerbit/compare/program-v5.3.1...program-v5.3.2) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.10 to ^1.4.11
    - @peerbit/pubsub-interface bumped from ^4.0.5 to ^4.0.6

## [5.3.1](https://github.com/dao-xyz/peerbit/compare/program-v5.3.0...program-v5.3.1) (2025-09-24)

### Bug Fixes

- improved waitFor api to handle ([967dd46](https://github.com/dao-xyz/peerbit/commit/967dd46c77f18f2830b0e50813ad974da044b985))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.9 to ^1.4.10
    - @peerbit/pubsub-interface bumped from ^4.0.4 to ^4.0.5

## [5.3.0](https://github.com/dao-xyz/peerbit/compare/program-v5.2.17...program-v5.3.0) (2025-09-16)

### Features

- make keychain libp2p compatible ([00aecf1](https://github.com/dao-xyz/peerbit/commit/00aecf1be807368b11800948cbc92ca03f8eb5c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.32 to ^1.1.0

## [5.2.17](https://github.com/dao-xyz/peerbit/compare/program-v5.2.16...program-v5.2.17) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.8 to ^1.4.9
    - @peerbit/libp2p-test-utils bumped from ^2.1.19 to ^2.1.20

## [5.2.16](https://github.com/dao-xyz/peerbit/compare/program-v5.2.15...program-v5.2.16) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.31 to ^1.0.32

## [5.2.15](https://github.com/dao-xyz/peerbit/compare/program-v5.2.14...program-v5.2.15) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.10 to 2.3.11
    - @peerbit/keychain bumped from ^1.0.30 to ^1.0.31
    - @peerbit/blocks-interface bumped from ^1.4.7 to ^1.4.8
    - @peerbit/pubsub-interface bumped from ^4.0.3 to ^4.0.4

## [5.2.14](https://github.com/dao-xyz/peerbit/compare/program-v5.2.13...program-v5.2.14) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.9 to 2.3.10
    - @peerbit/keychain bumped from ^1.0.29 to ^1.0.30
    - @peerbit/blocks-interface bumped from ^1.4.6 to ^1.4.7
    - @peerbit/pubsub-interface bumped from ^4.0.2 to ^4.0.3
    - @peerbit/libp2p-test-utils bumped from ^2.1.18 to ^2.1.19

## [5.2.13](https://github.com/dao-xyz/peerbit/compare/program-v5.2.12...program-v5.2.13) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.5 to ^1.4.6
    - @peerbit/libp2p-test-utils bumped from ^2.1.17 to ^2.1.18

## [5.2.12](https://github.com/dao-xyz/peerbit/compare/program-v5.2.11...program-v5.2.12) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.8 to 2.3.9
    - @peerbit/keychain bumped from ^1.0.28 to ^1.0.29
    - @peerbit/blocks-interface bumped from ^1.4.4 to ^1.4.5
    - @peerbit/pubsub-interface bumped from ^4.0.1 to ^4.0.2
    - @peerbit/libp2p-test-utils bumped from ^2.1.16 to ^2.1.17

## [5.2.11](https://github.com/dao-xyz/peerbit/compare/program-v5.2.10...program-v5.2.11) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.27 to ^1.0.28

## [5.2.10](https://github.com/dao-xyz/peerbit/compare/program-v5.2.9...program-v5.2.10) (2025-04-30)

### Bug Fixes

- handle partial program leave events correctly ([9b04735](https://github.com/dao-xyz/peerbit/commit/9b0473500430406578df96919aecc0acad9f2380))

## [5.2.9](https://github.com/dao-xyz/peerbit/compare/program-v5.2.8...program-v5.2.9) (2025-04-28)

### Bug Fixes

- handle nested program join/leave events correctly ([0ba1c72](https://github.com/dao-xyz/peerbit/commit/0ba1c72b5bcb9eef9bcd03754a234b080c92dd72))
- make join/leave handling to correctly handle self, and empty topics programs ([18cc7a9](https://github.com/dao-xyz/peerbit/commit/18cc7a9392b85814d70ae5f1aa4e91a8c9c02df7))

## [5.2.8](https://github.com/dao-xyz/peerbit/compare/program-v5.2.7...program-v5.2.8) (2025-04-28)

### Bug Fixes

- prevent emitted join/leave events more than once for each peer ([8afd4ab](https://github.com/dao-xyz/peerbit/commit/8afd4ab85e1cf3bc8d7d581d742d3cc6829cbbba))

## [5.2.7](https://github.com/dao-xyz/peerbit/compare/program-v5.2.6...program-v5.2.7) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.7 to 2.3.8
    - @peerbit/keychain bumped from ^1.0.26 to ^1.0.27
    - @peerbit/blocks-interface bumped from ^1.4.3 to ^1.4.4
    - @peerbit/pubsub-interface bumped from ^4.0.0 to ^4.0.1

## [5.2.6](https://github.com/dao-xyz/peerbit/compare/program-v5.2.5...program-v5.2.6) (2025-04-17)

### Bug Fixes

- add reset option for save ([1c6582b](https://github.com/dao-xyz/peerbit/commit/1c6582bf960066d96eeada653dae7d296528c1df))

## [5.2.5](https://github.com/dao-xyz/peerbit/compare/program-v5.2.4...program-v5.2.5) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.2 to ^1.4.3

## [5.2.4](https://github.com/dao-xyz/peerbit/compare/program-v5.2.3...program-v5.2.4) (2025-04-03)

### Bug Fixes

- don't get topics on closed ([8df5439](https://github.com/dao-xyz/peerbit/commit/8df5439ea3a4b29dfce537786ae4a8ba8cfccb52))

## [5.2.3](https://github.com/dao-xyz/peerbit/compare/program-v5.2.2...program-v5.2.3) (2025-04-03)

### Bug Fixes

- don't close already closed programs ([f151ed4](https://github.com/dao-xyz/peerbit/commit/f151ed4936d50c43151c94a446d55d4141e7be37))

## [5.2.2](https://github.com/dao-xyz/peerbit/compare/program-v5.2.1...program-v5.2.2) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.6 to 2.3.7
    - @peerbit/keychain bumped from ^1.0.25 to ^1.0.26
    - @peerbit/blocks-interface bumped from ^1.4.1 to ^1.4.2
    - @peerbit/pubsub-interface bumped from ^3.2.0 to ^4.0.0

## [5.2.1](https://github.com/dao-xyz/peerbit/compare/program-v5.2.0...program-v5.2.1) (2025-03-30)

### Bug Fixes

- assign addresses to subprograms and store subprogram in block store if they are opened using a weak reference ([9930e60](https://github.com/dao-xyz/peerbit/commit/9930e60dd6f23bd2473088201dd8ff048521e658))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.0 to ^1.4.1

## [5.2.0](https://github.com/dao-xyz/peerbit/compare/program-v5.1.10...program-v5.2.0) (2025-03-29)

### Features

- rootAddress ([754960a](https://github.com/dao-xyz/peerbit/commit/754960ae7946945b461c55d73f3965849eaafc5d))

### Bug Fixes

- address sub programs if they are opened loosely with parent reference ([263159d](https://github.com/dao-xyz/peerbit/commit/263159df3e85c6bcd9c11e936553ea9da0838945))

## [5.1.10](https://github.com/dao-xyz/peerbit/compare/program-v5.1.9...program-v5.1.10) (2025-03-29)

### Bug Fixes

- don't save and hash subprograms by default ([9ce5d02](https://github.com/dao-xyz/peerbit/commit/9ce5d0213ac08270c255f559239e6c72b1955e21))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.14 to ^1.4.0

## [5.1.9](https://github.com/dao-xyz/peerbit/compare/program-v5.1.8...program-v5.1.9) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.13 to ^1.3.14
    - @peerbit/pubsub-interface bumped from ^3.1.5 to ^3.2.0

## [5.1.8](https://github.com/dao-xyz/peerbit/compare/program-v5.1.7...program-v5.1.8) (2025-03-13)

### Bug Fixes

- prevent same program to be opened with multiple client ([f62946a](https://github.com/dao-xyz/peerbit/commit/f62946ac8846deb77aab106acd57f176e8869ff1))

## [5.1.7](https://github.com/dao-xyz/peerbit/compare/program-v5.1.6...program-v5.1.7) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.5 to 2.3.6
    - @peerbit/keychain bumped from ^1.0.24 to ^1.0.25
    - @peerbit/blocks-interface bumped from ^1.3.12 to ^1.3.13
    - @peerbit/pubsub-interface bumped from ^3.1.4 to ^3.1.5

## [5.1.6](https://github.com/dao-xyz/peerbit/compare/program-v5.1.5...program-v5.1.6) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/keychain bumped from ^1.0.23 to ^1.0.24

## [5.1.5](https://github.com/dao-xyz/peerbit/compare/program-v5.1.4...program-v5.1.5) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.11 to ^1.3.12

## [5.1.4](https://github.com/dao-xyz/peerbit/compare/program-v5.1.3...program-v5.1.4) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.4 to 2.3.5
    - @peerbit/keychain bumped from ^1.0.22 to ^1.0.23
    - @peerbit/blocks-interface bumped from ^1.3.10 to ^1.3.11
    - @peerbit/pubsub-interface bumped from ^3.1.3 to ^3.1.4

## [5.1.3](https://github.com/dao-xyz/peerbit/compare/program-v5.1.2...program-v5.1.3) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.3 to 2.3.4
    - @peerbit/keychain bumped from ^1.0.21 to ^1.0.22
    - @peerbit/blocks-interface bumped from ^1.3.9 to ^1.3.10
    - @peerbit/pubsub-interface bumped from ^3.1.2 to ^3.1.3

## [5.1.2](https://github.com/dao-xyz/peerbit/compare/program-v5.1.1...program-v5.1.2) (2025-02-09)

### Bug Fixes

- allow waitFor self ([313f84c](https://github.com/dao-xyz/peerbit/commit/313f84c10eaac368ce8ec522764fec6e61c892d8))
- waitFor use filtered non-self ids for stream waitFor check ([e5510e0](https://github.com/dao-xyz/peerbit/commit/e5510e0b4931be060af740f4df62a7aceeb7863b))

## [5.1.1](https://github.com/dao-xyz/peerbit/compare/program-v5.1.0...program-v5.1.1) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.2 to 2.3.3
    - @peerbit/keychain bumped from ^1.0.20 to ^1.0.21
    - @peerbit/blocks-interface bumped from ^1.3.8 to ^1.3.9
    - @peerbit/pubsub-interface bumped from ^3.1.1 to ^3.1.2

## [5.1.0](https://github.com/dao-xyz/peerbit/compare/program-v5.0.8...program-v5.1.0) (2024-12-28)

### Features

- close once even if program is opened multiple times ([84101b6](https://github.com/dao-xyz/peerbit/commit/84101b62544fd8c166d75976e9066d96da60be0c))
- hangup ([f877a73](https://github.com/dao-xyz/peerbit/commit/f877a7301a1fef7f21649ef6e4bd0038fa36d9c6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.7 to ^1.3.8

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/program-v5.0.7...program-v5.0.8) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.6 to ^1.3.7

## [5.0.7](https://github.com/dao-xyz/peerbit/compare/program-v5.0.6...program-v5.0.7) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.5 to ^1.3.6
    - @peerbit/pubsub-interface bumped from ^3.1.0 to ^3.1.1

## [5.0.6](https://github.com/dao-xyz/peerbit/compare/program-v5.0.5...program-v5.0.6) (2024-10-21)

### Bug Fixes

- refactor remote fetch settings ([d2c5598](https://github.com/dao-xyz/peerbit/commit/d2c559879144cbd112e614164d1888d6afe79c2e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.4 to ^1.3.5

## [5.0.5](https://github.com/dao-xyz/peerbit/compare/program-v5.0.4...program-v5.0.5) (2024-10-19)

### Bug Fixes

- waitFor throw Timeout Error ([e202d1e](https://github.com/dao-xyz/peerbit/commit/e202d1e1b660d6e2131b442c3c974fe248403a9e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.3 to ^1.3.4
    - @peerbit/pubsub-interface bumped from ^3.0.6 to ^3.1.0

## [5.0.4](https://github.com/dao-xyz/peerbit/compare/program-v5.0.3...program-v5.0.4) (2024-10-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.2 to ^1.3.3

## [5.0.3](https://github.com/dao-xyz/peerbit/compare/program-v5.0.2...program-v5.0.3) (2024-10-11)

### Bug Fixes

- update libp2p ([5acd13c](https://github.com/dao-xyz/peerbit/commit/5acd13cc9e847eec8110e6ad9233116678d16b33))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.1 to 2.3.2
    - @peerbit/keychain bumped from ^1.0.19 to ^1.0.20
    - @peerbit/blocks-interface bumped from ^1.3.1 to ^1.3.2
    - @peerbit/pubsub-interface bumped from ^3.0.5 to ^3.0.6

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/program-v5.0.1...program-v5.0.2) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.0 to 2.3.1
    - @peerbit/keychain bumped from ^1.0.18 to ^1.0.19
    - @peerbit/blocks-interface bumped from ^1.3.0 to ^1.3.1
    - @peerbit/pubsub-interface bumped from ^3.0.4 to ^3.0.5

## [5.0.1](https://github.com/dao-xyz/peerbit/compare/program-v5.0.0...program-v5.0.1) (2024-07-28)

### Bug Fixes

- custom Error for doing operations when closed ([bf3e3ed](https://github.com/dao-xyz/peerbit/commit/bf3e3ed6059ccbbcaf21b818f6dab3571c76e67c))

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/program-v4.0.7...program-v5.0.0) (2024-07-20)

### ⚠ BREAKING CHANGES

- support for indexer

### Features

- add calculateAddress method ([882d690](https://github.com/dao-xyz/peerbit/commit/882d6904e9a64c6da02be1d2785bd63b67537e5f))

### Bug Fixes

- add persistant api ([396c4ab](https://github.com/dao-xyz/peerbit/commit/396c4abc7839cdc2762c25cf2b190fc963331b0e))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- import only type ([9813c98](https://github.com/dao-xyz/peerbit/commit/9813c9872029f7937449b687fa3477afd979e001))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- support for indexer ([8fbf266](https://github.com/dao-xyz/peerbit/commit/8fbf26684139f4c9e4522dde3abccbadf7d2e827))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.2.0 to 2.3.0
    - @peerbit/keychain bumped from ^1.0.17 to ^1.0.18
    - @peerbit/blocks-interface bumped from ^1.2.19 to ^1.3.0
    - @peerbit/pubsub-interface bumped from ^3.0.3 to ^3.0.4
    - @peerbit/any-store-interface bumped from ^2.0.2 to ^1.0.0

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/program-v3.0.20...program-v4.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- rename node "memory" property to "storage"

### Bug Fixes

- rename node "memory" property to "storage" ([815f30c](https://github.com/dao-xyz/peerbit/commit/815f30c9250768acfd384e0249f9c5133bf1c7e1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.14 to ^1.2.15
    - @peerbit/pubsub-interface bumped from ^2.0.13 to ^3.0.0

## [3.0.18](https://github.com/dao-xyz/peerbit/compare/program-v3.0.17...program-v3.0.18) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.6 to 2.1.7
    - @peerbit/keychain bumped from ^1.0.11 to ^1.0.12
    - @peerbit/blocks-interface bumped from ^1.2.11 to ^1.2.12
    - @peerbit/pubsub-interface bumped from ^2.0.11 to ^2.0.12
    - @peerbit/any-store bumped from ^1.0.12 to ^1.0.13

## [3.0.11](https://github.com/dao-xyz/peerbit/compare/program-v3.0.10...program-v3.0.11) (2024-01-17)

### Bug Fixes

- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.4 to 2.1.5
    - @peerbit/keychain bumped from ^1.0.7 to ^1.0.8
    - @peerbit/blocks-interface bumped from ^1.2.6 to ^1.2.7
    - @peerbit/pubsub-interface bumped from ^2.0.7 to ^2.0.8
    - @peerbit/any-store bumped from ^1.0.8 to ^1.0.9

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/program-v3.0.7...program-v3.0.8) (2024-01-12)

### Bug Fixes

- correcty emit close events to all parents ([261150c](https://github.com/dao-xyz/peerbit/commit/261150ca9fd1db631a8b2427d28de5b3217f9f40))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.1 to 2.1.2
    - @peerbit/keychain bumped from ^1.0.4 to ^1.0.5
    - @peerbit/blocks-interface bumped from ^1.2.3 to ^1.2.4
    - @peerbit/pubsub-interface bumped from ^2.0.4 to ^2.0.5
    - @peerbit/any-store bumped from ^1.0.5 to ^1.0.6

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/program-v3.0.5...program-v3.0.6) (2024-01-08)

### Bug Fixes

- throw AbortError ([9aa5b1a](https://github.com/dao-xyz/peerbit/commit/9aa5b1a47c34db788e70231091744743d426e712))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.0 to 2.1.1
    - @peerbit/keychain bumped from ^1.0.3 to ^1.0.4
    - @peerbit/blocks-interface bumped from ^1.2.1 to ^1.2.2
    - @peerbit/pubsub-interface bumped from ^2.0.2 to ^2.0.3
    - @peerbit/any-store bumped from ^1.0.4 to ^1.0.5

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/program-v3.0.1...program-v3.0.2) (2024-01-01)

### Bug Fixes

- simply OpenOptions generics ([8f83c7d](https://github.com/dao-xyz/peerbit/commit/8f83c7db577f5c10a672c7603e78e40c5123d522))

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/program-v2.4.2...program-v3.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- getReady returns a list of publickeys instead of hashes
- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- getReady returns a list of publickeys instead of hashes ([061fb61](https://github.com/dao-xyz/peerbit/commit/061fb6107922d184ca46e5f2e42a4be1b43175ab))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- don't process messages if closed ([0888f53](https://github.com/dao-xyz/peerbit/commit/0888f53509864ead2c9addcbff9f546acc685e5d))
- getReady dont throw when not subscribing ([09488e6](https://github.com/dao-xyz/peerbit/commit/09488e6dc5a53d0a8fe7332d45fe69aa02cc09c7))
- program types and argument type inference ([309b7b3](https://github.com/dao-xyz/peerbit/commit/309b7b3db0d903e3be5e7882d14dc4acce2f62fa))
- rm redundant emit self property ([77dc3c7](https://github.com/dao-xyz/peerbit/commit/77dc3c7402ae6a3b5c67296b834e398f6a06d4a5))
- rm unused imports ([89837fe](https://github.com/dao-xyz/peerbit/commit/89837fe869ad14e322c74389cdd6a35f4622c4c7))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.10 to 2.0.0
    - @peerbit/blocks-interface bumped from ^1.1.3 to ^1.2.0
    - @peerbit/pubsub-interface bumped from ^1.1.5 to ^2.0.0
    - @peerbit/any-store bumped from ^0.0.1 to ^1.0.0

## [2.4.2](https://github.com/dao-xyz/peerbit/compare/program-v2.4.1...program-v2.4.2) (2023-09-24)

### Bug Fixes

- correctly reopen as subprogram ([34183ac](https://github.com/dao-xyz/peerbit/commit/34183ac4aceb2635ea05e21a5946da41fb642a21))

## [2.4.1](https://github.com/dao-xyz/peerbit/compare/program-v2.4.0...program-v2.4.1) (2023-09-24)

### Bug Fixes

- can-open program that was opened as a subprogram ([5e73a20](https://github.com/dao-xyz/peerbit/commit/5e73a2021029506dbca2452ff2080e773c07cc2f))

## [2.4.0](https://github.com/dao-xyz/peerbit/compare/program-v2.3.2...program-v2.4.0) (2023-09-21)

### Features

- open programs concurrently ([d8242c4](https://github.com/dao-xyz/peerbit/commit/d8242c440d0bbd819e1d1fc7b36663889ef67280))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.9 to 1.0.10
    - @peerbit/blocks-interface bumped from ^1.1.2 to ^1.1.3
    - @peerbit/pubsub-interface bumped from ^1.1.4 to ^1.1.5

## [2.3.1](https://github.com/dao-xyz/peerbit/compare/program-v2.3.0...program-v2.3.1) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.7 to 1.0.8
    - @peerbit/blocks-interface bumped from ^1.1.0 to ^1.1.1
    - @peerbit/pubsub-interface bumped from ^1.1.2 to ^1.1.3

## [2.3.0](https://github.com/dao-xyz/peerbit/compare/program-v2.2.5...program-v2.3.0) (2023-09-06)

### Features

- support recovery of heads ([968b780](https://github.com/dao-xyz/peerbit/commit/968b780f315454f8e18d81f37f3e8a5c885b272d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.6 to 1.0.7
    - @peerbit/blocks-interface bumped from ^1.0.9 to ^1.1.0
    - @peerbit/pubsub-interface bumped from ^1.1.1 to ^1.1.2
    - @peerbit/lazy-level bumped from ^1.1.1 to ^1.2.0

## [2.2.3](https://github.com/dao-xyz/peerbit/compare/program-v2.2.2...program-v2.2.3) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.5 to 1.0.6
    - @peerbit/blocks-interface bumped from ^1.0.7 to ^1.0.8
    - @peerbit/pubsub-interface bumped from ^1.1.0 to ^1.1.1
    - @peerbit/lazy-level bumped from ^1.0.3 to ^1.1.0

## [2.2.0](https://github.com/dao-xyz/peerbit/compare/program-v2.1.0...program-v2.2.0) (2023-08-06)

### Features

- support for canReplicate filter ([432e6a5](https://github.com/dao-xyz/peerbit/commit/432e6a55b88eac5dd2d036338bf2e51cef2670f3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.4 to 1.0.5
    - @peerbit/blocks-interface bumped from ^1.0.5 to ^1.0.6
    - @peerbit/pubsub-interface bumped from ^1.0.5 to ^1.1.0

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/program-v2.0.0...program-v2.1.0) (2023-07-28)

### Features

- add utility methods for listing available programs ([ec4b8d7](https://github.com/dao-xyz/peerbit/commit/ec4b8d79926987dc742cb12583efd1c91b893556))

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/program-v1.0.6...program-v2.0.0) (2023-07-18)

### ⚠ BREAKING CHANGES

- remove ComposableProgram type

### Features

- remove ComposableProgram type ([4ccf6c2](https://github.com/dao-xyz/peerbit/commit/4ccf6c2ce07d7edfe1608e9bd5adfa03cf587dd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
    - @peerbit/blocks-interface bumped from ^1.0.4 to ^1.0.5
    - @peerbit/pubsub-interface bumped from ^1.0.4 to ^1.0.5
    - @peerbit/lazy-level bumped from ^1.0.1 to ^1.0.2
