# Changelog

## 6.2.48

### Patch Changes

- [#1575](https://github.com/dao-xyz/peerbit/pull/1575) [`80b997b`](https://github.com/dao-xyz/peerbit/commit/80b997b44c8f74c9f71724512632e89d4e6bf50c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep recursive deletion within the indexed log. A delayed CUT or stale removal request can no longer delete an ancestor through an entry that has left the log.

- [#1588](https://github.com/dao-xyz/peerbit/pull/1588) [`229d46e`](https://github.com/dao-xyz/peerbit/commit/229d46ec3112140acefa370f7c25d8643bfb1b6e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Apply linked appends in causal order when program admission depends on earlier commits, and avoid retaining obsolete heads when a batch arrives newest first. This keeps replicated document overwrites and their indexes consistent after restart.

- [#1604](https://github.com/dao-xyz/peerbit/pull/1604) [`b369193`](https://github.com/dao-xyz/peerbit/commit/b3691934770ea1c3826644135dd5094fecea2ee5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce CPU spent rechecking independent root entries after admission callbacks while still comparing the entire stored entry against its snapshot.

- [#1600](https://github.com/dao-xyz/peerbit/pull/1600) [`5c035eb`](https://github.com/dao-xyz/peerbit/commit/5c035ebb836163d22a4e4fffdc0039f564165cfd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Coalesce small standalone persisted appends to raw peers that opt into independent PUT grouping. Check signed roots on the receiver, isolate admission decisions and keep confirmations and repairs per hash. Avoid redundant subscriber discovery for native persisted appends when a complete zero-maturity replica plan is available.

- [#1577](https://github.com/dao-xyz/peerbit/pull/1577) [`f034b20`](https://github.com/dao-xyz/peerbit/commit/f034b2056a0018ab3d2269459453692d91af974e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Count plaintext payload bytes consistently on append, ordinary replay and prepared replication when trimming by byte length. Newly indexed entries exclude the five-byte V0 payload wrapper. Existing index rows retain their stored sizes until rebuilt. Encrypted payload sizes are unchanged.

- [#1598](https://github.com/dao-xyz/peerbit/pull/1598) [`606dba2`](https://github.com/dao-xyz/peerbit/commit/606dba2bbc1c3721aac3beaa5720b68409e6c372) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow non-durable inventory probes to confirm entries while unrelated joins and native append coordinate writes are in progress. Overlapping pages and new mutations still invalidate the probe.

- [#1574](https://github.com/dao-xyz/peerbit/pull/1574) [`206d961`](https://github.com/dao-xyz/peerbit/commit/206d961d69b6c6877d5663d964c1ad48aa662af2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep log counts and heads consistent when a single index write fails and its outcome can be verified. Preserve the committed hash for a one-item batch. Check the indexed head before returning a cached document so a rejected update cannot replace the last readable value.

- [#1594](https://github.com/dao-xyz/peerbit/pull/1594) [`005685e`](https://github.com/dao-xyz/peerbit/commit/005685eacb4758ae7cf7ad656d1170230699ad13) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce receiver work for join repair and reconnect inventory by checking pending or indexed hash membership without loading full entry and replication metadata.

- [#1627](https://github.com/dao-xyz/peerbit/pull/1627) [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop remembering which peers already have which entries. When ranges change, entries are offered to the peers that lead them, and those answer which ones they lack. When every replicator covers everything, a peer that joins or leaves moves no entry, so the rows are no longer read to find that out. `addPeersToGidPeerHistory` and the `clearCache` option of `rebalanceAll` are gone, and so are the engine functions that reported the graph ids of trimmed entries.

- [#1617](https://github.com/dao-xyz/peerbit/pull/1617) [`12082e7`](https://github.com/dao-xyz/peerbit/commit/12082e789039d17e06bfc386044645c83820f455) Thanks [@peerbit-org](https://github.com/peerbit-org)! - There is one way to bring a peer up to date: offer entries to it, send those it lacks, and offer them again unless it confirms them. When a peer connects or starts to replicate, both sides first compare the sums of small groups of entries, and only groups that differ are offered. This replaces the warmup and repair after a join, the inventory recovery after a reconnect and the timed repeats, including the changes to them that other notes of this release describe.
  - Entries are sent once. Before, a new device received most entries two or three times, and a device that came back received all entries again although it already had them.
  - All devices that share a log need this version, because older ones do not answer offers.
  - The first open of an existing store writes the placement of all entries again, about 17 seconds for 100,000 entries. Stores that an older version wrote with the native Rust engine can not be opened.
  - A device that restarts counts as a replicator from the start, so entries that arrive while it opens are kept.
  - Entries outside the ranges of all devices move to another device when its range becomes the closest one. Before, some stayed behind.
  - Document stores with `mode: "native"` send their writes to the other replicas. Before, writes only spread during the first seconds after a device joined.
  - In document stores, a device with a strict range is no longer sent every write, only those in its range.

- [#1589](https://github.com/dao-xyz/peerbit/pull/1589) [`c630aa8`](https://github.com/dao-xyz/peerbit/commit/c630aa890b8ecedbce7672341bd688a68196a127) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a receiver-local `batchIndependentPuts` option for Documents in auto mode with persistent native storage. Distinct signed PUT roots in plain exchange frames can share durable writes. Enable it only when authorization and projection do not need to observe earlier entries in the same frame and a grouped change event is acceptable. The default remains off.

- [#1636](https://github.com/dao-xyz/peerbit/pull/1636) [`6293dfc`](https://github.com/dao-xyz/peerbit/commit/6293dfcf372753303b342621267f70cbff88c9f3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep repeated receipt checks from delaying unrelated deferred index writes and avoid copying the entire pending key set on targeted flushes.

- [#1642](https://github.com/dao-xyz/peerbit/pull/1642) [`482ab84`](https://github.com/dao-xyz/peerbit/commit/482ab84396923f8cdb3d15cd29b36972145b390c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep deferred index writes on their original idle deadline when a persisted receipt flushes other hashes, even if the receipt write fails.

- [#1637](https://github.com/dao-xyz/peerbit/pull/1637) [`bbf1667`](https://github.com/dao-xyz/peerbit/commit/bbf166776e6a93f2b5e53433a269064e26a62797) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep native mutations and persisted receipts blocked until recovery when an adapter rejects without a reason.

- [#1585](https://github.com/dao-xyz/peerbit/pull/1585) [`0910a6b`](https://github.com/dao-xyz/peerbit/commit/0910a6b9e020f744e966e6dd41246d27f102dcff) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stream large appendMany histories in bounded batches to current leaders. Avoid redundant parent fetches while a batch is arriving, prefer the active sending author on a missing-parent read, and keep only current head coordinates during overlapping receives.

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`01306eb`](https://github.com/dao-xyz/peerbit/commit/01306eb9bf77e371eaad47ace34b28a5f866f0c6), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f), [`c4aec88`](https://github.com/dao-xyz/peerbit/commit/c4aec88f7f59e94540b001efcab45d1f46aca527), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74), [`7fdd363`](https://github.com/dao-xyz/peerbit/commit/7fdd36356d42957b60d1d1a27d4fa31cfe559b1e), [`1121f51`](https://github.com/dao-xyz/peerbit/commit/1121f51c8310995e14fd5502cd3d9b845f2823b3), [`bbe75c6`](https://github.com/dao-xyz/peerbit/commit/bbe75c63fc0dde267b223e153d93b9b755a2805e), [`497a414`](https://github.com/dao-xyz/peerbit/commit/497a414ac79b2cc71b0e0b2203aa64bdb3d8e20e), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74)]:
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/indexer-simple@2.0.0
  - @peerbit/indexer-sqlite3@4.0.0
  - @peerbit/blocks@4.3.9
  - @peerbit/any-store@2.2.22
  - @peerbit/keychain@1.2.22

## 6.2.47

### Patch Changes

- [#1503](https://github.com/dao-xyz/peerbit/pull/1503) [`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Support required independent document batches with JavaScript authorization and
  the default replication target in auto mode. Authorize each signed entry before
  batch storage, preserve captured bytes and input order, and retain conservative
  local commit evidence if later projection or delivery fails. Required batches
  now reject configured log trimming before append. Ordinary writes keep their
  existing behavior. Batching does not guarantee atomicity or a particular fsync count.

  Preserve explicit independent heads in native graph batch updates instead of
  treating those entries as a chain.

- [#1571](https://github.com/dao-xyz/peerbit/pull/1571) [`0bbc5e5`](https://github.com/dao-xyz/peerbit/commit/0bbc5e5f2c107ad37fc0e11708ad903ffdd79329) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Count and report each received log entry once when concurrent deliveries overlap
  or a single batch contains repeated hashes. Use available parent references when
  another delivery cannot fetch an ancestor. A child can proceed once its parent
  commits, even while the parent's change callback is running.

## 6.2.46

### Patch Changes

- [#1564](https://github.com/dao-xyz/peerbit/pull/1564) [`cfb22cb`](https://github.com/dao-xyz/peerbit/commit/cfb22cb2c0236a65bc49c8682e4825ea78c5c602) Thanks [@peerbit-org](https://github.com/peerbit-org)! - When a multi-entry `appendMany` batch, which `SharedLog.appendMany` also uses, fails partway through writing its rows to the index, the entry index now restores the exact prior rows before it publishes the batch's length, cache or native graph entries. Before, the batch counted and cached every entry first, so after a caught failure the in-memory length and cache included entries that were not on disk. Now the log matches what a reopen reads, and a retry writes each entry once. If restoring the rows fails as well, the batch rejects with an `AggregateError` holding both errors, and the log rejects later writes; `close()` retries the restore.

  Entry-index mutations now always take per-hash mutation leases; before, only logs with a native graph and logs opened by SharedLog did. On other logs, deletes of the same entry now run one at a time, and `close()` waits for mutations in flight. A multi-entry append also reads the rows it will change before writing them, which adds a little time per batch.

  Unchanged: a one-entry `appendMany` and logs with an `onGidRemoved` hook, which still write row by row and publish length and cache first; the prepared-facts join batch; and batches whose index write a native graph defers or commits itself. This corrects caught errors; it does not make a batch crash-atomic.

## 6.2.45

### Patch Changes

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/any-store@2.2.21
  - @peerbit/blocks@4.3.8
  - @peerbit/keychain@1.2.21

## 6.2.44

### Patch Changes

- Updated dependencies [[`08adbc1`](https://github.com/dao-xyz/peerbit/commit/08adbc1bb97d5736d6e879c2ed7eb89fde26a080)]:
  - @peerbit/indexer-sqlite3@3.0.26

## 6.2.43

### Patch Changes

- [#1482](https://github.com/dao-xyz/peerbit/pull/1482) [`0e443ed`](https://github.com/dao-xyz/peerbit/commit/0e443ed4828db7698cc27848dd4152e3a316c4c7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - `Documents.put` reports bounded per-put phase timings through the store's existing `sync.profile` callback. Each traced put ends with one settle event after the call finishes, including any requested persisted delivery; a put that reaches its write path also reports preparation and the path it took. Puts on the compatibility path also time authorization, payload and signable encoding, signing, storage, log indexing, projection and shared-log local processing. Removing `sync.profile` after open stops `documents.put` traces for later puts, and observer failures are isolated. `@peerbit/log` and `@peerbit/shared-log` only carry the internal plumbing: direct `Log.append` and `SharedLog.append` callers see no new events. Authorization, durability and wire/storage formats are unchanged.

## 6.2.42

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`20c3a4d`](https://github.com/dao-xyz/peerbit/commit/20c3a4d4a626534251e8d248442b797e4a631a2f), [`48b0bf1`](https://github.com/dao-xyz/peerbit/commit/48b0bf11d426d99c507fd928c780d173dca8a02a)]:
  - @peerbit/blocks@4.3.7
  - @peerbit/indexer-sqlite3@3.0.25

## 6.2.41

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/cache@3.1.2
  - @peerbit/time@3.0.2
  - @peerbit/blocks@4.3.6
  - @peerbit/any-store@2.2.20
  - @peerbit/indexer-sqlite3@3.0.24
  - @peerbit/keychain@1.2.20
  - @peerbit/indexer-simple@1.3.2

## 6.2.40

### Patch Changes

- [#1486](https://github.com/dao-xyz/peerbit/pull/1486) [`b0facf5`](https://github.com/dao-xyz/peerbit/commit/b0facf5906a7203083f5093927c1b81a10fd20a4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Document that signed entry timestamps are author-asserted, that the default Log
  clock has no future-skew policy, and that admitted future timestamps can advance
  later local appends. This does not change clock or admission behavior.

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- [#1523](https://github.com/dao-xyz/peerbit/pull/1523) [`d9f09f8`](https://github.com/dao-xyz/peerbit/commit/d9f09f80352bf32d6c23ad5047a58a72f433e3e8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose non-waiting lower-log mutation fences and optional RPC ownership checks for bounded recovery work. RPC callers can track physical setup/publish settlement after logical cancellation without treating it as a remote delivery acknowledgment.

- Updated dependencies [[`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`27cdf2f`](https://github.com/dao-xyz/peerbit/commit/27cdf2f61d1e1ac8d5c501f293237a2a7fb0dba0), [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`3e54d21`](https://github.com/dao-xyz/peerbit/commit/3e54d211601c402724064f13417a26423d450f14), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9)]:
  - @peerbit/indexer-simple@1.3.2
  - @peerbit/indexer-sqlite3@3.0.23
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - @peerbit/keychain@1.2.19
  - @peerbit/logger@2.0.4
  - @peerbit/pubsub-interface@5.2.4
  - @peerbit/stream-interface@6.0.18
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/blocks-interface@2.2.3
  - @peerbit/any-store@2.2.19

## 6.2.39

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- [#1512](https://github.com/dao-xyz/peerbit/pull/1512) [`7626f62`](https://github.com/dao-xyz/peerbit/commit/7626f6291f815e7d1b3feaf276ffc1d2427c803c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Complete receipt-authorizing coordinate metadata for already-admitted entries even when the remaining receive is cancelled. Own native append mutations before preparation and retain ownership through coordinate completion or rollback. Serialize overlapping coordinate writes and deletes, reject stale rollback owners, and fail closed when committed metadata completion is uncertain. Keep disjoint exact-hash writes concurrent, serialize native preparations with unknown mutation sets, and release ownership before change callbacks.

  Bound generic coordinate-deletion queries while retaining one mutation owner across all chunks, and avoid repeating completed cleanup after a newer mutation has promoted the same head.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/keychain@1.2.18
  - @peerbit/logger@2.0.3
  - @peerbit/pubsub-interface@5.2.3
  - @peerbit/stream-interface@6.0.17
  - @peerbit/blocks-interface@2.2.2
  - @peerbit/indexer-interface@3.1.1
  - @peerbit/indexer-sqlite3@3.0.22
  - @peerbit/indexer-simple@1.3.1
  - @peerbit/any-store@2.2.18

## 6.2.38

### Patch Changes

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow callers to cancel log joins without cancelling another caller's shared join, while draining already-started writes and callbacks. Cancel missing-parent receives when their SharedLog receive generation closes so shutdown does not wait for the remote block timeout.

- [#1491](https://github.com/dao-xyz/peerbit/pull/1491) [`95e6803`](https://github.com/dao-xyz/peerbit/commit/95e680332e870a8a4929702de4d24cc31c5d24de) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Close the log's indexer when `Log.fromEntry` replay fails before returning ownership to its caller. Preserve the replay error, and report both errors if cleanup also fails, without deleting the caller's blocks.

## 6.2.37

### Patch Changes

- [#1506](https://github.com/dao-xyz/peerbit/pull/1506) [`224a1f4`](https://github.com/dao-xyz/peerbit/commit/224a1f4675762705986bfaba2ae424f00ae81b77) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve the signed native entry image in ordinary append results so returned entries can be verified, serialized, joined and read independently of the source store's lifetime. Initialize their payload encoding and keep the separate commit-only fast path unchanged.

## 6.2.36

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.3.3
  - @peerbit/blocks-interface@2.2.1

## 6.2.35

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0
  - @peerbit/indexer-simple@1.3.0
  - @peerbit/indexer-sqlite3@3.0.21

## 6.2.34

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.3.2

## 6.2.33

### Patch Changes

- Updated dependencies [[`dcd06c8`](https://github.com/dao-xyz/peerbit/commit/dcd06c8368a1773b5a475205637bb3a05fd2700f)]:
  - @peerbit/blocks-interface@2.2.1
  - @peerbit/blocks@4.3.1

## 6.2.32

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks-interface@2.2.0
  - @peerbit/blocks@4.3.0

## 6.2.31

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015)]:
  - @peerbit/blocks-interface@2.1.8
  - @peerbit/blocks@4.2.16

## 6.2.30

### Patch Changes

- Updated dependencies [[`7e50719`](https://github.com/dao-xyz/peerbit/commit/7e50719f87b39ca10bb6fc6e66f1f0e68ff52c5e)]:
  - @peerbit/indexer-sqlite3@3.0.20

## 6.2.29

### Patch Changes

- [#1389](https://github.com/dao-xyz/peerbit/pull/1389) [`246da91`](https://github.com/dao-xyz/peerbit/commit/246da91ada8d1a27b36aabff7cf6bd5622932fc2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a bounded, CID-verified raw EntryV0 causal-reachability primitive with
  deterministic, scalable frontier traversal.

## 6.2.28

### Patch Changes

- [#1387](https://github.com/dao-xyz/peerbit/pull/1387) [`c131f27`](https://github.com/dao-xyz/peerbit/commit/c131f27be38c16b4184f2092aed86cdb0f1d0902) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Snapshot persisted-delivery options and committed-entry planning evidence before asynchronous work so caller or callback mutation cannot weaken, skip, or retarget a requested durable quorum.

## 6.2.27

### Patch Changes

- [#1380](https://github.com/dao-xyz/peerbit/pull/1380) [`264a86a`](https://github.com/dao-xyz/peerbit/commit/264a86a8865d8e2c6f29130f6a82f9bfc589de8f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve and validate EntryV0 reserved bytes so JavaScript signature verification covers the same wire bytes as native verification.

## 6.2.26

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store@2.2.17
  - @peerbit/blocks@4.2.15
  - @peerbit/keychain@1.2.17

## 6.2.25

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
  - @peerbit/any-store@2.2.16
  - @peerbit/indexer-interface@3.0.13
  - @peerbit/indexer-sqlite3@3.0.19
  - @peerbit/blocks-interface@2.1.7
  - @peerbit/blocks@4.2.14
  - @peerbit/keychain@1.2.16
  - @peerbit/indexer-simple@1.2.17

## 6.2.24

### Patch Changes

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13

## 6.2.23

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12
  - @peerbit/indexer-sqlite3@3.0.18
  - @peerbit/indexer-simple@1.2.16

## 6.2.22

### Patch Changes

- Updated dependencies [[`b53f77c`](https://github.com/dao-xyz/peerbit/commit/b53f77cca577b17d19f3e67cc1610c7fa6c69a9f)]:
  - @peerbit/indexer-sqlite3@3.0.17

## 6.2.21

### Patch Changes

- [#1326](https://github.com/dao-xyz/peerbit/pull/1326) [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound shared-log gid peer history after trimming by carrying compact removed-gid facts through general native append transactions and reclaiming dead rows in bounded batches. Specialized document-index facts fallbacks remain unchanged for a follow-up slice.

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - @peerbit/blocks@4.2.12

## 6.2.20

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11
  - @peerbit/indexer-simple@1.2.15
  - @peerbit/indexer-sqlite3@3.0.16

## 6.2.19

### Patch Changes

- [#1278](https://github.com/dao-xyz/peerbit/pull/1278) [`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix the `NotStartedError: Not started` crash when a `Documents` store is closed while replication is still joining entries.

  `Documents` owns two sub-programs: `log` (a `SharedLog`, the source of changes) and `_index` (a `DocumentIndex`, a view derived from it). `Program` tore all children down concurrently, so `DocumentIndex.close()` -> `indexer.stop()` could finish while a `Log.joinRecursively()` was still in flight. That join dispatches `Documents.handleChanges`, which reads the index (`getLocalIndexedContext`) before it writes, so the read hit an indexer already in state `"closed"` and threw. The existing `NotStartedError && this.closed` guards in `DocumentIndex` all sit on put paths, one call too late. This was previously filed as a benchmark flake; it is a lifecycle bug that any consumer closing a store mid-replication can hit.

  `Program` gains a `terminalChildOrder(child)` hook: children sharing a rank are torn down concurrently exactly as before (the default for every child, so nothing changes for existing programs), while a higher rank waits until every lower rank has _settled_. A failing low rank still opens the gate, so this changes ordering only, never whether a child is torn down, and the existing per-child attempt, retry and cleanup-lease bookkeeping is untouched. `Documents` uses it to rank `_index` behind `log`: `SharedLog.close()` drains its in-flight receives and closes the lower `Log` first, so every change already committed to the log is applied to the index before the index goes away. The change is preserved, not dropped — which matters for a persisted indexer, where a dropped change is a permanent, silently unreconciled divergence between the log and the document index.

  `Documents` reaches the backing indexer directly when reading the prior version of a changed document, bypassing `DocumentIndex`'s guarded wrappers. A new `getLocalIndexedContextForChange` recovers from `NotStartedError` there — but only while the document index is actually closed, matching the existing write-side policy, and covering the paths the ordering does not (notably `drop()`, and a child index closed on its own). An indexer that breaks while the index is open still throws.

  That recovery is deliberately **not** on the shared `getLocalIndexedContext`, which has five callers of which only change delivery may treat a closed index as "no prior version". Putting it there — as an earlier revision did — made `put()` against a closed index return _success_ with the entry committed to the log and silently absent from the index, manufacturing on the public write path exactly the log/index divergence this fix exists to prevent; and it turned `_canAppend`'s delete-history check from REJECT into ALLOW for inbound remote deletes. Those four callers still throw, and a test pins `put()` rejecting with the index closed and the log unchanged.

  `DocumentIndex.delMany`/`delManyMaybe` gain the same narrow guard. The read leg tolerating a closed index while the remove leg did not left `handleChanges`' removal path throwing the very error the read guard was written for, in the same window — a guard covering one direction of an operation reads as covered while not being so.

  Separately, `Log.join` tracked in-flight joins with a bare `p.finally(() => this._joining.delete(hash))`. That expression returns a _new_ promise which rejects with the same reason as `p` and which nothing awaits, so any failing join raised an unhandled rejection even though the caller awaiting `p` had handled it — under Node's default `--unhandled-rejections=throw` that terminated the process. This is why a recoverable index error killed the file-ingest benchmark outright and left a zero-byte result file instead of being swallowed by `SharedLog.onMessage`, which already returns silently on `NotStartedError`. The bookkeeping derivative is now handled; `p` itself is still awaited, so genuine join errors propagate exactly as before.

## 6.2.18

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
  - @peerbit/pubsub-interface@5.2.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/blocks-interface@2.1.6
  - @peerbit/any-store@2.2.15
  - @peerbit/indexer-interface@3.0.10
  - @peerbit/indexer-sqlite3@3.0.15
  - @peerbit/indexer-simple@1.2.14

## 6.2.17

### Patch Changes

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub-interface@5.2.1

## 6.2.16

### Patch Changes

- Updated dependencies [[`be89e5f`](https://github.com/dao-xyz/peerbit/commit/be89e5f0b00d19b5ac495aec7fc3442273110b0e)]:
  - @peerbit/indexer-sqlite3@3.0.14

## 6.2.15

### Patch Changes

- [#1187](https://github.com/dao-xyz/peerbit/pull/1187) [`7111c4e`](https://github.com/dao-xyz/peerbit/commit/7111c4e19ef37c60e515a20ff46270c61020a244) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Normalize log entries from duplicate package installations across both sides of
  remote indexed-query responses, preventing valid responses from timing out or
  being rejected when the same `@peerbit/log` version has multiple runtime class
  identities.
- Updated dependencies [[`4f1d192`](https://github.com/dao-xyz/peerbit/commit/4f1d1924c37d2f2a179576df1af24c606d06f176)]:
  - @peerbit/indexer-sqlite3@3.0.13

## 6.2.14

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/blocks@4.2.10
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-sqlite3@3.0.12
  - @peerbit/pubsub-interface@5.2.0
  - @peerbit/blocks-interface@2.1.5
  - @peerbit/stream-interface@6.0.15
  - @peerbit/any-store@2.2.14
  - @peerbit/indexer-interface@3.0.9
  - @peerbit/keychain@1.2.14
  - @peerbit/indexer-simple@1.2.13

## 6.2.13

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.9

## 6.2.12

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub-interface@5.1.9

## 6.2.11

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/blocks@4.2.8
  - @peerbit/blocks-interface@2.1.4
  - @peerbit/pubsub-interface@5.1.8

## 6.2.10

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store@2.2.13
  - @peerbit/blocks@4.2.7
  - @peerbit/keychain@1.2.13

## 6.2.9

### Patch Changes

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/cache@3.1.1
  - @peerbit/blocks-interface@2.1.3

## 6.2.8

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.5

## 6.2.7

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/blocks@4.2.4
  - @peerbit/blocks-interface@2.1.2
  - @peerbit/pubsub-interface@5.1.7
  - @peerbit/stream-interface@6.0.13
  - @peerbit/any-store@2.2.12
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/indexer-sqlite3@3.0.11
  - @peerbit/keychain@1.2.12
  - @peerbit/indexer-simple@1.2.12

## 6.2.6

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

- Updated dependencies [[`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/blocks@4.2.3
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/indexer-simple@1.2.11
  - @peerbit/indexer-sqlite3@3.0.10
  - @peerbit/any-store@2.2.11
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/keychain@1.2.11
  - @peerbit/blocks-interface@2.1.1
  - @peerbit/pubsub-interface@5.1.6
  - @peerbit/stream-interface@6.0.12
  - @peerbit/cache@3.1.0

## 6.2.5

### Patch Changes

- [#1035](https://github.com/dao-xyz/peerbit/pull/1035) [`618299f`](https://github.com/dao-xyz/peerbit/commit/618299fcfc27ec7512e15b0395211b1ef9043613) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Batch document result head reads through a new ordered `Log.getMany()` API.

  Document search, queued iterator, and pushed-update result construction now resolve each result page's log heads in one block-store batch while preserving result order, duplicate hashes, missing/pruned entries, and resolved-versus-indexed behavior. Full log reads already materialize native entries at the entry-index boundary, so result construction no longer probes serialization or retries the same block through a second decode path.

- [#1032](https://github.com/dao-xyz/peerbit/pull/1032) [`0d7f324`](https://github.com/dao-xyz/peerbit/commit/0d7f324cb28a759b0aa6d9b2c9d970a383849e08) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prevent concurrent full-entry reads from restoring cache entries after deletion.

- Updated dependencies [[`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/blocks@4.2.2
  - @peerbit/indexer-sqlite3@3.0.9
  - @peerbit/indexer-interface@3.0.6
  - @peerbit/indexer-simple@1.2.10

## 6.2.4

### Patch Changes

- [#1028](https://github.com/dao-xyz/peerbit/pull/1028) [`b9059e2`](https://github.com/dao-xyz/peerbit/commit/b9059e209c540fd8434e42da70850ea8ac9f7493) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Materialize storage-hollow native local entries when callers request a full log entry.

  Native local append can keep payload and signature bytes exclusively in the native block store while caching a lightweight concrete `EntryV0` in JavaScript. A later `Log.get()` cache hit returned that hollow object because the existing read-boundary materialization only recognized the lazy raw-exchange wrapper. Payload reads and serialization could therefore fail with `Missing data` even though the complete block was present.

  The entry index now detects this concrete hollow state without serializing healthy entries and routes it through the existing block-store resolution path. Batched reads continue to use `getMany`, the materialized entry replaces the cache value, and local-origin metadata is preserved. Raw-exchange send and receive remain lazy because they do not resolve entries through this full-read boundary.

- [#1022](https://github.com/dao-xyz/peerbit/pull/1022) [`b70ae74`](https://github.com/dao-xyz/peerbit/commit/b70ae7426b90a6077ce329ad119803b5a9d58e51) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Tolerate a block-less native graph head in `getHeads(true)` instead of crashing.

  The native log graph can list a HEAD whose block is not materialized in the store: pruning a child promotes its (possibly block-less) parent to a head (rust `LogGraphIndex.delete` -> `set_head`, which only consults the graph's entry map, never the block store). Resolving that head in full (`EntryIndex.getHeads(true)`, reached from `SharedLog.startAnnounceReplicating` -> `ensureCurrentHeadCoordinatesIndexed`) threw `Failed to load entry from head with hash: <h>` on the native backbone, where the JS path already tolerates a missing block. This was a hybrid-fleet robustness gap.
  - `@peerbit/log`: the native-graph head-resolution path (`EntryIndex.iterateNativeHashes`, the resolve-in-full branch) now defaults `ignoreMissing` to `true`, mirroring `resolveMany`'s own `ignoreMissing` branch and the shallow (`getShallow`) fallback the non-full path already uses. A block-less head is skipped (left non-authoritative, not force-materialized) rather than crashing. Callers that explicitly pass `ignoreMissing: false` still opt out. The change is confined to the native-graph branch and is a no-op for the default (JS) backend, which never enters it.
  - `@peerbit/shared-log`: make the native-backbone write-through block store's `has()` consistent with `getMany()`/`hasMany()` by falling back to the durable store on a native (wasm-map) miss, so presence checks and resolves agree. `Blocks.has` is declared `MaybePromise<boolean>`, so returning a promise is contract-compatible.

- [#1021](https://github.com/dao-xyz/peerbit/pull/1021) [`e072d9e`](https://github.com/dao-xyz/peerbit/commit/e072d9ea466fd09ee79ba6c488c91dd58852deaf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-vs-default parity for live-replicated head entries.

  On the native shared-log path a live-replicated HEAD is cached in the entry index as a lazy `PreparedRawExchangeEntry` wrapper (it keeps the block bytes in wasm and only exposes generic getters). Its `_meta`/`_payload`/`_signatures` fields stay undefined, so a read of that head returned a hollow object: field consumers saw `undefined`, and because `EntryV0.equals` is gated on `other instanceof EntryV0`, comparisons were asymmetric (`jsEntry.equals(head)` was `false` while `head.equals(jsEntry)` was `true`). The default backend caches heads as full `EntryV0`, so this divergence was native-only. The underlying block was always fully present and decodable — only the cached JS object was hollow.
  - `@peerbit/log`: add a generic `Entry.toMaterialized()` capability (a no-op returning `this` on the concrete `EntryV0`, so the default backend is unchanged). The entry index calls it at the read/resolve cache boundary and writes the materialized entry back into the cache, so a resolved head is always a full entry and the hot head is not re-decoded on subsequent reads.
  - `@peerbit/shared-log`: `PreparedRawExchangeEntry` overrides `toMaterialized()` to decode itself into its full `EntryV0`.

  Materialization happens only at the read boundary; the wire/sync fusion path caches heads via `put` but never resolves them, so it stays lazy (no block-byte materialization on send/receive).

- Updated dependencies [[`c917835`](https://github.com/dao-xyz/peerbit/commit/c9178355cef55c3af983f8bf3b8abe11cf8af4e0)]:
  - @peerbit/indexer-simple@1.2.9

## 6.2.3

### Patch Changes

- [#1006](https://github.com/dao-xyz/peerbit/pull/1006) [`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-backbone handling of entries with next-dependencies and surface RPC codec failures
  - blocks: RemoteBlocks exposes `putKnownManyColumns` (delegating to its local store) when the local store supports it, so the log's columnar raw-receive fast path keeps engaging through the wrapper.
  - shared-log: always open the log on RemoteBlocks (whose local layer already is the native block store when the backbone is active). A replicate:false observer previously got the raw native store, which drops the remote options joins rely on — syncing a head whose parents were not local reported "sync OK" while persisting nothing, so a subsequent `log.get(head)` missed and document resolution returned null (hit by any `remote: { replicate: true }` document query for a head with `meta.next`, e.g. file-share ready-manifests).
  - log: prepared native entries built with `cachePreparedEntries: false` now remember their signer, so `entry.publicKeys` works even while payload/signature bytes live only in the native store. Chained puts (`meta: { next: [...] }`) previously crashed with "Missing data" when the document index commit read the hollow entry's public keys.
  - document: the `keep: "self"` predicate now resolves signer keys via `getPublicKeys` (tolerant of prepared native entries) instead of the throwing `signatures` getter, and treats an unknowable signer as not-ours instead of failing the prune evaluation.
  - rpc: BorshErrors past the envelope decode are no longer swallowed as "message for a different namespace" — they are logged with their stage (request decode, response encode/decode) and dispatched as a typed `codecError` event, so payloads that fail to (de)serialize no longer disappear into silent request timeouts.

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1

## 6.2.2

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.0

## 6.2.1

## 6.2.0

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
  - @peerbit/blocks@4.2.0
  - @peerbit/cache@3.1.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub-interface@5.1.5
  - @peerbit/stream-interface@6.0.11
  - @peerbit/any-store@2.2.10
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/indexer-sqlite3@3.0.8
  - @peerbit/keychain@1.2.10
  - @peerbit/indexer-simple@1.2.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 0.0.6 to 0.0.7
    - @peerbit/blocks bumped from 1.0.3 to 1.0.4
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
    - @peerbit/logger bumped from 0.0.7 to 1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.0 to ^1.0.1
    - @peerbit/crypto bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.0 to 1.0.1

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.1 to 1.0.2

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.1 to ^1.0.2
    - @peerbit/crypto bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.2 to ^1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.5

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.5 to 1.0.6

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.7 to 1.0.8

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.8 to 1.0.9

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.9 to 1.0.10

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.10 to 1.0.11

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.11 to 1.0.12

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.14 to 1.0.15

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.16 to 1.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.6 to ^1.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.17 to 1.0.18

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.18 to 1.0.19

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.20 to 1.0.21

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.22 to 1.0.23

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.25 to 1.0.26

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.1.0 to 1.1.1
    - @peerbit/blocks-interface bumped from ^1.1.1 to ^1.1.2
    - @peerbit/crypto bumped from 1.0.8 to 1.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.26 to 1.0.27

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.27 to 1.0.28

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.28 to 1.0.29

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.29 to 1.0.30

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.31 to 1.0.32

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.32 to 1.0.33

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.0 to ^1.2.1
    - @peerbit/crypto bumped from 2.0.0 to 2.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.2 to ^1.2.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.8 to 2.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.1 to 2.0.2
    - @peerbit/blocks-interface bumped from ^1.2.3 to ^1.2.4
    - @peerbit/crypto bumped from 2.1.1 to 2.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.9 to 2.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.2 to 2.0.3
    - @peerbit/blocks-interface bumped from ^1.2.4 to ^1.2.5
    - @peerbit/crypto bumped from 2.1.2 to 2.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.10 to 2.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.7 to ^1.2.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.13 to 2.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.5 to 2.0.6
    - @peerbit/blocks-interface bumped from ^1.2.8 to ^1.2.9
    - @peerbit/crypto bumped from 2.1.5 to 2.1.6
    - @peerbit/time bumped from 2.0.5 to 2.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.14 to 2.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.9 to ^1.2.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.15 to 2.0.16

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.16 to 2.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.10 to ^1.2.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.17 to 2.0.18

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.18 to 2.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.12 to ^1.2.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.21 to 2.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.13 to ^1.2.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.22 to 2.0.23

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.23 to 2.0.24

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.24 to 2.0.25

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.14 to ^1.2.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.25 to 2.0.26

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.15 to ^1.2.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.26 to 2.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.16 to ^1.2.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.27 to 2.0.28

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.28 to 2.0.29

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.29 to 2.0.30

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.30 to 2.0.31

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.18 to ^1.2.19
    - @peerbit/crypto bumped from 2.1.7 to 2.2.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.32 to 2.0.33

## [6.1.1](https://github.com/dao-xyz/peerbit/compare/log-v6.1.0...log-v6.1.1) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.35

## [6.1.0](https://github.com/dao-xyz/peerbit/compare/log-v6.0.35...log-v6.1.0) (2026-05-26)

### Features

- wire native graph into peerbit log ([e564fab](https://github.com/dao-xyz/peerbit/commit/e564fab367d0a6a3d31a831fd4ec2d6fff48b77e))

### Bug Fixes

- stabilize native log graph build path ([c841834](https://github.com/dao-xyz/peerbit/commit/c841834f21e5f8b3dac88ebe7073849e40600e30))

### Refactors

- **shared-log:** centralize priority semantics ([bd05005](https://github.com/dao-xyz/peerbit/commit/bd05005a50b0e0d98cb12a03d3227f7d6d2ed277))
- **shared-log:** centralize priority semantics ([041c962](https://github.com/dao-xyz/peerbit/commit/041c962be235749d35ca198592341623e9d649b5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/blocks-interface bumped to 2.0.12
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/indexer-simple bumped to 1.2.7
    - @peerbit/indexer-sqlite3 bumped to 3.0.7
    - @peerbit/pubsub-interface bumped to 5.1.4
    - @peerbit/stream-interface bumped to 6.0.10
  - devDependencies
    - @peerbit/log-rust bumped to 1.0.0
    - @peerbit/test-utils bumped to 3.0.34

## [6.0.35](https://github.com/dao-xyz/peerbit/compare/log-v6.0.34...log-v6.0.35) (2026-05-05)

### Bug Fixes

- improve remote reads under contention ([db27286](https://github.com/dao-xyz/peerbit/commit/db27286a7b91a9ec9d53babb7cd48e2c9e58d0b9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.33

## [6.0.34](https://github.com/dao-xyz/peerbit/compare/log-v6.0.33...log-v6.0.34) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.32

## [6.0.33](https://github.com/dao-xyz/peerbit/compare/log-v6.0.32...log-v6.0.33) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.31

## [6.0.32](https://github.com/dao-xyz/peerbit/compare/log-v6.0.31...log-v6.0.32) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.30

## [6.0.31](https://github.com/dao-xyz/peerbit/compare/log-v6.0.30...log-v6.0.31) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/blocks-interface bumped to 2.0.11
    - @peerbit/pubsub-interface bumped to 5.1.3
    - @peerbit/stream-interface bumped to 6.0.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.29

## [6.0.30](https://github.com/dao-xyz/peerbit/compare/log-v6.0.29...log-v6.0.30) (2026-05-01)

### Bug Fixes

- **log:** do not cache missing entries ([#758](https://github.com/dao-xyz/peerbit/issues/758)) ([c517247](https://github.com/dao-xyz/peerbit/commit/c51724731496b9bc700b0e6af571288816c62aaf))

## [6.0.29](https://github.com/dao-xyz/peerbit/compare/log-v6.0.28...log-v6.0.29) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.28

## [6.0.28](https://github.com/dao-xyz/peerbit/compare/log-v6.0.27...log-v6.0.28) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.27

## [6.0.27](https://github.com/dao-xyz/peerbit/compare/log-v6.0.26...log-v6.0.27) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/blocks-interface bumped to 2.0.10
    - @peerbit/pubsub-interface bumped to 5.1.2
    - @peerbit/stream-interface bumped to 6.0.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.26

## [6.0.26](https://github.com/dao-xyz/peerbit/compare/log-v6.0.25...log-v6.0.26) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.25

## [6.0.25](https://github.com/dao-xyz/peerbit/compare/log-v6.0.24...log-v6.0.25) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/blocks-interface bumped to 2.0.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.24

## [6.0.24](https://github.com/dao-xyz/peerbit/compare/log-v6.0.23...log-v6.0.24) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.23

## [6.0.23](https://github.com/dao-xyz/peerbit/compare/log-v6.0.22...log-v6.0.23) (2026-04-27)

### Bug Fixes

- **shared-log:** preserve adaptive replication coverage ([e1e44d8](https://github.com/dao-xyz/peerbit/commit/e1e44d83bf988a09e39eb621afc2c1e5312608d6))

## [6.0.22](https://github.com/dao-xyz/peerbit/compare/log-v6.0.21...log-v6.0.22) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.22

## [6.0.21](https://github.com/dao-xyz/peerbit/compare/log-v6.0.20...log-v6.0.21) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.21

## [6.0.20](https://github.com/dao-xyz/peerbit/compare/log-v6.0.19...log-v6.0.20) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.9
    - @peerbit/blocks bumped to 4.0.11
    - @peerbit/blocks-interface bumped to 2.0.8
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/indexer-simple bumped to 1.2.6
    - @peerbit/indexer-sqlite3 bumped to 3.0.6
    - @peerbit/keychain bumped to 1.2.9
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/pubsub-interface bumped to 5.1.1
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.20

## [6.0.19](https://github.com/dao-xyz/peerbit/compare/log-v6.0.18...log-v6.0.19) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.19

## [6.0.18](https://github.com/dao-xyz/peerbit/compare/log-v6.0.17...log-v6.0.18) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.18

## [6.0.17](https://github.com/dao-xyz/peerbit/compare/log-v6.0.16...log-v6.0.17) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.8
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/blocks-interface bumped to 2.0.7
    - @peerbit/indexer-sqlite3 bumped to 3.0.5
    - @peerbit/keychain bumped to 1.2.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.17

## [6.0.16](https://github.com/dao-xyz/peerbit/compare/log-v6.0.15...log-v6.0.16) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.16

## [6.0.15](https://github.com/dao-xyz/peerbit/compare/log-v6.0.14...log-v6.0.15) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 3.0.4
    - @peerbit/pubsub-interface bumped to 5.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.15

## [6.0.14](https://github.com/dao-xyz/peerbit/compare/log-v6.0.13...log-v6.0.14) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/blocks-interface bumped to 2.0.6
    - @peerbit/pubsub-interface bumped to 5.0.7
    - @peerbit/stream-interface bumped to 6.0.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.14

## [6.0.13](https://github.com/dao-xyz/peerbit/compare/log-v6.0.12...log-v6.0.13) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.7
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/blocks-interface bumped to 2.0.5
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/indexer-sqlite3 bumped to 3.0.3
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/indexer-simple bumped to 1.2.5
    - @peerbit/keychain bumped to 1.2.7
    - @peerbit/pubsub-interface bumped to 5.0.6
    - @peerbit/stream-interface bumped to 6.0.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.13

## [6.0.12](https://github.com/dao-xyz/peerbit/compare/log-v6.0.11...log-v6.0.12) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.12

## [6.0.11](https://github.com/dao-xyz/peerbit/compare/log-v6.0.10...log-v6.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/blocks-interface bumped to 2.0.4
    - @peerbit/pubsub-interface bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.11

## [6.0.10](https://github.com/dao-xyz/peerbit/compare/log-v6.0.9...log-v6.0.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.6
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/blocks-interface bumped to 2.0.3
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/indexer-sqlite3 bumped to 3.0.2
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/indexer-simple bumped to 1.2.4
    - @peerbit/keychain bumped to 1.2.6
    - @peerbit/pubsub-interface bumped to 5.0.4
    - @peerbit/stream-interface bumped to 6.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.10

## [6.0.9](https://github.com/dao-xyz/peerbit/compare/log-v6.0.8...log-v6.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/blocks-interface bumped to 2.0.2
    - @peerbit/pubsub-interface bumped to 5.0.3
    - @peerbit/stream-interface bumped to 6.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.9

## [6.0.8](https://github.com/dao-xyz/peerbit/compare/log-v6.0.7...log-v6.0.8) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 3.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.8

## [6.0.7](https://github.com/dao-xyz/peerbit/compare/log-v6.0.6...log-v6.0.7) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.7

## [6.0.6](https://github.com/dao-xyz/peerbit/compare/log-v6.0.5...log-v6.0.6) (2026-03-08)

### Bug Fixes

- stabilize file-share refresh catch-up under churn ([#647](https://github.com/dao-xyz/peerbit/issues/647)) ([cba1bcc](https://github.com/dao-xyz/peerbit/commit/cba1bcc80af7ef5190f6e9154e5c8670db6853e5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.6

## [6.0.5](https://github.com/dao-xyz/peerbit/compare/log-v6.0.4...log-v6.0.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.5

## [6.0.4](https://github.com/dao-xyz/peerbit/compare/log-v6.0.3...log-v6.0.4) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/blocks-interface bumped to 2.0.1
    - @peerbit/pubsub-interface bumped to 5.0.1
    - @peerbit/stream-interface bumped to 6.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.4

## [6.0.3](https://github.com/dao-xyz/peerbit/compare/log-v6.0.2...log-v6.0.3) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.3

## [6.0.2](https://github.com/dao-xyz/peerbit/compare/log-v6.0.1...log-v6.0.2) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.2

## [6.0.1](https://github.com/dao-xyz/peerbit/compare/log-v6.0.0...log-v6.0.1) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.1

## [6.0.0](https://github.com/dao-xyz/peerbit/compare/log-v5.0.10...log-v6.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.5
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/blocks-interface bumped to 2.0.0
    - @peerbit/cache bumped to 3.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/indexer-sqlite3 bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/indexer-simple bumped to 1.2.3
    - @peerbit/keychain bumped to 1.2.5
    - @peerbit/pubsub-interface bumped to 5.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.0

## [5.0.10](https://github.com/dao-xyz/peerbit/compare/log-v5.0.9...log-v5.0.10) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.19

## [5.0.9](https://github.com/dao-xyz/peerbit/compare/log-v5.0.8...log-v5.0.9) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.8
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.18

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/log-v5.0.7...log-v5.0.8) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.17

## [5.0.7](https://github.com/dao-xyz/peerbit/compare/log-v5.0.6...log-v5.0.7) (2026-01-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/blocks-interface bumped to 1.5.2
    - @peerbit/indexer-sqlite3 bumped to 2.1.1
    - @peerbit/pubsub-interface bumped to 4.1.2
    - @peerbit/stream-interface bumped to 5.4.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.16

## [5.0.6](https://github.com/dao-xyz/peerbit/compare/log-v5.0.5...log-v5.0.6) (2026-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.15

## [5.0.5](https://github.com/dao-xyz/peerbit/compare/log-v5.0.4...log-v5.0.5) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.6
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.14

## [5.0.4](https://github.com/dao-xyz/peerbit/compare/log-v5.0.3...log-v5.0.4) (2026-01-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 2.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.13

## [5.0.3](https://github.com/dao-xyz/peerbit/compare/log-v5.0.2...log-v5.0.3) (2025-12-30)

### Bug Fixes

- force libsodium 0.7.15 tmp ([663c997](https://github.com/dao-xyz/peerbit/commit/663c997100237cebcfc28bd782cd4057ab22e8d6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.4
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/blocks-interface bumped to 1.5.1
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/indexer-sqlite3 bumped to 2.0.1
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/indexer-simple bumped to 1.2.2
    - @peerbit/keychain bumped to 1.2.4
    - @peerbit/pubsub-interface bumped to 4.1.1
    - @peerbit/stream-interface bumped to 5.3.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.12

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/log-v5.0.1...log-v5.0.2) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.11

## [5.0.1](https://github.com/dao-xyz/peerbit/compare/log-v5.0.0...log-v5.0.1) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.10

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/log-v4.2.8...log-v5.0.0) (2025-12-23)

### ⚠ BREAKING CHANGES

- use variants for inline types and and enfore variants for indexed types

### Features

- use variants for inline types and and enfore variants for indexed types ([6d4235f](https://github.com/dao-xyz/peerbit/commit/6d4235fc512eed95cb8cd2f71d72b21eba8ff434))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.3
    - @peerbit/blocks bumped to 3.1.4
    - @peerbit/indexer-sqlite3 bumped to 2.0.0
    - @peerbit/indexer-simple bumped to 1.2.1
    - @peerbit/keychain bumped to 1.2.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.9

## [4.2.8](https://github.com/dao-xyz/peerbit/compare/log-v4.2.7...log-v4.2.8) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 1.3.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.8

## [4.2.7](https://github.com/dao-xyz/peerbit/compare/log-v4.2.6...log-v4.2.7) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-sqlite3 bumped to 1.3.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.7

## [4.2.6](https://github.com/dao-xyz/peerbit/compare/log-v4.2.5...log-v4.2.6) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.6

## [4.2.5](https://github.com/dao-xyz/peerbit/compare/log-v4.2.4...log-v4.2.5) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.2
    - @peerbit/blocks bumped to 3.1.3
    - @peerbit/keychain bumped to 1.2.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.5

## [4.2.4](https://github.com/dao-xyz/peerbit/compare/log-v4.2.3...log-v4.2.4) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 3.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.4

## [4.2.3](https://github.com/dao-xyz/peerbit/compare/log-v4.2.2...log-v4.2.3) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.1
    - @peerbit/blocks bumped to 3.1.1
    - @peerbit/keychain bumped to 1.2.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.3

## [4.2.2](https://github.com/dao-xyz/peerbit/compare/log-v4.2.1...log-v4.2.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.2

## [4.2.1](https://github.com/dao-xyz/peerbit/compare/log-v4.2.0...log-v4.2.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.1

## [4.2.0](https://github.com/dao-xyz/peerbit/compare/log-v4.1.11...log-v4.2.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/blocks-interface bumped to 1.5.0
    - @peerbit/cache bumped to 2.2.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/indexer-sqlite3 bumped to 1.3.0
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/indexer-simple bumped to 1.2.0
    - @peerbit/keychain bumped to 1.2.0
    - @peerbit/pubsub-interface bumped to 4.1.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/time bumped to 2.3.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.0

## [4.1.11](https://github.com/dao-xyz/peerbit/compare/log-v4.1.10...log-v4.1.11) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.11

## [4.1.10](https://github.com/dao-xyz/peerbit/compare/log-v4.1.9...log-v4.1.10) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.16
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/blocks-interface bumped to 1.4.14
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/indexer-sqlite3 bumped to 1.2.30
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/indexer-simple bumped to 1.1.21
    - @peerbit/keychain bumped to 1.1.2
    - @peerbit/pubsub-interface bumped to 4.0.9
    - @peerbit/stream-interface bumped to 5.2.10
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.10

## [4.1.9](https://github.com/dao-xyz/peerbit/compare/log-v4.1.8...log-v4.1.9) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.1.15
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/blocks-interface bumped to 1.4.13
    - @peerbit/cache bumped to 2.1.5
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/indexer-sqlite3 bumped to 1.2.29
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/indexer-simple bumped to 1.1.20
    - @peerbit/keychain bumped to 1.1.1
    - @peerbit/pubsub-interface bumped to 4.0.8
    - @peerbit/stream-interface bumped to 5.2.9
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.9

## [4.1.8](https://github.com/dao-xyz/peerbit/compare/log-v4.1.7...log-v4.1.8) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.7 to 2.2.8

## [4.1.7](https://github.com/dao-xyz/peerbit/compare/log-v4.1.6...log-v4.1.7) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.6 to 2.2.7

## [4.1.6](https://github.com/dao-xyz/peerbit/compare/log-v4.1.5...log-v4.1.6) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.11 to ^1.4.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.5 to 2.2.6

## [4.1.5](https://github.com/dao-xyz/peerbit/compare/log-v4.1.4...log-v4.1.5) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.10 to ^1.4.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.4 to 2.2.5

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/log-v4.1.3...log-v4.1.4) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.9 to ^1.4.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.3 to 2.2.4

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/log-v4.1.2...log-v4.1.3) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.2 to 2.2.3

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/log-v4.1.1...log-v4.1.2) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.1 to 2.2.2

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/log-v4.1.0...log-v4.1.1) (2025-09-18)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.0 to 2.2.1

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/log-v4.0.72...log-v4.1.0) (2025-09-16)

### Features

- make keychain libp2p compatible ([00aecf1](https://github.com/dao-xyz/peerbit/commit/00aecf1be807368b11800948cbc92ca03f8eb5c4))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.60 to 2.2.0

## [4.0.72](https://github.com/dao-xyz/peerbit/compare/log-v4.0.71...log-v4.0.72) (2025-09-15)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.59 to 2.1.60

## [4.0.71](https://github.com/dao-xyz/peerbit/compare/log-v4.0.70...log-v4.0.71) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.58 to 2.1.59

## [4.0.70](https://github.com/dao-xyz/peerbit/compare/log-v4.0.69...log-v4.0.70) (2025-09-09)

### Bug Fixes

- bump libp2p ([48b50ce](https://github.com/dao-xyz/peerbit/commit/48b50ce26c19c12fcda0b099587e801d196dce54))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.8 to ^1.4.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.57 to 2.1.58

## [4.0.69](https://github.com/dao-xyz/peerbit/compare/log-v4.0.68...log-v4.0.69) (2025-09-04)

### Bug Fixes

- fromMultihash relax option type ([37df426](https://github.com/dao-xyz/peerbit/commit/37df426d546b15fb7fd0aed82d152369f1d24dc7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.56 to 2.1.57

## [4.0.68](https://github.com/dao-xyz/peerbit/compare/log-v4.0.67...log-v4.0.68) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.18 to ^1.1.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.55 to 2.1.56

## [4.0.67](https://github.com/dao-xyz/peerbit/compare/log-v4.0.66...log-v4.0.67) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.17 to ^1.1.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.54 to 2.1.55

## [4.0.66](https://github.com/dao-xyz/peerbit/compare/log-v4.0.65...log-v4.0.66) (2025-08-19)

### Bug Fixes

- Uint8array inner generic type ([db9a39b](https://github.com/dao-xyz/peerbit/commit/db9a39bed8501a45212d6130ffeed455422fa613))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.7 to ^1.4.8
    - @peerbit/crypto bumped from 2.3.10 to 2.3.11
    - @peerbit/indexer-interface bumped from ^2.0.11 to ^2.0.12
    - @peerbit/indexer-simple bumped from ^1.1.16 to ^1.1.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.53 to 2.1.54

## [4.0.65](https://github.com/dao-xyz/peerbit/compare/log-v4.0.64...log-v4.0.65) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.52 to 2.1.53

## [4.0.64](https://github.com/dao-xyz/peerbit/compare/log-v4.0.63...log-v4.0.64) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.3 to 2.1.4
    - @peerbit/blocks-interface bumped from ^1.4.6 to ^1.4.7
    - @peerbit/crypto bumped from 2.3.9 to 2.3.10
    - @peerbit/time bumped from 2.1.0 to 2.2.0
    - @peerbit/indexer-interface bumped from ^2.0.10 to ^2.0.11
    - @peerbit/indexer-simple bumped from ^1.1.15 to ^1.1.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.51 to 2.1.52

## [4.0.63](https://github.com/dao-xyz/peerbit/compare/log-v4.0.62...log-v4.0.63) (2025-06-18)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.50 to 2.1.51

## [4.0.62](https://github.com/dao-xyz/peerbit/compare/log-v4.0.61...log-v4.0.62) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.49 to 2.1.50

## [4.0.61](https://github.com/dao-xyz/peerbit/compare/log-v4.0.60...log-v4.0.61) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.5 to ^1.4.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.48 to 2.1.49

## [4.0.60](https://github.com/dao-xyz/peerbit/compare/log-v4.0.59...log-v4.0.60) (2025-06-04)

### Bug Fixes

- bump libp2p ([9ef01e7](https://github.com/dao-xyz/peerbit/commit/9ef01e7055c08e1a4fc0fe284d96d8ed6eaf3074))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.4 to ^1.4.5
    - @peerbit/crypto bumped from 2.3.8 to 2.3.9
    - @peerbit/indexer-interface bumped from ^2.0.9 to ^2.0.10
    - @peerbit/indexer-simple bumped from ^1.1.14 to ^1.1.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.47 to 2.1.48

## [4.0.59](https://github.com/dao-xyz/peerbit/compare/log-v4.0.58...log-v4.0.59) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.46 to 2.1.47

## [4.0.58](https://github.com/dao-xyz/peerbit/compare/log-v4.0.57...log-v4.0.58) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.45 to 2.1.46

## [4.0.57](https://github.com/dao-xyz/peerbit/compare/log-v4.0.56...log-v4.0.57) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.44 to 2.1.45

## [4.0.56](https://github.com/dao-xyz/peerbit/compare/log-v4.0.55...log-v4.0.56) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.43 to 2.1.44

## [4.0.55](https://github.com/dao-xyz/peerbit/compare/log-v4.0.54...log-v4.0.55) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.42 to 2.1.43

## [4.0.54](https://github.com/dao-xyz/peerbit/compare/log-v4.0.53...log-v4.0.54) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.3 to ^1.4.4
    - @peerbit/crypto bumped from 2.3.7 to 2.3.8
    - @peerbit/indexer-interface bumped from ^2.0.8 to ^2.0.9
    - @peerbit/indexer-simple bumped from ^1.1.13 to ^1.1.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.41 to 2.1.42

## [4.0.53](https://github.com/dao-xyz/peerbit/compare/log-v4.0.52...log-v4.0.53) (2025-04-17)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.40 to 2.1.41

## [4.0.52](https://github.com/dao-xyz/peerbit/compare/log-v4.0.51...log-v4.0.52) (2025-04-14)

### Bug Fixes

- update libp2p ([c842f92](https://github.com/dao-xyz/peerbit/commit/c842f9282c6697dd864b731d7c333abcaf16023d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.2 to ^1.4.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.39 to 2.1.40

## [4.0.51](https://github.com/dao-xyz/peerbit/compare/log-v4.0.50...log-v4.0.51) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.38 to 2.1.39

## [4.0.50](https://github.com/dao-xyz/peerbit/compare/log-v4.0.49...log-v4.0.50) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.37 to 2.1.38

## [4.0.49](https://github.com/dao-xyz/peerbit/compare/log-v4.0.48...log-v4.0.49) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.2 to 2.1.3
    - @peerbit/blocks-interface bumped from ^1.4.1 to ^1.4.2
    - @peerbit/crypto bumped from 2.3.6 to 2.3.7
    - @peerbit/time bumped from 2.0.8 to 2.1.0
    - @peerbit/indexer-interface bumped from ^2.0.7 to ^2.0.8
    - @peerbit/indexer-simple bumped from ^1.1.12 to ^1.1.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.36 to 2.1.37

## [4.0.48](https://github.com/dao-xyz/peerbit/compare/log-v4.0.47...log-v4.0.48) (2025-03-30)

### Bug Fixes

- assign addresses to subprograms and store subprogram in block store if they are opened using a weak reference ([9930e60](https://github.com/dao-xyz/peerbit/commit/9930e60dd6f23bd2473088201dd8ff048521e658))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.4.0 to ^1.4.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.35 to 2.1.36

## [4.0.47](https://github.com/dao-xyz/peerbit/compare/log-v4.0.46...log-v4.0.47) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.34 to 2.1.35

## [4.0.46](https://github.com/dao-xyz/peerbit/compare/log-v4.0.45...log-v4.0.46) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.14 to ^1.4.0
    - @peerbit/indexer-simple bumped from ^1.1.11 to ^1.1.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.33 to 2.1.34

## [4.0.45](https://github.com/dao-xyz/peerbit/compare/log-v4.0.44...log-v4.0.45) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.13 to ^1.3.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.32 to 2.1.33

## [4.0.44](https://github.com/dao-xyz/peerbit/compare/log-v4.0.43...log-v4.0.44) (2025-03-21)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.31 to 2.1.32

## [4.0.43](https://github.com/dao-xyz/peerbit/compare/log-v4.0.42...log-v4.0.43) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.30 to 2.1.31

## [4.0.42](https://github.com/dao-xyz/peerbit/compare/log-v4.0.41...log-v4.0.42) (2025-03-13)

### Bug Fixes

- bump libp2p ([a1dd3d8](https://github.com/dao-xyz/peerbit/commit/a1dd3d8306448e2ee97dd9a224ff7d9aafa149da))
- set AccessError message ([38b3a3b](https://github.com/dao-xyz/peerbit/commit/38b3a3bc102e4fcf84bc058045cdc1973c8b8091))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.12 to ^1.3.13
    - @peerbit/crypto bumped from 2.3.5 to 2.3.6
    - @peerbit/indexer-interface bumped from ^2.0.6 to ^2.0.7
    - @peerbit/indexer-simple bumped from ^1.1.10 to ^1.1.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.29 to 2.1.30

## [4.0.41](https://github.com/dao-xyz/peerbit/compare/log-v4.0.40...log-v4.0.41) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.28 to 2.1.29

## [4.0.40](https://github.com/dao-xyz/peerbit/compare/log-v4.0.39...log-v4.0.40) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.1.9 to ^1.1.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.27 to 2.1.28

## [4.0.39](https://github.com/dao-xyz/peerbit/compare/log-v4.0.38...log-v4.0.39) (2025-03-07)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.26 to 2.1.27

## [4.0.38](https://github.com/dao-xyz/peerbit/compare/log-v4.0.37...log-v4.0.38) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.25 to 2.1.26

## [4.0.37](https://github.com/dao-xyz/peerbit/compare/log-v4.0.36...log-v4.0.37) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.24 to 2.1.25

## [4.0.36](https://github.com/dao-xyz/peerbit/compare/log-v4.0.35...log-v4.0.36) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.23 to 2.1.24

## [4.0.35](https://github.com/dao-xyz/peerbit/compare/log-v4.0.34...log-v4.0.35) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.22 to 2.1.23

## [4.0.34](https://github.com/dao-xyz/peerbit/compare/log-v4.0.33...log-v4.0.34) (2025-02-21)

### Bug Fixes

- bump libp2p ([41cc3d3](https://github.com/dao-xyz/peerbit/commit/41cc3d3bc98f0bac7c56f6489d9c706dcb2e98c5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.11 to ^1.3.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.21 to 2.1.22

## [4.0.33](https://github.com/dao-xyz/peerbit/compare/log-v4.0.32...log-v4.0.33) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.20 to 2.1.21

## [4.0.32](https://github.com/dao-xyz/peerbit/compare/log-v4.0.31...log-v4.0.32) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.1 to 2.1.2
    - @peerbit/blocks-interface bumped from ^1.3.10 to ^1.3.11
    - @peerbit/crypto bumped from 2.3.4 to 2.3.5
    - @peerbit/time bumped from 2.0.7 to 2.0.8
    - @peerbit/indexer-interface bumped from ^2.0.5 to ^2.0.6
    - @peerbit/indexer-simple bumped from ^1.1.8 to ^1.1.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.19 to 2.1.20

## [4.0.31](https://github.com/dao-xyz/peerbit/compare/log-v4.0.30...log-v4.0.31) (2025-02-20)

### Bug Fixes

- update libp2p ([8911d7f](https://github.com/dao-xyz/peerbit/commit/8911d7fb8d4329f32bbaf9d6872a2761ffb1d80e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.9 to ^1.3.10
    - @peerbit/crypto bumped from 2.3.3 to 2.3.4
    - @peerbit/indexer-interface bumped from ^2.0.4 to ^2.0.5
    - @peerbit/indexer-simple bumped from ^1.1.7 to ^1.1.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.18 to 2.1.19

## [4.0.30](https://github.com/dao-xyz/peerbit/compare/log-v4.0.29...log-v4.0.30) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.17 to 2.1.18

## [4.0.29](https://github.com/dao-xyz/peerbit/compare/log-v4.0.28...log-v4.0.29) (2025-02-06)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.16 to 2.1.17

## [4.0.28](https://github.com/dao-xyz/peerbit/compare/log-v4.0.27...log-v4.0.28) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.15 to 2.1.16

## [4.0.27](https://github.com/dao-xyz/peerbit/compare/log-v4.0.26...log-v4.0.27) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.3 to ^2.0.4
    - @peerbit/indexer-simple bumped from ^1.1.6 to ^1.1.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.14 to 2.1.15

## [4.0.26](https://github.com/dao-xyz/peerbit/compare/log-v4.0.25...log-v4.0.26) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.0 to 2.1.1
    - @peerbit/blocks-interface bumped from ^1.3.8 to ^1.3.9
    - @peerbit/crypto bumped from 2.3.2 to 2.3.3
    - @peerbit/indexer-interface bumped from ^2.0.2 to ^2.0.3
    - @peerbit/indexer-simple bumped from ^1.1.5 to ^1.1.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.13 to 2.1.14

## [4.0.25](https://github.com/dao-xyz/peerbit/compare/log-v4.0.24...log-v4.0.25) (2025-01-12)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.12 to 2.1.13

## [4.0.24](https://github.com/dao-xyz/peerbit/compare/log-v4.0.23...log-v4.0.24) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.11 to 2.1.12

## [4.0.23](https://github.com/dao-xyz/peerbit/compare/log-v4.0.22...log-v4.0.23) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.1 to ^2.0.2
    - @peerbit/indexer-simple bumped from ^1.1.4 to ^1.1.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.10 to 2.1.11

## [4.0.22](https://github.com/dao-xyz/peerbit/compare/log-v4.0.21...log-v4.0.22) (2024-12-28)

### Bug Fixes

- delete after change event are emitted for append and join ([b4bdc4c](https://github.com/dao-xyz/peerbit/commit/b4bdc4ccbc4fb635b7da3155f88640d0e235966c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.7 to ^1.3.8
    - @peerbit/indexer-simple bumped from ^1.1.3 to ^1.1.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.9 to 2.1.10

## [4.0.21](https://github.com/dao-xyz/peerbit/compare/log-v4.0.20...log-v4.0.21) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.0 to ^2.0.1
    - @peerbit/indexer-simple bumped from ^1.1.2 to ^1.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.8 to 2.1.9

## [4.0.20](https://github.com/dao-xyz/peerbit/compare/log-v4.0.19...log-v4.0.20) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.1 to ^2.0.0
    - @peerbit/indexer-simple bumped from ^1.1.1 to ^1.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.7 to 2.1.8

## [4.0.19](https://github.com/dao-xyz/peerbit/compare/log-v4.0.18...log-v4.0.19) (2024-10-28)

### Bug Fixes

- update libp2p ([c679a0d](https://github.com/dao-xyz/peerbit/commit/c679a0df22e2c2927421f16ff7ddd061e514a28a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.6 to ^1.3.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.6 to 2.1.7

## [4.0.18](https://github.com/dao-xyz/peerbit/compare/log-v4.0.17...log-v4.0.18) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.5 to 2.1.6

## [4.0.17](https://github.com/dao-xyz/peerbit/compare/log-v4.0.16...log-v4.0.17) (2024-10-28)

### Bug Fixes

- update libp2p ([c577601](https://github.com/dao-xyz/peerbit/commit/c577601f95d1db6de37a40c5367806ad6dbe15f7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.5 to ^1.3.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.4 to 2.1.5

## [4.0.16](https://github.com/dao-xyz/peerbit/compare/log-v4.0.15...log-v4.0.16) (2024-10-21)

### Bug Fixes

- prevent resolving blocks from remote by default ([a9702cf](https://github.com/dao-xyz/peerbit/commit/a9702cfb813f011771b68501872a64701f4e7bd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.4 to ^1.3.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.3 to 2.1.4

## [4.0.15](https://github.com/dao-xyz/peerbit/compare/log-v4.0.14...log-v4.0.15) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.3 to ^1.3.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.2 to 2.1.3

## [4.0.14](https://github.com/dao-xyz/peerbit/compare/log-v4.0.13...log-v4.0.14) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.0 to ^1.1.1
    - @peerbit/indexer-simple bumped from ^1.1.0 to ^1.1.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.1 to 2.1.2

## [4.0.13](https://github.com/dao-xyz/peerbit/compare/log-v4.0.12...log-v4.0.13) (2024-10-16)

### Bug Fixes

- make reset to consider already added entries ([db0134c](https://github.com/dao-xyz/peerbit/commit/db0134c4381417a9fc45dcef64c97c25985c089b))

## [4.0.12](https://github.com/dao-xyz/peerbit/compare/log-v4.0.11...log-v4.0.12) (2024-10-13)

### Bug Fixes

- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.2 to ^1.3.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.0 to 2.1.1

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/log-v4.0.10...log-v4.0.11) (2024-10-11)

### Bug Fixes

- update for new iterator types ([c4f93a1](https://github.com/dao-xyz/peerbit/commit/c4f93a16a6456af8320995b189ae2f161d413814))
- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.1 to ^1.3.2
    - @peerbit/crypto bumped from 2.3.1 to 2.3.2
    - @peerbit/indexer-interface bumped from ^1.0.3 to ^1.1.0
    - @peerbit/indexer-simple bumped from ^1.0.4 to ^1.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.43 to 2.1.0

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/log-v4.0.9...log-v4.0.10) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.42 to 2.0.43

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/log-v4.0.8...log-v4.0.9) (2024-09-01)

### Bug Fixes

- bump libp2p ([b064d22](https://github.com/dao-xyz/peerbit/commit/b064d228eaf7da2ef9da3dff95616dc00a31d9de))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.3.0 to ^1.3.1
    - @peerbit/crypto bumped from 2.3.0 to 2.3.1
    - @peerbit/indexer-interface bumped from ^1.0.2 to ^1.0.3
    - @peerbit/indexer-simple bumped from ^1.0.3 to ^1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.41 to 2.0.42

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/log-v4.0.7...log-v4.0.8) (2024-08-25)

### Bug Fixes

- emit head info onChange ([bacbe9a](https://github.com/dao-xyz/peerbit/commit/bacbe9a30bf7364be474f9b3f13f4cf42ed2f7e1))
- return heads on join ([614c232](https://github.com/dao-xyz/peerbit/commit/614c23271acc328efc4abf10a1fb2962a509d257))

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/log-v4.0.6...log-v4.0.7) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.1 to ^1.0.2
    - @peerbit/indexer-simple bumped from ^1.0.2 to ^1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.40 to 2.0.41

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/log-v4.0.5...log-v4.0.6) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.0 to ^1.0.1
    - @peerbit/indexer-simple bumped from ^1.0.1 to ^1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.39 to 2.0.40

## [4.0.5](https://github.com/dao-xyz/peerbit/compare/log-v4.0.4...log-v4.0.5) (2024-08-11)

### Bug Fixes

- support migration for log entry formats ([330eb55](https://github.com/dao-xyz/peerbit/commit/330eb559b8afd13d3162ede22fc3f1bafe6cc807))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-simple bumped from ^1.0.0 to ^1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.38 to 2.0.39

## [4.0.4](https://github.com/dao-xyz/peerbit/compare/log-v4.0.3...log-v4.0.4) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.37 to 2.0.38

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/log-v4.0.2...log-v4.0.3) (2024-07-28)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.36 to 2.0.37

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/log-v4.0.1...log-v4.0.2) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.35 to 2.0.36

## [4.0.1](https://github.com/dao-xyz/peerbit/compare/log-v4.0.0...log-v4.0.1) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.34 to 2.0.35

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/log-v3.0.34...log-v4.0.0) (2024-07-20)

### ⚠ BREAKING CHANGES

- support for indexer
- search index abstraction

### Features

- search index abstraction ([ecc71e7](https://github.com/dao-xyz/peerbit/commit/ecc71e700289f8d0598402c7c22565863264fb9a))

### Bug Fixes

- add bench ([cf4dedf](https://github.com/dao-xyz/peerbit/commit/cf4dedff069518fb58e63e3ca894059d7a3766e5))
- add persistant api ([396c4ab](https://github.com/dao-xyz/peerbit/commit/396c4abc7839cdc2762c25cf2b190fc963331b0e))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- resolve entry on trim ([49376e0](https://github.com/dao-xyz/peerbit/commit/49376e0ba94e5d3c13a3e69792b49043a33752aa))
- support for indexer ([8fbf266](https://github.com/dao-xyz/peerbit/commit/8fbf26684139f4c9e4522dde3abccbadf7d2e827))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))
- update cache parameters ([8c52a86](https://github.com/dao-xyz/peerbit/commit/8c52a86a8285ed2939530e78e78647fd7a4484d3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.6 to 2.1.0
    - @peerbit/blocks-interface bumped from ^1.2.19 to ^1.3.0
    - @peerbit/crypto bumped from 2.2.0 to 2.3.0
    - @peerbit/logger bumped from 1.0.2 to 1.0.3
    - @peerbit/time bumped from 2.0.6 to 2.0.7
    - @peerbit/indexer-interface bumped from ^0.0.1 to ^1.0.0
    - @peerbit/indexer-simple bumped from ^0.0.1 to ^1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.33 to 2.0.34

## [3.0.33](https://github.com/dao-xyz/peerbit/compare/log-v3.0.32...log-v3.0.33) (2024-02-10)

### Bug Fixes

- update libp2p ([46bfe1b](https://github.com/dao-xyz/peerbit/commit/46bfe1bf513c5932eee8428f9390509978e09f43))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.17 to ^1.2.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.31 to 2.0.32

## [3.0.22](https://github.com/dao-xyz/peerbit/compare/log-v3.0.21...log-v3.0.22) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.2.11 to ^1.2.12
    - @peerbit/crypto bumped from 2.1.6 to 2.1.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.20 to 2.0.21

## [3.0.21](https://github.com/dao-xyz/peerbit/compare/log-v3.0.20...log-v3.0.21) (2024-01-25)

### Bug Fixes

- ignores join of old entry after cut ([d50d20f](https://github.com/dao-xyz/peerbit/commit/d50d20fc1954d1f37069045e90abf9de9cd1dcbb))

## [3.0.20](https://github.com/dao-xyz/peerbit/compare/log-v3.0.19...log-v3.0.20) (2024-01-24)

### Bug Fixes

- make sure heads cache is updated after deleting recursively ([8d7c7d9](https://github.com/dao-xyz/peerbit/commit/8d7c7d98376a40ec2a60fc3faa78cc81ffc2d144))
- throw error on loading when closed ([55cae75](https://github.com/dao-xyz/peerbit/commit/55cae75c2d7fd107b39d64c2682e81aee1eb4cb0))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.19 to 2.0.20

## [3.0.13](https://github.com/dao-xyz/peerbit/compare/log-v3.0.12...log-v3.0.13) (2024-01-17)

### Bug Fixes

- add bench ([958f693](https://github.com/dao-xyz/peerbit/commit/958f69373d438b820dd3eb92d08ea9b193e98714))
- add size property ([6c9eaad](https://github.com/dao-xyz/peerbit/commit/6c9eaadff12c0c9ca28bd0429f04ee9c9408b38a))
- cache pubkey bytes ([22956ac](https://github.com/dao-xyz/peerbit/commit/22956acfcb6f9f823252dd66c7dd4c1d68ad79b3))
- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.4 to 2.0.5
    - @peerbit/blocks-interface bumped from ^1.2.6 to ^1.2.7
    - @peerbit/crypto bumped from 2.1.4 to 2.1.5
    - @peerbit/time bumped from 2.0.4 to 2.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.12 to 2.0.13

## [3.0.12](https://github.com/dao-xyz/peerbit/compare/log-v3.0.11...log-v3.0.12) (2024-01-16)

### Bug Fixes

- move hrtime to time package ([61881f6](https://github.com/dao-xyz/peerbit/commit/61881f6fc847d5f55292abc5c54a110b0ff98eb6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.3 to 2.0.4
    - @peerbit/blocks-interface bumped from ^1.2.5 to ^1.2.6
    - @peerbit/crypto bumped from 2.1.3 to 2.1.4
    - @peerbit/time bumped from 2.0.3 to 2.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.11 to 2.0.12

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/log-v3.0.7...log-v3.0.8) (2024-01-08)

### Bug Fixes

- add p-queue dep ([587427f](https://github.com/dao-xyz/peerbit/commit/587427f8194e74664e3318722d8c9af36b3f94cf))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.7 to 2.0.8

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/log-v3.0.6...log-v3.0.7) (2024-01-08)

### Bug Fixes

- remove log ([88cf9a9](https://github.com/dao-xyz/peerbit/commit/88cf9a9202d3001b04959b699737a95e13348515))
- rm comment ([6b9cb92](https://github.com/dao-xyz/peerbit/commit/6b9cb92f692785692a4f11da59d5bde0d348b51f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.0 to 2.0.1
    - @peerbit/blocks-interface bumped from ^1.2.1 to ^1.2.2
    - @peerbit/crypto bumped from 2.1.0 to 2.1.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.6 to 2.0.7

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/log-v2.1.10...log-v3.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- correctly handle trim cache reset on log entry removal ([9e449e3](https://github.com/dao-xyz/peerbit/commit/9e449e3df5477f2d956550d8187dffaa338e1a24))
- drop remove blocks ([0cae4ea](https://github.com/dao-xyz/peerbit/commit/0cae4ea8138e859a7774f1e0711681289066f5ca))
- rename storage to blocks ([a738f2c](https://github.com/dao-xyz/peerbit/commit/a738f2c30c88f0b4de1033a80b9a666b154b5589))
- update libp2p ([d555de1](https://github.com/dao-xyz/peerbit/commit/d555de1e3c3f306277cb1cdc22b69a9c3ffd3f86))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- wait for setup ([1c6cd7a](https://github.com/dao-xyz/peerbit/commit/1c6cd7ac81d3a3aad6a21eea75ddeb9a2dd318a9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.1.1 to 2.0.0
    - @peerbit/blocks-interface bumped from ^1.1.3 to ^1.2.0
    - @peerbit/crypto bumped from 1.0.10 to 2.0.0
    - @peerbit/logger bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.33 to 2.0.0

## [2.1.8](https://github.com/dao-xyz/peerbit/compare/log-v2.1.7...log-v2.1.8) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.1.2 to ^1.1.3
    - @peerbit/crypto bumped from 1.0.9 to 1.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.30 to 1.0.31

## [2.1.2](https://github.com/dao-xyz/peerbit/compare/log-v2.1.1...log-v2.1.2) (2023-09-06)

### Bug Fixes

- simply log reset ([bb21346](https://github.com/dao-xyz/peerbit/commit/bb2134666f085aaaa8d6dc9636385e0d3b365265))

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/log-v2.1.0...log-v2.1.1) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.1.0 to ^1.1.1
    - @peerbit/crypto bumped from 1.0.7 to 1.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.24 to 1.0.25

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/log-v2.0.7...log-v2.1.0) (2023-09-06)

### Features

- support recovery of heads ([968b780](https://github.com/dao-xyz/peerbit/commit/968b780f315454f8e18d81f37f3e8a5c885b272d))

### Bug Fixes

- update to 0.46.9 ([f6bf439](https://github.com/dao-xyz/peerbit/commit/f6bf4398e4caf7472cdfa4296990d0518c295e4c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.9 to ^1.1.0
    - @peerbit/crypto bumped from 1.0.6 to 1.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.23 to 1.0.24

## [2.0.6](https://github.com/dao-xyz/peerbit/compare/log-v2.0.5...log-v2.0.6) (2023-09-03)

### Bug Fixes

- downgrade to libp2p 0.46.6 ([bd7418e](https://github.com/dao-xyz/peerbit/commit/bd7418e0f36867ea5995abde98ecfd3880ccfaaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.8 to ^1.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.21 to 1.0.22

## [2.0.4](https://github.com/dao-xyz/peerbit/compare/log-v2.0.3...log-v2.0.4) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.2 to 1.1.0
    - @peerbit/blocks-interface bumped from ^1.0.7 to ^1.0.8
    - @peerbit/crypto bumped from 1.0.5 to 1.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.19 to 1.0.20

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/log-v1.0.15...log-v2.0.0) (2023-08-06)

### ⚠ BREAKING CHANGES

- replication degree on commit level

### Features

- replication degree on commit level ([cba04ef](https://github.com/dao-xyz/peerbit/commit/cba04efe955b67df73256b23ecb5a13ba6b76ee5))

### Bug Fixes

- add verification test ([69edf75](https://github.com/dao-xyz/peerbit/commit/69edf750153ce061ad42850dae20581b4b59a795))
- include entry type and ShallowEntry ([dc639c1](https://github.com/dao-xyz/peerbit/commit/dc639c1b327ae1eb922d7df4b94c3cf9f02e0f32))
- rn file ([7b74a87](https://github.com/dao-xyz/peerbit/commit/7b74a87b0f639dab38b88e6c6116196601b1ca60))
- typo change recieve to receive ([9b05cfc](https://github.com/dao-xyz/peerbit/commit/9b05cfc9220f6d8206626f5208724e3d0f34abe2))
- update cache on join ([1f65fc4](https://github.com/dao-xyz/peerbit/commit/1f65fc4de88d780149f5e926b4684c858e7cb2bc))
- update Entry.create meta arg to include next property ([aaa2b6f](https://github.com/dao-xyz/peerbit/commit/aaa2b6f76cbc006d67ca00bdd34e8771db7c3b4b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks-interface bumped from ^1.0.5 to ^1.0.6
    - @peerbit/crypto bumped from 1.0.4 to 1.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.15 to 1.0.16

## [1.0.14](https://github.com/dao-xyz/peerbit/compare/log-v1.0.13...log-v1.0.14) (2023-07-18)

### Bug Fixes

- update for SimpleLevel functional status ([1a1893a](https://github.com/dao-xyz/peerbit/commit/1a1893af2001e27bb6613c20c5ceada5fe0d7427))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.1 to 1.0.2
    - @peerbit/blocks-interface bumped from ^1.0.4 to ^1.0.5
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.13 to 1.0.14

## [1.0.13](https://github.com/dao-xyz/peerbit/compare/log-v1.0.12...log-v1.0.13) (2023-07-04)

### Bug Fixes

- add uuid dependency ([966ff2c](https://github.com/dao-xyz/peerbit/commit/966ff2cdac0c7be7197e510d303b81d09c1beab1))
- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.0 to 1.0.1
    - @peerbit/blocks-interface bumped from ^1.0.3 to ^1.0.4
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
    - @peerbit/logger bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.12 to 1.0.13

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- Uint8array as default encoding for logs
- client abstraction
- simplified identity handling

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))
- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))
- Uint8array as default encoding for logs ([f87f594](https://github.com/dao-xyz/peerbit/commit/f87f5940e1ae0406c4b2a715449b68079f50df5c))

### Bug Fixes

- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))
- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))
- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 0.0.7 to 1.0.0
    - @peerbit/crypto bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.0

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/log-v1.0.0-alpha1...@peerbit/log-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))
- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped from 1.0.2 to 1.0.3
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

## [1.0.0-alpha1](https://github.com/dao-xyz/peerbit/compare/@peerbit/log-v1.0.0-alpha1...@peerbit/log-v1.0.0-alpha1) (2023-06-14)

### Bug Fixes

- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.0-alpha1 to 1.0.1-alpha1

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- simplified identity handling

### Features

- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped from 0.5.3 to 1.0.0-alpha1
    - @peerbit/crypto bumped from 0.1.16 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/test-utils bumped from 0.4.3 to 1.0.0-alpha1

## @peerbit/log [0.8.6](https://github.com/dao-xyz/peerbit/compare/@peerbit/log@0.8.5...@peerbit/log@0.8.6) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/cache:** upgraded to 0.0.6
- **@peerbit/blocks:** upgraded to 0.5.3
- **@peerbit/crypto:** upgraded to 0.1.16
- **@peerbit/logger:** upgraded to 0.0.7
- **peerbit-keystore:** upgraded to 0.2.12
- **@peerbit/test-utils:** upgraded to 0.4.3
