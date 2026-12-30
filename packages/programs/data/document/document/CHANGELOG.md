# Changelog

## 16.0.0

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

- [#1620](https://github.com/dao-xyz/peerbit/pull/1620) [`5cc0db0`](https://github.com/dao-xyz/peerbit/commit/5cc0db0407e0894f48b63e653aef9c4867cb2b16) Thanks [@peerbit-org](https://github.com/peerbit-org)! - The synchronizers `SimpleSyncronizer` and `RatelessIBLTSynchronizer` are gone. Nothing has used them since peers are offered the entries they lack.

  A device no longer keeps a list of every entry that each of its peers has. After 105,020 entries were synced, that frees about 110 MB on both sides.
  - These options are gone: `syncronizer`, also in `setup`, and `sync.priority`, `sync.maxSimpleEntries`, `sync.maxRatelessReceiveRangeEntries`, `sync.maxSimpleHashesPerMessage`, `sync.maxSimpleCoordinatesPerMessage`, `sync.maxConvergentTrackedHashes` and `sync.repairSweepTargetBufferSize`.
  - `log.syncronizer` and the types of its interface are gone.
  - The Rust planner and the native backbone no longer mirror which peers know an entry or a gid, and no longer plan repairs. `planRequestPruneAllConfirmed` takes no peer and returns the gids or undefined.

### Minor Changes

- [#1589](https://github.com/dao-xyz/peerbit/pull/1589) [`c630aa8`](https://github.com/dao-xyz/peerbit/commit/c630aa890b8ecedbce7672341bd688a68196a127) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a receiver-local `batchIndependentPuts` option for Documents in auto mode with persistent native storage. Distinct signed PUT roots in plain exchange frames can share durable writes. Enable it only when authorization and projection do not need to observe earlier entries in the same frame and a grouped change event is acceptable. The default remains off.

### Patch Changes

- [#1600](https://github.com/dao-xyz/peerbit/pull/1600) [`5c035eb`](https://github.com/dao-xyz/peerbit/commit/5c035ebb836163d22a4e4fffdc0039f564165cfd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Coalesce small standalone persisted appends to raw peers that opt into independent PUT grouping. Check signed roots on the receiver, isolate admission decisions and keep confirmations and repairs per hash. Avoid redundant subscriber discovery for native persisted appends when a complete zero-maturity replica plan is available.

- [#1574](https://github.com/dao-xyz/peerbit/pull/1574) [`206d961`](https://github.com/dao-xyz/peerbit/commit/206d961d69b6c6877d5663d964c1ad48aa662af2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep log counts and heads consistent when a single index write fails and its outcome can be verified. Preserve the committed hash for a one-item batch. Check the indexed head before returning a cached document so a rejected update cannot replace the last readable value.

- [#1627](https://github.com/dao-xyz/peerbit/pull/1627) [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop remembering which peers already have which entries. When ranges change, entries are offered to the peers that lead them, and those answer which ones they lack. When every replicator covers everything, a peer that joins or leaves moves no entry, so the rows are no longer read to find that out. `addPeersToGidPeerHistory` and the `clearCache` option of `rebalanceAll` are gone, and so are the engine functions that reported the graph ids of trimmed entries.

- [#1617](https://github.com/dao-xyz/peerbit/pull/1617) [`12082e7`](https://github.com/dao-xyz/peerbit/commit/12082e789039d17e06bfc386044645c83820f455) Thanks [@peerbit-org](https://github.com/peerbit-org)! - There is one way to bring a peer up to date: offer entries to it, send those it lacks, and offer them again unless it confirms them. When a peer connects or starts to replicate, both sides first compare the sums of small groups of entries, and only groups that differ are offered. This replaces the warmup and repair after a join, the inventory recovery after a reconnect and the timed repeats, including the changes to them that other notes of this release describe.
  - Entries are sent once. Before, a new device received most entries two or three times, and a device that came back received all entries again although it already had them.
  - All devices that share a log need this version, because older ones do not answer offers.
  - The first open of an existing store writes the placement of all entries again, about 17 seconds for 100,000 entries. Stores that an older version wrote with the native Rust engine can not be opened.
  - A device that restarts counts as a replicator from the start, so entries that arrive while it opens are kept.
  - Entries outside the ranges of all devices move to another device when its range becomes the closest one. Before, some stayed behind.
  - Document stores with `mode: "native"` send their writes to the other replicas. Before, writes only spread during the first seconds after a device joined.
  - In document stores, a device with a strict range is no longer sent every write, only those in its range.

- [#1645](https://github.com/dao-xyz/peerbit/pull/1645) [`6c8cb92`](https://github.com/dao-xyz/peerbit/commit/6c8cb92c936116fb1ebf0a8ec69bfb41b6b1e593) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Report failed document projections even when a transform or index write rejects without an error value. A denied document no longer masks these failures in a batch.

- [#1619](https://github.com/dao-xyz/peerbit/pull/1619) [`7394379`](https://github.com/dao-xyz/peerbit/commit/7394379fa2c5cb797aa4d52ad4a41aae0c52d3fe) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up the existing version of a received document only when `strictHistory` is enabled, which is the only case that uses it. For other stores this saves one index query for each document, on every device that receives it.

- Updated dependencies [[`80b997b`](https://github.com/dao-xyz/peerbit/commit/80b997b44c8f74c9f71724512632e89d4e6bf50c), [`afa38a1`](https://github.com/dao-xyz/peerbit/commit/afa38a1050d7d33d27e4825ba78f0d028e8192ec), [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`2083d92`](https://github.com/dao-xyz/peerbit/commit/2083d9237a14b8781025929d0ee0d90f86cb4282), [`229d46e`](https://github.com/dao-xyz/peerbit/commit/229d46ec3112140acefa370f7c25d8643bfb1b6e), [`b369193`](https://github.com/dao-xyz/peerbit/commit/b3691934770ea1c3826644135dd5094fecea2ee5), [`5c035eb`](https://github.com/dao-xyz/peerbit/commit/5c035ebb836163d22a4e4fffdc0039f564165cfd), [`f034b20`](https://github.com/dao-xyz/peerbit/commit/f034b2056a0018ab3d2269459453692d91af974e), [`606dba2`](https://github.com/dao-xyz/peerbit/commit/606dba2bbc1c3721aac3beaa5720b68409e6c372), [`67fd8e4`](https://github.com/dao-xyz/peerbit/commit/67fd8e460b3767b1abdd17c97ffa4631812abe39), [`e863562`](https://github.com/dao-xyz/peerbit/commit/e8635620a956388f8f0aa3db6eb917b21d6d9996), [`202896e`](https://github.com/dao-xyz/peerbit/commit/202896e85a9bccf66c198e97b8077b12c174b7f2), [`01306eb`](https://github.com/dao-xyz/peerbit/commit/01306eb9bf77e371eaad47ace34b28a5f866f0c6), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`9eb6bb2`](https://github.com/dao-xyz/peerbit/commit/9eb6bb2d1d75fb2d91e275f940ddfed45b9addd3), [`947264e`](https://github.com/dao-xyz/peerbit/commit/947264e7d4d65d0f93a60812f444164b5e152ecc), [`206d961`](https://github.com/dao-xyz/peerbit/commit/206d961d69b6c6877d5663d964c1ad48aa662af2), [`e868636`](https://github.com/dao-xyz/peerbit/commit/e868636ecd9ba9d392a7dbbf9981e094bfdfee6b), [`377bb7b`](https://github.com/dao-xyz/peerbit/commit/377bb7b1051b08813ecfd40ceabb45dfa82849d5), [`005685e`](https://github.com/dao-xyz/peerbit/commit/005685eacb4758ae7cf7ad656d1170230699ad13), [`c2bbde9`](https://github.com/dao-xyz/peerbit/commit/c2bbde99c2227da11c8da13dad643505968b98bf), [`408fb3f`](https://github.com/dao-xyz/peerbit/commit/408fb3f863e17c965df5c7782885ba3302210050), [`46d18e8`](https://github.com/dao-xyz/peerbit/commit/46d18e8391c2f2c1155dc75742c75b4e7e20e133), [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d), [`691538c`](https://github.com/dao-xyz/peerbit/commit/691538cc2a3fe4affb1d4fd81ffddf6e86ef39d9), [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7), [`afa38a1`](https://github.com/dao-xyz/peerbit/commit/afa38a1050d7d33d27e4825ba78f0d028e8192ec), [`12082e7`](https://github.com/dao-xyz/peerbit/commit/12082e789039d17e06bfc386044645c83820f455), [`00f20eb`](https://github.com/dao-xyz/peerbit/commit/00f20eba57dd9bd5dfd6eea638ba031d457bf87d), [`5d3291c`](https://github.com/dao-xyz/peerbit/commit/5d3291c2b581c79d03ae909d872931466e0f8210), [`008abad`](https://github.com/dao-xyz/peerbit/commit/008abad2aa2d43d095f4e9455814a05f09f04f78), [`c630aa8`](https://github.com/dao-xyz/peerbit/commit/c630aa890b8ecedbce7672341bd688a68196a127), [`a48b088`](https://github.com/dao-xyz/peerbit/commit/a48b0883722f2f45c55641d65b12d3fead8cc7fd), [`acfe4ad`](https://github.com/dao-xyz/peerbit/commit/acfe4ad2f90014e754a4c1473f6cd815c0f1e8a4), [`8ac0265`](https://github.com/dao-xyz/peerbit/commit/8ac02659d96d3d5faa13bd36440991f4d536403c), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`6293dfc`](https://github.com/dao-xyz/peerbit/commit/6293dfcf372753303b342621267f70cbff88c9f3), [`5b8e521`](https://github.com/dao-xyz/peerbit/commit/5b8e5218c337bc417f539ff980bb5b994efb18ca), [`482ab84`](https://github.com/dao-xyz/peerbit/commit/482ab84396923f8cdb3d15cd29b36972145b390c), [`8950a4c`](https://github.com/dao-xyz/peerbit/commit/8950a4cf906f79df8af26385a03d7024dda8ec18), [`c4aec88`](https://github.com/dao-xyz/peerbit/commit/c4aec88f7f59e94540b001efcab45d1f46aca527), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`932760d`](https://github.com/dao-xyz/peerbit/commit/932760d7cbbb320d80625f5c5411c23a61e0bb9a), [`e753a67`](https://github.com/dao-xyz/peerbit/commit/e753a67b17f76114651bc0bfb535c1dd5c274d97), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555), [`5cc0db0`](https://github.com/dao-xyz/peerbit/commit/5cc0db0407e0894f48b63e653aef9c4867cb2b16), [`8bf6e18`](https://github.com/dao-xyz/peerbit/commit/8bf6e1857251d6ce1b04e7d005b5ce8a79894a76), [`11cf9b3`](https://github.com/dao-xyz/peerbit/commit/11cf9b34e9abef283a78e64751a203d9f667ba36), [`bbf1667`](https://github.com/dao-xyz/peerbit/commit/bbf166776e6a93f2b5e53433a269064e26a62797), [`42fe464`](https://github.com/dao-xyz/peerbit/commit/42fe4642d4cafbeea93e72491e4dd997044fdbc4), [`51c5ab6`](https://github.com/dao-xyz/peerbit/commit/51c5ab694f6827771a13dab53b58e112498185bd), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74), [`7fdd363`](https://github.com/dao-xyz/peerbit/commit/7fdd36356d42957b60d1d1a27d4fa31cfe559b1e), [`1121f51`](https://github.com/dao-xyz/peerbit/commit/1121f51c8310995e14fd5502cd3d9b845f2823b3), [`bbe75c6`](https://github.com/dao-xyz/peerbit/commit/bbe75c63fc0dde267b223e153d93b9b755a2805e), [`497a414`](https://github.com/dao-xyz/peerbit/commit/497a414ac79b2cc71b0e0b2203aa64bdb3d8e20e), [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74), [`0910a6b`](https://github.com/dao-xyz/peerbit/commit/0910a6b9e020f744e966e6dd41246d27f102dcff), [`f770593`](https://github.com/dao-xyz/peerbit/commit/f77059327a8a8f76b5464b6a1f0e1826e170363a), [`049ca95`](https://github.com/dao-xyz/peerbit/commit/049ca958a26db31f0d68738222478bd683a2cd44), [`97950f5`](https://github.com/dao-xyz/peerbit/commit/97950f5a9037e758aba5aea7225f32e0c2351269)]:
  - @peerbit/log@6.2.48
  - @peerbit/shared-log@17.0.0
  - @peerbit/indexer-cache@0.4.0
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/indexer-simple@2.0.0
  - @peerbit/indexer-sqlite3@4.0.0
  - @peerbit/program@6.0.74
  - @peerbit/pubsub@5.4.18
  - @peerbit/document-interface@3.2.92
  - @peerbit/rpc@6.2.10

## 15.1.21

### Patch Changes

- [#1503](https://github.com/dao-xyz/peerbit/pull/1503) [`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Isolate the hash, encoder, signed bytes and decoded fields of materialized
  entries used by document callbacks. Retaining a callback entry can no longer
  redirect a prepared write or change how the next entry is encoded.

- [#1503](https://github.com/dao-xyz/peerbit/pull/1503) [`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Support required independent document batches with JavaScript authorization and
  the default replication target in auto mode. Authorize each signed entry before
  batch storage, preserve captured bytes and input order, and retain conservative
  local commit evidence if later projection or delivery fails. Required batches
  now reject configured log trimming before append. Ordinary writes keep their
  existing behavior. Batching does not guarantee atomicity or a particular fsync count.

  Preserve explicit independent heads in native graph batch updates instead of
  treating those entries as a chain.

- Updated dependencies [[`e036500`](https://github.com/dao-xyz/peerbit/commit/e03650034269ff287914b75a40b6bf06a7a2554b), [`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600), [`0bbc5e5`](https://github.com/dao-xyz/peerbit/commit/0bbc5e5f2c107ad37fc0e11708ad903ffdd79329), [`34b9929`](https://github.com/dao-xyz/peerbit/commit/34b99290be0358c8a4a02f5923c13e41febfbdf8)]:
  - @peerbit/shared-log@16.0.50
  - @peerbit/log@6.2.47
  - @peerbit/document-interface@3.2.91

## 15.1.20

### Patch Changes

- Updated dependencies [[`cfb22cb`](https://github.com/dao-xyz/peerbit/commit/cfb22cb2c0236a65bc49c8682e4825ea78c5c602)]:
  - @peerbit/log@6.2.46
  - @peerbit/document-interface@3.2.90
  - @peerbit/shared-log@16.0.49

## 15.1.19

### Patch Changes

- Updated dependencies [[`6172dd7`](https://github.com/dao-xyz/peerbit/commit/6172dd7ae8a22626d501949439cc2768e60e663f)]:
  - @peerbit/shared-log@16.0.48

## 15.1.18

### Patch Changes

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/shared-log@16.0.47
  - @peerbit/log@6.2.45
  - @peerbit/rpc@6.2.9
  - @peerbit/document-interface@3.2.89
  - @peerbit/program@6.0.73

## 15.1.17

### Patch Changes

- Updated dependencies [[`08adbc1`](https://github.com/dao-xyz/peerbit/commit/08adbc1bb97d5736d6e879c2ed7eb89fde26a080)]:
  - @peerbit/indexer-sqlite3@3.0.26
  - @peerbit/log@6.2.44
  - @peerbit/shared-log@16.0.46
  - @peerbit/document-interface@3.2.88
  - @peerbit/rpc@6.2.8

## 15.1.16

### Patch Changes

- [#1482](https://github.com/dao-xyz/peerbit/pull/1482) [`0e443ed`](https://github.com/dao-xyz/peerbit/commit/0e443ed4828db7698cc27848dd4152e3a316c4c7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - `Documents.put` reports bounded per-put phase timings through the store's existing `sync.profile` callback. Each traced put ends with one settle event after the call finishes, including any requested persisted delivery; a put that reaches its write path also reports preparation and the path it took. Puts on the compatibility path also time authorization, payload and signable encoding, signing, storage, log indexing, projection and shared-log local processing. Removing `sync.profile` after open stops `documents.put` traces for later puts, and observer failures are isolated. `@peerbit/log` and `@peerbit/shared-log` only carry the internal plumbing: direct `Log.append` and `SharedLog.append` callers see no new events. Authorization, durability and wire/storage formats are unchanged.

- Updated dependencies [[`0e443ed`](https://github.com/dao-xyz/peerbit/commit/0e443ed4828db7698cc27848dd4152e3a316c4c7)]:
  - @peerbit/log@6.2.43
  - @peerbit/shared-log@16.0.45
  - @peerbit/document-interface@3.2.87

## 15.1.15

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`a70e1e4`](https://github.com/dao-xyz/peerbit/commit/a70e1e4c249aa0a452ad235272831bdef3615c08), [`20c3a4d`](https://github.com/dao-xyz/peerbit/commit/20c3a4d4a626534251e8d248442b797e4a631a2f), [`48b0bf1`](https://github.com/dao-xyz/peerbit/commit/48b0bf11d426d99c507fd928c780d173dca8a02a)]:
  - @peerbit/shared-log@16.0.44
  - @peerbit/pubsub@5.4.17
  - @peerbit/indexer-sqlite3@3.0.25
  - @peerbit/log@6.2.42
  - @peerbit/program@6.0.72
  - @peerbit/rpc@6.2.8
  - @peerbit/document-interface@3.2.86

## 15.1.14

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/cache@3.1.2
  - @peerbit/diagnostics@0.1.1
  - @peerbit/time@3.0.2
  - @peerbit/program@6.0.71
  - @peerbit/pubsub@5.4.16
  - @peerbit/log@6.2.41
  - @peerbit/shared-log@16.0.43
  - @peerbit/rpc@6.2.7
  - @peerbit/indexer-sqlite3@3.0.24
  - @peerbit/indexer-cache@0.3.3
  - @peerbit/document-interface@3.2.85
  - @peerbit/indexer-simple@1.3.2

## 15.1.13

### Patch Changes

- [#1485](https://github.com/dao-xyz/peerbit/pull/1485) [`5f1250a`](https://github.com/dao-xyz/peerbit/commit/5f1250ac1594428559be0cb5b76cbeff0fab921f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Re-export the existing `EntryType` enum from `@peerbit/document` so callers can use `EntryType.CUT` in put metadata without importing `@peerbit/log` separately. Entry encoding and behavior are unchanged.

- [#1481](https://github.com/dao-xyz/peerbit/pull/1481) [`7e232ab`](https://github.com/dao-xyz/peerbit/commit/7e232ab68cc2a9541623bc0ecdd93481d83dfb44) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid eager operation-envelope encoding on the compatibility put path, including JavaScript-authorized writes. Reuse dedicated payload buffers while preserving pooled-buffer isolation, signed bytes, authorization and durable write semantics.

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- [#1543](https://github.com/dao-xyz/peerbit/pull/1543) [`151fdc5`](https://github.com/dao-xyz/peerbit/commit/151fdc51809f9028e48121832b56cfe05a991172) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop counting an iterator's pending results only to log them. When a query iterator returned its next page, the document store also asked the index how many results were left, only for the `iterate:next` debug line, even with logging off. On the SQLite indexer, once anything has been written to the index since the iterator opened, that count reads every matching row again, so each page after a write read the whole result set one extra time. The count is now taken only while the `peerbit:document:index:iterate` logger is enabled, and the line is unchanged. The pending count that remote peers receive (`kept`) is still computed after every page, so results and counts do not change.

- [#1537](https://github.com/dao-xyz/peerbit/pull/1537) [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - A delete that arrived out of order could remove a newer version of the same document, including a re-granted trust relation. A received or local delete now removes a document only while its indexed version is the one the delete names, or descends from it. Deletes applied because entries were trimmed or pruned still remove by key. Upgrading does not restore a version that was already lost; `docs.recover()` or a new put does. The head check and the removal run as one index call (`DocumentIndex.delIfHead`): a native backbone document index checks the head when it removes the document, after any write queued ahead of it, and other indexes run one delete that matches both the id and the head.

- [#1483](https://github.com/dao-xyz/peerbit/pull/1483) [`fc6313f`](https://github.com/dao-xyz/peerbit/commit/fc6313fcdecee9f9a0fbf0defc3b35c0cc57d728) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Release cached ordinary document values when the index closes or drops, including teardown failures after it has become closed. Late cache admissions cannot retain values while the index remains closed. Shared-parent releases that leave the index open retain their cache; reopening creates a fresh one. Program-valued document lifecycle ownership is unchanged.

- [#1487](https://github.com/dao-xyz/peerbit/pull/1487) [`2b3a8f9`](https://github.com/dao-xyz/peerbit/commit/2b3a8f9f6e6becc4d40d5458d194dbdac0771c9a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Make the blocking remote-query wait (`remote.wait.behavior: "block"`) see every replication event. An event that arrived while the wait read the cover was lost, so the wait ran until a later event or its deadline although a candidate was available. The wait now listens before its first read and reads again after events that arrive during a read. An abort before or during the first read now ends the wait at once; before, the wait ignored it and ran to its deadline, or with a zero timeout kept its listeners for good. The deadline now also bounds the first read. Closing or aborting a blocking iterator before its first `next()`, or letting an `onTimeout: "error"` deadline pass first, no longer leaves an unhandled promise rejection, which ends a Node.js process by default; a later `next()` still rejects with the timeout. Timeout defaults are unchanged, and readiness still only means that a non-self cover candidate exists.

- [#1498](https://github.com/dao-xyz/peerbit/pull/1498) [`ff0b42f`](https://github.com/dao-xyz/peerbit/commit/ff0b42fd54acc83924a83269d690a81f45bd5fdc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Propagate errors processing continuation pages, received from a remote peer or read from the local index, when `remote.throwOnMissing` is true, instead of silently returning an incomplete or empty batch. Default and explicit best-effort behavior remain unchanged.

  Under the same option, reject query-level `NoAccess` responses on initial and continuation pages with the newly exported `AccessDeniedError`, from `get()`, `search()` and iterators. Its `peers` holds the hash of the first denying peer processed, not necessarily every denying peer. Callers that already set `throwOnMissing: true` now get this rejection where a denied query used to resolve with an empty or partial result, including when other peers answered. With `replicate: true`, rows from peers processed before the denial may already be stored locally. This does not change per-row filtering, cursor-loss handling or wire formats.

  Queries that a replicator joining later triggers, for `get(id, { waitFor })` and for iterators with a keep-open `remote.wait`, no longer leak their failures as unhandled promise rejections. Under `throwOnMissing: true` such a failure rejects `get()`, or rejects the iterator's next read and every read after it until `close()`; otherwise it is logged. Under the option, a failure merging a page that a peer pushes to an iterator with push `updates`, such as a predicted `NoAccess`, now rejects the same way instead of only being logged. A joining replicator outside `remote.from` or `remote.reach.discover`, which these queries still ask, keeps best-effort handling: its failures are logged.

- [#1521](https://github.com/dao-xyz/peerbit/pull/1521) [`e0d26bb`](https://github.com/dao-xyz/peerbit/commit/e0d26bb6596b94bedc1f4dfe5bad4ba04b5837a9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep a local query going when a page resolves no documents but its local cursor still has rows, for example rows of an index with a custom `type` whose entries are no longer in the local log. Before, the iterator ended after such a first page, or dropped its local cursor after such a later page, so `next()`, `all()` and `search()` with a `fetch` limit could stop early and skip the remaining rows. An empty local page still lets remote fallback run, and a cursor with no rows left still closes as before. With a keep-open `remote.wait`, `all()` and `for await` no longer wait for a join or update signal while the local cursor still has rows, so they read the remaining local pages first. Before, `for await` could stop after its second batch and wait until a peer joined or the iterator was closed, even when every row resolved. A first-page response, or a local next-page response, that arrives after `close()` is now ignored instead of reopening the iterator or returning documents. The internal `onResponse` callback of the query path (not part of the public `QueryOptions` type) now also runs for an empty local page that still has rows kept, as it already did for remote responses.

- Updated dependencies [[`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`27cdf2f`](https://github.com/dao-xyz/peerbit/commit/27cdf2f61d1e1ac8d5c501f293237a2a7fb0dba0), [`b0facf5`](https://github.com/dao-xyz/peerbit/commit/b0facf5906a7203083f5093927c1b81a10fd20a4), [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa), [`7c089f1`](https://github.com/dao-xyz/peerbit/commit/7c089f1edf904113984565d59c2977e8c229f425), [`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`3e54d21`](https://github.com/dao-xyz/peerbit/commit/3e54d211601c402724064f13417a26423d450f14), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`7e7a6c8`](https://github.com/dao-xyz/peerbit/commit/7e7a6c802dec9afe6374527bbe515a71819b7dcb), [`8e9fb70`](https://github.com/dao-xyz/peerbit/commit/8e9fb70793d160311b6ba0a26083323a2eaf5aad), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27), [`d9f09f8`](https://github.com/dao-xyz/peerbit/commit/d9f09f80352bf32d6c23ad5047a58a72f433e3e8), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`5f1250a`](https://github.com/dao-xyz/peerbit/commit/5f1250ac1594428559be0cb5b76cbeff0fab921f), [`2375d4b`](https://github.com/dao-xyz/peerbit/commit/2375d4b723f1bfc17601120bc996bfe6ae840c5f), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9)]:
  - @peerbit/indexer-simple@1.3.2
  - @peerbit/indexer-sqlite3@3.0.23
  - @peerbit/log@6.2.40
  - @peerbit/shared-log@16.0.42
  - @peerbit/program@6.0.70
  - @peerbit/pubsub@5.4.15
  - @peerbit/crypto@3.1.8
  - @peerbit/logger@2.0.4
  - @peerbit/stream-interface@6.0.18
  - @peerbit/document-interface@3.2.84
  - @peerbit/indexer-cache@0.3.2
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/rpc@6.2.6

## 15.1.12

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- [#1517](https://github.com/dao-xyz/peerbit/pull/1517) [`a8a34de`](https://github.com/dao-xyz/peerbit/commit/a8a34defcbb7b3c6596311a6b21f72590d2710bf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retire remote cursors when ordinary unconsumed query predictions are replaced. Preserve already-consumed cursors, same-ID duplicates, and active push or keepalive snapshots, and bound best-effort cleanup without delaying acceptance of the replacement.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`6e6c5f7`](https://github.com/dao-xyz/peerbit/commit/6e6c5f7477e3332c3c65e2084db3722b7a0b0488), [`7626f62`](https://github.com/dao-xyz/peerbit/commit/7626f6291f815e7d1b3feaf276ffc1d2427c803c), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/crypto@3.1.7
  - @peerbit/log@6.2.39
  - @peerbit/logger@2.0.3
  - @peerbit/program@6.0.69
  - @peerbit/shared-log@16.0.41
  - @peerbit/stream-interface@6.0.17
  - @peerbit/rpc@6.2.5
  - @peerbit/document-interface@3.2.83
  - @peerbit/indexer-cache@0.3.1
  - @peerbit/indexer-interface@3.1.1
  - @peerbit/indexer-sqlite3@3.0.22
  - @peerbit/indexer-simple@1.3.1

## 15.1.11

### Patch Changes

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`95e6803`](https://github.com/dao-xyz/peerbit/commit/95e680332e870a8a4929702de4d24cc31c5d24de), [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359)]:
  - @peerbit/shared-log@16.0.40
  - @peerbit/pubsub@5.4.13
  - @peerbit/log@6.2.38
  - @peerbit/program@6.0.68
  - @peerbit/rpc@6.2.4
  - @peerbit/document-interface@3.2.82

## 15.1.10

### Patch Changes

- [#1505](https://github.com/dao-xyz/peerbit/pull/1505) [`2702d72`](https://github.com/dao-xyz/peerbit/commit/2702d729eed01d60f1f739a5bd90a4d89ccd9252) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Honor change listeners registered on cloned or deserialized Documents before opening the store.

- Updated dependencies [[`224a1f4`](https://github.com/dao-xyz/peerbit/commit/224a1f4675762705986bfaba2ae424f00ae81b77), [`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/log@6.2.37
  - @peerbit/pubsub@5.4.12
  - @peerbit/document-interface@3.2.81
  - @peerbit/shared-log@16.0.39
  - @peerbit/program@6.0.67
  - @peerbit/rpc@6.2.3

## 15.1.9

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11
  - @peerbit/shared-log@16.0.38
  - @peerbit/program@6.0.66
  - @peerbit/rpc@6.2.2
  - @peerbit/log@6.2.36

## 15.1.8

### Patch Changes

- Updated dependencies [[`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/pubsub@5.4.10
  - @peerbit/program@6.0.65
  - @peerbit/shared-log@16.0.37
  - @peerbit/rpc@6.2.1
  - @peerbit/log@6.2.36
  - @peerbit/document-interface@3.2.80

## 15.1.7

### Patch Changes

- [#1463](https://github.com/dao-xyz/peerbit/pull/1463) [`a86014b`](https://github.com/dao-xyz/peerbit/commit/a86014bfdbfc1fb4a7a3c71c07a21321a425ebe9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add bounded, opt-in document-query and RPC-request diagnostics for local lookup, cover selection, sampled target identities, setup, publishing, accepted responses, deadlines, and result introduction. Documents uses its existing sync profile callback; RPC also accepts a request profile callback. Observer failures are isolated and traces reserve a terminal event while suppressing late events. These diagnostics do not alter query coverage, timeouts, authorization, delivery receipts, or wire/storage formats.

- Updated dependencies [[`a86014b`](https://github.com/dao-xyz/peerbit/commit/a86014bfdbfc1fb4a7a3c71c07a21321a425ebe9), [`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/rpc@6.2.0
  - @peerbit/diagnostics@0.1.0
  - @peerbit/pubsub@5.4.9
  - @peerbit/shared-log@16.0.36
  - @peerbit/log@6.2.35
  - @peerbit/program@6.0.64

## 15.1.6

### Patch Changes

- [#1458](https://github.com/dao-xyz/peerbit/pull/1458) [`8466fad`](https://github.com/dao-xyz/peerbit/commit/8466fadb208e4d887ae400013feae9140f0c127a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Check all returned immutable document contexts before admitting a put, so an empty, newer, or same-head reply cannot hide an older conflicting value from another response. Preserve existing timestamp ties, dependency-pointer rules, lookup coverage, and timeouts. This corrects admission of known conflicts; it does not revalidate previously admitted entries or change the wire or storage format.

## 15.1.5

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0), [`0e9e351`](https://github.com/dao-xyz/peerbit/commit/0e9e351b4a9aee4128ff11ad363e0958774d544c), [`5c696a3`](https://github.com/dao-xyz/peerbit/commit/5c696a316e7e555eb8e536455c30127dc6ed9197)]:
  - @peerbit/indexer-interface@3.1.0
  - @peerbit/indexer-simple@1.3.0
  - @peerbit/indexer-cache@0.3.0
  - @peerbit/shared-log@16.0.35
  - @peerbit/log@6.2.35
  - @peerbit/document-interface@3.2.79
  - @peerbit/program@6.0.63
  - @peerbit/indexer-sqlite3@3.0.21
  - @peerbit/rpc@6.1.31

## 15.1.4

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8
  - @peerbit/shared-log@16.0.34
  - @peerbit/program@6.0.62
  - @peerbit/rpc@6.1.30
  - @peerbit/log@6.2.34

## 15.1.3

### Patch Changes

- Updated dependencies [[`b5bf136`](https://github.com/dao-xyz/peerbit/commit/b5bf136e2d850879b69f39e0f5b329b8a916b8e1), [`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/shared-log@16.0.33
  - @peerbit/pubsub@5.4.7
  - @peerbit/log@6.2.34
  - @peerbit/program@6.0.61
  - @peerbit/rpc@6.1.29
  - @peerbit/document-interface@3.2.78

## 15.1.2

### Patch Changes

- [#1442](https://github.com/dao-xyz/peerbit/pull/1442) [`9e67705`](https://github.com/dao-xyz/peerbit/commit/9e67705f423f0a42b0901ff505f4040d9fcf2fdf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Apply `canSearch` to remote `SearchRequestIndexed` requests before query processing, closing their bypass of query authorization. The callback receives the actual indexed request, including its replication intent; per-result `canRead` filtering and owner-checked iterator cleanup remain unchanged.

  The callback type now explicitly includes `SearchRequestIndexed`. Ordinary callbacks using shared request fields remain source-compatible, but policies that exhaustively check request classes must handle indexed requests explicitly. This is an authorization behavior correction with no persisted-data or wire-format change.

- Updated dependencies [[`2ef2c14`](https://github.com/dao-xyz/peerbit/commit/2ef2c148e86dc8a5114036a83a3e70ee575135c0)]:
  - @peerbit/shared-log@16.0.32

## 15.1.1

### Patch Changes

- Updated dependencies [[`9161fac`](https://github.com/dao-xyz/peerbit/commit/9161fac45fefc0620a574d8c2e3dd18ac7c37565), [`98c7fae`](https://github.com/dao-xyz/peerbit/commit/98c7faea8225b4668dd8cc51d8eab41b8941b270)]:
  - @peerbit/shared-log@16.0.31

## 15.1.0

### Minor Changes

- [#1431](https://github.com/dao-xyz/peerbit/pull/1431) [`5a85ed2`](https://github.com/dao-xyz/peerbit/commit/5a85ed239e82e254a20de81237cf21c0b3e89d2c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in required putMany batching with captured invocation inputs, no sequential fallback, and immutable input-index/hash commit evidence on failure. Distinguish pre-append rejection, confirmed local append, and indeterminate recovery-required outcomes independently of remote persisted receipts; this is not an all-or-none transaction guarantee.

### Patch Changes

- Updated dependencies [[`a3d3cf6`](https://github.com/dao-xyz/peerbit/commit/a3d3cf62f7a6915b4e627f20e5d928a1ef4d5d02), [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b)]:
  - @peerbit/shared-log@16.0.30
  - @peerbit/pubsub@5.4.6
  - @peerbit/log@6.2.33
  - @peerbit/program@6.0.60
  - @peerbit/rpc@6.1.28
  - @peerbit/document-interface@3.2.77

## 15.0.32

### Patch Changes

- Updated dependencies [[`242b468`](https://github.com/dao-xyz/peerbit/commit/242b4689bbcdcfa9807402a18cffa300b5f3f568)]:
  - @peerbit/shared-log@16.0.29
  - @peerbit/log@6.2.32
  - @peerbit/rpc@6.1.27

## 15.0.31

### Patch Changes

- Updated dependencies [[`7d48413`](https://github.com/dao-xyz/peerbit/commit/7d484131f87dda246f5e79ed21da94184c263d45), [`8f249d1`](https://github.com/dao-xyz/peerbit/commit/8f249d1cef6bffe51c07707093de9b01e7d3cb9b)]:
  - @peerbit/shared-log@16.0.28

## 15.0.30

### Patch Changes

- Updated dependencies [[`991f5f8`](https://github.com/dao-xyz/peerbit/commit/991f5f8b86a16731e7063b3bd708e6811474e4c8)]:
  - @peerbit/document-interface@3.2.76

## 15.0.29

### Patch Changes

- Updated dependencies [[`1437867`](https://github.com/dao-xyz/peerbit/commit/143786796733fe88ac55fd3fc78aee07a2dfc6d5)]:
  - @peerbit/shared-log@16.0.27
  - @peerbit/log@6.2.32
  - @peerbit/program@6.0.59
  - @peerbit/document-interface@3.2.75
  - @peerbit/rpc@6.1.27

## 15.0.28

### Patch Changes

- Updated dependencies [[`e48437e`](https://github.com/dao-xyz/peerbit/commit/e48437e520ae470bdac734e0bbbfa626e39d05d8)]:
  - @peerbit/shared-log@16.0.26

## 15.0.27

### Patch Changes

- Updated dependencies [[`e2b7339`](https://github.com/dao-xyz/peerbit/commit/e2b73391eae1634940dcbb37aa79246e20501ec7)]:
  - @peerbit/shared-log@16.0.25

## 15.0.26

### Patch Changes

- Updated dependencies [[`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b), [`a5305c4`](https://github.com/dao-xyz/peerbit/commit/a5305c43146e417446de51cad3c83dff55c56e87)]:
  - @peerbit/pubsub@5.4.5
  - @peerbit/shared-log@16.0.24
  - @peerbit/log@6.2.31
  - @peerbit/program@6.0.58
  - @peerbit/rpc@6.1.26
  - @peerbit/document-interface@3.2.74

## 15.0.25

### Patch Changes

- Updated dependencies [[`233e198`](https://github.com/dao-xyz/peerbit/commit/233e19813415ca594638aacc6ab00f2de3add42f)]:
  - @peerbit/shared-log@16.0.23

## 15.0.24

### Patch Changes

- Updated dependencies [[`8198131`](https://github.com/dao-xyz/peerbit/commit/81981317ecc06c163fa2e3f64c702a52a6f9c9b3)]:
  - @peerbit/shared-log@16.0.22

## 15.0.23

### Patch Changes

- Updated dependencies [[`671bd32`](https://github.com/dao-xyz/peerbit/commit/671bd321f157d9af67c353c741daa87123920017)]:
  - @peerbit/shared-log@16.0.21

## 15.0.22

### Patch Changes

- [#1396](https://github.com/dao-xyz/peerbit/pull/1396) [`3288640`](https://github.com/dao-xyz/peerbit/commit/32886400a48b092e06eb34874ca7d0ee63055ef5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Support persisted remote delivery receipts for single document deletes while
  preserving their canonical CUT type and predecessor metadata.

## 15.0.21

### Patch Changes

- Updated dependencies [[`7e50719`](https://github.com/dao-xyz/peerbit/commit/7e50719f87b39ca10bb6fc6e66f1f0e68ff52c5e)]:
  - @peerbit/indexer-sqlite3@3.0.20
  - @peerbit/log@6.2.30
  - @peerbit/shared-log@16.0.20
  - @peerbit/document-interface@3.2.73
  - @peerbit/rpc@6.1.25

## 15.0.20

### Patch Changes

- Updated dependencies [[`246da91`](https://github.com/dao-xyz/peerbit/commit/246da91ada8d1a27b36aabff7cf6bd5622932fc2)]:
  - @peerbit/log@6.2.29
  - @peerbit/document-interface@3.2.72
  - @peerbit/shared-log@16.0.19

## 15.0.19

### Patch Changes

- [#1387](https://github.com/dao-xyz/peerbit/pull/1387) [`c131f27`](https://github.com/dao-xyz/peerbit/commit/c131f27be38c16b4184f2092aed86cdb0f1d0902) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Snapshot persisted-delivery options and committed-entry planning evidence before asynchronous work so caller or callback mutation cannot weaken, skip, or retarget a requested durable quorum.

- Updated dependencies [[`c131f27`](https://github.com/dao-xyz/peerbit/commit/c131f27be38c16b4184f2092aed86cdb0f1d0902)]:
  - @peerbit/log@6.2.28
  - @peerbit/shared-log@16.0.18
  - @peerbit/document-interface@3.2.71

## 15.0.18

### Patch Changes

- Updated dependencies [[`264a86a`](https://github.com/dao-xyz/peerbit/commit/264a86a8865d8e2c6f29130f6a82f9bfc589de8f)]:
  - @peerbit/log@6.2.27
  - @peerbit/document-interface@3.2.70
  - @peerbit/shared-log@16.0.17

## 15.0.17

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.57
  - @peerbit/pubsub@5.4.4
  - @peerbit/log@6.2.26
  - @peerbit/shared-log@16.0.16
  - @peerbit/rpc@6.1.25
  - @peerbit/document-interface@3.2.69

## 15.0.16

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
  - @peerbit/indexer-interface@3.0.13
  - @peerbit/indexer-sqlite3@3.0.19
  - @peerbit/log@6.2.25
  - @peerbit/shared-log@16.0.15
  - @peerbit/pubsub@5.4.3
  - @peerbit/program@6.0.56
  - @peerbit/document-interface@3.2.68
  - @peerbit/indexer-cache@0.2.16
  - @peerbit/indexer-simple@1.2.17
  - @peerbit/rpc@6.1.24

## 15.0.15

### Patch Changes

- [#1355](https://github.com/dao-xyz/peerbit/pull/1355) [`88517ca`](https://github.com/dao-xyz/peerbit/commit/88517ca28e6d42f60c59ad81033514829d2fd6be) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Isolate signed entry metadata, signature, key, digest, and prepared-join byte views passed to document callbacks.

## 15.0.14

### Patch Changes

- [#1354](https://github.com/dao-xyz/peerbit/pull/1354) [`ab34ddb`](https://github.com/dao-xyz/peerbit/commit/ab34ddb07b3577b2082491591fc0a30de90b3d1f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Detach verified document payload bytes and delete keys before exposing them to
  custom ID revalidation, `canPerform`, `keep`, and replication-domain callbacks.
  Custom ID revalidation and custom `canPerform` now receive independently decoded,
  signed-equivalent values. This tightens local `canPerform`: callback mutations
  can no longer change the persisted operation or projected document.

  Callbacks that receive an `Entry` now see an interface-compatible,
  payload-byte-isolated view. Its object identity differs from the canonical
  `Entry`, while `instanceof`, constructor, and `valueOf()` self semantics are
  preserved. Wire/storage encodings and API type signatures are unchanged.

- Updated dependencies [[`39dc27a`](https://github.com/dao-xyz/peerbit/commit/39dc27aad3898eb60e10760fd811bc0766ce18cf)]:
  - @peerbit/shared-log@16.0.14
  - @peerbit/log@6.2.24
  - @peerbit/program@6.0.55
  - @peerbit/rpc@6.1.23
  - @peerbit/document-interface@3.2.67

## 15.0.13

### Patch Changes

- [#1341](https://github.com/dao-xyz/peerbit/pull/1341) [`b2e0679`](https://github.com/dao-xyz/peerbit/commit/b2e06792fb7ab32538916e401777ae108c66b0f9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use ordered index write sessions for semantics-preserving fresh remote document projections.

- Updated dependencies [[`305e779`](https://github.com/dao-xyz/peerbit/commit/305e779cd7bc517e4631d83425640c05c34f43f4), [`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc), [`551da76`](https://github.com/dao-xyz/peerbit/commit/551da763788f45d0cf31d472531c477a10ac2eef)]:
  - @peerbit/shared-log@16.0.13
  - @peerbit/indexer-interface@3.0.12
  - @peerbit/indexer-sqlite3@3.0.18
  - @peerbit/log@6.2.23
  - @peerbit/document-interface@3.2.66
  - @peerbit/program@6.0.54
  - @peerbit/indexer-cache@0.2.15
  - @peerbit/indexer-simple@1.2.16
  - @peerbit/rpc@6.1.22

## 15.0.12

### Patch Changes

- Updated dependencies [[`b53f77c`](https://github.com/dao-xyz/peerbit/commit/b53f77cca577b17d19f3e67cc1610c7fa6c69a9f)]:
  - @peerbit/indexer-sqlite3@3.0.17
  - @peerbit/log@6.2.22
  - @peerbit/shared-log@16.0.12
  - @peerbit/document-interface@3.2.65
  - @peerbit/rpc@6.1.21

## 15.0.11

### Patch Changes

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a), [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc)]:
  - @peerbit/shared-log@16.0.11
  - @peerbit/log@6.2.21
  - @peerbit/program@6.0.53
  - @peerbit/document-interface@3.2.64
  - @peerbit/rpc@6.1.21

## 15.0.10

### Patch Changes

- Updated dependencies []:
  - @peerbit/shared-log@16.0.10
  - @peerbit/log@6.2.20
  - @peerbit/rpc@6.1.20

## 15.0.9

### Patch Changes

- Updated dependencies [[`f193261`](https://github.com/dao-xyz/peerbit/commit/f1932614febe65346c88c5e9357e7ce27e4fc247)]:
  - @peerbit/shared-log@16.0.9

## 15.0.8

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c), [`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/shared-log@16.0.8
  - @peerbit/indexer-interface@3.0.11
  - @peerbit/indexer-simple@1.2.15
  - @peerbit/log@6.2.20
  - @peerbit/document-interface@3.2.63
  - @peerbit/program@6.0.52
  - @peerbit/indexer-cache@0.2.14
  - @peerbit/indexer-sqlite3@3.0.16
  - @peerbit/rpc@6.1.20

## 15.0.7

### Patch Changes

- Updated dependencies [[`5ab6073`](https://github.com/dao-xyz/peerbit/commit/5ab607322d438a432a0724020dab93aa7cbab9a1), [`3f065ee`](https://github.com/dao-xyz/peerbit/commit/3f065ee82fb1449f77a20995dd8da2f2443a535f), [`b776562`](https://github.com/dao-xyz/peerbit/commit/b7765624ab661dc826eafeb163495e8ae426b542), [`b8eb614`](https://github.com/dao-xyz/peerbit/commit/b8eb614e8715d2e179304c910beec235a385f197), [`a0b992e`](https://github.com/dao-xyz/peerbit/commit/a0b992eafaf84b789f76c4e1893fe68f5314b920)]:
  - @peerbit/shared-log@16.0.7
  - @peerbit/log@6.2.19
  - @peerbit/rpc@6.1.19

## 15.0.6

### Patch Changes

- [#1278](https://github.com/dao-xyz/peerbit/pull/1278) [`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix the `NotStartedError: Not started` crash when a `Documents` store is closed while replication is still joining entries.

  `Documents` owns two sub-programs: `log` (a `SharedLog`, the source of changes) and `_index` (a `DocumentIndex`, a view derived from it). `Program` tore all children down concurrently, so `DocumentIndex.close()` -> `indexer.stop()` could finish while a `Log.joinRecursively()` was still in flight. That join dispatches `Documents.handleChanges`, which reads the index (`getLocalIndexedContext`) before it writes, so the read hit an indexer already in state `"closed"` and threw. The existing `NotStartedError && this.closed` guards in `DocumentIndex` all sit on put paths, one call too late. This was previously filed as a benchmark flake; it is a lifecycle bug that any consumer closing a store mid-replication can hit.

  `Program` gains a `terminalChildOrder(child)` hook: children sharing a rank are torn down concurrently exactly as before (the default for every child, so nothing changes for existing programs), while a higher rank waits until every lower rank has _settled_. A failing low rank still opens the gate, so this changes ordering only, never whether a child is torn down, and the existing per-child attempt, retry and cleanup-lease bookkeeping is untouched. `Documents` uses it to rank `_index` behind `log`: `SharedLog.close()` drains its in-flight receives and closes the lower `Log` first, so every change already committed to the log is applied to the index before the index goes away. The change is preserved, not dropped — which matters for a persisted indexer, where a dropped change is a permanent, silently unreconciled divergence between the log and the document index.

  `Documents` reaches the backing indexer directly when reading the prior version of a changed document, bypassing `DocumentIndex`'s guarded wrappers. A new `getLocalIndexedContextForChange` recovers from `NotStartedError` there — but only while the document index is actually closed, matching the existing write-side policy, and covering the paths the ordering does not (notably `drop()`, and a child index closed on its own). An indexer that breaks while the index is open still throws.

  That recovery is deliberately **not** on the shared `getLocalIndexedContext`, which has five callers of which only change delivery may treat a closed index as "no prior version". Putting it there — as an earlier revision did — made `put()` against a closed index return _success_ with the entry committed to the log and silently absent from the index, manufacturing on the public write path exactly the log/index divergence this fix exists to prevent; and it turned `_canAppend`'s delete-history check from REJECT into ALLOW for inbound remote deletes. Those four callers still throw, and a test pins `put()` rejecting with the index closed and the log unchanged.

  `DocumentIndex.delMany`/`delManyMaybe` gain the same narrow guard. The read leg tolerating a closed index while the remove leg did not left `handleChanges`' removal path throwing the very error the read guard was written for, in the same window — a guard covering one direction of an operation reads as covered while not being so.

  Separately, `Log.join` tracked in-flight joins with a bare `p.finally(() => this._joining.delete(hash))`. That expression returns a _new_ promise which rejects with the same reason as `p` and which nothing awaits, so any failing join raised an unhandled rejection even though the caller awaiting `p` had handled it — under Node's default `--unhandled-rejections=throw` that terminated the process. This is why a recoverable index error killed the file-ingest benchmark outright and left a zero-byte result file instead of being swallowed by `SharedLog.onMessage`, which already returns silently on `NotStartedError`. The bookkeeping derivative is now handled; `p` itself is still awaited, so genuine join errors propagate exactly as before.

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51
  - @peerbit/log@6.2.19
  - @peerbit/shared-log@16.0.6
  - @peerbit/rpc@6.1.19
  - @peerbit/document-interface@3.2.62

## 15.0.5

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

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1), [`a43b838`](https://github.com/dao-xyz/peerbit/commit/a43b8383f1f6d0d1ab8fc612dce08e4b22d6f265)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/log@6.2.18
  - @peerbit/logger@2.0.2
  - @peerbit/program@6.0.50
  - @peerbit/pubsub@5.4.2
  - @peerbit/shared-log@16.0.5
  - @peerbit/stream-interface@6.0.16
  - @peerbit/document-interface@3.2.61
  - @peerbit/rpc@6.1.18
  - @peerbit/indexer-cache@0.2.13
  - @peerbit/indexer-interface@3.0.10
  - @peerbit/indexer-sqlite3@3.0.15
  - @peerbit/indexer-simple@1.2.14

## 15.0.4

### Patch Changes

- Updated dependencies [[`afd495e`](https://github.com/dao-xyz/peerbit/commit/afd495ec103726641cdc041141f948535c9999b4)]:
  - @peerbit/shared-log@16.0.4

## 15.0.3

### Patch Changes

- Updated dependencies [[`683cecb`](https://github.com/dao-xyz/peerbit/commit/683cecbe4e2f952c83d05661ccf511770f80ebf6)]:
  - @peerbit/shared-log@16.0.3

## 15.0.2

### Patch Changes

- Updated dependencies [[`444bb71`](https://github.com/dao-xyz/peerbit/commit/444bb711d7f2ff38c6c570adddcd743f5ed4055d)]:
  - @peerbit/shared-log@16.0.2

## 15.0.1

### Patch Changes

- Updated dependencies [[`37ccb2b`](https://github.com/dao-xyz/peerbit/commit/37ccb2b0ac646874c2f63e8e28fe8fef0c1e13cf)]:
  - @peerbit/shared-log@16.0.1

## 15.0.0

### Major Changes

- [#1228](https://github.com/dao-xyz/peerbit/pull/1228) [`3fad511`](https://github.com/dao-xyz/peerbit/commit/3fad511d278c5196cee8ba3e4750227f9ddff17c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Delete the retired internal document compatibility plumbing (B12 stage 5): the always-`undefined` residual `compatibility` fields on `Documents` and `DocumentIndex` and the `compatibility` member of the exported `OpenOptions` type are removed (the open option itself was removed and rejects with `DocumentCompatibilityRetiredError` since the B12 major), together with the compat-6 `PutWithKeyOperation` ENCODE branch at the write path and the legacy query/iteration coercion branches. Writes always encode `PutOperation`; persisted data from old compatibility-6 stores (tag-0 puts, tag-2 deletes) remains decodable and applicable forever — the operation tombstone classes, their variant registrations and delete-key coercions are unchanged and now pinned encode-dead by a source ratchet.

### Patch Changes

- Updated dependencies [[`3fad511`](https://github.com/dao-xyz/peerbit/commit/3fad511d278c5196cee8ba3e4750227f9ddff17c), [`a65b174`](https://github.com/dao-xyz/peerbit/commit/a65b1747dfbc69b391682d7671032e33342a1af6), [`a472c8e`](https://github.com/dao-xyz/peerbit/commit/a472c8e674b93c3ea58bbe9732357f90dc30e25b)]:
  - @peerbit/shared-log@16.0.0

## 14.0.1

### Patch Changes

- Updated dependencies [[`6de3dd0`](https://github.com/dao-xyz/peerbit/commit/6de3dd046be4b7fa7d9ddf2c2f99544981b8ea4a)]:
  - @peerbit/shared-log@15.0.0

## 14.0.0

### Major Changes

- [#1220](https://github.com/dao-xyz/peerbit/pull/1220) [`4b0fa5a`](https://github.com/dao-xyz/peerbit/commit/4b0fa5a49a019892133688519204658c72f6c4d1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retire the document `compatibility: 6 | 7` open option. The option is removed from `SetupOptions` and any explicitly-defined value now rejects at open with the document-named `DocumentCompatibilityRetiredError` (an explicitly-present `undefined` stays accepted); the historical 6 -> log v8 / 7 -> log v9 mapping is gone, so no value can reach shared-log compatibility semantics. Compatibility-6 encode (`PutWithKeyOperation`) is retired, but persisted-data decode remains: `PutWithKeyOperation` (tag 0) and `DeleteByStringKeyOperation` (tag 2) stay registered and readable — old stores stay openable without any option.

### Patch Changes

- Updated dependencies [[`4b0fa5a`](https://github.com/dao-xyz/peerbit/commit/4b0fa5a49a019892133688519204658c72f6c4d1)]:
  - @peerbit/shared-log@14.0.0

## 13.1.38

### Patch Changes

- Updated dependencies [[`b100d9a`](https://github.com/dao-xyz/peerbit/commit/b100d9a640267b1abd806d18b8cd6bd99f00a779)]:
  - @peerbit/shared-log@13.2.36

## 13.1.37

### Patch Changes

- [#1212](https://github.com/dao-xyz/peerbit/pull/1212) [`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use authenticated replication-info V2 by default while retaining legacy fallback for explicit pre-v10 compatibility opens, bind subscription events to their signed transport generation so reconnect handshakes cannot inherit stale capabilities, and establish both document-index and shared-log topics before reporting peer readiness.

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210), [`ab270aa`](https://github.com/dao-xyz/peerbit/commit/ab270aaa65a767855747b88ab6c507ab385c6ae2)]:
  - @peerbit/shared-log@13.2.35
  - @peerbit/pubsub@5.4.1
  - @peerbit/program@6.0.49
  - @peerbit/rpc@6.1.17
  - @peerbit/log@6.2.17
  - @peerbit/document-interface@3.2.60

## 13.1.36

### Patch Changes

- Updated dependencies [[`b6353df`](https://github.com/dao-xyz/peerbit/commit/b6353df56fcbf7e8b21be1720326f3089c4c4b4a)]:
  - @peerbit/shared-log@13.2.34

## 13.1.35

### Patch Changes

- Updated dependencies [[`d01bbf7`](https://github.com/dao-xyz/peerbit/commit/d01bbf756997bdc2698ec473f303296121565c06)]:
  - @peerbit/shared-log@13.2.33

## 13.1.34

### Patch Changes

- Updated dependencies [[`141e34d`](https://github.com/dao-xyz/peerbit/commit/141e34d8baf6465a5acfb12452b20825340f841c)]:
  - @peerbit/shared-log@13.2.32

## 13.1.33

### Patch Changes

- Updated dependencies [[`599c185`](https://github.com/dao-xyz/peerbit/commit/599c1852f3c180042eefe09f9bc90ceb2df4f04b)]:
  - @peerbit/shared-log@13.2.31

## 13.1.32

### Patch Changes

- Updated dependencies [[`d79b2c8`](https://github.com/dao-xyz/peerbit/commit/d79b2c89a8cf8eb58339ea647122466c529203b5)]:
  - @peerbit/shared-log@13.2.30

## 13.1.31

### Patch Changes

- Updated dependencies [[`e5fd560`](https://github.com/dao-xyz/peerbit/commit/e5fd5605a874a5f66f2edae32506f50e2837f602)]:
  - @peerbit/shared-log@13.2.29

## 13.1.30

### Patch Changes

- Updated dependencies [[`e4f6669`](https://github.com/dao-xyz/peerbit/commit/e4f66695c9478bc329c928370e214f0f6ea9b27d)]:
  - @peerbit/shared-log@13.2.28

## 13.1.29

### Patch Changes

- Updated dependencies [[`be89e5f`](https://github.com/dao-xyz/peerbit/commit/be89e5f0b00d19b5ac495aec7fc3442273110b0e)]:
  - @peerbit/indexer-sqlite3@3.0.14
  - @peerbit/log@6.2.16
  - @peerbit/shared-log@13.2.27
  - @peerbit/document-interface@3.2.59
  - @peerbit/rpc@6.1.16

## 13.1.28

### Patch Changes

- [#1187](https://github.com/dao-xyz/peerbit/pull/1187) [`7111c4e`](https://github.com/dao-xyz/peerbit/commit/7111c4e19ef37c60e515a20ff46270c61020a244) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Normalize log entries from duplicate package installations across both sides of
  remote indexed-query responses, preventing valid responses from timing out or
  being rejected when the same `@peerbit/log` version has multiple runtime class
  identities.
- Updated dependencies [[`4f1d192`](https://github.com/dao-xyz/peerbit/commit/4f1d1924c37d2f2a179576df1af24c606d06f176), [`7111c4e`](https://github.com/dao-xyz/peerbit/commit/7111c4e19ef37c60e515a20ff46270c61020a244)]:
  - @peerbit/indexer-sqlite3@3.0.13
  - @peerbit/log@6.2.15
  - @peerbit/shared-log@13.2.26
  - @peerbit/document-interface@3.2.58
  - @peerbit/rpc@6.1.16

## 13.1.27

### Patch Changes

- Updated dependencies [[`e3af5bc`](https://github.com/dao-xyz/peerbit/commit/e3af5bc7974ccd8ef3e7effe819c3a9bbefa4337), [`c28d40e`](https://github.com/dao-xyz/peerbit/commit/c28d40e988f6958df373269a22c6fb75c1fec4e7)]:
  - @peerbit/shared-log@13.2.25

## 13.1.26

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`64813c2`](https://github.com/dao-xyz/peerbit/commit/64813c237699fd31488f380ddab20f4bd17c96e2), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/log@6.2.14
  - @peerbit/shared-log@13.2.24
  - @peerbit/pubsub@5.4.0
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-sqlite3@3.0.12
  - @peerbit/rpc@6.1.16
  - @peerbit/document-interface@3.2.57
  - @peerbit/program@6.0.48
  - @peerbit/stream-interface@6.0.15
  - @peerbit/indexer-cache@0.2.12
  - @peerbit/indexer-interface@3.0.9
  - @peerbit/indexer-simple@1.2.13

## 13.1.25

### Patch Changes

- Updated dependencies []:
  - @peerbit/pubsub@5.3.12
  - @peerbit/shared-log@13.2.23
  - @peerbit/log@6.2.13
  - @peerbit/rpc@6.1.15
  - @peerbit/program@6.0.47
  - @peerbit/document-interface@3.2.56

## 13.1.24

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11
  - @peerbit/shared-log@13.2.22
  - @peerbit/program@6.0.46
  - @peerbit/rpc@6.1.14
  - @peerbit/log@6.2.12

## 13.1.23

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10
  - @peerbit/shared-log@13.2.21
  - @peerbit/program@6.0.45
  - @peerbit/rpc@6.1.13
  - @peerbit/log@6.2.12

## 13.1.22

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub@5.3.9
  - @peerbit/log@6.2.12
  - @peerbit/shared-log@13.2.20
  - @peerbit/program@6.0.44
  - @peerbit/rpc@6.1.12
  - @peerbit/document-interface@3.2.55

## 13.1.21

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8
  - @peerbit/shared-log@13.2.19
  - @peerbit/program@6.0.43
  - @peerbit/rpc@6.1.11
  - @peerbit/log@6.2.11

## 13.1.20

### Patch Changes

- [#1146](https://github.com/dao-xyz/peerbit/pull/1146) [`78fa798`](https://github.com/dao-xyz/peerbit/commit/78fa798421bf0db9f9f7e69fbdfae64920eaa5f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow index transforms to explicitly preserve Borsh getter/setter fields when Documents adds its local context wrapper, enabling compatible persisted-index migrations that discard large derived payloads.

## 13.1.19

### Patch Changes

- Updated dependencies [[`ef37392`](https://github.com/dao-xyz/peerbit/commit/ef37392690a7f7a491cad55de0f5cdc710280006)]:
  - @peerbit/shared-log@13.2.18

## 13.1.18

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/pubsub@5.3.7
  - @peerbit/log@6.2.11
  - @peerbit/shared-log@13.2.17
  - @peerbit/program@6.0.42
  - @peerbit/rpc@6.1.10
  - @peerbit/document-interface@3.2.54

## 13.1.17

### Patch Changes

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973), [`5e0d87a`](https://github.com/dao-xyz/peerbit/commit/5e0d87a263a27aaac1c584ba1374363f6163941e)]:
  - @peerbit/pubsub@5.3.6
  - @peerbit/shared-log@13.2.16
  - @peerbit/program@6.0.41
  - @peerbit/rpc@6.1.9
  - @peerbit/log@6.2.10

## 13.1.16

### Patch Changes

- Updated dependencies [[`807ed08`](https://github.com/dao-xyz/peerbit/commit/807ed08f794fd59442e7bab4d81f1ac8c5c7a17c)]:
  - @peerbit/shared-log@13.2.15

## 13.1.15

### Patch Changes

- Updated dependencies [[`5e8d7ad`](https://github.com/dao-xyz/peerbit/commit/5e8d7adea2655824dbea0de0e39dd06296bf8457)]:
  - @peerbit/shared-log@13.2.14

## 13.1.14

### Patch Changes

- Updated dependencies [[`0b349d8`](https://github.com/dao-xyz/peerbit/commit/0b349d8e8a81bb610a4c1ddfb8b7a7afad6fd0e8), [`61c218a`](https://github.com/dao-xyz/peerbit/commit/61c218a91fe8598c5655d1ca1e8782757c6b6436), [`5a10560`](https://github.com/dao-xyz/peerbit/commit/5a10560e3d09e41e671d78eb3fca149c538d5c15), [`5318cd5`](https://github.com/dao-xyz/peerbit/commit/5318cd5811b7d70adb7ba53398cbbf9700aa6953)]:
  - @peerbit/shared-log@13.2.13
  - @peerbit/log@6.2.10
  - @peerbit/rpc@6.1.8

## 13.1.13

### Patch Changes

- Updated dependencies [[`02efd08`](https://github.com/dao-xyz/peerbit/commit/02efd08c1d06a58ea8f42b5fbce7e62598cbad90)]:
  - @peerbit/shared-log@13.2.12
  - @peerbit/log@6.2.10
  - @peerbit/program@6.0.40
  - @peerbit/pubsub@5.3.5
  - @peerbit/rpc@6.1.8
  - @peerbit/document-interface@3.2.53

## 13.1.12

### Patch Changes

- Updated dependencies [[`92f4d9d`](https://github.com/dao-xyz/peerbit/commit/92f4d9d73ae2fd0a8477dc850829058943bf08cf), [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551), [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`a21a308`](https://github.com/dao-xyz/peerbit/commit/a21a308310b9d50a3489f0fe1fbf3595b7c81f57), [`c3aa1ed`](https://github.com/dao-xyz/peerbit/commit/c3aa1ed8c7ea288b4172c2d4d3b71065b50e0faf), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551), [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4)]:
  - @peerbit/shared-log@13.2.11
  - @peerbit/cache@3.1.1
  - @peerbit/pubsub@5.3.4
  - @peerbit/log@6.2.9
  - @peerbit/program@6.0.39
  - @peerbit/rpc@6.1.7
  - @peerbit/document-interface@3.2.52

## 13.1.11

### Patch Changes

- Updated dependencies []:
  - @peerbit/shared-log@13.2.10
  - @peerbit/pubsub@5.3.3
  - @peerbit/log@6.2.8
  - @peerbit/rpc@6.1.6
  - @peerbit/program@6.0.38
  - @peerbit/document-interface@3.2.51

## 13.1.10

### Patch Changes

- [#1075](https://github.com/dao-xyz/peerbit/pull/1075) [`35a7f09`](https://github.com/dao-xyz/peerbit/commit/35a7f0994aae9cce6759e157efe7ec1a83089545) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Declare `@peerbit/time` as a runtime dependency so clean package consumers can
  import document search without relying on a hoisted development dependency.

## 13.1.9

### Patch Changes

- Updated dependencies [[`4cd90bf`](https://github.com/dao-xyz/peerbit/commit/4cd90bf66218c48d59b13e89e1861268bc33291d)]:
  - @peerbit/shared-log@13.2.9

## 13.1.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/log@6.2.7
  - @peerbit/document-interface@3.2.50
  - @peerbit/shared-log@13.2.8
  - @peerbit/program@6.0.37
  - @peerbit/rpc@6.1.5
  - @peerbit/pubsub@5.3.2
  - @peerbit/stream-interface@6.0.13
  - @peerbit/indexer-cache@0.2.11
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/indexer-sqlite3@3.0.11
  - @peerbit/indexer-simple@1.2.12

## 13.1.7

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

- [#1068](https://github.com/dao-xyz/peerbit/pull/1068) [`d6d5990`](https://github.com/dao-xyz/peerbit/commit/d6d5990be931ebd46cd4b433b294bb93ce1f5f91) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Honor `throwOnMissing` and bounded missing-response retries when a remote
  document iterator responder disappears between pages. Track default-cover and
  prefetched remote iterator identities before responses settle, close them from
  implicit consumers and aborted requests, detach completed lifecycle listeners,
  retain every superseded prefetch ID across bounded retries, avoid redundant
  closes for drained peers, and forward nested remote RPC options to follow-up page
  requests.
- Updated dependencies [[`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`d6d5990`](https://github.com/dao-xyz/peerbit/commit/d6d5990be931ebd46cd4b433b294bb93ce1f5f91), [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`2e145c3`](https://github.com/dao-xyz/peerbit/commit/2e145c316ccc275006b5daa160f2165ca1c9f1a6), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329), [`8f14ebb`](https://github.com/dao-xyz/peerbit/commit/8f14ebbbb2ee529317e27e1f810d5541bb17cf05), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - @peerbit/pubsub@5.3.1
  - @peerbit/rpc@6.1.4
  - @peerbit/program@6.0.36
  - @peerbit/log@6.2.6
  - @peerbit/shared-log@13.2.7
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/indexer-simple@1.2.11
  - @peerbit/indexer-sqlite3@3.0.10
  - @peerbit/crypto@3.1.3
  - @peerbit/document-interface@3.2.49
  - @peerbit/indexer-cache@0.2.10
  - @peerbit/stream-interface@6.0.12
  - @peerbit/cache@3.1.0

## 13.1.6

### Patch Changes

- [#1035](https://github.com/dao-xyz/peerbit/pull/1035) [`618299f`](https://github.com/dao-xyz/peerbit/commit/618299fcfc27ec7512e15b0395211b1ef9043613) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Batch document result head reads through a new ordered `Log.getMany()` API.

  Document search, queued iterator, and pushed-update result construction now resolve each result page's log heads in one block-store batch while preserving result order, duplicate hashes, missing/pruned entries, and resolved-versus-indexed behavior. Full log reads already materialize native entries at the entry-index boundary, so result construction no longer probes serialization or retries the same block through a second decode path.

- [#957](https://github.com/dao-xyz/peerbit/pull/957) [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep paginated sorted iterators complete and duplicate-free when indexed rows are inserted, updated, or deleted between pages.

  After observing a mutation, an iterator keeps the ids it has already yielded and rescans the current result set. This costs O(N) query work per subsequent page and O(yielded ids) memory; consuming a large changing result set in many small pages can therefore approach O(N²) work.

  Allow live-query layers to mark externally delivered ids as yielded so mutable index iterators do not count or emit the same update twice.

- Updated dependencies [[`618299f`](https://github.com/dao-xyz/peerbit/commit/618299fcfc27ec7512e15b0395211b1ef9043613), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8), [`0d7f324`](https://github.com/dao-xyz/peerbit/commit/0d7f324cb28a759b0aa6d9b2c9d970a383849e08)]:
  - @peerbit/log@6.2.5
  - @peerbit/indexer-sqlite3@3.0.9
  - @peerbit/indexer-interface@3.0.6
  - @peerbit/indexer-cache@0.2.9
  - @peerbit/document-interface@3.2.48
  - @peerbit/shared-log@13.2.6
  - @peerbit/program@6.0.35
  - @peerbit/indexer-simple@1.2.10
  - @peerbit/rpc@6.1.3

## 13.1.5

### Patch Changes

- [#1024](https://github.com/dao-xyz/peerbit/pull/1024) [`67f77f3`](https://github.com/dao-xyz/peerbit/commit/67f77f300b8f0b7502be777a698209c3404f463b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an opt-in `[default, native]` conformance matrix leg for the document layer,
  a mechanical clone of the merged shared-log leg. It re-runs an allowlist of the
  existing document suites against the native (Rust) data plane via the shared-log
  env switch (`PEERBIT_SHARED_LOG_RUST_CORE=1`), under which a store opened in the
  default `mode:"auto"` builds its generic index on `@peerbit/indexer-rust` — so
  `docs.index.index` is a `RustIndex` on the switch peer where it is a
  `SQLiteIndex` on the default backend. A hard in-suite guard asserts this so the
  leg cannot false-green as JS.

  Test-only: no `@peerbit/document` `src/` product code changes. The single
  test-helper fix makes the `iterate > sort` sync-suppression HACK backend-agnostic
  (it drops both `ExchangeHeadsMessage` and `RawExchangeHeadsMessage`), a no-op for
  the default (JS) suite. Wire-up mirrors the shared-log leg: a
  `test:document-rust-core` script (grep anchored to the confirmed native-green
  comparator/sort/paging/query describes) and a `continue-on-error` step in the
  `test_native` job. Native and default each run 188 passing / 0 failing under the
  allowlist grep. The excluded set (del-path block-store read-back, native-internal
  append-path assertions, remote-indexed `resolve:false` fetch) is documented in
  `test/NATIVE_CONFORMANCE.md`; none is an index comparator/sort/paging divergence.

- [#1026](https://github.com/dao-xyz/peerbit/pull/1026) [`4c9c5e1`](https://github.com/dao-xyz/peerbit/commit/4c9c5e1a79b75162588b0348b85230565a9c9d3a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fold the native-storage delete-path tests into the document `[default, native]` conformance leg now that the del read-back is fixed ([#1025](https://github.com/dao-xyz/peerbit/issues/1025)). The `test:document-rust-core` allowlist grows from 188 to 192 (adds `can add and delete`, `delete permanently`, `reload after delete`, and `count > approximate > returns approximate count with deletions`). Test-only.

- [#1025](https://github.com/dao-xyz/peerbit/pull/1025) [`0f40868`](https://github.com/dao-xyz/peerbit/commit/0f40868d0524fd56dd10278d0b95912d9547afa2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix `del` throwing "Missing data" on a peer with a native block store but a Documents store in the default `mode: "auto"` (not `mode: "native"`).

  On such a peer the delete read-back path (`handleChanges` -> `getAppendOperation`) resolved the prior put's operation via the in-memory JS entry (`Entry.getPayloadValue`). Under a native block store the entry materialized in the entry index is a hollow shell whose payload bytes were never loaded onto the JS object, so `getPayloadValue` threw `Error("Missing data")` even though the block itself is present in the store.

  Auto mode now falls back to the storage-bytes / block-store read path when (and only when) the in-memory payload is unavailable: it recovers the entry's raw block from the block store by hash and extracts the plain operation payload from those bytes. The pure-JS backend is unchanged — there `getPayloadValue` succeeds and the fallback never runs. Document mode semantics and the `isNativeMode()` gate are untouched.

- [#1027](https://github.com/dao-xyz/peerbit/pull/1027) [`04ce576`](https://github.com/dao-xyz/peerbit/commit/04ce576aece59ca0f602b1265f667e1e4a4a48e4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix a remote `resolve: false` / `SearchRequestIndexed` query timing out (requester `get`/`iterate` returns `undefined`) on a peer with a native block store.

  When answering an indexed remote query, the responder embeds the head log entry into the RPC response via `ResultIndexedValue.entries` (a borsh `vec(Entry)` field). Under a native block store, `this._log.log.get(hash)` can return a hollow entry whose payload bytes were never materialized on the JS side; serializing it throws "Trying to serialize a null value to field \_data", aborting the whole `Results` serialization so the response is never sent and the non-replicating requester times out.

  `DocumentIndex` now routes those head lookups through a `getSerializableHead` helper: it keeps the in-memory entry when it serializes cleanly (the JS case) and, only when serialization would throw, recovers the complete entry from the block store by hash (`Entry.fromMultihash`) so a wire-serializable, joinable entry is sent. The pure-JS backend is unchanged — the serialize probe succeeds and the recovery never runs. This covers all five head sites that feed `entries` (the `processQuery` indexed branch, both `wrapPushResults` sites, and both `drainQueuedResults` sites); the unrelated `resolveDocument` payload path is untouched.

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4), [`149ea9e`](https://github.com/dao-xyz/peerbit/commit/149ea9e79a1f1f08165d1eb8b2b0bcead62e68cb), [`a4f8646`](https://github.com/dao-xyz/peerbit/commit/a4f864641eaa1cb3578a6cfb93a2ba66f58adaac), [`b9059e2`](https://github.com/dao-xyz/peerbit/commit/b9059e209c540fd8434e42da70850ea8ac9f7493), [`b70ae74`](https://github.com/dao-xyz/peerbit/commit/b70ae7426b90a6077ce329ad119803b5a9d58e51), [`e072d9e`](https://github.com/dao-xyz/peerbit/commit/e072d9ea466fd09ee79ba6c488c91dd58852deaf), [`c917835`](https://github.com/dao-xyz/peerbit/commit/c9178355cef55c3af983f8bf3b8abe11cf8af4e0)]:
  - @peerbit/shared-log@13.2.5
  - @peerbit/program@6.0.34
  - @peerbit/log@6.2.4
  - @peerbit/indexer-simple@1.2.9
  - @peerbit/rpc@6.1.2
  - @peerbit/document-interface@3.2.47
  - @peerbit/indexer-cache@0.2.8

## 13.1.4

### Patch Changes

- [#1013](https://github.com/dao-xyz/peerbit/pull/1013) [`e5bc36a`](https://github.com/dao-xyz/peerbit/commit/e5bc36ac276f5ad6e86bcbe9fffb0de091cea186) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stabilize the "keep-open search recovers existing replicators outside the
  initial cover" test. It asserted that a single keep-open search recovers all
  documents within a fixed 30s wait, which was flaky on slow/loaded CI runners
  where recovery occasionally needed longer (the search resolves with a partial
  result when the budget expires). The test now retries the partial-cover
  keep-open search with a shorter per-attempt budget until every document is
  recovered (bounded at 120s), which is faster on capable hardware and robust
  under load while still failing if recovery is genuinely broken. No product
  change.

- [#1012](https://github.com/dao-xyz/peerbit/pull/1012) [`b96f9e5`](https://github.com/dao-xyz/peerbit/commit/b96f9e578ec870db38c4b86b6aa5a5abb6639936) Thanks [@Faolain](https://github.com/Faolain)! - Preserve caller-provided `remote.from` targeting on the iterator's first fetch

  `fetchFirst` spread `options.remote` but then overwrote `from` with
  `fetchOptions?.from ?? initialRemoteTargets`, both of which are undefined on
  the first fetch unless `reach.discover` is used. The explicit
  `from: undefined` clobbered the caller's targeting hint, so `queryCommence`
  fell through to `getCover` and the cold-start fallback, querying connected
  peers that may never respond (e.g. a relay that does not run the program) and
  stalling the first batch until the full remote timeout. Caller-provided
  `remote.from` is now used as the fallback; internal callers passing
  `fetchOptions.from` (missing-response retries, late-join refetches) and
  `reach.discover` targets keep precedence.

- Updated dependencies []:
  - @peerbit/shared-log@13.2.4
  - @peerbit/log@6.2.3
  - @peerbit/rpc@6.1.1

## 13.1.3

### Patch Changes

- [#1006](https://github.com/dao-xyz/peerbit/pull/1006) [`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-backbone handling of entries with next-dependencies and surface RPC codec failures
  - blocks: RemoteBlocks exposes `putKnownManyColumns` (delegating to its local store) when the local store supports it, so the log's columnar raw-receive fast path keeps engaging through the wrapper.
  - shared-log: always open the log on RemoteBlocks (whose local layer already is the native block store when the backbone is active). A replicate:false observer previously got the raw native store, which drops the remote options joins rely on — syncing a head whose parents were not local reported "sync OK" while persisting nothing, so a subsequent `log.get(head)` missed and document resolution returned null (hit by any `remote: { replicate: true }` document query for a head with `meta.next`, e.g. file-share ready-manifests).
  - log: prepared native entries built with `cachePreparedEntries: false` now remember their signer, so `entry.publicKeys` works even while payload/signature bytes live only in the native store. Chained puts (`meta: { next: [...] }`) previously crashed with "Missing data" when the document index commit read the hollow entry's public keys.
  - document: the `keep: "self"` predicate now resolves signer keys via `getPublicKeys` (tolerant of prepared native entries) instead of the throwing `signatures` getter, and treats an unknowable signer as not-ours instead of failing the prune evaluation.
  - rpc: BorshErrors past the envelope decode are no longer swallowed as "message for a different namespace" — they are logged with their stage (request decode, response encode/decode) and dispatched as a typed `codecError` event, so payloads that fail to (de)serialize no longer disappear into silent request timeouts.

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/log@6.2.3
  - @peerbit/rpc@6.1.1
  - @peerbit/shared-log@13.2.3
  - @peerbit/program@6.0.33
  - @peerbit/document-interface@3.2.46

## 13.1.2

### Patch Changes

- Updated dependencies []:
  - @peerbit/log@6.2.2
  - @peerbit/shared-log@13.2.2
  - @peerbit/document-interface@3.2.45
  - @peerbit/rpc@6.1.0

## 13.1.1

### Patch Changes

- [#999](https://github.com/dao-xyz/peerbit/pull/999) [`33ae356`](https://github.com/dao-xyz/peerbit/commit/33ae35657bfd93b0c4770dbb4f4c3456c6befe78) Thanks [@peerbit-org](https://github.com/peerbit-org)! - fix: prevent stale local results from shadowing newer remote versions of the same document in the search iterator. The iterator dedupes merged results by document id, which let a first-seen stale head (e.g. a local write still propagating) permanently suppress a newer version returned by a remote peer. Now, when a strictly newer version (different head, later modified timestamp) arrives for an id whose result is still buffered, the stale buffered entry is evicted and replaced. Same-version duplicates from multiple sources still dedupe, and results already delivered to the consumer are unaffected. The eviction direction follows the store's conflict rule: newest wins for mutable stores, oldest wins for `immutable: true` stores.

- Updated dependencies []:
  - @peerbit/shared-log@13.2.1
  - @peerbit/log@6.2.1
  - @peerbit/document-interface@3.2.44
  - @peerbit/rpc@6.1.0

## 13.1.0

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

### Patch Changes

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - @peerbit/log@6.2.0
  - @peerbit/shared-log@13.2.0
  - @peerbit/cache@3.1.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/rpc@6.1.0
  - @peerbit/document-interface@3.2.43
  - @peerbit/program@6.0.32
  - @peerbit/stream-interface@6.0.11
  - @peerbit/indexer-cache@0.2.8
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/indexer-sqlite3@3.0.8
  - @peerbit/indexer-simple@1.2.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.0-alpha1 to 1.0.1-alpha1
    - @peerbit/rpc bumped from 1.0.0-alpha1 to 1.0.1-alpha1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.0-alpha1 to 1.0.1-alpha1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.3 to 1.0.4
    - @peerbit/rpc bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4
    - @peerbit/time bumped from 0.0.24 to 1.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.0 to 1.0.1
    - @peerbit/rpc bumped from 1.0.0 to 1.0.1
    - @peerbit/shared-log bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.0 to 1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.1 to 1.0.2
    - @peerbit/shared-log bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.1 to 1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.2 to 1.0.3
    - @peerbit/shared-log bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.1 to 1.0.2
    - @peerbit/rpc bumped from 1.0.3 to 1.0.4
    - @peerbit/shared-log bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.5 to 1.0.6
    - @peerbit/shared-log bumped from 1.1.0 to 1.1.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.5 to 1.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.3 to 1.0.4
    - @peerbit/rpc bumped from 1.0.6 to 1.0.7
    - @peerbit/shared-log bumped from 1.1.1 to 1.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.8 to 1.0.9
    - @peerbit/shared-log bumped from 1.1.3 to 1.1.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.8 to 1.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.9 to 1.0.10
    - @peerbit/shared-log bumped from 1.1.4 to 1.1.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.11 to 1.0.12
    - @peerbit/shared-log bumped from 1.1.6 to 1.1.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.10 to 1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.12 to 1.0.13
    - @peerbit/shared-log bumped from 1.1.7 to 1.1.8
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.11 to 1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.0 to 2.2.1
    - @peerbit/rpc bumped from 2.1.0 to 2.1.1
    - @peerbit/shared-log bumped from 3.0.0 to 3.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.16 to 1.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.1 to 2.2.2
    - @peerbit/rpc bumped from 2.1.1 to 2.1.2
    - @peerbit/shared-log bumped from 3.0.1 to 3.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.17 to 1.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.2 to 2.1.3
    - @peerbit/shared-log bumped from 3.0.2 to 3.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.18 to 1.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.3 to 2.2.4
    - @peerbit/rpc bumped from 2.1.4 to 2.1.5
    - @peerbit/shared-log bumped from 3.0.4 to 3.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.20 to 1.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.4 to 2.2.5
    - @peerbit/rpc bumped from 2.1.5 to 2.1.6
    - @peerbit/shared-log bumped from 3.0.5 to 3.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.21 to 1.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.6 to 2.1.7
    - @peerbit/shared-log bumped from 3.0.6 to 3.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.22 to 1.0.23

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 3.1.1 to 3.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.1 to 2.3.2
    - @peerbit/rpc bumped from 2.1.10 to 2.1.11
    - @peerbit/shared-log bumped from 3.1.3 to 3.1.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.26 to 1.0.27
    - @peerbit/time bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.11 to 2.1.12
    - @peerbit/shared-log bumped from 3.1.4 to 3.1.5
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.27 to 1.0.28

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.12 to 2.1.13
    - @peerbit/shared-log bumped from 3.1.5 to 3.1.6
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.28 to 1.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.1 to 2.4.2
    - @peerbit/rpc bumped from 2.1.16 to 2.1.17
    - @peerbit/shared-log bumped from 3.1.9 to 3.1.10
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.32 to 1.0.33

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.0 to 3.0.1
    - @peerbit/rpc bumped from 3.0.0 to 3.0.1
    - @peerbit/shared-log bumped from 4.0.0 to 4.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.1 to 3.0.2
    - @peerbit/rpc bumped from 3.0.1 to 3.0.2
    - @peerbit/shared-log bumped from 4.0.1 to 4.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.2 to 3.0.3
    - @peerbit/rpc bumped from 3.0.2 to 3.0.3
    - @peerbit/shared-log bumped from 4.0.2 to 4.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.3 to 3.0.4
    - @peerbit/rpc bumped from 3.0.3 to 3.0.4
    - @peerbit/shared-log bumped from 4.0.3 to 4.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 3.0.4 to 3.0.5
    - @peerbit/shared-log bumped from 4.0.4 to 4.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 3.0.7 to 3.0.8
    - @peerbit/shared-log bumped from 4.0.7 to 4.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.7 to 2.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 4.0.10 to 4.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 4.0.11 to 4.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.8 to 3.0.9
    - @peerbit/rpc bumped from 3.0.10 to 3.0.11
    - @peerbit/shared-log bumped from 4.1.0 to 5.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.10 to 2.0.11
    - @peerbit/time bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.9 to 3.0.10
    - @peerbit/rpc bumped from 3.0.11 to 3.0.12
    - @peerbit/shared-log bumped from 5.0.0 to 5.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.11 to 2.0.12
    - @peerbit/time bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.12 to 3.0.13
    - @peerbit/rpc bumped from 3.0.14 to 3.0.15
    - @peerbit/shared-log bumped from 6.0.1 to 6.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.14 to 2.0.15
    - @peerbit/time bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 6.1.0 to 6.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.13 to 3.0.14
    - @peerbit/rpc bumped from 3.0.15 to 3.0.16
    - @peerbit/shared-log bumped from 6.1.1 to 7.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.15 to 2.0.16

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 3.0.16 to 3.0.17
    - @peerbit/shared-log bumped from 7.0.0 to 7.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.16 to 2.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.14 to 3.0.15
    - @peerbit/rpc bumped from 3.0.17 to 3.0.18
    - @peerbit/shared-log bumped from 7.0.1 to 7.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.17 to 2.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.16 to 3.0.17
    - @peerbit/rpc bumped from 3.0.19 to 3.0.20
    - @peerbit/shared-log bumped from 7.0.3 to 7.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.19 to 2.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.17 to 3.0.18
    - @peerbit/rpc bumped from 3.0.20 to 3.0.21
    - @peerbit/shared-log bumped from 7.0.5 to 7.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.20 to 2.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.18 to 3.0.19
    - @peerbit/rpc bumped from 3.0.21 to 3.0.22
    - @peerbit/shared-log bumped from 7.0.6 to 7.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.21 to 2.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 7.0.7 to 7.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.19 to 3.0.20
    - @peerbit/rpc bumped from 3.0.22 to 3.0.23
    - @peerbit/shared-log bumped from 7.0.8 to 7.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.22 to 2.0.23

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 3.0.23 to 3.0.24
    - @peerbit/shared-log bumped from 7.0.9 to 7.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.23 to 2.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.0 to 4.0.1
    - @peerbit/rpc bumped from 4.0.0 to 4.0.1
    - @peerbit/shared-log bumped from 8.0.0 to 8.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.26 to 2.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.2 to 4.0.3
    - @peerbit/rpc bumped from 4.0.2 to 4.0.3
    - @peerbit/shared-log bumped from 8.0.2 to 8.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.28 to 2.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.3 to 4.0.4
    - @peerbit/rpc bumped from 4.0.3 to 4.0.4
    - @peerbit/shared-log bumped from 8.0.3 to 8.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.29 to 2.0.30

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.4 to 4.0.5
    - @peerbit/rpc bumped from 4.0.4 to 4.0.5
    - @peerbit/shared-log bumped from 8.0.4 to 8.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.30 to 2.0.31

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.6 to 4.0.7
    - @peerbit/rpc bumped from 4.0.6 to 4.0.7
    - @peerbit/shared-log bumped from 8.0.6 to 8.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.32 to 2.0.33

## [13.0.44](https://github.com/dao-xyz/peerbit/compare/document-v13.0.43...document-v13.0.44) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.42
    - @peerbit/log bumped to 6.1.1
    - @peerbit/program bumped to 6.0.31
    - @peerbit/rpc bumped to 6.0.35
    - @peerbit/shared-log bumped to 13.1.18
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.35
    - peerbit bumped to 5.2.20

## [13.0.43](https://github.com/dao-xyz/peerbit/compare/document-v13.0.42...document-v13.0.43) (2026-05-26)

### Bug Fixes

- **document:** catch NotStartedError in putWithContext() during shutdown ([0bc3cee](https://github.com/dao-xyz/peerbit/commit/0bc3ceeb6e418325cf2b5ddd53049a2ab05a0efe))
- **document:** keep remote iteration reads foreground ([bbcea1f](https://github.com/dao-xyz/peerbit/commit/bbcea1f302d3e73805958e6e245dd6a143ffd02f))
- **document:** keep remote iteration reads foreground ([637c828](https://github.com/dao-xyz/peerbit/commit/637c828bfe09e2b0d42d7e71b9aa2a87f248f563))
- **document:** reopen update filter index ([d4265d8](https://github.com/dao-xyz/peerbit/commit/d4265d8922d4a3f425ae1e77dcf9a15ee0019fb7))
- **document:** start temporary hashmap indexes ([aebbe20](https://github.com/dao-xyz/peerbit/commit/aebbe20284654d82f65f3f28c8969d149ae21cdb))
- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.41
    - @peerbit/indexer-cache bumped to 0.2.7
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/indexer-simple bumped to 1.2.7
    - @peerbit/indexer-sqlite3 bumped to 3.0.7
    - @peerbit/log bumped to 6.1.0
    - @peerbit/program bumped to 6.0.30
    - @peerbit/pubsub bumped to 5.2.11
    - @peerbit/rpc bumped to 6.0.34
    - @peerbit/shared-log bumped to 13.1.17
    - @peerbit/stream-interface bumped to 6.0.10
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.34
    - peerbit bumped to 5.2.19

## [13.0.42](https://github.com/dao-xyz/peerbit/compare/document-v13.0.41...document-v13.0.42) (2026-05-05)

### Bug Fixes

- improve remote reads under contention ([db27286](https://github.com/dao-xyz/peerbit/commit/db27286a7b91a9ec9d53babb7cd48e2c9e58d0b9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.40
    - @peerbit/log bumped to 6.0.35
    - @peerbit/program bumped to 6.0.29
    - @peerbit/pubsub bumped to 5.2.10
    - @peerbit/rpc bumped to 6.0.33
    - @peerbit/shared-log bumped to 13.1.16
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.33
    - peerbit bumped to 5.2.18

## [13.0.41](https://github.com/dao-xyz/peerbit/compare/document-v13.0.40...document-v13.0.41) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.39
    - @peerbit/log bumped to 6.0.34
    - @peerbit/program bumped to 6.0.28
    - @peerbit/pubsub bumped to 5.2.9
    - @peerbit/rpc bumped to 6.0.32
    - @peerbit/shared-log bumped to 13.1.15
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.32
    - peerbit bumped to 5.2.17

## [13.0.40](https://github.com/dao-xyz/peerbit/compare/document-v13.0.39...document-v13.0.40) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.1.14

## [13.0.39](https://github.com/dao-xyz/peerbit/compare/document-v13.0.38...document-v13.0.39) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.38
    - @peerbit/log bumped to 6.0.33
    - @peerbit/program bumped to 6.0.27
    - @peerbit/pubsub bumped to 5.2.8
    - @peerbit/rpc bumped to 6.0.31
    - @peerbit/shared-log bumped to 13.1.13
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.31
    - peerbit bumped to 5.2.16

## [13.0.38](https://github.com/dao-xyz/peerbit/compare/document-v13.0.37...document-v13.0.38) (2026-05-02)

### Bug Fixes

- stabilize file-share large transfer paths ([#762](https://github.com/dao-xyz/peerbit/issues/762)) ([66116f4](https://github.com/dao-xyz/peerbit/commit/66116f432279f4ed5e9b32abab041fa89ad3e22e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.37
    - @peerbit/log bumped to 6.0.32
    - @peerbit/program bumped to 6.0.26
    - @peerbit/pubsub bumped to 5.2.7
    - @peerbit/rpc bumped to 6.0.30
    - @peerbit/shared-log bumped to 13.1.12
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.30
    - peerbit bumped to 5.2.15

## [13.0.37](https://github.com/dao-xyz/peerbit/compare/document-v13.0.36...document-v13.0.37) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.36
    - @peerbit/log bumped to 6.0.31
    - @peerbit/program bumped to 6.0.25
    - @peerbit/pubsub bumped to 5.2.6
    - @peerbit/rpc bumped to 6.0.29
    - @peerbit/shared-log bumped to 13.1.11
    - @peerbit/stream-interface bumped to 6.0.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.29
    - peerbit bumped to 5.2.14

## [13.0.36](https://github.com/dao-xyz/peerbit/compare/document-v13.0.35...document-v13.0.36) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.35
    - @peerbit/log bumped to 6.0.30
    - @peerbit/shared-log bumped to 13.1.10

## [13.0.35](https://github.com/dao-xyz/peerbit/compare/document-v13.0.34...document-v13.0.35) (2026-05-01)

### Bug Fixes

- **document:** classify remote results by shape ([6afe1c2](https://github.com/dao-xyz/peerbit/commit/6afe1c2e5814a4f2e47f11b30360fb7bb1905f09))
- **document:** classify remote results by shape ([60b18c4](https://github.com/dao-xyz/peerbit/commit/60b18c454e1ecf95deec69af5c4580d837192333))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.1.9

## [13.0.34](https://github.com/dao-xyz/peerbit/compare/document-v13.0.33...document-v13.0.34) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.34
    - @peerbit/log bumped to 6.0.29
    - @peerbit/program bumped to 6.0.24
    - @peerbit/pubsub bumped to 5.2.5
    - @peerbit/rpc bumped to 6.0.28
    - @peerbit/shared-log bumped to 13.1.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.28
    - peerbit bumped to 5.2.13

## [13.0.33](https://github.com/dao-xyz/peerbit/compare/document-v13.0.32...document-v13.0.33) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.33
    - @peerbit/log bumped to 6.0.28
    - @peerbit/program bumped to 6.0.23
    - @peerbit/pubsub bumped to 5.2.4
    - @peerbit/rpc bumped to 6.0.27
    - @peerbit/shared-log bumped to 13.1.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.27
    - peerbit bumped to 5.2.12

## [13.0.32](https://github.com/dao-xyz/peerbit/compare/document-v13.0.31...document-v13.0.32) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.32
    - @peerbit/log bumped to 6.0.27
    - @peerbit/program bumped to 6.0.22
    - @peerbit/pubsub bumped to 5.2.3
    - @peerbit/rpc bumped to 6.0.26
    - @peerbit/shared-log bumped to 13.1.6
    - @peerbit/stream-interface bumped to 6.0.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.26
    - peerbit bumped to 5.2.11

## [13.0.31](https://github.com/dao-xyz/peerbit/compare/document-v13.0.30...document-v13.0.31) (2026-04-30)

### Bug Fixes

- **document:** query connected peers during cold-start search ([#746](https://github.com/dao-xyz/peerbit/issues/746)) ([d508740](https://github.com/dao-xyz/peerbit/commit/d5087409dffcf05c62eab450ad3cbeaec0733693))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.31
    - @peerbit/log bumped to 6.0.26
    - @peerbit/program bumped to 6.0.21
    - @peerbit/pubsub bumped to 5.2.2
    - @peerbit/rpc bumped to 6.0.25
    - @peerbit/shared-log bumped to 13.1.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.25
    - peerbit bumped to 5.2.10

## [13.0.30](https://github.com/dao-xyz/peerbit/compare/document-v13.0.29...document-v13.0.30) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.30
    - @peerbit/log bumped to 6.0.25
    - @peerbit/program bumped to 6.0.20
    - @peerbit/pubsub bumped to 5.2.1
    - @peerbit/rpc bumped to 6.0.24
    - @peerbit/shared-log bumped to 13.1.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.24
    - peerbit bumped to 5.2.9

## [13.0.29](https://github.com/dao-xyz/peerbit/compare/document-v13.0.28...document-v13.0.29) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.29
    - @peerbit/log bumped to 6.0.24
    - @peerbit/program bumped to 6.0.19
    - @peerbit/rpc bumped to 6.0.23
    - @peerbit/shared-log bumped to 13.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.23
    - peerbit bumped to 5.2.8

## [13.0.28](https://github.com/dao-xyz/peerbit/compare/document-v13.0.27...document-v13.0.28) (2026-04-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.28
    - @peerbit/log bumped to 6.0.23
    - @peerbit/shared-log bumped to 13.1.2

## [13.0.27](https://github.com/dao-xyz/peerbit/compare/document-v13.0.26...document-v13.0.27) (2026-04-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.1.1

## [13.0.26](https://github.com/dao-xyz/peerbit/compare/document-v13.0.25...document-v13.0.26) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.27
    - @peerbit/log bumped to 6.0.22
    - @peerbit/program bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.2.0
    - @peerbit/rpc bumped to 6.0.22
    - @peerbit/shared-log bumped to 13.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.22
    - peerbit bumped to 5.2.7

## [13.0.25](https://github.com/dao-xyz/peerbit/compare/document-v13.0.24...document-v13.0.25) (2026-04-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.0.24

## [13.0.24](https://github.com/dao-xyz/peerbit/compare/document-v13.0.23...document-v13.0.24) (2026-04-06)

### Bug Fixes

- **document:** ignore close during late join recovery ([6f3579c](https://github.com/dao-xyz/peerbit/commit/6f3579c075068988e2d1a57dc59111fdefbf8a91))
- **document:** recover missing peers during keep-open search ([29cc753](https://github.com/dao-xyz/peerbit/commit/29cc7536976f94568abd5cec999e723bb9364a31))

## [13.0.23](https://github.com/dao-xyz/peerbit/compare/document-v13.0.22...document-v13.0.23) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped to 3.2.26
    - @peerbit/log bumped to 6.0.21
    - @peerbit/program bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.6
    - @peerbit/rpc bumped to 6.0.21
    - @peerbit/shared-log bumped to 13.0.23
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.21
    - peerbit bumped to 5.2.6

## [13.0.22](https://github.com/dao-xyz/peerbit/compare/document-v13.0.21...document-v13.0.22) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/document-interface bumped to 3.2.25
    - @peerbit/indexer-cache bumped to 0.2.6
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/indexer-simple bumped to 1.2.6
    - @peerbit/indexer-sqlite3 bumped to 3.0.6
    - @peerbit/log bumped to 6.0.20
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/program bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.5
    - @peerbit/rpc bumped to 6.0.20
    - @peerbit/shared-log bumped to 13.0.22
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.20
    - peerbit bumped to 5.2.5

## [13.0.21](https://github.com/dao-xyz/peerbit/compare/document-v13.0.20...document-v13.0.21) (2026-03-29)

### Bug Fixes

- **pubsub:** avoid missed attachment races ([7a5582c](https://github.com/dao-xyz/peerbit/commit/7a5582cd9b63417cd7cdf22e28cc0b8179683d11))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.19
    - @peerbit/pubsub bumped to 5.1.4
    - @peerbit/program bumped to 6.0.15
    - @peerbit/rpc bumped to 6.0.19
    - @peerbit/shared-log bumped to 13.0.21
    - @peerbit/document-interface bumped to 3.2.24
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.19
    - peerbit bumped to 5.2.4

## [13.0.20](https://github.com/dao-xyz/peerbit/compare/document-v13.0.19...document-v13.0.20) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.1.3
    - @peerbit/program bumped to 6.0.14
    - @peerbit/rpc bumped to 6.0.18
    - @peerbit/shared-log bumped to 13.0.20
    - @peerbit/document-interface bumped to 3.2.23
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.18
    - peerbit bumped to 5.2.3

## [13.0.19](https://github.com/dao-xyz/peerbit/compare/document-v13.0.18...document-v13.0.19) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.2
    - @peerbit/program bumped to 6.0.13
    - @peerbit/rpc bumped to 6.0.17
    - @peerbit/shared-log bumped to 13.0.19
    - @peerbit/indexer-sqlite3 bumped to 3.0.5
    - @peerbit/document-interface bumped to 3.2.22
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.17
    - peerbit bumped to 5.2.2

## [13.0.18](https://github.com/dao-xyz/peerbit/compare/document-v13.0.17...document-v13.0.18) (2026-03-22)

### Bug Fixes

- **document:** avoid blocking next on remote top-up ([03daab1](https://github.com/dao-xyz/peerbit/commit/03daab1346d85444319b9c689fc96b365dce66d0))
- **document:** close keep-open iterators correctly ([37f4138](https://github.com/dao-xyz/peerbit/commit/37f4138d89c66aad53662cd8919e488f997b5c4a))
- **document:** coalesce queued push updates ([6947aa8](https://github.com/dao-xyz/peerbit/commit/6947aa83038db8f840482d7296d53b809d5f34e9))
- **document:** fall back to indexed relay push results ([df09f70](https://github.com/dao-xyz/peerbit/commit/df09f706bdcd6527afe1daefd752c84578640ae8))
- **document:** narrow delivered frontier in join handler ([5ef4a27](https://github.com/dao-xyz/peerbit/commit/5ef4a2778ae5ea37a4db547ac4995eb5a3b2ccf5))
- **document:** return buffered remote updates without waiting ([9c3d7ef](https://github.com/dao-xyz/peerbit/commit/9c3d7effb54e9d298fc89162092af6a616793cb2))
- **document:** use delivered frontier for late join detection ([f586abe](https://github.com/dao-xyz/peerbit/commit/f586abea48538e0438a5cf9c7ac39e0c887ff218))
- **program:** emit joins for snapshot-discovered peers ([0c0603d](https://github.com/dao-xyz/peerbit/commit/0c0603d4f0eb9877e32c5de37b43f52ddf259aaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.1
    - @peerbit/program bumped to 6.0.12
    - @peerbit/rpc bumped to 6.0.16
    - @peerbit/shared-log bumped to 13.0.18
    - @peerbit/document-interface bumped to 3.2.21
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.16
    - peerbit bumped to 5.2.1

## [13.0.17](https://github.com/dao-xyz/peerbit/compare/document-v13.0.16...document-v13.0.17) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.15
    - @peerbit/pubsub bumped to 5.1.0
    - @peerbit/program bumped to 6.0.11
    - @peerbit/rpc bumped to 6.0.15
    - @peerbit/shared-log bumped to 13.0.17
    - @peerbit/indexer-sqlite3 bumped to 3.0.4
    - @peerbit/document-interface bumped to 3.2.20
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.15
    - peerbit bumped to 5.2.0

## [13.0.16](https://github.com/dao-xyz/peerbit/compare/document-v13.0.15...document-v13.0.16) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.14
    - @peerbit/pubsub bumped to 5.0.8
    - @peerbit/program bumped to 6.0.10
    - @peerbit/rpc bumped to 6.0.14
    - @peerbit/shared-log bumped to 13.0.16
    - @peerbit/document-interface bumped to 3.2.19
    - @peerbit/stream-interface bumped to 6.0.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.14
    - peerbit bumped to 5.1.2

## [13.0.15](https://github.com/dao-xyz/peerbit/compare/document-v13.0.14...document-v13.0.15) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/log bumped to 6.0.13
    - @peerbit/pubsub bumped to 5.0.7
    - @peerbit/program bumped to 6.0.9
    - @peerbit/rpc bumped to 6.0.13
    - @peerbit/shared-log bumped to 13.0.15
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/indexer-simple bumped to 1.2.5
    - @peerbit/indexer-sqlite3 bumped to 3.0.3
    - @peerbit/document-interface bumped to 3.2.18
    - @peerbit/indexer-cache bumped to 0.2.5
    - @peerbit/stream-interface bumped to 6.0.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.13
    - peerbit bumped to 5.1.1

## [13.0.14](https://github.com/dao-xyz/peerbit/compare/document-v13.0.13...document-v13.0.14) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.0.14

## [13.0.13](https://github.com/dao-xyz/peerbit/compare/document-v13.0.12...document-v13.0.13) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.12
    - @peerbit/rpc bumped to 6.0.12
    - @peerbit/shared-log bumped to 13.0.13
    - @peerbit/document-interface bumped to 3.2.17
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.12
    - peerbit bumped to 5.1.0

## [13.0.12](https://github.com/dao-xyz/peerbit/compare/document-v13.0.11...document-v13.0.12) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.11
    - @peerbit/pubsub bumped to 5.0.6
    - @peerbit/program bumped to 6.0.8
    - @peerbit/rpc bumped to 6.0.11
    - @peerbit/shared-log bumped to 13.0.12
    - @peerbit/document-interface bumped to 3.2.16
    - @peerbit/stream-interface bumped to 6.0.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.11
    - peerbit bumped to 5.0.11

## [13.0.11](https://github.com/dao-xyz/peerbit/compare/document-v13.0.10...document-v13.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/log bumped to 6.0.10
    - @peerbit/pubsub bumped to 5.0.5
    - @peerbit/program bumped to 6.0.7
    - @peerbit/rpc bumped to 6.0.10
    - @peerbit/shared-log bumped to 13.0.11
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/indexer-simple bumped to 1.2.4
    - @peerbit/indexer-sqlite3 bumped to 3.0.2
    - @peerbit/document-interface bumped to 3.2.15
    - @peerbit/indexer-cache bumped to 0.2.4
    - @peerbit/stream-interface bumped to 6.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.10
    - peerbit bumped to 5.0.10

## [13.0.10](https://github.com/dao-xyz/peerbit/compare/document-v13.0.9...document-v13.0.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.9
    - @peerbit/pubsub bumped to 5.0.4
    - @peerbit/program bumped to 6.0.6
    - @peerbit/rpc bumped to 6.0.9
    - @peerbit/shared-log bumped to 13.0.10
    - @peerbit/document-interface bumped to 3.2.14
    - @peerbit/stream-interface bumped to 6.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.9
    - peerbit bumped to 5.0.9

## [13.0.9](https://github.com/dao-xyz/peerbit/compare/document-v13.0.8...document-v13.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.8
    - @peerbit/rpc bumped to 6.0.8
    - @peerbit/shared-log bumped to 13.0.9
    - @peerbit/indexer-sqlite3 bumped to 3.0.1
    - @peerbit/document-interface bumped to 3.2.13
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.8
    - peerbit bumped to 5.0.8

## [13.0.8](https://github.com/dao-xyz/peerbit/compare/document-v13.0.7...document-v13.0.8) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.7
    - @peerbit/pubsub bumped to 5.0.3
    - @peerbit/program bumped to 6.0.5
    - @peerbit/rpc bumped to 6.0.7
    - @peerbit/shared-log bumped to 13.0.8
    - @peerbit/document-interface bumped to 3.2.12
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.7
    - peerbit bumped to 5.0.7

## [13.0.7](https://github.com/dao-xyz/peerbit/compare/document-v13.0.6...document-v13.0.7) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.6
    - @peerbit/program bumped to 6.0.4
    - @peerbit/rpc bumped to 6.0.6
    - @peerbit/shared-log bumped to 13.0.7
    - @peerbit/document-interface bumped to 3.2.11
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.6
    - peerbit bumped to 5.0.6

## [13.0.6](https://github.com/dao-xyz/peerbit/compare/document-v13.0.5...document-v13.0.6) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.5
    - @peerbit/program bumped to 6.0.3
    - @peerbit/rpc bumped to 6.0.5
    - @peerbit/shared-log bumped to 13.0.6
    - @peerbit/document-interface bumped to 3.2.10
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.5
    - peerbit bumped to 5.0.5

## [13.0.5](https://github.com/dao-xyz/peerbit/compare/document-v13.0.4...document-v13.0.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.4
    - @peerbit/pubsub bumped to 5.0.2
    - @peerbit/program bumped to 6.0.2
    - @peerbit/rpc bumped to 6.0.4
    - @peerbit/shared-log bumped to 13.0.5
    - @peerbit/document-interface bumped to 3.2.9
    - @peerbit/stream-interface bumped to 6.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.4
    - peerbit bumped to 5.0.4

## [13.0.4](https://github.com/dao-xyz/peerbit/compare/document-v13.0.3...document-v13.0.4) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.3
    - @peerbit/pubsub bumped to 5.0.1
    - @peerbit/program bumped to 6.0.1
    - @peerbit/rpc bumped to 6.0.3
    - @peerbit/shared-log bumped to 13.0.4
    - @peerbit/document-interface bumped to 3.2.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.3
    - peerbit bumped to 5.0.3

## [13.0.3](https://github.com/dao-xyz/peerbit/compare/document-v13.0.2...document-v13.0.3) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 13.0.3

## [13.0.2](https://github.com/dao-xyz/peerbit/compare/document-v13.0.1...document-v13.0.2) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.2
    - @peerbit/rpc bumped to 6.0.2
    - @peerbit/shared-log bumped to 13.0.2
    - @peerbit/document-interface bumped to 3.2.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.2
    - peerbit bumped to 5.0.2

## [13.0.1](https://github.com/dao-xyz/peerbit/compare/document-v13.0.0...document-v13.0.1) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.1
    - @peerbit/rpc bumped to 6.0.1
    - @peerbit/shared-log bumped to 13.0.1
    - @peerbit/document-interface bumped to 3.2.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.1
    - peerbit bumped to 5.0.1

## [13.0.0](https://github.com/dao-xyz/peerbit/compare/document-v12.3.5...document-v13.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Bug Fixes

- **document:** align remote rpc timeout with wait policy ([#603](https://github.com/dao-xyz/peerbit/issues/603)) ([cb91e7b](https://github.com/dao-xyz/peerbit/commit/cb91e7b929f18290705b9245eaf8561407b462e1))
- **document:** retry missing shard groups before iterator close ([#605](https://github.com/dao-xyz/peerbit/issues/605)) ([000e3f1](https://github.com/dao-xyz/peerbit/commit/000e3f1c4606b6e5a3d183390033cef8dda01305))
- **shared-log:** harden wait-for-replicator error handling ([#612](https://github.com/dao-xyz/peerbit/issues/612)) ([c6403d3](https://github.com/dao-xyz/peerbit/commit/c6403d3d1378413bafebdbd731e4ce55810eeb44))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 3.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/log bumped to 6.0.0
    - @peerbit/pubsub bumped to 5.0.0
    - @peerbit/program bumped to 6.0.0
    - @peerbit/rpc bumped to 6.0.0
    - @peerbit/shared-log bumped to 13.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/indexer-simple bumped to 1.2.3
    - @peerbit/indexer-sqlite3 bumped to 3.0.0
    - @peerbit/document-interface bumped to 3.2.5
    - @peerbit/indexer-cache bumped to 0.2.3
    - @peerbit/stream-interface bumped to 6.0.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.0
    - @peerbit/time bumped to 3.0.0
    - peerbit bumped to 5.0.0

## [12.3.5](https://github.com/dao-xyz/peerbit/compare/document-v12.3.4...document-v12.3.5) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 12.3.5

## [12.3.4](https://github.com/dao-xyz/peerbit/compare/document-v12.3.3...document-v12.3.4) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.10
    - @peerbit/program bumped to 5.6.3
    - @peerbit/rpc bumped to 5.4.20
    - @peerbit/shared-log bumped to 12.3.4
    - @peerbit/document-interface bumped to 3.2.4
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.19
    - peerbit bumped to 4.4.19

## [12.3.3](https://github.com/dao-xyz/peerbit/compare/document-v12.3.2...document-v12.3.3) (2026-01-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped to 5.4.19
    - @peerbit/shared-log bumped to 12.3.3

## [12.3.2](https://github.com/dao-xyz/peerbit/compare/document-v12.3.1...document-v12.3.2) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.9
    - @peerbit/program bumped to 5.6.2
    - @peerbit/rpc bumped to 5.4.18
    - @peerbit/shared-log bumped to 12.3.2
    - @peerbit/document-interface bumped to 3.2.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.18
    - peerbit bumped to 4.4.18

## [12.3.1](https://github.com/dao-xyz/peerbit/compare/document-v12.3.0...document-v12.3.1) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.8
    - @peerbit/rpc bumped to 5.4.17
    - @peerbit/shared-log bumped to 12.3.1
    - @peerbit/indexer-sqlite3 bumped to 2.1.2
    - @peerbit/document-interface bumped to 3.2.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.17
    - peerbit bumped to 4.4.17

## [12.3.0](https://github.com/dao-xyz/peerbit/compare/document-v12.2.0...document-v12.3.0) (2026-01-22)

### Features

- **document:** prioritize remote queries ([e38a67b](https://github.com/dao-xyz/peerbit/commit/e38a67bdcd313784de2c2e3db0099b24ce8c4acd))

### Bug Fixes

- **document:** avoid pending() double-count in push-updates ([c7c4213](https://github.com/dao-xyz/peerbit/commit/c7c42137a76f1cdc5ca4cba820687bda99788c1c))
- **document:** forward shared-log sync options ([874976b](https://github.com/dao-xyz/peerbit/commit/874976b7c668b1dea86d7a88d3393bddf3448fd2))
- **document:** prime pending() for push-updates ([1826fd2](https://github.com/dao-xyz/peerbit/commit/1826fd2f24e1949e8b94a36bb9573051d1ef59cd))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.7
    - @peerbit/pubsub bumped to 4.1.4
    - @peerbit/program bumped to 5.6.1
    - @peerbit/rpc bumped to 5.4.16
    - @peerbit/shared-log bumped to 12.3.0
    - @peerbit/indexer-sqlite3 bumped to 2.1.1
    - @peerbit/document-interface bumped to 3.2.1
    - @peerbit/stream-interface bumped to 5.4.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.16
    - peerbit bumped to 4.4.16

## [12.2.0](https://github.com/dao-xyz/peerbit/compare/document-v12.1.2...document-v12.2.0) (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

### Bug Fixes

- **document:** align DocumentsLike.count return types ([61c6690](https://github.com/dao-xyz/peerbit/commit/61c66907404b9b5402b0fafca58bd0fb69dd61c8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.6
    - @peerbit/program bumped to 5.6.0
    - @peerbit/rpc bumped to 5.4.15
    - @peerbit/shared-log bumped to 12.2.0
    - @peerbit/indexer-sqlite3 bumped to 2.1.0
    - @peerbit/document-interface bumped to 3.2.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.15
    - peerbit bumped to 4.4.15

## [12.1.2](https://github.com/dao-xyz/peerbit/compare/document-v12.1.1...document-v12.1.2) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.5
    - @peerbit/pubsub bumped to 4.1.3
    - @peerbit/program bumped to 5.5.2
    - @peerbit/rpc bumped to 5.4.14
    - @peerbit/shared-log bumped to 12.1.3
    - @peerbit/document-interface bumped to 3.1.14
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.14
    - peerbit bumped to 4.4.14

## [12.1.1](https://github.com/dao-xyz/peerbit/compare/document-v12.1.0...document-v12.1.1) (2026-01-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.4
    - @peerbit/rpc bumped to 5.4.13
    - @peerbit/shared-log bumped to 12.1.2
    - @peerbit/indexer-sqlite3 bumped to 2.0.2
    - @peerbit/document-interface bumped to 3.1.13
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.13
    - peerbit bumped to 4.4.13

## [12.1.0](https://github.com/dao-xyz/peerbit/compare/document-v12.0.2...document-v12.1.0) (2025-12-30)

### Features

- improve count approximation using 95% confidence interval errorMargin ([19db639](https://github.com/dao-xyz/peerbit/commit/19db63946be124dac591524ea5010d64d1a524c6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/log bumped to 5.0.3
    - @peerbit/pubsub bumped to 4.1.2
    - @peerbit/program bumped to 5.5.1
    - @peerbit/rpc bumped to 5.4.12
    - @peerbit/shared-log bumped to 12.1.1
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/indexer-simple bumped to 1.2.2
    - @peerbit/indexer-sqlite3 bumped to 2.0.1
    - @peerbit/document-interface bumped to 3.1.12
    - @peerbit/indexer-cache bumped to 0.2.2
    - @peerbit/stream-interface bumped to 5.3.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.12
    - peerbit bumped to 4.4.12

## [12.0.2](https://github.com/dao-xyz/peerbit/compare/document-v12.0.1...document-v12.0.2) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.2
    - @peerbit/rpc bumped to 5.4.11
    - @peerbit/shared-log bumped to 12.1.0
    - @peerbit/document-interface bumped to 3.1.11
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.11
    - peerbit bumped to 4.4.11

## [12.0.1](https://github.com/dao-xyz/peerbit/compare/document-v12.0.0...document-v12.0.1) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.1
    - @peerbit/program bumped to 5.5.0
    - @peerbit/rpc bumped to 5.4.10
    - @peerbit/shared-log bumped to 12.0.1
    - @peerbit/document-interface bumped to 3.1.10
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.10
    - peerbit bumped to 4.4.10

## [12.0.0](https://github.com/dao-xyz/peerbit/compare/document-v11.2.7...document-v12.0.0) (2025-12-23)

### ⚠ BREAKING CHANGES

- use variants for inline types and and enfore variants for indexed types

### Features

- use variants for inline types and and enfore variants for indexed types ([6d4235f](https://github.com/dao-xyz/peerbit/commit/6d4235fc512eed95cb8cd2f71d72b21eba8ff434))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.0
    - @peerbit/program bumped to 5.4.5
    - @peerbit/rpc bumped to 5.4.9
    - @peerbit/shared-log bumped to 12.0.0
    - @peerbit/indexer-simple bumped to 1.2.1
    - @peerbit/indexer-sqlite3 bumped to 2.0.0
    - @peerbit/document-interface bumped to 3.1.9
    - @peerbit/indexer-cache bumped to 0.2.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.9
    - peerbit bumped to 4.4.9

## [11.2.7](https://github.com/dao-xyz/peerbit/compare/document-v11.2.6...document-v11.2.7) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.8
    - @peerbit/rpc bumped to 5.4.8
    - @peerbit/shared-log bumped to 11.6.9
    - @peerbit/indexer-sqlite3 bumped to 1.3.2
    - @peerbit/document-interface bumped to 3.1.8
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.8
    - peerbit bumped to 4.4.8

## [11.2.6](https://github.com/dao-xyz/peerbit/compare/document-v11.2.5...document-v11.2.6) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.7
    - @peerbit/rpc bumped to 5.4.7
    - @peerbit/shared-log bumped to 11.6.8
    - @peerbit/indexer-sqlite3 bumped to 1.3.1
    - @peerbit/document-interface bumped to 3.1.7
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.7
    - peerbit bumped to 4.4.7

## [11.2.5](https://github.com/dao-xyz/peerbit/compare/document-v11.2.4...document-v11.2.5) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.6
    - @peerbit/program bumped to 5.4.4
    - @peerbit/rpc bumped to 5.4.6
    - @peerbit/shared-log bumped to 11.6.7
    - @peerbit/document-interface bumped to 3.1.6
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.6
    - peerbit bumped to 4.4.6

## [11.2.4](https://github.com/dao-xyz/peerbit/compare/document-v11.2.3...document-v11.2.4) (2025-12-16)

### Bug Fixes

- handle lifecycle errors and abort signals in getCover method ([ef15683](https://github.com/dao-xyz/peerbit/commit/ef1568368416615f9fc63942093dcc5ff4540db7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped to 11.6.6

## [11.2.3](https://github.com/dao-xyz/peerbit/compare/document-v11.2.2...document-v11.2.3) (2025-12-15)

### Bug Fixes

- correct keep open logic for non remote querying ([99b03a1](https://github.com/dao-xyz/peerbit/commit/99b03a156c7ba0de42fc49961bde995b586fd94b))

## [11.2.2](https://github.com/dao-xyz/peerbit/compare/document-v11.2.1...document-v11.2.2) (2025-12-10)

### Bug Fixes

- improved logging ([9867467](https://github.com/dao-xyz/peerbit/commit/9867467ccd1efedbf83bc94cfc1d48f06490a6bf))

## [11.2.1](https://github.com/dao-xyz/peerbit/compare/document-v11.2.0...document-v11.2.1) (2025-12-10)

### Bug Fixes

- handle SearchRequest with push option ([e14545e](https://github.com/dao-xyz/peerbit/commit/e14545ecd743e08ebd71f95be6f19978d551f1e1))

## [11.2.0](https://github.com/dao-xyz/peerbit/compare/document-v11.1.1...document-v11.2.0) (2025-12-03)

### Features

- improve later result handling with outOfOrder block ([ca0f6dd](https://github.com/dao-xyz/peerbit/commit/ca0f6dd155ae58a35c375eeebc5f6d0ea40f3165))

## [11.1.1](https://github.com/dao-xyz/peerbit/compare/document-v11.1.0...document-v11.1.1) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.5
    - @peerbit/program bumped to 5.4.3
    - @peerbit/rpc bumped to 5.4.5
    - @peerbit/shared-log bumped to 11.6.5
    - @peerbit/document-interface bumped to 3.1.5
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.5
    - peerbit bumped to 4.4.5

## [11.1.0](https://github.com/dao-xyz/peerbit/compare/document-v11.0.0...document-v11.1.0) (2025-12-01)

### Features

- applyResults handler for custom ([48f8fda](https://github.com/dao-xyz/peerbit/commit/48f8fdaa718f9721ec08668d03f115808eff70c8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.4
    - @peerbit/pubsub bumped to 4.1.1
    - @peerbit/program bumped to 5.4.2
    - @peerbit/rpc bumped to 5.4.4
    - @peerbit/shared-log bumped to 11.6.4
    - @peerbit/document-interface bumped to 3.1.4
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.4
    - peerbit bumped to 4.4.4

## [11.0.0](https://github.com/dao-xyz/peerbit/compare/document-v10.1.3...document-v11.0.0) (2025-11-26)

### ⚠ BREAKING CHANGES

- Add IteationRequest to support iterating and concurrently subscribe to mutations

### Features

- add discovery options for iterators to wait for inflight nodes ([2a9473e](https://github.com/dao-xyz/peerbit/commit/2a9473e5b1d0ccac6f46152b6828bb7bf514247e))
- Add IteationRequest to support iterating and concurrently subscribe to mutations ([b578bb4](https://github.com/dao-xyz/peerbit/commit/b578bb499c16a0601eb070f3ae4886a66a5f824f))
- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- index get waitFor document ([863fe8e](https://github.com/dao-xyz/peerbit/commit/863fe8ede50bfca40cd5311de7e0093bed681540))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))
- onMissiedResult callback for when retrieving missed results on joining remote peers ([f2d727c](https://github.com/dao-xyz/peerbit/commit/f2d727c48fda2bbf2d4fdc51faeb3cf037cb359d))
- support merging updates into iterators (locally) ([e9379c8](https://github.com/dao-xyz/peerbit/commit/e9379c85e18b8c11bc15804fcb934b55dfca5431))

### Bug Fixes

- add export ([ff87533](https://github.com/dao-xyz/peerbit/commit/ff87533266ea9f64f79435a277672151758ec6b7))
- add iterate first utility method ([a61e4b5](https://github.com/dao-xyz/peerbit/commit/a61e4b509ac4b4042d63a88457bb71a335e54387))
- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- add missing types to index export in document module ([bf3a27c](https://github.com/dao-xyz/peerbit/commit/bf3a27cb7e6be530fa18f2d51ca97c1989890b7c))
- add NotFoundError class and update error handling in Documents class for deleting non existing documents ([9d9c80b](https://github.com/dao-xyz/peerbit/commit/9d9c80b179596d37bf3a19fe2acab65154e4de77))
- correctly handle includeIndexed ([e84bbf7](https://github.com/dao-xyz/peerbit/commit/e84bbf708168755852be1a0bd4a9ee311e18ac76))
- dangling controller ([48ac6de](https://github.com/dao-xyz/peerbit/commit/48ac6de0e29c139b1fac7243e3b6f018b261089b))
- enhance remote operation handling and add tests for non-replicator scenarios ([85edf4c](https://github.com/dao-xyz/peerbit/commit/85edf4cdb9acc0c61dac0c207408c05533d37054))
- ensure merge entries are matched against the query into the iterator ([40ccb58](https://github.com/dao-xyz/peerbit/commit/40ccb58228814f9574e5777becd9325210d40ca1))
- get waitFor handle race condition ([5930472](https://github.com/dao-xyz/peerbit/commit/593047224f9fdbec898482d8debe59202f3873f3))
- handle null listeners ([9581805](https://github.com/dao-xyz/peerbit/commit/958180504904cef3e657ebf0ca5b2ae97ecb3da2))
- handle undefined count ([d97a88b](https://github.com/dao-xyz/peerbit/commit/d97a88b1a4a9090a8ad36dc5bdcb05bfa0b84131))
- implement onResults ([d996109](https://github.com/dao-xyz/peerbit/commit/d99610903d1022db01111d26fecd7b3129432ae2))
- improve logs and testing ([4e71e9a](https://github.com/dao-xyz/peerbit/commit/4e71e9a98e2bb506d70723f7c2d4aa46638ef42f))
- lazy init of abort controllers and index cache in iterator ([1e77ff4](https://github.com/dao-xyz/peerbit/commit/1e77ff400b179f4728f406e4d8ea1ed6b8bb61a8))
- local only iteration ([1c918e0](https://github.com/dao-xyz/peerbit/commit/1c918e0569c41e4d19531b52f3540bc684d06054))
- make it possible to drain the iterator on change ([459ef03](https://github.com/dao-xyz/peerbit/commit/459ef031261b74ec42706da06f5e6a5df942183e))
- make sure iteration with remote joining option resolves directly when invoking next, but waits for timeout when waiting for all entries ([c8ca237](https://github.com/dao-xyz/peerbit/commit/c8ca237cdbd1812818702c5715ef84560d983cc3))
- only signal onChange updates on relevant changes ([a422f1f](https://github.com/dao-xyz/peerbit/commit/a422f1f9092c8e3d7d6220a75c5e567801e46d35))
- onMissedResults handle case when no results have previously been fetched ([f511993](https://github.com/dao-xyz/peerbit/commit/f5119936b8fa9a9001563a2db6da07025f39562e))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))
- relase config and restore versions ([04ba9f6](https://github.com/dao-xyz/peerbit/commit/04ba9f6942a8aed24fc8c7f26637599c0595d621))
- remote wait with blocking behaviour ([4f37fd2](https://github.com/dao-xyz/peerbit/commit/4f37fd2551c1b18de8ddbce8b5d0f85d180ff858))
- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))
- rm logs ([1169e60](https://github.com/dao-xyz/peerbit/commit/1169e6007c1de6c72fd0ffe355886477741c3f5d))
- scope/reach simplfy api ([37206ea](https://github.com/dao-xyz/peerbit/commit/37206ea512338f7b913fee9482a7250ccee03ec9))
- update cache context and indexed values for Program valued documents ([7ce8142](https://github.com/dao-xyz/peerbit/commit/7ce81423d043370265001f3f3fadbbbeb2770baf))
- update deps ([9d4bb63](https://github.com/dao-xyz/peerbit/commit/9d4bb6388339404fad1f1bb39100f096d6d9fbf3))
- update resolve handling in DocumentIndex and add tests for onResults behavior ([70f50dc](https://github.com/dao-xyz/peerbit/commit/70f50dcc6e74567d63072aa20e016b8a8647253b))
- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Documentation

- add comment ([fd84d12](https://github.com/dao-xyz/peerbit/commit/fd84d12360ebf4aace0e275b47d45fb2e362e1cc))
- add comment ([0272111](https://github.com/dao-xyz/peerbit/commit/0272111af2879b7bcbc8d83df9e9b3140757d443))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.3
    - @peerbit/program bumped to 5.4.1
    - @peerbit/rpc bumped to 5.4.3
    - @peerbit/shared-log bumped to 11.6.3
    - @peerbit/document-interface bumped to 3.1.3
    - @peerbit/indexer-cache bumped to 0.2.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.3
    - peerbit bumped to 4.4.3

## [10.1.2](https://github.com/dao-xyz/peerbit/compare/document-v10.1.1...document-v10.1.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.2
    - @peerbit/program bumped to 5.4.0
    - @peerbit/rpc bumped to 5.4.2
    - @peerbit/shared-log bumped to 11.6.2
    - @peerbit/document-interface bumped to 3.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.2
    - peerbit bumped to 4.4.2

## [10.1.1](https://github.com/dao-xyz/peerbit/compare/document-v10.1.0...document-v10.1.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.1
    - @peerbit/program bumped to 1.1.0
    - @peerbit/rpc bumped to 5.4.1
    - @peerbit/shared-log bumped to 11.6.1
    - @peerbit/document-interface bumped to 3.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.1
    - peerbit bumped to 4.4.1

## [10.1.0](https://github.com/dao-xyz/peerbit/compare/document-v10.0.4...document-v10.1.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- handle null listeners ([9581805](https://github.com/dao-xyz/peerbit/commit/958180504904cef3e657ebf0ca5b2ae97ecb3da2))
- improve logs and testing ([4e71e9a](https://github.com/dao-xyz/peerbit/commit/4e71e9a98e2bb506d70723f7c2d4aa46638ef42f))
- update deps ([9d4bb63](https://github.com/dao-xyz/peerbit/commit/9d4bb6388339404fad1f1bb39100f096d6d9fbf3))
- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 2.2.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/log bumped to 4.2.0
    - @peerbit/pubsub bumped to 4.1.0
    - @peerbit/program bumped to 1.0.0
    - @peerbit/rpc bumped to 5.4.0
    - @peerbit/shared-log bumped to 11.6.0
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/indexer-simple bumped to 1.2.0
    - @peerbit/indexer-sqlite3 bumped to 1.3.0
    - @peerbit/document-interface bumped to 3.1.0
    - @peerbit/stream-interface bumped to 5.3.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.0
    - @peerbit/time bumped to 2.3.0
    - peerbit bumped to 4.4.0

## [10.0.4](https://github.com/dao-xyz/peerbit/compare/document-v10.0.3...document-v10.0.4) (2025-10-08)

### Bug Fixes

- dangling controller ([48ac6de](https://github.com/dao-xyz/peerbit/commit/48ac6de0e29c139b1fac7243e3b6f018b261089b))

## [10.0.3](https://github.com/dao-xyz/peerbit/compare/document-v10.0.2...document-v10.0.3) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.1.11
    - @peerbit/program bumped to 5.3.6
    - @peerbit/rpc bumped to 5.3.29
    - @peerbit/shared-log bumped to 11.5.8
    - @peerbit/document-interface bumped to 3.0.3
    - peerbit bumped to 4.3.10
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.11

## [10.0.2](https://github.com/dao-xyz/peerbit/compare/document-v10.0.1...document-v10.0.2) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/log bumped to 4.1.10
    - @peerbit/pubsub bumped to 4.0.18
    - @peerbit/program bumped to 5.3.5
    - @peerbit/rpc bumped to 5.3.28
    - @peerbit/shared-log bumped to 11.5.7
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/indexer-simple bumped to 1.1.21
    - @peerbit/indexer-sqlite3 bumped to 1.2.30
    - @peerbit/document-interface bumped to 3.0.2
    - @peerbit/stream-interface bumped to 5.2.10
    - peerbit bumped to 4.3.9
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.10

## [10.0.1](https://github.com/dao-xyz/peerbit/compare/document-v10.0.0...document-v10.0.1) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 2.1.5
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/log bumped to 4.1.9
    - @peerbit/pubsub bumped to 4.0.17
    - @peerbit/program bumped to 5.3.4
    - @peerbit/rpc bumped to 5.3.27
    - @peerbit/shared-log bumped to 11.5.6
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/indexer-simple bumped to 1.1.20
    - @peerbit/indexer-sqlite3 bumped to 1.2.29
    - @peerbit/document-interface bumped to 3.0.1
    - @peerbit/stream-interface bumped to 5.2.9
    - peerbit bumped to 4.3.8
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.9

## [10.0.0](https://github.com/dao-xyz/peerbit/compare/document-v9.13.10...document-v10.0.0) (2025-10-01)

### ⚠ BREAKING CHANGES

- Add IteationRequest to support iterating and concurrently subscribe to mutations

### Features

- Add IteationRequest to support iterating and concurrently subscribe to mutations ([b578bb4](https://github.com/dao-xyz/peerbit/commit/b578bb499c16a0601eb070f3ae4886a66a5f824f))

### Bug Fixes

- handle undefined count ([d97a88b](https://github.com/dao-xyz/peerbit/commit/d97a88b1a4a9090a8ad36dc5bdcb05bfa0b84131))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^2.2.24 to ^3.0.0

## [9.13.10](https://github.com/dao-xyz/peerbit/compare/document-v9.13.9...document-v9.13.10) (2025-09-25)

### Bug Fixes

- update resolve handling in DocumentIndex and add tests for onResults behavior ([70f50dc](https://github.com/dao-xyz/peerbit/commit/70f50dcc6e74567d63072aa20e016b8a8647253b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.25 to 5.3.26
    - @peerbit/shared-log bumped from 11.5.4 to 11.5.5
    - @peerbit/document-interface bumped from ^2.2.23 to ^2.2.24
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.7 to 2.2.8

## [9.13.9](https://github.com/dao-xyz/peerbit/compare/document-v9.13.8...document-v9.13.9) (2025-09-25)

### Bug Fixes

- correctly handle includeIndexed ([e84bbf7](https://github.com/dao-xyz/peerbit/commit/e84bbf708168755852be1a0bd4a9ee311e18ac76))
- lazy init of abort controllers and index cache in iterator ([1e77ff4](https://github.com/dao-xyz/peerbit/commit/1e77ff400b179f4728f406e4d8ea1ed6b8bb61a8))

## [9.13.8](https://github.com/dao-xyz/peerbit/compare/document-v9.13.7...document-v9.13.8) (2025-09-25)

### Bug Fixes

- only signal onChange updates on relevant changes ([a422f1f](https://github.com/dao-xyz/peerbit/commit/a422f1f9092c8e3d7d6220a75c5e567801e46d35))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.24 to 5.3.25
    - @peerbit/shared-log bumped from 11.5.3 to 11.5.4
    - @peerbit/indexer-sqlite3 bumped from ^1.2.27 to ^1.2.28
    - @peerbit/document-interface bumped from ^2.2.22 to ^2.2.23
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.6 to 2.2.7

## [9.13.7](https://github.com/dao-xyz/peerbit/compare/document-v9.13.6...document-v9.13.7) (2025-09-24)

### Bug Fixes

- make it possible to drain the iterator on change ([459ef03](https://github.com/dao-xyz/peerbit/commit/459ef031261b74ec42706da06f5e6a5df942183e))

### Documentation

- add comment ([fd84d12](https://github.com/dao-xyz/peerbit/commit/fd84d12360ebf4aace0e275b47d45fb2e362e1cc))

## [9.13.6](https://github.com/dao-xyz/peerbit/compare/document-v9.13.5...document-v9.13.6) (2025-09-24)

### Bug Fixes

- implement onResults ([d996109](https://github.com/dao-xyz/peerbit/commit/d99610903d1022db01111d26fecd7b3129432ae2))

## [9.13.5](https://github.com/dao-xyz/peerbit/compare/document-v9.13.4...document-v9.13.5) (2025-09-24)

### Bug Fixes

- ensure merge entries are matched against the query into the iterator ([40ccb58](https://github.com/dao-xyz/peerbit/commit/40ccb58228814f9574e5777becd9325210d40ca1))

## [9.13.4](https://github.com/dao-xyz/peerbit/compare/document-v9.13.3...document-v9.13.4) (2025-09-24)

### Bug Fixes

- add missing types to index export in document module ([bf3a27c](https://github.com/dao-xyz/peerbit/commit/bf3a27cb7e6be530fa18f2d51ca97c1989890b7c))

## [9.13.3](https://github.com/dao-xyz/peerbit/compare/document-v9.13.2...document-v9.13.3) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.2 to 5.3.3
    - @peerbit/rpc bumped from 5.3.23 to 5.3.24
    - @peerbit/shared-log bumped from 11.5.2 to 11.5.3
    - @peerbit/document-interface bumped from ^2.2.21 to ^2.2.22
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.5 to 2.2.6

## [9.13.2](https://github.com/dao-xyz/peerbit/compare/document-v9.13.1...document-v9.13.2) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.5.1 to 11.5.2

## [9.13.1](https://github.com/dao-xyz/peerbit/compare/document-v9.13.0...document-v9.13.1) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.1 to 5.3.2
    - @peerbit/rpc bumped from 5.3.22 to 5.3.23
    - @peerbit/shared-log bumped from 11.5.0 to 11.5.1
    - @peerbit/document-interface bumped from ^2.2.20 to ^2.2.21
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.4 to 2.2.5

## [9.13.0](https://github.com/dao-xyz/peerbit/compare/document-v9.12.17...document-v9.13.0) (2025-09-24)

### Features

- add discovery options for iterators to wait for inflight nodes ([2a9473e](https://github.com/dao-xyz/peerbit/commit/2a9473e5b1d0ccac6f46152b6828bb7bf514247e))
- support merging updates into iterators (locally) ([e9379c8](https://github.com/dao-xyz/peerbit/commit/e9379c85e18b8c11bc15804fcb934b55dfca5431))

### Bug Fixes

- remote wait with blocking behaviour ([4f37fd2](https://github.com/dao-xyz/peerbit/commit/4f37fd2551c1b18de8ddbce8b5d0f85d180ff858))
- scope/reach simplfy api ([37206ea](https://github.com/dao-xyz/peerbit/commit/37206ea512338f7b913fee9482a7250ccee03ec9))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.0 to 5.3.1
    - @peerbit/rpc bumped from 5.3.21 to 5.3.22
    - @peerbit/shared-log bumped from 11.4.3 to 11.5.0
    - @peerbit/document-interface bumped from ^2.2.19 to ^2.2.20
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.3 to 2.2.4

## [9.12.17](https://github.com/dao-xyz/peerbit/compare/document-v9.12.16...document-v9.12.17) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.20 to 5.3.21
    - @peerbit/shared-log bumped from 11.4.2 to 11.4.3
    - @peerbit/document-interface bumped from ^2.2.18 to ^2.2.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.2 to 2.2.3

## [9.12.16](https://github.com/dao-xyz/peerbit/compare/document-v9.12.15...document-v9.12.16) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.19 to 5.3.20
    - @peerbit/shared-log bumped from 11.4.1 to 11.4.2
    - @peerbit/document-interface bumped from ^2.2.17 to ^2.2.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.1 to 2.2.2

## [9.12.15](https://github.com/dao-xyz/peerbit/compare/document-v9.12.14...document-v9.12.15) (2025-09-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.18 to 5.3.19
    - @peerbit/shared-log bumped from 11.4.0 to 11.4.1
    - @peerbit/document-interface bumped from ^2.2.16 to ^2.2.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.0 to 2.2.1

## [9.12.14](https://github.com/dao-xyz/peerbit/compare/document-v9.12.13...document-v9.12.14) (2025-09-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.17 to 5.3.0
    - @peerbit/rpc bumped from 5.3.17 to 5.3.18
    - @peerbit/shared-log bumped from 11.3.8 to 11.4.0
    - @peerbit/document-interface bumped from ^2.2.15 to ^2.2.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.60 to 2.2.0

## [9.12.13](https://github.com/dao-xyz/peerbit/compare/document-v9.12.12...document-v9.12.13) (2025-09-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.16 to 5.3.17
    - @peerbit/shared-log bumped from 11.3.7 to 11.3.8
    - @peerbit/document-interface bumped from ^2.2.14 to ^2.2.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.59 to 2.1.60

## [9.12.12](https://github.com/dao-xyz/peerbit/compare/document-v9.12.11...document-v9.12.12) (2025-09-14)

### Bug Fixes

- add NotFoundError class and update error handling in Documents class for deleting non existing documents ([9d9c80b](https://github.com/dao-xyz/peerbit/commit/9d9c80b179596d37bf3a19fe2acab65154e4de77))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^2.2.13 to ^2.2.14

## [9.12.11](https://github.com/dao-xyz/peerbit/compare/document-v9.12.10...document-v9.12.11) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.15 to 5.3.16
    - @peerbit/shared-log bumped from 11.3.6 to 11.3.7
    - @peerbit/document-interface bumped from ^2.2.12 to ^2.2.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.58 to 2.1.59

## [9.12.10](https://github.com/dao-xyz/peerbit/compare/document-v9.12.9...document-v9.12.10) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.16 to 5.2.17
    - @peerbit/rpc bumped from 5.3.14 to 5.3.15
    - @peerbit/shared-log bumped from 11.3.5 to 11.3.6
    - @peerbit/document-interface bumped from ^2.2.11 to ^2.2.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.57 to 2.1.58

## [9.12.9](https://github.com/dao-xyz/peerbit/compare/document-v9.12.8...document-v9.12.9) (2025-09-09)

### Bug Fixes

- local only iteration ([1c918e0](https://github.com/dao-xyz/peerbit/commit/1c918e0569c41e4d19531b52f3540bc684d06054))

## [9.12.8](https://github.com/dao-xyz/peerbit/compare/document-v9.12.7...document-v9.12.8) (2025-09-04)

### Bug Fixes

- enhance remote operation handling and add tests for non-replicator scenarios ([85edf4c](https://github.com/dao-xyz/peerbit/commit/85edf4cdb9acc0c61dac0c207408c05533d37054))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.15 to 5.2.16
    - @peerbit/rpc bumped from 5.3.13 to 5.3.14
    - @peerbit/shared-log bumped from 11.3.4 to 11.3.5
    - @peerbit/document-interface bumped from ^2.2.10 to ^2.2.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.56 to 2.1.57

## [9.12.7](https://github.com/dao-xyz/peerbit/compare/document-v9.12.6...document-v9.12.7) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.12 to 5.3.13
    - @peerbit/shared-log bumped from 11.3.3 to 11.3.4
    - @peerbit/indexer-simple bumped from ^1.1.18 to ^1.1.19
    - @peerbit/indexer-sqlite3 bumped from ^1.2.26 to ^1.2.27
    - @peerbit/document-interface bumped from ^2.2.9 to ^2.2.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.55 to 2.1.56

## [9.12.6](https://github.com/dao-xyz/peerbit/compare/document-v9.12.5...document-v9.12.6) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.11 to 5.3.12
    - @peerbit/shared-log bumped from 11.3.2 to 11.3.3
    - @peerbit/indexer-simple bumped from ^1.1.17 to ^1.1.18
    - @peerbit/indexer-sqlite3 bumped from ^1.2.25 to ^1.2.26
    - @peerbit/document-interface bumped from ^2.2.8 to ^2.2.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.54 to 2.1.55

## [9.12.5](https://github.com/dao-xyz/peerbit/compare/document-v9.12.4...document-v9.12.5) (2025-08-19)

### Bug Fixes

- add export ([ff87533](https://github.com/dao-xyz/peerbit/commit/ff87533266ea9f64f79435a277672151758ec6b7))

## [9.12.4](https://github.com/dao-xyz/peerbit/compare/document-v9.12.3...document-v9.12.4) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.14 to 5.2.15
    - @peerbit/rpc bumped from 5.3.10 to 5.3.11
    - @peerbit/shared-log bumped from 11.3.1 to 11.3.2
    - @peerbit/indexer-interface bumped from ^2.0.11 to ^2.0.12
    - @peerbit/indexer-simple bumped from ^1.1.16 to ^1.1.17
    - @peerbit/indexer-sqlite3 bumped from ^1.2.24 to ^1.2.25
    - @peerbit/document-interface bumped from ^2.2.7 to ^2.2.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.53 to 2.1.54

## [9.12.3](https://github.com/dao-xyz/peerbit/compare/document-v9.12.2...document-v9.12.3) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.9 to 5.3.10
    - @peerbit/shared-log bumped from 11.3.0 to 11.3.1
    - @peerbit/indexer-sqlite3 bumped from ^1.2.23 to ^1.2.24
    - @peerbit/document-interface bumped from ^2.2.6 to ^2.2.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.52 to 2.1.53

## [9.12.2](https://github.com/dao-xyz/peerbit/compare/document-v9.12.1...document-v9.12.2) (2025-08-18)

### Bug Fixes

- add iterate first utility method ([a61e4b5](https://github.com/dao-xyz/peerbit/commit/a61e4b509ac4b4042d63a88457bb71a335e54387))

## [9.12.1](https://github.com/dao-xyz/peerbit/compare/document-v9.12.0...document-v9.12.1) (2025-08-15)

### Bug Fixes

- get waitFor handle race condition ([5930472](https://github.com/dao-xyz/peerbit/commit/593047224f9fdbec898482d8debe59202f3873f3))

## [9.12.0](https://github.com/dao-xyz/peerbit/compare/document-v9.11.8...document-v9.12.0) (2025-08-15)

### Features

- index get waitFor document ([863fe8e](https://github.com/dao-xyz/peerbit/commit/863fe8ede50bfca40cd5311de7e0093bed681540))

## [9.11.8](https://github.com/dao-xyz/peerbit/compare/document-v9.11.7...document-v9.11.8) (2025-08-12)

### Bug Fixes

- make sure iteration with remote joining option resolves directly when invoking next, but waits for timeout when waiting for all entries ([c8ca237](https://github.com/dao-xyz/peerbit/commit/c8ca237cdbd1812818702c5715ef84560d983cc3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.2.9 to 11.3.0

## [9.11.7](https://github.com/dao-xyz/peerbit/compare/document-v9.11.6...document-v9.11.7) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.13 to 5.2.14
    - @peerbit/rpc bumped from 5.3.8 to 5.3.9
    - @peerbit/shared-log bumped from 11.2.8 to 11.2.9
    - @peerbit/indexer-interface bumped from ^2.0.10 to ^2.0.11
    - @peerbit/indexer-simple bumped from ^1.1.15 to ^1.1.16
    - @peerbit/indexer-sqlite3 bumped from ^1.2.22 to ^1.2.23
    - @peerbit/document-interface bumped from ^2.2.5 to ^2.2.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.51 to 2.1.52
    - @peerbit/time bumped from 2.1.0 to 2.2.0

## [9.11.6](https://github.com/dao-xyz/peerbit/compare/document-v9.11.5...document-v9.11.6) (2025-06-23)

### Bug Fixes

- update cache context and indexed values for Program valued documents ([7ce8142](https://github.com/dao-xyz/peerbit/commit/7ce81423d043370265001f3f3fadbbbeb2770baf))

## [9.11.5](https://github.com/dao-xyz/peerbit/compare/document-v9.11.4...document-v9.11.5) (2025-06-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.7 to 5.3.8
    - @peerbit/shared-log bumped from 11.2.7 to 11.2.8
    - @peerbit/document-interface bumped from ^2.2.4 to ^2.2.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.50 to 2.1.51

## [9.11.4](https://github.com/dao-xyz/peerbit/compare/document-v9.11.3...document-v9.11.4) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.6 to 5.3.7
    - @peerbit/shared-log bumped from 11.2.6 to 11.2.7
    - @peerbit/document-interface bumped from ^2.2.3 to ^2.2.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.49 to 2.1.50

## [9.11.3](https://github.com/dao-xyz/peerbit/compare/document-v9.11.2...document-v9.11.3) (2025-06-17)

### Documentation

- add comment ([0272111](https://github.com/dao-xyz/peerbit/commit/0272111af2879b7bcbc8d83df9e9b3140757d443))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.12 to 5.2.13
    - @peerbit/rpc bumped from 5.3.5 to 5.3.6
    - @peerbit/shared-log bumped from 11.2.5 to 11.2.6
    - @peerbit/indexer-sqlite3 bumped from ^1.2.21 to ^1.2.22
    - @peerbit/document-interface bumped from ^2.2.2 to ^2.2.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.48 to 2.1.49

## [9.11.2](https://github.com/dao-xyz/peerbit/compare/document-v9.11.1...document-v9.11.2) (2025-06-04)

### Bug Fixes

- rm logs ([1169e60](https://github.com/dao-xyz/peerbit/commit/1169e6007c1de6c72fd0ffe355886477741c3f5d))

## [9.11.1](https://github.com/dao-xyz/peerbit/compare/document-v9.11.0...document-v9.11.1) (2025-06-04)

### Bug Fixes

- onMissedResults handle case when no results have previously been fetched ([f511993](https://github.com/dao-xyz/peerbit/commit/f5119936b8fa9a9001563a2db6da07025f39562e))

## [9.11.0](https://github.com/dao-xyz/peerbit/compare/document-v9.10.1...document-v9.11.0) (2025-06-04)

### Features

- onMissiedResult callback for when retrieving missed results on joining remote peers ([f2d727c](https://github.com/dao-xyz/peerbit/commit/f2d727c48fda2bbf2d4fdc51faeb3cf037cb359d))

## [9.10.1](https://github.com/dao-xyz/peerbit/compare/document-v9.10.0...document-v9.10.1) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.11 to 5.2.12
    - @peerbit/rpc bumped from 5.3.4 to 5.3.5
    - @peerbit/shared-log bumped from 11.2.4 to 11.2.5
    - @peerbit/indexer-interface bumped from ^2.0.9 to ^2.0.10
    - @peerbit/indexer-simple bumped from ^1.1.14 to ^1.1.15
    - @peerbit/indexer-sqlite3 bumped from ^1.2.20 to ^1.2.21
    - @peerbit/document-interface bumped from ^2.2.1 to ^2.2.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.47 to 2.1.48

## [9.10.0](https://github.com/dao-xyz/peerbit/compare/document-v9.9.0...document-v9.10.0) (2025-06-04)

### Features

- iterate remote wait for joining peers, and merge the resulting iterators ([6186b7b](https://github.com/dao-xyz/peerbit/commit/6186b7b9e00da26f55ab2bddb96b497e0ae926fc))

### Bug Fixes

- add abort signal to iterator ([2bff3a8](https://github.com/dao-xyz/peerbit/commit/2bff3a8baa4b1e3cc0d36d9fc118b2bde78bef58))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.3.3 to 5.3.4
    - @peerbit/shared-log bumped from 11.2.3 to 11.2.4
    - @peerbit/indexer-sqlite3 bumped from ^1.2.19 to ^1.2.20
    - @peerbit/document-interface bumped from ^2.2.0 to ^2.2.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.46 to 2.1.47

## [9.9.0](https://github.com/dao-xyz/peerbit/compare/document-v9.8.1...document-v9.9.0) (2025-05-26)

### Features

- emit indexed types on changes events ([b1540c6](https://github.com/dao-xyz/peerbit/commit/b1540c6b3c6ca12b0d073583f663ee954b9ea316))

## [9.8.1](https://github.com/dao-xyz/peerbit/compare/document-v9.8.0...document-v9.8.1) (2025-05-26)

### Bug Fixes

- add export for WithIndexedContext ([9c1dc07](https://github.com/dao-xyz/peerbit/commit/9c1dc0742d0440c46b06e0fda7568c4a6a5ce98b))

## [9.8.0](https://github.com/dao-xyz/peerbit/compare/document-v9.7.0...document-v9.8.0) (2025-05-26)

### Features

- returned indexed representation on get and iterate when resolving reconstructed value as a meta property ([077dde4](https://github.com/dao-xyz/peerbit/commit/077dde42e39f80b0b380fc8c3915719a4db5d565))

## [9.7.0](https://github.com/dao-xyz/peerbit/compare/document-v9.6.4...document-v9.7.0) (2025-05-25)

### Features

- 'includeIndexed' property ([7ca5c48](https://github.com/dao-xyz/peerbit/commit/7ca5c48bc77022e498d8ed9f7a7f73aa17700e3e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^2.1.4 to ^2.2.0

## [9.6.4](https://github.com/dao-xyz/peerbit/compare/document-v9.6.3...document-v9.6.4) (2025-05-17)

### Bug Fixes

- allow use id annotation property for fields with any name ([a547831](https://github.com/dao-xyz/peerbit/commit/a5478317abb03fdd64faa711654e6b4147847499))

## [9.6.3](https://github.com/dao-xyz/peerbit/compare/document-v9.6.2...document-v9.6.3) (2025-05-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.2.2 to 11.2.3

## [9.6.2](https://github.com/dao-xyz/peerbit/compare/document-v9.6.1...document-v9.6.2) (2025-05-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.2.1 to 11.2.2

## [9.6.1](https://github.com/dao-xyz/peerbit/compare/document-v9.6.0...document-v9.6.1) (2025-05-13)

### Bug Fixes

- don't resolve when counting ([8d1952b](https://github.com/dao-xyz/peerbit/commit/8d1952b2263d590f0c1efd03e9153e4a41293106))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.2.0 to 11.2.1

## [9.6.0](https://github.com/dao-xyz/peerbit/compare/document-v9.5.6...document-v9.6.0) (2025-05-08)

### Features

- add keep property to allow filtering documents to keep without replicating. Passing value of 'self' will keep all entries created by self ([363580e](https://github.com/dao-xyz/peerbit/commit/363580e9dcb627eb47e9424bd52ff33116beb375))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.1.5 to 11.2.0

## [9.5.6](https://github.com/dao-xyz/peerbit/compare/document-v9.5.5...document-v9.5.6) (2025-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.1.4 to 11.1.5

## [9.5.5](https://github.com/dao-xyz/peerbit/compare/document-v9.5.4...document-v9.5.5) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.10 to 5.2.11
    - @peerbit/rpc bumped from 5.3.2 to 5.3.3
    - @peerbit/shared-log bumped from 11.1.3 to 11.1.4
    - @peerbit/document-interface bumped from ^2.1.3 to ^2.1.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.45 to 2.1.46

## [9.5.4](https://github.com/dao-xyz/peerbit/compare/document-v9.5.3...document-v9.5.4) (2025-04-30)

### Bug Fixes

- don't return PredictedSearchQuery if not replicating ([113a98e](https://github.com/dao-xyz/peerbit/commit/113a98e0c8dbe7961ea4edb12068b548517b92a4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.9 to 5.2.10
    - @peerbit/rpc bumped from 5.3.1 to 5.3.2
    - @peerbit/shared-log bumped from 11.1.2 to 11.1.3
    - @peerbit/document-interface bumped from ^2.1.2 to ^2.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.44 to 2.1.45

## [9.5.3](https://github.com/dao-xyz/peerbit/compare/document-v9.5.2...document-v9.5.3) (2025-04-28)

### Bug Fixes

- throw on unexpected type ([b3ef1a2](https://github.com/dao-xyz/peerbit/commit/b3ef1a237e64c4c0f12e0a390245e013005a27c2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.8 to 5.2.9
    - @peerbit/rpc bumped from 5.3.0 to 5.3.1
    - @peerbit/shared-log bumped from 11.1.1 to 11.1.2
    - @peerbit/document-interface bumped from ^2.1.1 to ^2.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.43 to 2.1.44

## [9.5.2](https://github.com/dao-xyz/peerbit/compare/document-v9.5.1...document-v9.5.2) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.1.0 to 11.1.1

## [9.5.1](https://github.com/dao-xyz/peerbit/compare/document-v9.5.0...document-v9.5.1) (2025-04-28)

### Bug Fixes

- esm imports ([f5a378c](https://github.com/dao-xyz/peerbit/commit/f5a378c96c3f99c35673ff0a0cc0234c9210dbe6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^2.1.0 to ^2.1.1

## [9.5.0](https://github.com/dao-xyz/peerbit/compare/document-v9.4.3...document-v9.5.0) (2025-04-28)

### Features

- add prefetch functionality for search ([e747d63](https://github.com/dao-xyz/peerbit/commit/e747d630f1908118fab53942c44af41d3eed8c1b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.7 to 5.2.8
    - @peerbit/rpc bumped from 5.2.9 to 5.3.0
    - @peerbit/shared-log bumped from 11.0.8 to 11.1.0
    - @peerbit/indexer-sqlite3 bumped from ^1.2.18 to ^1.2.19
    - @peerbit/document-interface bumped from ^2.0.28 to ^2.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.42 to 2.1.43

## [9.4.3](https://github.com/dao-xyz/peerbit/compare/document-v9.4.2...document-v9.4.3) (2025-04-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.0.7 to 11.0.8

## [9.4.2](https://github.com/dao-xyz/peerbit/compare/document-v9.4.1...document-v9.4.2) (2025-04-23)

### Bug Fixes

- don't allow iterate on SearchRequest with resolve === false ([327e5c9](https://github.com/dao-xyz/peerbit/commit/327e5c97c97c85f3abdad4ba3f4ea72f72288849))
- supported indexed items in the updateResults function change set ([ca1f7f3](https://github.com/dao-xyz/peerbit/commit/ca1f7f377820691278322c172e07706752e8b7b1))

## [9.4.1](https://github.com/dao-xyz/peerbit/compare/document-v9.4.0...document-v9.4.1) (2025-04-22)

### Documentation

- typo ([bf22247](https://github.com/dao-xyz/peerbit/commit/bf22247ab46a18a2bbcc9a4c450a98305c30a08a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 11.0.6 to 11.0.7

## [9.4.0](https://github.com/dao-xyz/peerbit/compare/document-v9.3.19...document-v9.4.0) (2025-04-21)

### Features

- add 'strategy' option for remote queries ([1e362c1](https://github.com/dao-xyz/peerbit/commit/1e362c17028ebd29a24a453d00f8929fa6901879))

## [9.3.19](https://github.com/dao-xyz/peerbit/compare/document-v9.3.18...document-v9.3.19) (2025-04-19)

### Bug Fixes

- add method for waiting for coverage ([d8e5bfb](https://github.com/dao-xyz/peerbit/commit/d8e5bfb9165c91433b323566971da970767b6ce5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.6 to 5.2.7
    - @peerbit/rpc bumped from 5.2.8 to 5.2.9
    - @peerbit/shared-log bumped from 11.0.5 to 11.0.6
    - @peerbit/indexer-interface bumped from ^2.0.8 to ^2.0.9
    - @peerbit/indexer-simple bumped from ^1.1.13 to ^1.1.14
    - @peerbit/indexer-sqlite3 bumped from ^1.2.17 to ^1.2.18
    - @peerbit/document-interface bumped from ^2.0.27 to ^2.0.28
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.41 to 2.1.42

## [9.3.18](https://github.com/dao-xyz/peerbit/compare/document-v9.3.17...document-v9.3.18) (2025-04-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.5 to 5.2.6
    - @peerbit/rpc bumped from 5.2.7 to 5.2.8
    - @peerbit/shared-log bumped from 11.0.4 to 11.0.5
    - @peerbit/document-interface bumped from ^2.0.26 to ^2.0.27
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.40 to 2.1.41

## [9.3.17](https://github.com/dao-xyz/peerbit/compare/document-v9.3.16...document-v9.3.17) (2025-04-14)

### Bug Fixes

- improve types for updateResults ([e280087](https://github.com/dao-xyz/peerbit/commit/e2800870d080dcce2fbfb4f9ccf87762e1dd57a4))

## [9.3.16](https://github.com/dao-xyz/peerbit/compare/document-v9.3.15...document-v9.3.16) (2025-04-14)

### Bug Fixes

- add method for merging changes into search result ([1c45a26](https://github.com/dao-xyz/peerbit/commit/1c45a2601a2860038fc1b3ae181e25f1aed03967))
- count approximate apply rounding ([bc7e865](https://github.com/dao-xyz/peerbit/commit/bc7e86500bc34e8e6f003cd150e7a36eb1f3bd27))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.4 to 5.2.5
    - @peerbit/rpc bumped from 5.2.6 to 5.2.7
    - @peerbit/shared-log bumped from 11.0.3 to 11.0.4
    - @peerbit/document-interface bumped from ^2.0.25 to ^2.0.26
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.39 to 2.1.40

## [9.3.15](https://github.com/dao-xyz/peerbit/compare/document-v9.3.14...document-v9.3.15) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.3 to 5.2.4
    - @peerbit/rpc bumped from 5.2.5 to 5.2.6
    - @peerbit/shared-log bumped from 11.0.2 to 11.0.3
    - @peerbit/document-interface bumped from ^2.0.24 to ^2.0.25
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.38 to 2.1.39

## [9.3.14](https://github.com/dao-xyz/peerbit/compare/document-v9.3.13...document-v9.3.14) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.2 to 5.2.3
    - @peerbit/rpc bumped from 5.2.4 to 5.2.5
    - @peerbit/shared-log bumped from 11.0.1 to 11.0.2
    - @peerbit/document-interface bumped from ^2.0.23 to ^2.0.24
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.37 to 2.1.38

## [9.3.13](https://github.com/dao-xyz/peerbit/compare/document-v9.3.12...document-v9.3.13) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.1 to 5.2.2
    - @peerbit/rpc bumped from 5.2.3 to 5.2.4
    - @peerbit/shared-log bumped from 11.0.0 to 11.0.1
    - @peerbit/indexer-interface bumped from ^2.0.7 to ^2.0.8
    - @peerbit/indexer-simple bumped from ^1.1.12 to ^1.1.13
    - @peerbit/indexer-sqlite3 bumped from ^1.2.16 to ^1.2.17
    - @peerbit/document-interface bumped from ^2.0.22 to ^2.0.23
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.36 to 2.1.37
    - @peerbit/time bumped from 2.0.8 to 2.1.0

## [9.3.12](https://github.com/dao-xyz/peerbit/compare/document-v9.3.11...document-v9.3.12) (2025-03-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.4.12 to 11.0.0

## [9.3.11](https://github.com/dao-xyz/peerbit/compare/document-v9.3.10...document-v9.3.11) (2025-03-30)

### Bug Fixes

- assign addresses to subprograms and store subprogram in block store if they are opened using a weak reference ([9930e60](https://github.com/dao-xyz/peerbit/commit/9930e60dd6f23bd2473088201dd8ff048521e658))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.0 to 5.2.1
    - @peerbit/rpc bumped from 5.2.2 to 5.2.3
    - @peerbit/shared-log bumped from 10.4.11 to 10.4.12
    - @peerbit/document-interface bumped from ^2.0.21 to ^2.0.22
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.35 to 2.1.36

## [9.3.10](https://github.com/dao-xyz/peerbit/compare/document-v9.3.9...document-v9.3.10) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.10 to 5.2.0
    - @peerbit/rpc bumped from 5.2.1 to 5.2.2
    - @peerbit/shared-log bumped from 10.4.10 to 10.4.11
    - @peerbit/document-interface bumped from ^2.0.20 to ^2.0.21
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.34 to 2.1.35

## [9.3.9](https://github.com/dao-xyz/peerbit/compare/document-v9.3.8...document-v9.3.9) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.9 to 5.1.10
    - @peerbit/rpc bumped from 5.2.0 to 5.2.1
    - @peerbit/shared-log bumped from 10.4.9 to 10.4.10
    - @peerbit/indexer-simple bumped from ^1.1.11 to ^1.1.12
    - @peerbit/indexer-sqlite3 bumped from ^1.2.15 to ^1.2.16
    - @peerbit/document-interface bumped from ^2.0.19 to ^2.0.20
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.33 to 2.1.34

## [9.3.8](https://github.com/dao-xyz/peerbit/compare/document-v9.3.7...document-v9.3.8) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.8 to 5.1.9
    - @peerbit/rpc bumped from 5.1.2 to 5.2.0
    - @peerbit/shared-log bumped from 10.4.8 to 10.4.9
    - @peerbit/document-interface bumped from ^2.0.18 to ^2.0.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.32 to 2.1.33

## [9.3.7](https://github.com/dao-xyz/peerbit/compare/document-v9.3.6...document-v9.3.7) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.1.1 to 5.1.2
    - @peerbit/shared-log bumped from 10.4.7 to 10.4.8

## [9.3.6](https://github.com/dao-xyz/peerbit/compare/document-v9.3.5...document-v9.3.6) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.1.0 to 5.1.1
    - @peerbit/shared-log bumped from 10.4.6 to 10.4.7

## [9.3.5](https://github.com/dao-xyz/peerbit/compare/document-v9.3.4...document-v9.3.5) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.42 to 5.1.0
    - @peerbit/shared-log bumped from 10.4.5 to 10.4.6

## [9.3.4](https://github.com/dao-xyz/peerbit/compare/document-v9.3.3...document-v9.3.4) (2025-03-22)

### Bug Fixes

- allow to count with query ([e182140](https://github.com/dao-xyz/peerbit/commit/e182140f7f74389fc3d952a28ebe85478f596b5d))

## [9.3.3](https://github.com/dao-xyz/peerbit/compare/document-v9.3.2...document-v9.3.3) (2025-03-22)

### Bug Fixes

- export ValueTypeFromRequest ([6335205](https://github.com/dao-xyz/peerbit/commit/633520592bf3c3ddde8e3896861ad47bbcbe0bf4))

## [9.3.2](https://github.com/dao-xyz/peerbit/compare/document-v9.3.1...document-v9.3.2) (2025-03-21)

### Bug Fixes

- allow next pointer to documents with other ids ([5cda03a](https://github.com/dao-xyz/peerbit/commit/5cda03a2fc7cff7e25a64e40530fcd1a5e449df4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.41 to 5.0.42
    - @peerbit/shared-log bumped from 10.4.4 to 10.4.5
    - @peerbit/indexer-sqlite3 bumped from ^1.2.14 to ^1.2.15
    - @peerbit/document-interface bumped from ^2.0.17 to ^2.0.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.31 to 2.1.32

## [9.3.1](https://github.com/dao-xyz/peerbit/compare/document-v9.3.0...document-v9.3.1) (2025-03-13)

### Bug Fixes

- use timestamps when changes are not ordered by casuality ([821030a](https://github.com/dao-xyz/peerbit/commit/821030a9912713371c0e253bfd37162dd3304db5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.7 to 5.1.8
    - @peerbit/rpc bumped from 5.0.40 to 5.0.41
    - @peerbit/shared-log bumped from 10.4.3 to 10.4.4
    - @peerbit/document-interface bumped from ^2.0.16 to ^2.0.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.30 to 2.1.31

## [9.3.0](https://github.com/dao-xyz/peerbit/compare/document-v9.2.2...document-v9.3.0) (2025-03-13)

### Features

- disable strictHistory checks by default ([fca6bff](https://github.com/dao-xyz/peerbit/commit/fca6bffbc98ce9eca8b07ef3c342f166c8c071d3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.6 to 5.1.7
    - @peerbit/rpc bumped from 5.0.39 to 5.0.40
    - @peerbit/shared-log bumped from 10.4.2 to 10.4.3
    - @peerbit/indexer-interface bumped from ^2.0.6 to ^2.0.7
    - @peerbit/indexer-simple bumped from ^1.1.10 to ^1.1.11
    - @peerbit/indexer-sqlite3 bumped from ^1.2.13 to ^1.2.14
    - @peerbit/document-interface bumped from ^2.0.15 to ^2.0.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.29 to 2.1.30

## [9.2.2](https://github.com/dao-xyz/peerbit/compare/document-v9.2.1...document-v9.2.2) (2025-03-10)

### Bug Fixes

- allow non-replicators to count documents ([5652381](https://github.com/dao-xyz/peerbit/commit/5652381b74509644f8ff30cd404eb4ce9955c2c3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.4.1 to 10.4.2

## [9.2.1](https://github.com/dao-xyz/peerbit/compare/document-v9.2.0...document-v9.2.1) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.38 to 5.0.39
    - @peerbit/shared-log bumped from 10.4.0 to 10.4.1
    - @peerbit/indexer-sqlite3 bumped from ^1.2.12 to ^1.2.13
    - @peerbit/document-interface bumped from ^2.0.14 to ^2.0.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.28 to 2.1.29

## [9.2.0](https://github.com/dao-xyz/peerbit/compare/document-v9.1.3...document-v9.2.0) (2025-03-10)

### Features

- add approximative document count method ([d9795af](https://github.com/dao-xyz/peerbit/commit/d9795af5c6a8cdafeef3a439e1da0d25f04508d7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.37 to 5.0.38
    - @peerbit/shared-log bumped from 10.3.23 to 10.4.0
    - @peerbit/indexer-simple bumped from ^1.1.9 to ^1.1.10
    - @peerbit/indexer-sqlite3 bumped from ^1.2.11 to ^1.2.12
    - @peerbit/document-interface bumped from ^2.0.13 to ^2.0.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.27 to 2.1.28

## [9.1.3](https://github.com/dao-xyz/peerbit/compare/document-v9.1.2...document-v9.1.3) (2025-03-09)

### Bug Fixes

- make Context to take same shape as IndexedContext ([5226a66](https://github.com/dao-xyz/peerbit/commit/5226a66c77c3f3e02804f4ba619dc2df7fae46b6))

### Documentation

- rm comment ([cb65b4c](https://github.com/dao-xyz/peerbit/commit/cb65b4cbd28f5ffbf451aa6395f47e72449e30b5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^2.0.12 to ^2.0.13

## [9.1.2](https://github.com/dao-xyz/peerbit/compare/document-v9.1.1...document-v9.1.2) (2025-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.22 to 10.3.23

## [9.1.1](https://github.com/dao-xyz/peerbit/compare/document-v9.1.0...document-v9.1.1) (2025-03-07)

### Bug Fixes

- export WithContext ([e9b2c20](https://github.com/dao-xyz/peerbit/commit/e9b2c20fffb00c9163d47593f8bcac236daba235))

## [9.1.0](https://github.com/dao-xyz/peerbit/compare/document-v9.0.26...document-v9.1.0) (2025-03-07)

### Features

- return context for search results ([f0d763d](https://github.com/dao-xyz/peerbit/commit/f0d763dcad9032fd74fa0dd751c8d27e46a0f656))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.36 to 5.0.37
    - @peerbit/shared-log bumped from 10.3.21 to 10.3.22
    - @peerbit/indexer-sqlite3 bumped from ^1.2.10 to ^1.2.11
    - @peerbit/document-interface bumped from ^2.0.11 to ^2.0.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.26 to 2.1.27

## [9.0.26](https://github.com/dao-xyz/peerbit/compare/document-v9.0.25...document-v9.0.26) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.35 to 5.0.36
    - @peerbit/shared-log bumped from 10.3.20 to 10.3.21
    - @peerbit/indexer-sqlite3 bumped from ^1.2.9 to ^1.2.10
    - @peerbit/document-interface bumped from ^2.0.10 to ^2.0.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.25 to 2.1.26

## [9.0.25](https://github.com/dao-xyz/peerbit/compare/document-v9.0.24...document-v9.0.25) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.34 to 5.0.35
    - @peerbit/shared-log bumped from 10.3.19 to 10.3.20
    - @peerbit/indexer-sqlite3 bumped from ^1.2.8 to ^1.2.9
    - @peerbit/document-interface bumped from ^2.0.9 to ^2.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.24 to 2.1.25

## [9.0.24](https://github.com/dao-xyz/peerbit/compare/document-v9.0.23...document-v9.0.24) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.5 to 5.1.6
    - @peerbit/rpc bumped from 5.0.33 to 5.0.34
    - @peerbit/shared-log bumped from 10.3.18 to 10.3.19
    - @peerbit/document-interface bumped from ^2.0.8 to ^2.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.23 to 2.1.24

## [9.0.23](https://github.com/dao-xyz/peerbit/compare/document-v9.0.22...document-v9.0.23) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.17 to 10.3.18

## [9.0.22](https://github.com/dao-xyz/peerbit/compare/document-v9.0.21...document-v9.0.22) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.32 to 5.0.33
    - @peerbit/shared-log bumped from 10.3.16 to 10.3.17
    - @peerbit/document-interface bumped from ^2.0.7 to ^2.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.22 to 2.1.23

## [9.0.21](https://github.com/dao-xyz/peerbit/compare/document-v9.0.20...document-v9.0.21) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.4 to 5.1.5
    - @peerbit/rpc bumped from 5.0.31 to 5.0.32
    - @peerbit/shared-log bumped from 10.3.15 to 10.3.16
    - @peerbit/document-interface bumped from ^2.0.6 to ^2.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.21 to 2.1.22

## [9.0.20](https://github.com/dao-xyz/peerbit/compare/document-v9.0.19...document-v9.0.20) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.30 to 5.0.31
    - @peerbit/shared-log bumped from 10.3.14 to 10.3.15
    - @peerbit/document-interface bumped from ^2.0.5 to ^2.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.20 to 2.1.21

## [9.0.19](https://github.com/dao-xyz/peerbit/compare/document-v9.0.18...document-v9.0.19) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.3 to 5.1.4
    - @peerbit/rpc bumped from 5.0.29 to 5.0.30
    - @peerbit/shared-log bumped from 10.3.13 to 10.3.14
    - @peerbit/indexer-interface bumped from ^2.0.5 to ^2.0.6
    - @peerbit/indexer-simple bumped from ^1.1.8 to ^1.1.9
    - @peerbit/indexer-sqlite3 bumped from ^1.2.7 to ^1.2.8
    - @peerbit/document-interface bumped from ^2.0.4 to ^2.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.19 to 2.1.20
    - @peerbit/time bumped from 2.0.7 to 2.0.8

## [9.0.18](https://github.com/dao-xyz/peerbit/compare/document-v9.0.17...document-v9.0.18) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.12 to 10.3.13

## [9.0.17](https://github.com/dao-xyz/peerbit/compare/document-v9.0.16...document-v9.0.17) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.11 to 10.3.12

## [9.0.16](https://github.com/dao-xyz/peerbit/compare/document-v9.0.15...document-v9.0.16) (2025-02-20)

### Bug Fixes

- prevent unecessary message publishing when there are no remote recipents ([e6e9b55](https://github.com/dao-xyz/peerbit/commit/e6e9b55304858f1955fecd1195527377dad0dad1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.2 to 5.1.3
    - @peerbit/rpc bumped from 5.0.28 to 5.0.29
    - @peerbit/shared-log bumped from 10.3.10 to 10.3.11
    - @peerbit/indexer-interface bumped from ^2.0.4 to ^2.0.5
    - @peerbit/indexer-simple bumped from ^1.1.7 to ^1.1.8
    - @peerbit/indexer-sqlite3 bumped from ^1.2.6 to ^1.2.7
    - @peerbit/document-interface bumped from ^2.0.3 to ^2.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.18 to 2.1.19

## [9.0.15](https://github.com/dao-xyz/peerbit/compare/document-v9.0.14...document-v9.0.15) (2025-02-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.9 to 10.3.10

## [9.0.14](https://github.com/dao-xyz/peerbit/compare/document-v9.0.13...document-v9.0.14) (2025-02-17)

### Bug Fixes

- don't reset resolverProgramCache in afterOpen ([961cb66](https://github.com/dao-xyz/peerbit/commit/961cb661b964172d38e6a6f4dc5ebb44b0af979c))

## [9.0.13](https://github.com/dao-xyz/peerbit/compare/document-v9.0.12...document-v9.0.13) (2025-02-17)

### Bug Fixes

- respect canOpen on re-opening programs on program restart ([a97d716](https://github.com/dao-xyz/peerbit/commit/a97d716d7cf7359f9cdbd5f8092b2791df6f1abe))

## [9.0.12](https://github.com/dao-xyz/peerbit/compare/document-v9.0.11...document-v9.0.12) (2025-02-17)

### Bug Fixes

- re-open indexed program values on restart ([17e5d15](https://github.com/dao-xyz/peerbit/commit/17e5d1574f2f12f0f89b084a6c7ee84d0a7d5b6a))

## [9.0.11](https://github.com/dao-xyz/peerbit/compare/document-v9.0.10...document-v9.0.11) (2025-02-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.8 to 10.3.9

## [9.0.10](https://github.com/dao-xyz/peerbit/compare/document-v9.0.9...document-v9.0.10) (2025-02-11)

### Bug Fixes

- allow del program values that where not openend on put ([e0eabcf](https://github.com/dao-xyz/peerbit/commit/e0eabcf8e205f7d96bb602fd358102bfa4dacf1d))

## [9.0.9](https://github.com/dao-xyz/peerbit/compare/document-v9.0.8...document-v9.0.9) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.1 to 5.1.2
    - @peerbit/rpc bumped from 5.0.27 to 5.0.28
    - @peerbit/shared-log bumped from 10.3.7 to 10.3.8
    - @peerbit/document-interface bumped from ^2.0.2 to ^2.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.17 to 2.1.18

## [9.0.8](https://github.com/dao-xyz/peerbit/compare/document-v9.0.7...document-v9.0.8) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.6 to 10.3.7

## [9.0.7](https://github.com/dao-xyz/peerbit/compare/document-v9.0.6...document-v9.0.7) (2025-02-07)

### Bug Fixes

- don't create resumable iterators if iterator is ending on first request ([e0d6483](https://github.com/dao-xyz/peerbit/commit/e0d6483fcc0efba72f0decbab932b3cfab14a057))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.5 to 10.3.6

## [9.0.6](https://github.com/dao-xyz/peerbit/compare/document-v9.0.5...document-v9.0.6) (2025-02-06)

### Bug Fixes

- correctly handle remote iterations when result size exceeds max message size ([115f7aa](https://github.com/dao-xyz/peerbit/commit/115f7aa9456b8a2682d7a5cd42948965c8ff4639))

## [9.0.5](https://github.com/dao-xyz/peerbit/compare/document-v9.0.4...document-v9.0.5) (2025-02-06)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.26 to 5.0.27
    - @peerbit/shared-log bumped from 10.3.4 to 10.3.5
    - @peerbit/indexer-sqlite3 bumped from ^1.2.5 to ^1.2.6
    - @peerbit/document-interface bumped from ^2.0.1 to ^2.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.16 to 2.1.17

## [9.0.4](https://github.com/dao-xyz/peerbit/compare/document-v9.0.3...document-v9.0.4) (2025-02-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.3 to 10.3.4

## [9.0.3](https://github.com/dao-xyz/peerbit/compare/document-v9.0.2...document-v9.0.3) (2025-02-01)

### Bug Fixes

- correctly merge overlapping segments ([6b5241d](https://github.com/dao-xyz/peerbit/commit/6b5241de467f57de5acd9573b9e9f103721eb3fe))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.3.2 to 10.3.3

## [9.0.2](https://github.com/dao-xyz/peerbit/compare/document-v9.0.1...document-v9.0.2) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.25 to 5.0.26
    - @peerbit/shared-log bumped from 10.3.1 to 10.3.2
    - @peerbit/indexer-sqlite3 bumped from ^1.2.4 to ^1.2.5
    - @peerbit/document-interface bumped from ^2.0.0 to ^2.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.15 to 2.1.16

## [9.0.1](https://github.com/dao-xyz/peerbit/compare/document-v9.0.0...document-v9.0.1) (2025-01-24)

### Bug Fixes

- don't use transformer when resolving indexed value on CollectNextRequest ([63e24d5](https://github.com/dao-xyz/peerbit/commit/63e24d546ff88f868df76c93e7e22c7ff4528d5e))

## [9.0.0](https://github.com/dao-xyz/peerbit/compare/document-v8.2.0...document-v9.0.0) (2025-01-23)

### ⚠ BREAKING CHANGES

- add support for querying indexed values

### Features

- add support for querying indexed values ([36fe71c](https://github.com/dao-xyz/peerbit/commit/36fe71c047869a74add052612eb641966409354f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.24 to 5.0.25
    - @peerbit/shared-log bumped from 10.3.0 to 10.3.1
    - @peerbit/indexer-interface bumped from ^2.0.3 to ^2.0.4
    - @peerbit/indexer-simple bumped from ^1.1.6 to ^1.1.7
    - @peerbit/indexer-sqlite3 bumped from ^1.2.3 to ^1.2.4
    - @peerbit/document-interface bumped from ^1.0.10 to ^2.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.14 to 2.1.15

## [8.2.0](https://github.com/dao-xyz/peerbit/compare/document-v8.1.2...document-v8.2.0) (2025-01-17)

### Features

- emitBlocksEagerly options, emit blocks to search result recipients before they request them ([f7fcb37](https://github.com/dao-xyz/peerbit/commit/f7fcb379e50a77e9690e2f98ba2aaa276ab08b69))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.0 to 5.1.1
    - @peerbit/rpc bumped from 5.0.23 to 5.0.24
    - @peerbit/shared-log bumped from 10.2.0 to 10.3.0
    - @peerbit/indexer-interface bumped from ^2.0.2 to ^2.0.3
    - @peerbit/indexer-simple bumped from ^1.1.5 to ^1.1.6
    - @peerbit/indexer-sqlite3 bumped from ^1.2.2 to ^1.2.3
    - @peerbit/document-interface bumped from ^1.0.9 to ^1.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.13 to 2.1.14

## [8.1.2](https://github.com/dao-xyz/peerbit/compare/document-v8.1.1...document-v8.1.2) (2025-01-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.1.0 to 10.2.0

## [8.1.1](https://github.com/dao-xyz/peerbit/compare/document-v8.1.0...document-v8.1.1) (2025-01-12)

### Bug Fixes

- add exports for CustomDocumentDomain ([43685b6](https://github.com/dao-xyz/peerbit/commit/43685b6f45a87c63ea4c2985387d9f9b72e9c701))

## [8.1.0](https://github.com/dao-xyz/peerbit/compare/document-v8.0.6...document-v8.1.0) (2025-01-12)

### Features

- add merge functionality for replication domains for documents ([6d2cda9](https://github.com/dao-xyz/peerbit/commit/6d2cda9af75bee473cfb1f203908124d2f9c318c))

### Bug Fixes

- correctly clear up iterator queues on iterator drop ([61cfb6d](https://github.com/dao-xyz/peerbit/commit/61cfb6dfb22733a6b5f5086156ef0dc93b9e4360))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.22 to 5.0.23
    - @peerbit/shared-log bumped from 10.0.6 to 10.1.0
    - @peerbit/indexer-sqlite3 bumped from ^1.2.1 to ^1.2.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.12 to 2.1.13

## [8.0.6](https://github.com/dao-xyz/peerbit/compare/document-v8.0.5...document-v8.0.6) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.21 to 5.0.22
    - @peerbit/shared-log bumped from 10.0.5 to 10.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.11 to 2.1.12

## [8.0.5](https://github.com/dao-xyz/peerbit/compare/document-v8.0.4...document-v8.0.5) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.0.4 to 10.0.5

## [8.0.4](https://github.com/dao-xyz/peerbit/compare/document-v8.0.3...document-v8.0.4) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.20 to 5.0.21
    - @peerbit/shared-log bumped from 10.0.3 to 10.0.4
    - @peerbit/indexer-interface bumped from ^2.0.1 to ^2.0.2
    - @peerbit/indexer-simple bumped from ^1.1.4 to ^1.1.5
    - @peerbit/indexer-sqlite3 bumped from ^1.2.0 to ^1.2.1
    - @peerbit/document-interface bumped from ^1.0.8 to ^1.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.10 to 2.1.11

## [8.0.3](https://github.com/dao-xyz/peerbit/compare/document-v8.0.2...document-v8.0.3) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.0.2 to 10.0.3

## [8.0.2](https://github.com/dao-xyz/peerbit/compare/document-v8.0.1...document-v8.0.2) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.0.1 to 10.0.2

## [8.0.1](https://github.com/dao-xyz/peerbit/compare/document-v8.0.0...document-v8.0.1) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 10.0.0 to 10.0.1

## [8.0.0](https://github.com/dao-xyz/peerbit/compare/document-v7.1.16...document-v8.0.0) (2024-12-28)

### ⚠ BREAKING CHANGES

- rateless-iblt-sync protocol

### Features

- rateless-iblt-sync protocol ([43c3c9c](https://github.com/dao-xyz/peerbit/commit/43c3c9c0c250a2bc8787ae8bb0f125637fec364b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.8 to 5.1.0
    - @peerbit/rpc bumped from 5.0.19 to 5.0.20
    - @peerbit/shared-log bumped from 9.2.13 to 10.0.0
    - @peerbit/indexer-simple bumped from ^1.1.3 to ^1.1.4
    - @peerbit/indexer-sqlite3 bumped from ^1.1.4 to ^1.2.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.9 to 2.1.10

## [7.1.16](https://github.com/dao-xyz/peerbit/compare/document-v7.1.15...document-v7.1.16) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.18 to 5.0.19
    - @peerbit/shared-log bumped from 9.2.12 to 9.2.13
    - @peerbit/indexer-interface bumped from ^2.0.0 to ^2.0.1
    - @peerbit/indexer-simple bumped from ^1.1.2 to ^1.1.3
    - @peerbit/indexer-sqlite3 bumped from ^1.1.3 to ^1.1.4
    - @peerbit/document-interface bumped from ^1.0.7 to ^1.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.8 to 2.1.9

## [7.1.15](https://github.com/dao-xyz/peerbit/compare/document-v7.1.14...document-v7.1.15) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.17 to 5.0.18
    - @peerbit/shared-log bumped from 9.2.11 to 9.2.12
    - @peerbit/indexer-interface bumped from ^1.1.1 to ^2.0.0
    - @peerbit/indexer-simple bumped from ^1.1.1 to ^1.1.2
    - @peerbit/indexer-sqlite3 bumped from ^1.1.2 to ^1.1.3
    - @peerbit/document-interface bumped from ^1.0.6 to ^1.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.7 to 2.1.8

## [7.1.14](https://github.com/dao-xyz/peerbit/compare/document-v7.1.13...document-v7.1.14) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.7 to 5.0.8
    - @peerbit/rpc bumped from 5.0.16 to 5.0.17
    - @peerbit/shared-log bumped from 9.2.10 to 9.2.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.6 to 2.1.7

## [7.1.13](https://github.com/dao-xyz/peerbit/compare/document-v7.1.12...document-v7.1.13) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.15 to 5.0.16
    - @peerbit/shared-log bumped from 9.2.9 to 9.2.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.5 to 2.1.6

## [7.1.12](https://github.com/dao-xyz/peerbit/compare/document-v7.1.11...document-v7.1.12) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.6 to 5.0.7
    - @peerbit/rpc bumped from 5.0.14 to 5.0.15
    - @peerbit/shared-log bumped from 9.2.8 to 9.2.9
    - @peerbit/indexer-sqlite3 bumped from ^1.1.1 to ^1.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.4 to 2.1.5

## [7.1.11](https://github.com/dao-xyz/peerbit/compare/document-v7.1.10...document-v7.1.11) (2024-10-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.5 to 5.0.6
    - @peerbit/rpc bumped from 5.0.13 to 5.0.14
    - @peerbit/shared-log bumped from 9.2.7 to 9.2.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.3 to 2.1.4

## [7.1.10](https://github.com/dao-xyz/peerbit/compare/document-v7.1.9...document-v7.1.10) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.4 to 5.0.5
    - @peerbit/rpc bumped from 5.0.12 to 5.0.13
    - @peerbit/shared-log bumped from 9.2.6 to 9.2.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.2 to 2.1.3

## [7.1.9](https://github.com/dao-xyz/peerbit/compare/document-v7.1.8...document-v7.1.9) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.2.5 to 9.2.6

## [7.1.8](https://github.com/dao-xyz/peerbit/compare/document-v7.1.7...document-v7.1.8) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.11 to 5.0.12
    - @peerbit/shared-log bumped from 9.2.4 to 9.2.5
    - @peerbit/indexer-interface bumped from ^1.1.0 to ^1.1.1
    - @peerbit/indexer-simple bumped from ^1.1.0 to ^1.1.1
    - @peerbit/indexer-sqlite3 bumped from ^1.1.0 to ^1.1.1
    - @peerbit/document-interface bumped from ^1.0.5 to ^1.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.1 to 2.1.2

## [7.1.7](https://github.com/dao-xyz/peerbit/compare/document-v7.1.6...document-v7.1.7) (2024-10-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.2.3 to 9.2.4

## [7.1.6](https://github.com/dao-xyz/peerbit/compare/document-v7.1.5...document-v7.1.6) (2024-10-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.3 to 5.0.4
    - @peerbit/rpc bumped from 5.0.10 to 5.0.11
    - @peerbit/shared-log bumped from 9.2.2 to 9.2.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.0 to 2.1.1

## [7.1.5](https://github.com/dao-xyz/peerbit/compare/document-v7.1.4...document-v7.1.5) (2024-10-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.2.1 to 9.2.2

## [7.1.4](https://github.com/dao-xyz/peerbit/compare/document-v7.1.3...document-v7.1.4) (2024-10-11)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.2.0 to 9.2.1

## [7.1.3](https://github.com/dao-xyz/peerbit/compare/document-v7.1.2...document-v7.1.3) (2024-10-11)

### Bug Fixes

- update for new iterator types ([c4f93a1](https://github.com/dao-xyz/peerbit/commit/c4f93a16a6456af8320995b189ae2f161d413814))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.2 to 5.0.3
    - @peerbit/rpc bumped from 5.0.9 to 5.0.10
    - @peerbit/shared-log bumped from 9.1.2 to 9.2.0
    - @peerbit/indexer-interface bumped from ^1.0.3 to ^1.1.0
    - @peerbit/indexer-simple bumped from ^1.0.4 to ^1.1.0
    - @peerbit/indexer-sqlite3 bumped from ^1.0.7 to ^1.1.0
    - @peerbit/document-interface bumped from ^1.0.4 to ^1.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.43 to 2.1.0

## [7.1.2](https://github.com/dao-xyz/peerbit/compare/document-v7.1.1...document-v7.1.2) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.8 to 5.0.9
    - @peerbit/shared-log bumped from 9.1.1 to 9.1.2
    - @peerbit/indexer-sqlite3 bumped from ^1.0.6 to ^1.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.42 to 2.0.43

## [7.1.1](https://github.com/dao-xyz/peerbit/compare/document-v7.1.0...document-v7.1.1) (2024-09-01)

### Bug Fixes

- add eager option for searching remote ([57b8640](https://github.com/dao-xyz/peerbit/commit/57b8640ee53a25d81695f7175ca6747aa9dfe58a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.1 to 5.0.2
    - @peerbit/rpc bumped from 5.0.7 to 5.0.8
    - @peerbit/shared-log bumped from 9.1.0 to 9.1.1
    - @peerbit/indexer-interface bumped from ^1.0.2 to ^1.0.3
    - @peerbit/indexer-simple bumped from ^1.0.3 to ^1.0.4
    - @peerbit/indexer-sqlite3 bumped from ^1.0.5 to ^1.0.6
    - @peerbit/document-interface bumped from ^1.0.3 to ^1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.41 to 2.0.42

## [7.1.0](https://github.com/dao-xyz/peerbit/compare/document-v7.0.14...document-v7.1.0) (2024-08-25)

### Features

- allow for custom replication domain ([4884381](https://github.com/dao-xyz/peerbit/commit/4884381357f953db263ade815d3d78f09ec16e2f))

### Bug Fixes

- simplify join + replicate behaviour ([93e02af](https://github.com/dao-xyz/peerbit/commit/93e02afd4c1560e46e07747a56274f70d7ce3749))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.0.10 to 9.1.0

## [7.0.14](https://github.com/dao-xyz/peerbit/compare/document-v7.0.13...document-v7.0.14) (2024-08-15)

### Bug Fixes

- don't perform remote queries on canAppend unless immutable ([e1db01f](https://github.com/dao-xyz/peerbit/commit/e1db01f262bc6dc3c388c3e55a4497a5c86dac98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.0.9 to 9.0.10

## [7.0.13](https://github.com/dao-xyz/peerbit/compare/document-v7.0.12...document-v7.0.13) (2024-08-13)

### Bug Fixes

- make indexed context to have size property but broadcasted type not ([d66695a](https://github.com/dao-xyz/peerbit/commit/d66695a8f217810692400b90cdca68410c26702b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/document-interface bumped from ^1.0.2 to ^1.0.3

## [7.0.12](https://github.com/dao-xyz/peerbit/compare/document-v7.0.11...document-v7.0.12) (2024-08-12)

### Bug Fixes

- reload after delete handle tombstones correctly ([f8100bf](https://github.com/dao-xyz/peerbit/commit/f8100bfae0d20b595b461295034eca6f1ed3328b))

## [7.0.11](https://github.com/dao-xyz/peerbit/compare/document-v7.0.10...document-v7.0.11) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.6 to 5.0.7
    - @peerbit/shared-log bumped from 9.0.8 to 9.0.9
    - @peerbit/indexer-interface bumped from ^1.0.1 to ^1.0.2
    - @peerbit/indexer-simple bumped from ^1.0.2 to ^1.0.3
    - @peerbit/indexer-sqlite3 bumped from ^1.0.4 to ^1.0.5
    - @peerbit/document-interface bumped from ^1.0.1 to ^1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.40 to 2.0.41

## [7.0.10](https://github.com/dao-xyz/peerbit/compare/document-v7.0.9...document-v7.0.10) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.5 to 5.0.6
    - @peerbit/shared-log bumped from 9.0.7 to 9.0.8
    - @peerbit/indexer-interface bumped from ^1.0.0 to ^1.0.1
    - @peerbit/indexer-simple bumped from ^1.0.1 to ^1.0.2
    - @peerbit/indexer-sqlite3 bumped from ^1.0.3 to ^1.0.4
    - @peerbit/document-interface bumped from ^1.0.0 to ^1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.39 to 2.0.40

## [7.0.9](https://github.com/dao-xyz/peerbit/compare/document-v7.0.8...document-v7.0.9) (2024-08-12)

### Bug Fixes

- add compatibility with v6 ([2360045](https://github.com/dao-xyz/peerbit/commit/23600457e8765f173773dcffff9a8e2ca90b18e1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.0.6 to 9.0.7

## [7.0.8](https://github.com/dao-xyz/peerbit/compare/document-v7.0.7...document-v7.0.8) (2024-08-11)

### Bug Fixes

- support for previous document put operation ([c39e47c](https://github.com/dao-xyz/peerbit/commit/c39e47cdb6af31a97eb5cc130f3b8cc71423380b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.4 to 5.0.5
    - @peerbit/shared-log bumped from 9.0.5 to 9.0.6
    - @peerbit/indexer-simple bumped from ^1.0.0 to ^1.0.1
    - @peerbit/indexer-sqlite3 bumped from ^1.0.2 to ^1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.38 to 2.0.39

## [7.0.7](https://github.com/dao-xyz/peerbit/compare/document-v7.0.6...document-v7.0.7) (2024-07-31)

### Bug Fixes

- update naming of the wrapped indexed class ([ebe34a7](https://github.com/dao-xyz/peerbit/commit/ebe34a735a4d91aff9d94f2742cfc839c8f74830))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.3 to 5.0.4
    - @peerbit/shared-log bumped from 9.0.4 to 9.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.37 to 2.0.38

## [7.0.6](https://github.com/dao-xyz/peerbit/compare/document-v7.0.5...document-v7.0.6) (2024-07-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 9.0.3 to 9.0.4

## [7.0.5](https://github.com/dao-xyz/peerbit/compare/document-v7.0.4...document-v7.0.5) (2024-07-28)

### Bug Fixes

- custom Error for doing operations when closed ([bf3e3ed](https://github.com/dao-xyz/peerbit/commit/bf3e3ed6059ccbbcaf21b818f6dab3571c76e67c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.0 to 5.0.1
    - @peerbit/rpc bumped from 5.0.2 to 5.0.3
    - @peerbit/shared-log bumped from 9.0.2 to 9.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.36 to 2.0.37

## [7.0.4](https://github.com/dao-xyz/peerbit/compare/document-v7.0.3...document-v7.0.4) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.1 to 5.0.2
    - @peerbit/shared-log bumped from 9.0.1 to 9.0.2
    - @peerbit/indexer-sqlite3 bumped from ^1.0.1 to ^1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.35 to 2.0.36

## [7.0.3](https://github.com/dao-xyz/peerbit/compare/document-v7.0.2...document-v7.0.3) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.0 to 5.0.1
    - @peerbit/shared-log bumped from 9.0.0 to 9.0.1
    - @peerbit/indexer-sqlite3 bumped from ^1.0.0 to ^1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.34 to 2.0.35

## [7.0.2](https://github.com/dao-xyz/peerbit/compare/document-v7.0.1...document-v7.0.2) (2024-07-21)

### Bug Fixes

- export ResultsIterator ([64d9a92](https://github.com/dao-xyz/peerbit/commit/64d9a924c93c2014edfecbaf0079907462b5398a))

## [7.0.1](https://github.com/dao-xyz/peerbit/compare/document-v7.0.0...document-v7.0.1) (2024-07-20)

### Bug Fixes

- re-export indexer interface ([281c123](https://github.com/dao-xyz/peerbit/commit/281c1232afc61e8e5b74bc8b11acd66474cbe0ea))

## [7.0.0](https://github.com/dao-xyz/peerbit/compare/document-v6.0.7...document-v7.0.0) (2024-07-20)

### ⚠ BREAKING CHANGES

- support for indexer
- search index abstraction

### Features

- add transformer logic ([10fedd0](https://github.com/dao-xyz/peerbit/commit/10fedd069b71dc0c5055907134c422cfb4d8e9a3))
- search index abstraction ([ecc71e7](https://github.com/dao-xyz/peerbit/commit/ecc71e700289f8d0598402c7c22565863264fb9a))

### Bug Fixes

- checkJs false to be able to run benchmarks ([17b956b](https://github.com/dao-xyz/peerbit/commit/17b956b1c94be8a553ecd5f8746ecec3921c0abd))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- fmt eqeqeq ([c0aec9c](https://github.com/dao-xyz/peerbit/commit/c0aec9cec6075721cab5a0dea5b34ba4d69e53c2))
- handle max batch size ([1faba43](https://github.com/dao-xyz/peerbit/commit/1faba43e22ffcb886d4485f74d6d437baa859312))
- make the search results be broadcasted with contexts ([f920d60](https://github.com/dao-xyz/peerbit/commit/f920d60e46bcc3ad2c2c58b890c2f08509003041))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- support for indexer ([8fbf266](https://github.com/dao-xyz/peerbit/commit/8fbf26684139f4c9e4522dde3abccbadf7d2e827))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))

### Documentation

- bench settings ([6708d9c](https://github.com/dao-xyz/peerbit/commit/6708d9c3816b165f0f81da197208c1dca50b91cd))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.7 to 5.0.0
    - @peerbit/rpc bumped from 4.0.7 to 5.0.0
    - @peerbit/shared-log bumped from 8.0.7 to 9.0.0
    - @peerbit/indexer-interface bumped from ^0.0.1 to ^1.0.0
    - @peerbit/indexer-simple bumped from ^0.0.1 to ^1.0.0
    - @peerbit/indexer-sqlite3 bumped from ^0.0.1 to ^1.0.0
    - @peerbit/document-interface bumped from ^6.0.7 to ^1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.33 to 2.0.34
    - @peerbit/time bumped from 2.0.6 to 2.0.7

## [6.0.6](https://github.com/dao-xyz/peerbit/compare/document-v6.0.5...document-v6.0.6) (2024-02-10)

### Bug Fixes

- iterator fetching many elements at once ([76e257d](https://github.com/dao-xyz/peerbit/commit/76e257d71f471a93ee9571aba60f7b7aaeff422f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.5 to 4.0.6
    - @peerbit/rpc bumped from 4.0.5 to 4.0.6
    - @peerbit/shared-log bumped from 8.0.5 to 8.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.31 to 2.0.32

## [6.0.2](https://github.com/dao-xyz/peerbit/compare/document-v6.0.1...document-v6.0.2) (2024-02-02)

### Bug Fixes

- handle query results correctly when block store has lost entre ([56021cf](https://github.com/dao-xyz/peerbit/commit/56021cf7f5f455aeceb00a5e0da6edefa5c85380))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.1 to 4.0.2
    - @peerbit/rpc bumped from 4.0.1 to 4.0.2
    - @peerbit/shared-log bumped from 8.0.1 to 8.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.27 to 2.0.28

## [6.0.0](https://github.com/dao-xyz/peerbit/compare/document-v5.0.8...document-v6.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- discrete message prioritization protocol

### Features

- discrete message prioritization protocol ([33af845](https://github.com/dao-xyz/peerbit/commit/33af8455ddf918e04a3832b50e27e51700994a76))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.20 to 4.0.0
    - @peerbit/rpc bumped from 3.0.25 to 4.0.0
    - @peerbit/shared-log bumped from 7.0.11 to 8.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.25 to 2.0.26

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/document-v5.0.7...document-v5.0.8) (2024-01-30)

### Bug Fixes

- fallback to shared-log default minRoleAge ([039976a](https://github.com/dao-xyz/peerbit/commit/039976af5993e25379d7540cef9e70182dd34e4c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 3.0.24 to 3.0.25
    - @peerbit/shared-log bumped from 7.0.10 to 7.0.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.24 to 2.0.25

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/document-v5.0.1...document-v5.0.2) (2024-01-25)

### Bug Fixes

- make sure old documents can not be re-joined after deletion ([6d9d34a](https://github.com/dao-xyz/peerbit/commit/6d9d34abc7f70da966e1b103a4d39e6d9bc15793))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 7.0.4 to 7.0.5

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/document-v4.1.9...document-v5.0.0) (2024-01-23)

### ⚠ BREAKING CHANGES

- persist manually synced entries

### Bug Fixes

- persist manually synced entries ([12d52cd](https://github.com/dao-xyz/peerbit/commit/12d52cdb0a28da524d55a3c7342848a502bf8e19))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.15 to 3.0.16
    - @peerbit/rpc bumped from 3.0.18 to 3.0.19
    - @peerbit/shared-log bumped from 7.0.2 to 7.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.18 to 2.0.19

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/document-v4.1.3...document-v4.1.4) (2024-01-18)

### Bug Fixes

- allow documents of at most 5mb size ([d1d48c9](https://github.com/dao-xyz/peerbit/commit/d1d48c95858428a766315df4241c97f6b458682a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.11 to 3.0.12
    - @peerbit/rpc bumped from 3.0.13 to 3.0.14
    - @peerbit/shared-log bumped from 6.0.0 to 6.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.13 to 2.0.14

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/document-v4.1.2...document-v4.1.3) (2024-01-17)

### Bug Fixes

- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.10 to 3.0.11
    - @peerbit/rpc bumped from 3.0.12 to 3.0.13
    - @peerbit/shared-log bumped from 5.0.1 to 6.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.12 to 2.0.13
    - @peerbit/time bumped from 2.0.4 to 2.0.5

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/document-v4.0.13...document-v4.1.0) (2024-01-12)

### Features

- add option for targeting observers when appending ([0b994e7](https://github.com/dao-xyz/peerbit/commit/0b994e74094ad73b1e544915672e8cf469aca926))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 4.0.12 to 4.1.0

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/document-v4.0.10...document-v4.0.11) (2024-01-12)

### Bug Fixes

- abort requests when closing ([ab7e73b](https://github.com/dao-xyz/peerbit/commit/ab7e73b681ac7aa9d98a571547ec4adf884d1cbb))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.7 to 3.0.8
    - @peerbit/rpc bumped from 3.0.9 to 3.0.10
    - @peerbit/shared-log bumped from 4.0.9 to 4.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.9 to 2.0.10
    - @peerbit/time bumped from 2.0.1 to 2.0.2

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/document-v4.0.9...document-v4.0.10) (2024-01-10)

### Bug Fixes

- rm unused import ([1dc3433](https://github.com/dao-xyz/peerbit/commit/1dc34333cf0441b5178031d5f982096642d2e5a7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.6 to 3.0.7
    - @peerbit/rpc bumped from 3.0.8 to 3.0.9
    - @peerbit/shared-log bumped from 4.0.8 to 4.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.8 to 2.0.9

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/document-v4.0.7...document-v4.0.8) (2024-01-08)

### Bug Fixes

- add delivery modes ([c1e7b87](https://github.com/dao-xyz/peerbit/commit/c1e7b87c6356cdaca4d48a12dcd7ce2be36a8de5))
- prevent sync for sort tests ([13e08c0](https://github.com/dao-xyz/peerbit/commit/13e08c04031fca91ea16e701455f237f7d5fa638))
- set delivery modes for query responses ([345af94](https://github.com/dao-xyz/peerbit/commit/345af941ae5c2bda649be78f6fd8b629c87ac0eb))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.5 to 3.0.6
    - @peerbit/rpc bumped from 3.0.6 to 3.0.7
    - @peerbit/shared-log bumped from 4.0.6 to 4.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.6 to 2.0.7
    - @peerbit/time bumped from 2.0.0 to 2.0.1

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/document-v4.0.6...document-v4.0.7) (2024-01-03)

### Bug Fixes

- use correct waitFor ([27390c2](https://github.com/dao-xyz/peerbit/commit/27390c2f5c3b85e3da6b0ddac01218c344f53101))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.4 to 3.0.5
    - @peerbit/rpc bumped from 3.0.5 to 3.0.6
    - @peerbit/shared-log bumped from 4.0.5 to 4.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.5 to 2.0.6

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/document-v4.0.2...document-v4.0.3) (2024-01-01)

### Bug Fixes

- export RoleOptions ([e741b0a](https://github.com/dao-xyz/peerbit/commit/e741b0aab98c31708aa917dd2c339cf0d7728496))

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/document-v3.2.0...document-v4.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- adaptive replications settings based on memory constraints
- modularize keychain
- dynamic sharding and block scopes
- lazy stream routing protocol
- File storage abstraction

### Features

- adaptive replications settings based on memory constraints ([07ced3e](https://github.com/dao-xyz/peerbit/commit/07ced3e2ec1d83f0fcf0f751b231e3cde241f71f))
- add connection pruner in pubsub ([8b4c095](https://github.com/dao-xyz/peerbit/commit/8b4c095b6073ebb454be3370420d372ab77dcaf9))
- dynamic sharding and block scopes ([97ad692](https://github.com/dao-xyz/peerbit/commit/97ad692d671bffad34b03239c79ae14b0f5f3153))
- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- improve update role tests ([7fe0fef](https://github.com/dao-xyz/peerbit/commit/7fe0fef1380072e916c6b0fbdc60091a9fdfe09b))
- replicator factor 1 ([bb61810](https://github.com/dao-xyz/peerbit/commit/bb6181033f8930dea9a9858c03e0414b5f695646))
- rm unused imports ([89837fe](https://github.com/dao-xyz/peerbit/commit/89837fe869ad14e322c74389cdd6a35f4622c4c7))
- set replication factor ([e7ac7c4](https://github.com/dao-xyz/peerbit/commit/e7ac7c43ed13605dacdc1e7523d9082f222172f6))
- test add delay ([250cbb2](https://github.com/dao-xyz/peerbit/commit/250cbb2d77e11000f08c6dd8ca6463651c2d5805))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- update test ([be01253](https://github.com/dao-xyz/peerbit/commit/be012534ff9a25ac6c67c6e743363f9e6f1868d1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.2 to 3.0.0
    - @peerbit/rpc bumped from 2.1.17 to 3.0.0
    - @peerbit/shared-log bumped from 3.1.10 to 4.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.33 to 2.0.0
    - @peerbit/time bumped from 1.0.4 to 2.0.0

## [3.2.0](https://github.com/dao-xyz/peerbit/compare/document-v3.1.11...document-v3.2.0) (2023-09-27)

### Features

- search array fields ([af22011](https://github.com/dao-xyz/peerbit/commit/af22011d8ef0c994dd6d756802545d68b4fce228))

## [3.1.11](https://github.com/dao-xyz/peerbit/compare/document-v3.1.10...document-v3.1.11) (2023-09-24)

### Bug Fixes

- re-use existing when opening a program as document ([d99a85a](https://github.com/dao-xyz/peerbit/commit/d99a85aa29a9630b8ccf6afa68be3bd2f44362b2))

## [3.1.9](https://github.com/dao-xyz/peerbit/compare/document-v3.1.8...document-v3.1.9) (2023-09-24)

### Bug Fixes

- can-open program that was opened as a subprogram ([5e73a20](https://github.com/dao-xyz/peerbit/commit/5e73a2021029506dbca2452ff2080e773c07cc2f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.0 to 2.4.1
    - @peerbit/rpc bumped from 2.1.15 to 2.1.16
    - @peerbit/shared-log bumped from 3.1.8 to 3.1.9
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.31 to 1.0.32

## [3.1.8](https://github.com/dao-xyz/peerbit/compare/document-v3.1.7...document-v3.1.8) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.2 to 2.4.0
    - @peerbit/rpc bumped from 2.1.14 to 2.1.15
    - @peerbit/shared-log bumped from 3.1.7 to 3.1.8
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.30 to 1.0.31

## [3.1.7](https://github.com/dao-xyz/peerbit/compare/document-v3.1.6...document-v3.1.7) (2023-09-15)

### Bug Fixes

- remove unnecessary new DocumentIndex() calls ([b8489d7](https://github.com/dao-xyz/peerbit/commit/b8489d78b1555d73a03ee2f72e31af595a188599))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.13 to 2.1.14
    - @peerbit/shared-log bumped from 3.1.6 to 3.1.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.29 to 1.0.30

## [3.1.3](https://github.com/dao-xyz/peerbit/compare/document-v3.1.2...document-v3.1.3) (2023-09-07)

### Bug Fixes

- alway try to decode payload on canAppend ([a93cff1](https://github.com/dao-xyz/peerbit/commit/a93cff15a932cac34c813cb2b82f92835cdce156))
- improve error message on unknown operation ([33cad4f](https://github.com/dao-xyz/peerbit/commit/33cad4f8c576b11bfd3b509e68b418ce00787c57))
- improve recover test ([c4ae9d0](https://github.com/dao-xyz/peerbit/commit/c4ae9d0552eb0693e7402f39e262cb9eea5c37e8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 2.1.9 to 2.1.10
    - @peerbit/shared-log bumped from 3.1.2 to 3.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.25 to 1.0.26

## [3.1.1](https://github.com/dao-xyz/peerbit/compare/document-v3.1.0...document-v3.1.1) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.0 to 2.3.1
    - @peerbit/rpc bumped from 2.1.8 to 2.1.9
    - @peerbit/shared-log bumped from 3.1.0 to 3.1.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.24 to 1.0.25

## [3.1.0](https://github.com/dao-xyz/peerbit/compare/document-v3.0.8...document-v3.1.0) (2023-09-06)

### Features

- support recovery of heads ([968b780](https://github.com/dao-xyz/peerbit/commit/968b780f315454f8e18d81f37f3e8a5c885b272d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.5 to 2.3.0
    - @peerbit/rpc bumped from 2.1.7 to 2.1.8
    - @peerbit/shared-log bumped from 3.0.7 to 3.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.23 to 1.0.24

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/document-v3.0.4...document-v3.0.5) (2023-09-02)

### Bug Fixes

- add helper methods for updating role ([96333d3](https://github.com/dao-xyz/peerbit/commit/96333d3761c5ff65d5604f47cc47c45c4ca1755a))
- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.2 to 2.2.3
    - @peerbit/rpc bumped from 2.1.3 to 2.1.4
    - @peerbit/shared-log bumped from 3.0.3 to 3.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.19 to 1.0.20
    - @peerbit/time bumped from 1.0.2 to 1.0.3

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/document-v3.0.0...document-v3.0.1) (2023-08-06)

### Bug Fixes

- export CanPerform type ([9164133](https://github.com/dao-xyz/peerbit/commit/916413388401f3d700bdc48f75acc1429ec4475d))

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/document-v2.0.1...document-v3.0.0) (2023-08-06)

### ⚠ BREAKING CHANGES

- canPerform callback that allows peers to filter allowed operations
- hash replication topics
- support canSearch and canRead filters for Documents
- replication degree on commit level

### Features

- canPerform callback that allows peers to filter allowed operations ([923908d](https://github.com/dao-xyz/peerbit/commit/923908d22d2c1aeceba62cb598deab6c417ba669))
- hash replication topics ([d941759](https://github.com/dao-xyz/peerbit/commit/d9417592303f2cc1f3dfdc9085565dcd32de301c))
- replication degree on commit level ([cba04ef](https://github.com/dao-xyz/peerbit/commit/cba04efe955b67df73256b23ecb5a13ba6b76ee5))
- support canSearch and canRead filters for Documents ([573688d](https://github.com/dao-xyz/peerbit/commit/573688d51b9b8566e58b3c40d6b7854a515cb665))
- support for canReplicate filter ([432e6a5](https://github.com/dao-xyz/peerbit/commit/432e6a55b88eac5dd2d036338bf2e51cef2670f3))

### Bug Fixes

- add test for gc when changing role ([203f678](https://github.com/dao-xyz/peerbit/commit/203f6786dfa950cbe25cd40070f2a1c4faa5d314))
- add test for setting replicas ([341f4da](https://github.com/dao-xyz/peerbit/commit/341f4da7615283b4f2d1d784f6fbe7e9a3bcd149))
- reject close iteration requests can only be done owners ([8386d3d](https://github.com/dao-xyz/peerbit/commit/8386d3de7d6f3e8c5c3f720c954f5b4f86237b70))
- rename replication types ([42ade4f](https://github.com/dao-xyz/peerbit/commit/42ade4fe45a5139c72019de8b982589a83731954))
- verify remote signatures by default ([ce96816](https://github.com/dao-xyz/peerbit/commit/ce968166d9d1b168cc5087052427ba9de33b4d2a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.1.0 to 2.2.0
    - @peerbit/rpc bumped from 2.0.1 to 2.1.0
    - @peerbit/shared-log bumped from 2.0.1 to 3.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.15 to 1.0.16

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/document-v2.0.0...document-v2.0.1) (2023-07-28)

### Bug Fixes

- typo ([9e9f8dc](https://github.com/dao-xyz/peerbit/commit/9e9f8dc520d20363e8230f5630c98b5752fec56d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.0.0 to 2.1.0
    - @peerbit/rpc bumped from 2.0.0 to 2.0.1
    - @peerbit/shared-log bumped from 2.0.0 to 2.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.14 to 1.0.15

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/document-v1.1.9...document-v2.0.0) (2023-07-18)

### ⚠ BREAKING CHANGES

- remove ComposableProgram type

### Features

- remove ComposableProgram type ([4ccf6c2](https://github.com/dao-xyz/peerbit/commit/4ccf6c2ce07d7edfe1608e9bd5adfa03cf587dd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.6 to 2.0.0
    - @peerbit/rpc bumped from 1.0.14 to 2.0.0
    - @peerbit/shared-log bumped from 1.1.9 to 2.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.13 to 1.0.14
    - @peerbit/time bumped from 1.0.1 to 1.0.2

## [1.1.9](https://github.com/dao-xyz/peerbit/compare/document-v1.1.8...document-v1.1.9) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.5 to 1.0.6
    - @peerbit/rpc bumped from 1.0.13 to 1.0.14
    - @peerbit/shared-log bumped from 1.1.8 to 1.1.9
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.12 to 1.0.13
    - @peerbit/time bumped from 1.0.0 to 1.0.1

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/document-v1.1.5...document-v1.1.6) (2023-07-03)

### Bug Fixes

- drop on delete subprogram ([6d8171e](https://github.com/dao-xyz/peerbit/commit/6d8171ef8d9ef4f2f1e246207157db973afc8b71))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.4 to 1.0.5
    - @peerbit/rpc bumped from 1.0.10 to 1.0.11
    - @peerbit/shared-log bumped from 1.1.5 to 1.1.6
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.9 to 1.0.10

## [1.1.3](https://github.com/dao-xyz/peerbit/compare/document-v1.1.2...document-v1.1.3) (2023-07-02)

### Bug Fixes

- include test for program results for local queries ([4889c6e](https://github.com/dao-xyz/peerbit/commit/4889c6e77a398b0a09574c253b4430f7311cbd30))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.7 to 1.0.8
    - @peerbit/shared-log bumped from 1.1.2 to 1.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.7 to 1.0.8

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/document-v1.0.5...document-v1.1.0) (2023-06-29)

### Features

- don't rely on replicator until minAge threshold ([a097bd0](https://github.com/dao-xyz/peerbit/commit/a097bd0ab97f132568042ee1af162077f1ce20bd))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/shared-log bumped from 1.0.5 to 1.1.0

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/document-v1.0.4...document-v1.0.5) (2023-06-29)

### Bug Fixes

- keep references to values of the value is a Program ([7b3ce39](https://github.com/dao-xyz/peerbit/commit/7b3ce3981e7b96f825431c0602f118f4019cb5f7))
- re-export Role in document store ([54ee879](https://github.com/dao-xyz/peerbit/commit/54ee879e22573e9426487900b451a2a33f8719e2))
- rn SubscriptionType to Role ([c92c83f](https://github.com/dao-xyz/peerbit/commit/c92c83f8a991995744401c56018d2a800d9b235e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.2 to 1.0.3
    - @peerbit/rpc bumped from 1.0.4 to 1.0.5
    - @peerbit/shared-log bumped from 1.0.4 to 1.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.5

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- client abstraction
- indexBy as dynamic property of document store
- simplify search api
- program identity derived from libp2p
- throw error if variant is unspecified
- simplify role names
- simplified identity handling

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))
- indexBy as dynamic property of document store ([b239d70](https://github.com/dao-xyz/peerbit/commit/b239d70bae1f6fd004ce9154238f58b8face1ad6))
- program identity derived from libp2p ([e7802f8](https://github.com/dao-xyz/peerbit/commit/e7802f816eb3e06c14cc57b193d2bde2b5005cef))
- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))
- simplify search api ([380e08d](https://github.com/dao-xyz/peerbit/commit/380e08da9285ec4aae51bc757ce3167dc9ffa949))
- throw error if variant is unspecified ([f4aef0e](https://github.com/dao-xyz/peerbit/commit/f4aef0ea5713eb37a0dfcf251fe6233e6a54dbd7))

### Bug Fixes

- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))
- rm redudan onResponse callback for search and iterator ([41a6098](https://github.com/dao-xyz/peerbit/commit/41a6098f3b031a89b85777856337d38f1ae66434))
- rm comment ([209e835](https://github.com/dao-xyz/peerbit/commit/209e8354e2328c00303cd07f122a586b5ece64bd))
- simplify role names ([f2bfd65](https://github.com/dao-xyz/peerbit/commit/f2bfd65422d0d7066cbc34693bfeafecb508004d))
- update doc ([4e0f567](https://github.com/dao-xyz/peerbit/commit/4e0f5671f6acece81cdf5475b8c0572a7932cec8))
- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.4 to 1.0.0
    - @peerbit/rpc bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.0

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-document-v1.0.4...peerbit-document-v1.0.5) (2023-06-16)

### Bug Fixes

- rm redudan onResponse callback for search and iterator ([41a6098](https://github.com/dao-xyz/peerbit/commit/41a6098f3b031a89b85777856337d38f1ae66434))

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-document-v1.0.4...peerbit-document-v1.0.5) (2023-06-16)

### Bug Fixes

- rm redudan onResponse callback for search and iterator ([41a6098](https://github.com/dao-xyz/peerbit/commit/41a6098f3b031a89b85777856337d38f1ae66434))

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/peerbit-document-v1.0.1-alpha1...peerbit-document-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.2 to 1.0.3
    - @peerbit/rpc bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- indexBy as dynamic property of document store
- simplify search api
- program identity derived from libp2p
- throw error if variant is unspecified
- simplify role names
- simplified identity handling

### Features

- indexBy as dynamic property of document store ([b239d70](https://github.com/dao-xyz/peerbit/commit/b239d70bae1f6fd004ce9154238f58b8face1ad6))
- program identity derived from libp2p ([e7802f8](https://github.com/dao-xyz/peerbit/commit/e7802f816eb3e06c14cc57b193d2bde2b5005cef))
- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))
- simplify search api ([380e08d](https://github.com/dao-xyz/peerbit/commit/380e08da9285ec4aae51bc757ce3167dc9ffa949))
- throw error if variant is unspecified ([f4aef0e](https://github.com/dao-xyz/peerbit/commit/f4aef0ea5713eb37a0dfcf251fe6233e6a54dbd7))

### Bug Fixes

- simplify role names ([f2bfd65](https://github.com/dao-xyz/peerbit/commit/f2bfd65422d0d7066cbc34693bfeafecb508004d))
- update doc ([4e0f567](https://github.com/dao-xyz/peerbit/commit/4e0f5671f6acece81cdf5475b8c0572a7932cec8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 0.9.1 to 1.0.0-alpha1
    - @peerbit/rpc bumped from 0.9.1 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/test-utils bumped from 0.4.3 to 1.0.0-alpha1

## @peerbit/document [0.9.1](https://github.com/dao-xyz/peerbit/compare/@peerbit/document@0.9.0...@peerbit/document@0.9.1) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/program:** upgraded to 0.9.1
- **@peerbit/rpc:** upgraded to 0.9.1
- **@peerbit/test-utils:** upgraded to 0.4.3
- **@peerbit/time:** upgraded to 0.0.24
