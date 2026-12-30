# Changelog

## 17.0.0

### Major Changes

- [#1616](https://github.com/dao-xyz/peerbit/pull/1616) [`e863562`](https://github.com/dao-xyz/peerbit/commit/e8635620a956388f8f0aa3db6eb917b21d6d9996) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Adaptive replicators settle on fair ranges. The PID controller pulled every device towards the same width, also when some could not take it because of their limits, and it estimated how much all ranges cover from 25 points. The ranges of many devices never stopped changing, and entries kept moving with them. Each device now aims for an equal share of what devices with narrower ranges leave, so that the others take over what does not fit on a limited one, and the widths of all ranges are read exactly.

  `SharedLog.calculateTotalParticipation()` is always exact and no longer takes options.

- [#1627](https://github.com/dao-xyz/peerbit/pull/1627) [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop remembering which peers already have which entries. When ranges change, entries are offered to the peers that lead them, and those answer which ones they lack. When every replicator covers everything, a peer that joins or leaves moves no entry, so the rows are no longer read to find that out. `addPeersToGidPeerHistory` and the `clearCache` option of `rebalanceAll` are gone, and so are the engine functions that reported the graph ids of trimmed entries.

- [#1617](https://github.com/dao-xyz/peerbit/pull/1617) [`12082e7`](https://github.com/dao-xyz/peerbit/commit/12082e789039d17e06bfc386044645c83820f455) Thanks [@peerbit-org](https://github.com/peerbit-org)! - There is one way to bring a peer up to date: offer entries to it, send those it lacks, and offer them again unless it confirms them. When a peer connects or starts to replicate, both sides first compare the sums of small groups of entries, and only groups that differ are offered. This replaces the warmup and repair after a join, the inventory recovery after a reconnect and the timed repeats, including the changes to them that other notes of this release describe.
  - Entries are sent once. Before, a new device received most entries two or three times, and a device that came back received all entries again although it already had them.
  - All devices that share a log need this version, because older ones do not answer offers.
  - The first open of an existing store writes the placement of all entries again, about 17 seconds for 100,000 entries. Stores that an older version wrote with the native Rust engine can not be opened.
  - A device that restarts counts as a replicator from the start, so entries that arrive while it opens are kept.
  - Entries outside the ranges of all devices move to another device when its range becomes the closest one. Before, some stayed behind.
  - Document stores with `mode: "native"` send their writes to the other replicas. Before, writes only spread during the first seconds after a device joined.
  - In document stores, a device with a strict range is no longer sent every write, only those in its range.

- [#1621](https://github.com/dao-xyz/peerbit/pull/1621) [`5d3291c`](https://github.com/dao-xyz/peerbit/commit/5d3291c2b581c79d03ae909d872931466e0f8210) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep placement rows only in the index. The default engine no longer mirrors every row in WebAssembly memory, and no longer reads all rows to fill that mirror when a log opens. The join that admits an entry writes its row, and nothing writes it again. `NativeSharedLogState` and the planning functions that only it used are no longer exported.

- [#1620](https://github.com/dao-xyz/peerbit/pull/1620) [`5cc0db0`](https://github.com/dao-xyz/peerbit/commit/5cc0db0407e0894f48b63e653aef9c4867cb2b16) Thanks [@peerbit-org](https://github.com/peerbit-org)! - The synchronizers `SimpleSyncronizer` and `RatelessIBLTSynchronizer` are gone. Nothing has used them since peers are offered the entries they lack.

  A device no longer keeps a list of every entry that each of its peers has. After 105,020 entries were synced, that frees about 110 MB on both sides.
  - These options are gone: `syncronizer`, also in `setup`, and `sync.priority`, `sync.maxSimpleEntries`, `sync.maxRatelessReceiveRangeEntries`, `sync.maxSimpleHashesPerMessage`, `sync.maxSimpleCoordinatesPerMessage`, `sync.maxConvergentTrackedHashes` and `sync.repairSweepTargetBufferSize`.
  - `log.syncronizer` and the types of its interface are gone.
  - The Rust planner and the native backbone no longer mirror which peers know an entry or a gid, and no longer plan repairs. `planRequestPruneAllConfirmed` takes no peer and returns the gids or undefined.

### Patch Changes

- [#1584](https://github.com/dao-xyz/peerbit/pull/1584) [`afa38a1`](https://github.com/dao-xyz/peerbit/commit/afa38a1050d7d33d27e4825ba78f0d028e8192ec) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Batch compatible default-deadline singleton receipt requests per replica when all candidates fit in one scheduling wave. Each write still requires its own current remote quorum.

- [#1592](https://github.com/dao-xyz/peerbit/pull/1592) [`2083d92`](https://github.com/dao-xyz/peerbit/commit/2083d9237a14b8781025929d0ee0d90f86cb4282) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Batch native block writes while the preceding disk sync is busy. Avoid redundant peer discovery during immediate admission of plain and raw entries when the native planner proves complete replica coverage.

- [#1600](https://github.com/dao-xyz/peerbit/pull/1600) [`5c035eb`](https://github.com/dao-xyz/peerbit/commit/5c035ebb836163d22a4e4fffdc0039f564165cfd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Coalesce small standalone persisted appends to raw peers that opt into independent PUT grouping. Check signed roots on the receiver, isolate admission decisions and keep confirmations and repairs per hash. Avoid redundant subscriber discovery for native persisted appends when a complete zero-maturity replica plan is available.

- [#1598](https://github.com/dao-xyz/peerbit/pull/1598) [`606dba2`](https://github.com/dao-xyz/peerbit/commit/606dba2bbc1c3721aac3beaa5720b68409e6c372) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow non-durable inventory probes to confirm entries while unrelated joins and native append coordinate writes are in progress. Overlapping pages and new mutations still invalidate the probe.

- [#1635](https://github.com/dao-xyz/peerbit/pull/1635) [`67fd8e4`](https://github.com/dao-xyz/peerbit/commit/67fd8e460b3767b1abdd17c97ffa4631812abe39) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Wait for outstanding storage reads when a persisted receipt check fails, so later mutations and shutdown cannot overtake the failed check.

- [#1630](https://github.com/dao-xyz/peerbit/pull/1630) [`202896e`](https://github.com/dao-xyz/peerbit/commit/202896e85a9bccf66c198e97b8077b12c174b7f2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep persisted receipts tied to the native blocks and coordinates covered by their durability barriers. Serialize reentrant journal flushes and reject queued recovery after failed writes so pending records cannot be silently lost.

- [#1646](https://github.com/dao-xyz/peerbit/pull/1646) [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Report failed block-store shutdown and native rollback even when the adapter rejects without a reason. Retry failed shutdown instead of treating it as complete.

- [#1607](https://github.com/dao-xyz/peerbit/pull/1607) [`9eb6bb2`](https://github.com/dao-xyz/peerbit/commit/9eb6bb2d1d75fb2d91e275f940ddfed45b9addd3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Group initial plain transfers of small independent persisted writes when both peers opt in and the receiver advertises standalone grouping. Keep one application callback and a separate durability result per write.

- [#1631](https://github.com/dao-xyz/peerbit/pull/1631) [`947264e`](https://github.com/dao-xyz/peerbit/commit/947264e7d4d65d0f93a60812f444164b5e152ecc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reject terminal close and drop attempts while a local append's canAppend or onChange hook is running, before stopping or erasing live storage. Retry after the hook completes.

- [#1605](https://github.com/dao-xyz/peerbit/pull/1605) [`e868636`](https://github.com/dao-xyz/peerbit/commit/e868636ecd9ba9d392a7dbbf9981e094bfdfee6b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep received history blocks and verification snapshots independent of mutable byte views. Speed up exact byte comparisons on Node without changing admission checks.

- [#1612](https://github.com/dao-xyz/peerbit/pull/1612) [`377bb7b`](https://github.com/dao-xyz/peerbit/commit/377bb7b1051b08813ecfd40ceabb45dfa82849d5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep a replicator's ranges when it restarts with the same role. Every restart used to pick a new range, so the log and each of its peers examined every entry several times, and a partial replicator could move data. A peer that connects while the log is still opening also no longer sees the range as mature.

- [#1594](https://github.com/dao-xyz/peerbit/pull/1594) [`005685e`](https://github.com/dao-xyz/peerbit/commit/005685eacb4758ae7cf7ad656d1170230699ad13) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce receiver work for join repair and reconnect inventory by checking pending or indexed hash membership without loading full entry and replication metadata.

- [#1587](https://github.com/dao-xyz/peerbit/pull/1587) [`c2bbde9`](https://github.com/dao-xyz/peerbit/commit/c2bbde99c2227da11c8da13dad643505968b98bf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid unnecessary checked-prune retries and delayed persisted receipts when a native raw receive has already confirmed local leadership.

- [#1638](https://github.com/dao-xyz/peerbit/pull/1638) [`408fb3f`](https://github.com/dao-xyz/peerbit/commit/408fb3f863e17c965df5c7782885ba3302210050) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reject native local batches when the durable block mirror rejects without a reason, instead of reporting unwritten blocks as committed.

- [#1641](https://github.com/dao-xyz/peerbit/pull/1641) [`46d18e8`](https://github.com/dao-xyz/peerbit/commit/46d18e8391c2f2c1155dc75742c75b4e7e20e133) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve the original block bytes when a caller reuses its buffers after a synchronous native columnar write but before the durable mirror finishes.

- [#1639](https://github.com/dao-xyz/peerbit/pull/1639) [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve close and drop failures even when a cleanup promise rejects without a reason. Retrying shutdown no longer flushes unpublished coordinates through an already closed adapter.

- [#1606](https://github.com/dao-xyz/peerbit/pull/1606) [`691538c`](https://github.com/dao-xyz/peerbit/commit/691538cc2a3fe4affb1d4fd81ffddf6e86ef39d9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Combine two pairs of independent plain roots on the first persisted transfer to an opted-in capable receiver. Keep the original frame boundaries for partial repairs and the existing limits for linked history.

- [#1584](https://github.com/dao-xyz/peerbit/pull/1584) [`afa38a1`](https://github.com/dao-xyz/peerbit/commit/afa38a1050d7d33d27e4825ba78f0d028e8192ec) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Offer bounded, signed appendMany predecessors to current replica leaders ahead of the usual head. Other deliveries and fallback parent resolution are unchanged.

- [#1591](https://github.com/dao-xyz/peerbit/pull/1591) [`00f20eb`](https://github.com/dao-xyz/peerbit/commit/00f20eba57dd9bd5dfd6eea638ba031d457bf87d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Overlap negotiated persisted-entry receipt requests with transfer admission, share durability work across adjacent requests, and avoid a redundant buffered Node journal sync. Older peers and explicit deadlines retain the paced transfer path.

- [#1608](https://github.com/dao-xyz/peerbit/pull/1608) [`008abad`](https://github.com/dao-xyz/peerbit/commit/008abad2aa2d43d095f4e9455814a05f09f04f78) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use negotiated plain singleton grouping when a raw-enabled writer sends independent persisted writes to an opted-in plain-only peer. Recheck the selected format before sending.

- [#1589](https://github.com/dao-xyz/peerbit/pull/1589) [`c630aa8`](https://github.com/dao-xyz/peerbit/commit/c630aa890b8ecedbce7672341bd688a68196a127) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a receiver-local `batchIndependentPuts` option for Documents in auto mode with persistent native storage. Distinct signed PUT roots in plain exchange frames can share durable writes. Enable it only when authorization and projection do not need to observe earlier entries in the same frame and a grouped change event is acceptable. The default remains off.

- [#1625](https://github.com/dao-xyz/peerbit/pull/1625) [`a48b088`](https://github.com/dao-xyz/peerbit/commit/a48b0883722f2f45c55641d65b12d3fead8cc7fd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Appending and receiving entries no longer wait for the trackers. To decide who should have an entry, a device asked the trackers for the peers of the log, up to four times a second and whenever it knew fewer than 64. With a tracker that is 100 ms away, a small write took ten times as long as without one. It now uses what it knows itself: the peers it is connected to and those that take part in the topic.

- [#1593](https://github.com/dao-xyz/peerbit/pull/1593) [`acfe4ad`](https://github.com/dao-xyz/peerbit/commit/acfe4ad2f90014e754a4c1473f6cd815c0f1e8a4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce duplicate join-repair traffic during concurrent writes by checking which entries a peer already holds before retrying with full payloads. Missing or unanswered entries still use the normal repair path.

- [#1596](https://github.com/dao-xyz/peerbit/pull/1596) [`8ac0265`](https://github.com/dao-xyz/peerbit/commit/8ac02659d96d3d5faa13bd36440991f4d536403c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recheck entries requeued by overlapping join repairs before resending their payloads. Only a fresh inventory response can retire work, and missing entries still follow the existing retry schedule.

- [#1586](https://github.com/dao-xyz/peerbit/pull/1586) [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep pending persisted-receipt readiness confirmations alive across unchanged replication snapshots. Batch one-shot provider announcements on negotiated fanout streams, with individual announcements for older trackers.

- [#1578](https://github.com/dao-xyz/peerbit/pull/1578) [`5b8e521`](https://github.com/dao-xyz/peerbit/commit/5b8e5218c337bc417f539ff980bb5b994efb18ca) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Leave room for one in-flight request when pacing persisted receipts. Give pending replication confirmations an extra retry at 100 ms when possible, and keep accepting the original reply if that retry fails. Receipt validation, sustained rates and explicit timeouts are unchanged.

- [#1595](https://github.com/dao-xyz/peerbit/pull/1595) [`8950a4c`](https://github.com/dao-xyz/peerbit/commit/8950a4cf906f79df8af26385a03d7024dda8ec18) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Let a persisted receipt briefly wait for an occupied inventory slot instead of silently missing the sender's first request during concurrent writes.

- [#1603](https://github.com/dao-xyz/peerbit/pull/1603) [`932760d`](https://github.com/dao-xyz/peerbit/commit/932760d7cbbb320d80625f5c5411c23a61e0bb9a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce redundant join repairs on large backlogs by using spare final inventory capacity when the peer confirmed every initial page. Missing or unconfirmed entries still follow the original retry schedule.

- [#1624](https://github.com/dao-xyz/peerbit/pull/1624) [`e753a67`](https://github.com/dao-xyz/peerbit/commit/e753a67b17f76114651bc0bfb535c1dd5c274d97) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove a document only together with the entry that it shows.

  When an entry left the log, because of `trim` or `log.remove`, the document store loaded the entry, took the id from its content and deleted the document with that id. That was wrong in several cases, which are fixed:
  - A document disappeared when an old version of it was trimmed or removed, although a newer version was still in the log.
  - A document that was deleted and put again disappeared when the old delete was trimmed.
  - `del` failed when it made the log drop entries that were too old, because they could not be loaded any more.
  - In native mode documents stayed behind when a delete pushed their entries out of the log, and with a change listener also when a batch did.

  Now the store deletes the rows that show one of the removed entries, and never loads those entries. The lookups that the old way needed are gone from `DocumentIndex` (`del`, `delMany`, `delManyMaybe` and the ones that find a key or a document by head) and from the Rust index (`getByContextHeadBatch`, `getIdByContextHead`).

- [#1597](https://github.com/dao-xyz/peerbit/pull/1597) [`8bf6e18`](https://github.com/dao-xyz/peerbit/commit/8bf6e1857251d6ce1b04e7d005b5ce8a79894a76) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep join repairs retired when a peer confirms an early batch while the same sweep is still scanning. Later batches and unconfirmed entries remain eligible for repair.

- [#1602](https://github.com/dao-xyz/peerbit/pull/1602) [`11cf9b3`](https://github.com/dao-xyz/peerbit/commit/11cf9b34e9abef283a78e64751a203d9f667ba36) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Restore native coordinate metadata from committed lower-log heads after restart so persisted receipts and replica planning can read compact journal records.

- [#1637](https://github.com/dao-xyz/peerbit/pull/1637) [`bbf1667`](https://github.com/dao-xyz/peerbit/commit/bbf166776e6a93f2b5e53433a269064e26a62797) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep native mutations and persisted receipts blocked until recovery when an adapter rejects without a reason.

- [#1601](https://github.com/dao-xyz/peerbit/pull/1601) [`42fe464`](https://github.com/dao-xyz/peerbit/commit/42fe4642d4cafbeea93e72491e4dd997044fdbc4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Share initial persisted receipt requests across concurrent writes with sufficient time left on explicit deadlines. Keep short deadlines and retries on their existing schedule.

- [#1583](https://github.com/dao-xyz/peerbit/pull/1583) [`51c5ab6`](https://github.com/dao-xyz/peerbit/commit/51c5ab694f6827771a13dab53b58e112498185bd) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Group compatible persisted receipt queries for concurrent single-entry writes to one peer at the default deadline. Each write still requires its own confirmed hash, current session and fresh leader validation.

- [#1585](https://github.com/dao-xyz/peerbit/pull/1585) [`0910a6b`](https://github.com/dao-xyz/peerbit/commit/0910a6b9e020f744e966e6dd41246d27f102dcff) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stream large appendMany histories in bounded batches to current leaders. Avoid redundant parent fetches while a batch is arriving, prefer the active sending author on a missing-parent read, and keep only current head coordinates during overlapping receives.

- [#1599](https://github.com/dao-xyz/peerbit/pull/1599) [`f770593`](https://github.com/dao-xyz/peerbit/commit/f77059327a8a8f76b5464b6a1f0e1826e170363a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow concurrent strict appends to share their first journal sync on automatically configured Node storage. Each append still waits for a durable cut covering its own records.

- [#1590](https://github.com/dao-xyz/peerbit/pull/1590) [`049ca95`](https://github.com/dao-xyz/peerbit/commit/049ca958a26db31f0d68738222478bd683a2cd44) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reduce persisted delivery stalls during concurrent writes. Compatible small batches can share a bounded receipt request without sharing their quorum decisions. Transfer confirmations wake waiting senders sooner while preserving session checks, fallback polling and durable receipt requirements.

- [#1650](https://github.com/dao-xyz/peerbit/pull/1650) [`97950f5`](https://github.com/dao-xyz/peerbit/commit/97950f5a9037e758aba5aea7225f32e0c2351269) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Exclude a hash from persisted receipts if the lower index or coordinate lookup returns a row for a different entry.

- Updated dependencies [[`80b997b`](https://github.com/dao-xyz/peerbit/commit/80b997b44c8f74c9f71724512632e89d4e6bf50c), [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`229d46e`](https://github.com/dao-xyz/peerbit/commit/229d46ec3112140acefa370f7c25d8643bfb1b6e), [`b369193`](https://github.com/dao-xyz/peerbit/commit/b3691934770ea1c3826644135dd5094fecea2ee5), [`5c035eb`](https://github.com/dao-xyz/peerbit/commit/5c035ebb836163d22a4e4fffdc0039f564165cfd), [`f034b20`](https://github.com/dao-xyz/peerbit/commit/f034b2056a0018ab3d2269459453692d91af974e), [`606dba2`](https://github.com/dao-xyz/peerbit/commit/606dba2bbc1c3721aac3beaa5720b68409e6c372), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`206d961`](https://github.com/dao-xyz/peerbit/commit/206d961d69b6c6877d5663d964c1ad48aa662af2), [`005685e`](https://github.com/dao-xyz/peerbit/commit/005685eacb4758ae7cf7ad656d1170230699ad13), [`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f), [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d), [`0cb1444`](https://github.com/dao-xyz/peerbit/commit/0cb1444ed3215567daabc5831b0954a0e48a75e7), [`12082e7`](https://github.com/dao-xyz/peerbit/commit/12082e789039d17e06bfc386044645c83820f455), [`c630aa8`](https://github.com/dao-xyz/peerbit/commit/c630aa890b8ecedbce7672341bd688a68196a127), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`6293dfc`](https://github.com/dao-xyz/peerbit/commit/6293dfcf372753303b342621267f70cbff88c9f3), [`482ab84`](https://github.com/dao-xyz/peerbit/commit/482ab84396923f8cdb3d15cd29b36972145b390c), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555), [`bbf1667`](https://github.com/dao-xyz/peerbit/commit/bbf166776e6a93f2b5e53433a269064e26a62797), [`0910a6b`](https://github.com/dao-xyz/peerbit/commit/0910a6b9e020f744e966e6dd41246d27f102dcff)]:
  - @peerbit/log@6.2.48
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/blocks@4.3.9
  - @peerbit/any-store@2.2.22
  - @peerbit/program@6.0.74
  - @peerbit/pubsub@5.4.18
  - @peerbit/rpc@6.2.10

## 16.0.50

### Patch Changes

- [#1570](https://github.com/dao-xyz/peerbit/pull/1570) [`e036500`](https://github.com/dao-xyz/peerbit/commit/e03650034269ff287914b75a40b6bf06a7a2554b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid merging the same replication ranges twice when planning a rebalance.
  Remove unused internal range, sync and leader selection helpers.

- [#1503](https://github.com/dao-xyz/peerbit/pull/1503) [`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Support required independent document batches with JavaScript authorization and
  the default replication target in auto mode. Authorize each signed entry before
  batch storage, preserve captured bytes and input order, and retain conservative
  local commit evidence if later projection or delivery fails. Required batches
  now reject configured log trimming before append. Ordinary writes keep their
  existing behavior. Batching does not guarantee atomicity or a particular fsync count.

  Preserve explicit independent heads in native graph batch updates instead of
  treating those entries as a chain.

- [#1567](https://github.com/dao-xyz/peerbit/pull/1567) [`34b9929`](https://github.com/dao-xyz/peerbit/commit/34b99290be0358c8a4a02f5923c13e41febfbdf8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Start the reconnect entry inventory pass only when a transport returns under a topic session whose peer replication-info Full had already committed. A session whose Full has not committed yet no longer starts it at its stream-ready edge: a reconnect that renews the topic session, the first connection to a peer, and the first connection after a local restart. On a renewed session the pass ran on at most one side, depending on which side's stream became writable first, and walked every entry the peer leads after a one-second retry. These sessions now rely on their own Full: membership-driven repair when it changes the peer's ranges, and the unchanged-Full repair when it changes nothing. Reconnects under a settled session keep the pass as before.

  The unchanged-Full repair now also runs for a peer's first session after this node restarts on persisted state. The peer's ranges survive in the replication index, so its first Full changes nothing, yet entries written just before the restart may never have reached it. A first session's known-peer marks can only come from what the peer sent since this node opened, so its repair honours them: each such reopen sends the peer one offer and, about a second later, pushes the entries the peer leads that it has neither confirmed nor sent to this node since the reopen, and the delayed sweeps resend only entries still unconfirmed. A peer does not answer an offer of entries it already holds, so after a restart that push can still carry most of what the peer leads: in a local measurement with small entries, 3.1 MB for 9,000 entries and 9.1 MB for 27,000.

  Because renewed sessions no longer start the pass, a peer that comes back with an identical range after a departure this node missed relies on the unchanged-Full repair, which bypasses the peer's known-peer marks because they may belong to its previous process. Two things could drop that bypass before the entry went out: another dispatch to the peer that honours marks, such as an append backfill, cleared a marked entry from every repair frontier, so the repair's frontier emptied and dropped its bypass; and an older frontier for the peer that emptied before the repair's sweep queued anything took the bypass with it. A known-peer mark now retires an entry only from frontiers that honour marks, so the repair's frontier, like churn's, keeps the entry until the peer confirms it or this node no longer holds it, and the repair's sweep carries the bypass to the entries it queues. As in the previous release, while a renewed session's repair still waits for a confirmation, each of its four delayed sweeps sends every entry the peer leads again, confirmed or not.

  No wire, option or public API changes.

- Updated dependencies [[`ffd454d`](https://github.com/dao-xyz/peerbit/commit/ffd454dbfba4515406d8374a683fb4dabfa06600), [`0bbc5e5`](https://github.com/dao-xyz/peerbit/commit/0bbc5e5f2c107ad37fc0e11708ad903ffdd79329)]:
  - @peerbit/log@6.2.47

## 16.0.49

### Patch Changes

- Updated dependencies [[`cfb22cb`](https://github.com/dao-xyz/peerbit/commit/cfb22cb2c0236a65bc49c8682e4825ea78c5c602)]:
  - @peerbit/log@6.2.46

## 16.0.48

### Patch Changes

- [#1561](https://github.com/dao-xyz/peerbit/pull/1561) [`6172dd7`](https://github.com/dao-xyz/peerbit/commit/6172dd7ae8a22626d501949439cc2768e60e663f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - The reconnect entry inventory no longer asks a peer again about entries the peer already confirmed when a local write restarts the pass. Confirmations are kept for a peer while its session, transport session and receive epoch, the ownership snapshot and the entry index stay the same, up to 65,536 hashes per log, and are dropped when the pass completes or the peer reconnects or leaves. A pass still completes only after one walk without a local write.

## 16.0.47

### Patch Changes

- [#1558](https://github.com/dao-xyz/peerbit/pull/1558) [`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239) Thanks [@peerbit-org](https://github.com/peerbit-org)! - A receive no longer writes a head's coordinate row again when an identical row is already stored and none of the head's predecessor rows is. This happens when repair sends heads again while an earlier copy of them is still being joined. Rows that are missing or differ are written as before, and with a native backbone or the Rust indexer (`@peerbit/indexer-rust`) every row is still written.

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/any-store@2.2.21
  - @peerbit/log@6.2.45
  - @peerbit/blocks@4.3.8
  - @peerbit/rpc@6.2.9
  - @peerbit/program@6.0.73

## 16.0.46

### Patch Changes

- Updated dependencies [[`08adbc1`](https://github.com/dao-xyz/peerbit/commit/08adbc1bb97d5736d6e879c2ed7eb89fde26a080)]:
  - @peerbit/indexer-sqlite3@3.0.26
  - @peerbit/log@6.2.44
  - @peerbit/rpc@6.2.8

## 16.0.45

### Patch Changes

- [#1482](https://github.com/dao-xyz/peerbit/pull/1482) [`0e443ed`](https://github.com/dao-xyz/peerbit/commit/0e443ed4828db7698cc27848dd4152e3a316c4c7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - `Documents.put` reports bounded per-put phase timings through the store's existing `sync.profile` callback. Each traced put ends with one settle event after the call finishes, including any requested persisted delivery; a put that reaches its write path also reports preparation and the path it took. Puts on the compatibility path also time authorization, payload and signable encoding, signing, storage, log indexing, projection and shared-log local processing. Removing `sync.profile` after open stops `documents.put` traces for later puts, and observer failures are isolated. `@peerbit/log` and `@peerbit/shared-log` only carry the internal plumbing: direct `Log.append` and `SharedLog.append` callers see no new events. Authorization, durability and wire/storage formats are unchanged.

- Updated dependencies [[`0e443ed`](https://github.com/dao-xyz/peerbit/commit/0e443ed4828db7698cc27848dd4152e3a316c4c7)]:
  - @peerbit/log@6.2.43

## 16.0.44

### Patch Changes

- [#1548](https://github.com/dao-xyz/peerbit/pull/1548) [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Writes no longer wait for best-effort provider announcements. `put`, `putMany`, `putKnown` and `putKnownMany` (and so `SharedLog.append` and document puts) resolve once the blocks are stored locally, so a peer whose only bootstrap never answers no longer waits up to the 2-second bootstrap dial budget on every write. `onPut`/`onPutMany` now run afterwards as bounded background work, and `stop()` discards waiting CIDs and aborts running hooks through a `signal` passed as their new optional second argument. Closing a peer or a log therefore no longer waits for an unanswered provider dial or a congested control send, but a writer that stops right after writing may announce nothing.

  `RemoteBlocks` and `DirectBlock` (in a peerbit client, `peer.services.blocks`) add `waitForStoredNotifications()`, which waits for the announcements of earlier writes; call it before `stop()` when they matter. Constructing either with `awaitPutHooks: true` keeps the previous behaviour of awaiting the hooks inside each write; `Peerbit.create()` does not offer that option. SharedLog and document stores expose neither yet: a SharedLog's block store is `sharedLog.log.blocks`, typed as `Blocks`.

  Duplicate CIDs coalesce, and a write's new CIDs are queued together while fewer than 4096 CIDs wait, so one large write is announced in full. When a write arrives while 4096 or more CIDs wait, its new CIDs are not announced (any that were already waiting still are) and are counted as `dropped` in `getStoredNotificationTelemetry()`. The first overflow of each store generation is logged in the `peerbit:transport:blocks:stored-notifications:warn` scope, and each later overflow once at debug.

  Unless `awaitPutHooks` is set, stores with an `onPutMany` hook, such as the peerbit client's block service and SharedLog block stores, now run one announcement at a time: blocks stored while one runs are announced together by the next call, and an announcement that waits on a congested tracker holds back the rest until it settles or the store stops. `onPutMany` also receives `batch`: true when its CIDs include a write of several blocks, false when they come only from writes of one block each (writes that queued behind a running announcement, or a lone write when `onPutMany` is the only hook). A SharedLog starts its log-wide provider lease only for batches, so whether a writer that does not replicate advertises the whole log no longer depends on whether its single appends happened to queue together. A native document batch is announced as one write.

- [#1550](https://github.com/dao-xyz/peerbit/pull/1550) [`a70e1e4`](https://github.com/dao-xyz/peerbit/commit/a70e1e4c249aa0a452ad235272831bdef3615c08) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix a reopened log that could wait about 7 seconds before exchanging replication info with a peer. When a log was closed and reopened while a connected peer was still handling the close, the reopened log could learn the peer's subscription and send the peer its capability advert before its own Subscribe arrived there. The peer received that advert in the session it was closing, so the advert was lost with that session, and the peer's new session asked for the capability again. The reopened log ignored that request, because it held no earlier capability from the peer and its advert had already been acknowledged. Until the log advertised again, the peer rejected its requests for replication info and could not request any itself; the log only advertised again after three requests went unanswered. The reopened log now advertises again as soon as the peer's new session asks, when its earlier advert was acknowledged before that request arrived. No wire, API or option changes.

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`20c3a4d`](https://github.com/dao-xyz/peerbit/commit/20c3a4d4a626534251e8d248442b797e4a631a2f), [`48b0bf1`](https://github.com/dao-xyz/peerbit/commit/48b0bf11d426d99c507fd928c780d173dca8a02a)]:
  - @peerbit/blocks@4.3.7
  - @peerbit/pubsub@5.4.17
  - @peerbit/indexer-sqlite3@3.0.25
  - @peerbit/log@6.2.42
  - @peerbit/program@6.0.72
  - @peerbit/rpc@6.2.8

## 16.0.43

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/cache@3.1.2
  - @peerbit/diagnostics@0.1.1
  - @peerbit/time@3.0.2
  - @peerbit/program@6.0.71
  - @peerbit/blocks@4.3.6
  - @peerbit/pubsub@5.4.16
  - @peerbit/any-store@2.2.20
  - @peerbit/log@6.2.41
  - @peerbit/rpc@6.2.7
  - @peerbit/indexer-sqlite3@3.0.24

## 16.0.42

### Patch Changes

- [#1530](https://github.com/dao-xyz/peerbit/pull/1530) [`7c089f1`](https://github.com/dao-xyz/peerbit/commit/7c089f1edf904113984565d59c2977e8c229f425) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep replication-confirmation transport work bounded when an RPC ignores cancellation. Logical timeout, close, or session replacement no longer releases the physical query's charge before its send settles. Permit one successor session, authenticated recovery, or committed revision while preserving exact confirmation binding and fail-closed limits.

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- [#1519](https://github.com/dao-xyz/peerbit/pull/1519) [`7e7a6c8`](https://github.com/dao-xyz/peerbit/commit/7e7a6c802dec9afe6374527bbe515a71819b7dcb) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Opening a replicating log, and every later announcement of its replication range, no longer reads every current head's entry block to reconcile replication coordinates. Head hashes now come from a hash-only scan of the entry index, intersected with the native graph's heads when native heads are on, and only heads without a coordinate are loaded and planned. Lifecycle fencing and persisted-receipt checks are unchanged. This reconciliation is not an integrity scan: blocks of heads that already have a coordinate are neither read nor checked.

  Behavior changes:
  - A head counts as current here only while its entry-index row says so, as in coordinate cleanup and leader planning. The coordinate of a head that only the native graph lists (for example a parent promoted by native pruning) is now cleaned up, even when its block is present.
  - Head blocks are no longer read here, so a head whose block is missing no longer makes `open` or `replicate` fail once it has a coordinate.
  - With native heads, the repair now flushes deferred entry-index writes before it scans (`EntryIndex.iterate` calls `flushPendingWrites`). That flush is what makes pending heads visible to the scan.

- [#1529](https://github.com/dao-xyz/peerbit/pull/1529) [`8e9fb70`](https://github.com/dao-xyz/peerbit/commit/8e9fb70793d160311b6ba0a26083323a2eaf5aad) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop advertising repair hashes removed from the local log and retire their stale sender obligations. Local absence does not count as remote presence or a persisted delivery receipt.

- [#1485](https://github.com/dao-xyz/peerbit/pull/1485) [`5f1250a`](https://github.com/dao-xyz/peerbit/commit/5f1250ac1594428559be0cb5b76cbeff0fab921f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel pending sync admissions when their entry is removed. A lookup that started before the removal can no longer re-request the removed entry or clear a newer admission of the same hash; it keeps its lookup quota until it settles, and later advertisements are checked normally. The README now documents the 60-second pending-key lifetime. A request for a CUT entry's parent that was never stored locally is not cancelled and can stay pending until that lifetime ends.

- [#1525](https://github.com/dao-xyz/peerbit/pull/1525) [`2375d4b`](https://github.com/dao-xyz/peerbit/commit/2375d4b723f1bfc17601120bc996bfe6ae840c5f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover eligible held entries after a writable transport replacement without requiring a new topic session. Bound recovery to small authoritative inventory pages, check fresh session-bound presence before sending payloads, and invalidate interrupted passes across local mutations or ownership changes. Presence checks are not persisted delivery receipts. Legacy peers keep their existing synchronization protocol.

- Updated dependencies [[`27cdf2f`](https://github.com/dao-xyz/peerbit/commit/27cdf2f61d1e1ac8d5c501f293237a2a7fb0dba0), [`b0facf5`](https://github.com/dao-xyz/peerbit/commit/b0facf5906a7203083f5093927c1b81a10fd20a4), [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa), [`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`3e54d21`](https://github.com/dao-xyz/peerbit/commit/3e54d211601c402724064f13417a26423d450f14), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b), [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27), [`d9f09f8`](https://github.com/dao-xyz/peerbit/commit/d9f09f80352bf32d6c23ad5047a58a72f433e3e8), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432), [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432)]:
  - @peerbit/indexer-sqlite3@3.0.23
  - @peerbit/log@6.2.40
  - @peerbit/program@6.0.70
  - @peerbit/pubsub@5.4.15
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - @peerbit/logger@2.0.4
  - @peerbit/pubsub-interface@5.2.4
  - @peerbit/stream-interface@6.0.18
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/riblt@1.2.2
  - @peerbit/rpc@6.2.6
  - @peerbit/blocks-interface@2.2.3
  - @peerbit/any-store@2.2.19

## 16.0.41

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- [#1515](https://github.com/dao-xyz/peerbit/pull/1515) [`6e6c5f7`](https://github.com/dao-xyz/peerbit/commit/6e6c5f7477e3332c3c65e2084db3722b7a0b0488) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use exclusive circular range endpoints consistently in rateless synchronization so a receiver that already holds the sender's entries does not report the last entry as missing. Include the maximum hash coordinate in wrapped ranges in both indexed and native resolution, preserving receive limits and collision multiplicity. Hash-number range resolvers now interpret a nonzero start with end zero as the high segment through the ring maximum; `(0, 0)` remains empty. Update custom range resolvers and deploy the coherent JavaScript/WASM cohort together.

- [#1512](https://github.com/dao-xyz/peerbit/pull/1512) [`7626f62`](https://github.com/dao-xyz/peerbit/commit/7626f6291f815e7d1b3feaf276ffc1d2427c803c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Complete receipt-authorizing coordinate metadata for already-admitted entries even when the remaining receive is cancelled. Own native append mutations before preparation and retain ownership through coordinate completion or rollback. Serialize overlapping coordinate writes and deletes, reject stale rollback owners, and fail closed when committed metadata completion is uncertain. Keep disjoint exact-hash writes concurrent, serialize native preparations with unknown mutation sets, and release ownership before change callbacks.

  Bound generic coordinate-deletion queries while retaining one mutation owner across all chunks, and avoid repeating completed cleanup after a newer mutation has promoted the same head.

- [#1511](https://github.com/dao-xyz/peerbit/pull/1511) [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Wake pending replication-info recovery when a peer's new transport stream becomes writable. Keep retry work bound to its current peer session and receive generation, and ignore callbacks from superseded retry timers. Writable readiness remains a scheduling hint, not replication confirmation or a persisted delivery receipt.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`6e6c5f7`](https://github.com/dao-xyz/peerbit/commit/6e6c5f7477e3332c3c65e2084db3722b7a0b0488), [`7626f62`](https://github.com/dao-xyz/peerbit/commit/7626f6291f815e7d1b3feaf276ffc1d2427c803c), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/log@6.2.39
  - @peerbit/logger@2.0.3
  - @peerbit/program@6.0.69
  - @peerbit/pubsub-interface@5.2.3
  - @peerbit/stream-interface@6.0.17
  - @peerbit/riblt@1.2.1
  - @peerbit/rpc@6.2.5
  - @peerbit/blocks-interface@2.2.2
  - @peerbit/indexer-interface@3.1.1
  - @peerbit/indexer-sqlite3@3.0.22
  - @peerbit/any-store@2.2.18

## 16.0.40

### Patch Changes

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep persisted-receipt response waits bounded independently of confirmation and
  transfer work, so a dropped request can retry before the delivery deadline.
  Adapt the response wait only after an unanswered request, and back off repeated
  valid responses that make no receipt progress without changing ingress limits,
  session and ownership checks, or durable receipt requirements.

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow callers to cancel log joins without cancelling another caller's shared join, while draining already-started writes and callbacks. Cancel missing-parent receives when their SharedLog receive generation closes so shutdown does not wait for the remote block timeout.

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Yield to transport and lifecycle work between rebalance scan pages instead of draining synchronously resolved SQLite pages in one event-loop turn. This does not change iterator ordering or replace OFFSET paging.

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover replication capability exchange after a one-sided topic-session reopening, including a fresh instance whose departure announcement was lost, without requiring an application readiness waiter. Reuse the authenticated, bounded rearm handshake and require a fresh Full sequence before an old stream can confirm readiness again.

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359), [`95e6803`](https://github.com/dao-xyz/peerbit/commit/95e680332e870a8a4929702de4d24cc31c5d24de)]:
  - @peerbit/pubsub@5.4.13
  - @peerbit/log@6.2.38
  - @peerbit/program@6.0.68
  - @peerbit/rpc@6.2.4

## 16.0.39

### Patch Changes

- Updated dependencies [[`224a1f4`](https://github.com/dao-xyz/peerbit/commit/224a1f4675762705986bfaba2ae424f00ae81b77), [`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/log@6.2.37
  - @peerbit/pubsub@5.4.12
  - @peerbit/program@6.0.67
  - @peerbit/rpc@6.2.3

## 16.0.38

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11
  - @peerbit/program@6.0.66
  - @peerbit/rpc@6.2.2
  - @peerbit/log@6.2.36

## 16.0.37

### Patch Changes

- Updated dependencies [[`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/pubsub@5.4.10
  - @peerbit/program@6.0.65
  - @peerbit/blocks@4.3.3
  - @peerbit/blocks-interface@2.2.1
  - @peerbit/rpc@6.2.1
  - @peerbit/log@6.2.36

## 16.0.36

### Patch Changes

- Updated dependencies [[`a86014b`](https://github.com/dao-xyz/peerbit/commit/a86014bfdbfc1fb4a7a3c71c07a21321a425ebe9), [`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/rpc@6.2.0
  - @peerbit/diagnostics@0.1.0
  - @peerbit/pubsub@5.4.9
  - @peerbit/log@6.2.35
  - @peerbit/program@6.0.64

## 16.0.35

### Patch Changes

- [#1457](https://github.com/dao-xyz/peerbit/pull/1457) [`0e9e351`](https://github.com/dao-xyz/peerbit/commit/0e9e351b4a9aee4128ff11ad363e0958774d544c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in bounded persisted-delivery traces to the existing `sync.profile`
  callback. Report exact-entry leader/session selection, confirmation and receipt
  phases, provisional receipt progress, and terminal outcomes without changing
  durability checks, retries, or deadlines. Traces omit entry hashes and payloads,
  cap detail events and entry sampling, and isolate callback failures.

- [#1456](https://github.com/dao-xyz/peerbit/pull/1456) [`5c696a3`](https://github.com/dao-xyz/peerbit/commit/5c696a316e7e555eb8e536455c30127dc6ed9197) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep coordinate-selected young replicas in leader plans when a mature-only full-replica shortcut is incomplete. Preserve existing mature fallback owners, strict-range policy, peer filters, and maturity thresholds. Apply the same routing rule to TypeScript, Rust range planning, and the native backbone's embedded planner, including batch and local-leader checks. Persisted receipts remain the durability proof; this routing correction does not itself establish the cause of intermittent delivery timeouts.

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0
  - @peerbit/log@6.2.35
  - @peerbit/program@6.0.63
  - @peerbit/indexer-sqlite3@3.0.21
  - @peerbit/rpc@6.1.31

## 16.0.34

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8
  - @peerbit/program@6.0.62
  - @peerbit/rpc@6.1.30
  - @peerbit/log@6.2.34

## 16.0.33

### Patch Changes

- [#1451](https://github.com/dao-xyz/peerbit/pull/1451) [`b5bf136`](https://github.com/dao-xyz/peerbit/commit/b5bf136e2d850879b69f39e0f5b329b8a916b8e1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Clarify persisted delivery's initial empty/self-only leader-plan error without changing its fail-fast behavior or durability checks. Document the distinction between per-log replication maturity, receipt readiness, and exact-entry leader eligibility; committed-write errors still retain their exact hashes and unsafe-retry indication.

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/pubsub@5.4.7
  - @peerbit/log@6.2.34
  - @peerbit/program@6.0.61
  - @peerbit/rpc@6.1.29
  - @peerbit/blocks@4.3.2

## 16.0.32

### Patch Changes

- [#1441](https://github.com/dao-xyz/peerbit/pull/1441) [`2ef2c14`](https://github.com/dao-xyz/peerbit/commit/2ef2c148e86dc8a5114036a83a3e70ee575135c0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel cooperative synchronization work owned by an admitted peer receive generation before draining it during removal or subscription replacement. Keep cancellation scoped to that receive snapshot, preserve exact response authorization rollback, and wait for physical send and decoder work to settle before cleanup. Custom synchronizers remain compatible through an optional receive signal.

## 16.0.31

### Patch Changes

- [#1438](https://github.com/dao-xyz/peerbit/pull/1438) [`9161fac`](https://github.com/dao-xyz/peerbit/commit/9161fac45fefc0620a574d8c2e3dd18ac7c37565) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel built-in synchronizer dispatch before close/drop drains admitted receives, so an abort-aware response shipment cannot block the shutdown that must cancel it. Preserve final storage teardown and physical-work accounting until the receives finish; existing custom synchronizers remain compatible through an optional cancellation hook.

- [#1439](https://github.com/dao-xyz/peerbit/pull/1439) [`98c7fae`](https://github.com/dao-xyz/peerbit/commit/98c7faea8225b4668dd8cc51d8eab41b8941b270) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep bounded capability and V2 confirmation recovery active during persisted delivery, including incomplete receive state and replacement sessions. Reuse the existing readiness watchdog for fresh leader candidates without weakening exact-entry, session, ownership, or durable receipt checks. Recovery does not occupy transfer slots, and authenticated key lookups and advisory waits are coalesced in a bounded per-delivery pool.

## 16.0.30

### Patch Changes

- [#1437](https://github.com/dao-xyz/peerbit/pull/1437) [`a3d3cf6`](https://github.com/dao-xyz/peerbit/commit/a3d3cf62f7a6915b4e627f20e5d928a1ef4d5d02) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in aggregate sync.profile diagnostics for adaptive rebalance ticks, placement passes, and repair dispatch, plus existing-head hit counts. Reuse existing computations without new metadata scans or default logging, isolate these summaries from throwing sinks, and document elapsed-time and payload-byte boundaries.

- Updated dependencies [[`dcd06c8`](https://github.com/dao-xyz/peerbit/commit/dcd06c8368a1773b5a475205637bb3a05fd2700f), [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b)]:
  - @peerbit/blocks-interface@2.2.1
  - @peerbit/pubsub@5.4.6
  - @peerbit/log@6.2.33
  - @peerbit/program@6.0.60
  - @peerbit/blocks@4.3.1
  - @peerbit/rpc@6.1.28

## 16.0.29

### Patch Changes

- [#1427](https://github.com/dao-xyz/peerbit/pull/1427) [`242b468`](https://github.com/dao-xyz/peerbit/commit/242b4689bbcdcfa9807402a18cffa300b5f3f568) Thanks [@marcus-pousette](https://github.com/marcus-pousette)! - Keep persisted receipt confirmation progressing across delayed replication-state commits and replacement sessions. Retry outstanding application queries without continuously replacing their sequence, recover missing sender state during persisted delivery, and recheck the current session and replicator eligibility when readiness transition events are missed. Existing authenticated session, exact entry, leader eligibility, cancellation, and durability checks remain required.

- Updated dependencies []:
  - @peerbit/log@6.2.32
  - @peerbit/rpc@6.1.27

## 16.0.28

### Patch Changes

- [#1421](https://github.com/dao-xyz/peerbit/pull/1421) [`7d48413`](https://github.com/dao-xyz/peerbit/commit/7d484131f87dda246f5e79ed21da94184c263d45) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep `waitForReplicator` checking authoritative membership after bounded network recovery attempts so a transiently empty transition read cannot strand a ready waiter, and reject promptly with cleanup when the log closes.

- [#1423](https://github.com/dao-xyz/peerbit/pull/1423) [`8f249d1`](https://github.com/dao-xyz/peerbit/commit/8f249d1cef6bffe51c07707093de9b01e7d3cb9b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Repair missing entries after a same-identity successor session reaffirms unchanged replication ranges.

## 16.0.27

### Patch Changes

- [#1414](https://github.com/dao-xyz/peerbit/pull/1414) [`1437867`](https://github.com/dao-xyz/peerbit/commit/143786796733fe88ac55fd3fc78aee07a2dfc6d5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose opt-in, bounded persisted-receipt readiness diagnostics and include a compact state summary in readiness timeout errors.

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks-interface@2.2.0
  - @peerbit/blocks@4.3.0
  - @peerbit/log@6.2.32
  - @peerbit/program@6.0.59
  - @peerbit/rpc@6.1.27

## 16.0.26

### Patch Changes

- [#1412](https://github.com/dao-xyz/peerbit/pull/1412) [`e48437e`](https://github.com/dao-xyz/peerbit/commit/e48437e520ae470bdac734e0bbbfa626e39d05d8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover persisted-receipt readiness when a current replication-info V2 sender stops making application-confirmation progress.

## 16.0.25

### Patch Changes

- [#1408](https://github.com/dao-xyz/peerbit/pull/1408) [`e2b7339`](https://github.com/dao-xyz/peerbit/commit/e2b73391eae1634940dcbb37aa79246e20501ec7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep persisted-receipt readiness recovery active while replication confirmation is pending, and rearm a missing current V2 sender stream through an authenticated, session-bound Full request.

## 16.0.24

### Patch Changes

- [#1407](https://github.com/dao-xyz/peerbit/pull/1407) [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prefer live fanout join candidates, bound cold-open dial, join, and topic-root
  query waits by overall deadlines, keep proactive shard-host scans local and
  bounded, suppress a directly departed origin's current signed auto-root claim,
  and expose aggregate fanout-open profile diagnostics.

- [#1407](https://github.com/dao-xyz/peerbit/pull/1407) [`a5305c4`](https://github.com/dao-xyz/peerbit/commit/a5305c43146e417446de51cad3c83dff55c56e87) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Widen refreshed SharedLog provider lookups past stale bounded candidates and expose structured open and provider-resolution profile spans.

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015), [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b)]:
  - @peerbit/blocks-interface@2.1.8
  - @peerbit/blocks@4.2.16
  - @peerbit/pubsub@5.4.5
  - @peerbit/log@6.2.31
  - @peerbit/program@6.0.58
  - @peerbit/rpc@6.1.26

## 16.0.23

### Patch Changes

- [#1403](https://github.com/dao-xyz/peerbit/pull/1403) [`233e198`](https://github.com/dao-xyz/peerbit/commit/233e19813415ca594638aacc6ab00f2de3add42f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose exact current-session persisted-receipt readiness snapshots and waits, recover missing subscriber and capability handshakes, and close a lost-wakeup window in replicator waits.

## 16.0.22

### Patch Changes

- [#1401](https://github.com/dao-xyz/peerbit/pull/1401) [`8198131`](https://github.com/dao-xyz/peerbit/commit/81981317ecc06c163fa2e3f64c702a52a6f9c9b3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Require each persisted-receipt target's exact active peer generation to confirm applying the writer's latest V2 replication-role revision before the receipt-carrying transfer, bypass stale leader-selection context for receipt plans, and retain revision-fenced background dissemination to fresh entry leaders, full replicas, and cross-GID owners. Only entry leaders remain eligible for persisted quorum evidence; receipt-capable peers without V2 application confirmation fail closed.

## 16.0.21

### Patch Changes

- [#1399](https://github.com/dao-xyz/peerbit/pull/1399) [`671bd32`](https://github.com/dao-xyz/peerbit/commit/671bd321f157d9af67c353c741daa87123920017) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Re-arm replication-info V2 requests after a temporary receive gate consumes a scheduled attempt, preventing reconnect recovery from stalling without a timer or in-flight request.

## 16.0.20

### Patch Changes

- Updated dependencies [[`7e50719`](https://github.com/dao-xyz/peerbit/commit/7e50719f87b39ca10bb6fc6e66f1f0e68ff52c5e)]:
  - @peerbit/indexer-sqlite3@3.0.20
  - @peerbit/log@6.2.30
  - @peerbit/rpc@6.1.25

## 16.0.19

### Patch Changes

- Updated dependencies [[`246da91`](https://github.com/dao-xyz/peerbit/commit/246da91ada8d1a27b36aabff7cf6bd5622932fc2)]:
  - @peerbit/log@6.2.29

## 16.0.18

### Patch Changes

- [#1387](https://github.com/dao-xyz/peerbit/pull/1387) [`c131f27`](https://github.com/dao-xyz/peerbit/commit/c131f27be38c16b4184f2092aed86cdb0f1d0902) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Snapshot persisted-delivery options and committed-entry planning evidence before asynchronous work so caller or callback mutation cannot weaken, skip, or retarget a requested durable quorum.

- Updated dependencies [[`c131f27`](https://github.com/dao-xyz/peerbit/commit/c131f27be38c16b4184f2092aed86cdb0f1d0902)]:
  - @peerbit/log@6.2.28

## 16.0.17

### Patch Changes

- Updated dependencies [[`264a86a`](https://github.com/dao-xyz/peerbit/commit/264a86a8865d8e2c6f29130f6a82f9bfc589de8f)]:
  - @peerbit/log@6.2.27

## 16.0.16

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store@2.2.17
  - @peerbit/program@6.0.57
  - @peerbit/blocks@4.2.15
  - @peerbit/pubsub@5.4.4
  - @peerbit/log@6.2.26
  - @peerbit/rpc@6.1.25

## 16.0.15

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
  - @peerbit/log@6.2.25
  - @peerbit/pubsub@5.4.3
  - @peerbit/program@6.0.56
  - @peerbit/rpc@6.1.24

## 16.0.14

### Patch Changes

- [#1351](https://github.com/dao-xyz/peerbit/pull/1351) [`39dc27a`](https://github.com/dao-xyz/peerbit/commit/39dc27aad3898eb60e10760fd811bc0766ce18cf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound strict native entry-block WAL history on POSIX Node with crash-atomic,
  legacy-compatible live-state checkpoints and adaptive rewrite thresholds. CUT
  heads and other live tombstones remain unchanged.
- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13
  - @peerbit/log@6.2.24
  - @peerbit/program@6.0.55
  - @peerbit/rpc@6.1.23

## 16.0.13

### Patch Changes

- [#1342](https://github.com/dao-xyz/peerbit/pull/1342) [`305e779`](https://github.com/dao-xyz/peerbit/commit/305e779cd7bc517e4631d83425640c05c34f43f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Batch-verify eligible receive signatures even when a program `canAppend` hook is configured.

- [#1339](https://github.com/dao-xyz/peerbit/pull/1339) [`551da76`](https://github.com/dao-xyz/peerbit/commit/551da763788f45d0cf31d472531c477a10ac2eef) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in remote application confirmation for replication role and range updates.

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12
  - @peerbit/indexer-sqlite3@3.0.18
  - @peerbit/log@6.2.23
  - @peerbit/program@6.0.54
  - @peerbit/rpc@6.1.22

## 16.0.12

### Patch Changes

- Updated dependencies [[`b53f77c`](https://github.com/dao-xyz/peerbit/commit/b53f77cca577b17d19f3e67cc1610c7fa6c69a9f)]:
  - @peerbit/indexer-sqlite3@3.0.17
  - @peerbit/log@6.2.22
  - @peerbit/rpc@6.1.21

## 16.0.11

### Patch Changes

- [#1330](https://github.com/dao-xyz/peerbit/pull/1330) [`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prioritize freshly resolved and currently reachable block providers ahead of stale cached or historical replication candidates.

- [#1326](https://github.com/dao-xyz/peerbit/pull/1326) [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound shared-log gid peer history after trimming by carrying compact removed-gid facts through general native append transactions and reclaiming dead rows in bounded batches. Specialized document-index facts fallbacks remain unchanged for a follow-up slice.

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a), [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc)]:
  - @peerbit/blocks@4.2.12
  - @peerbit/log@6.2.21
  - @peerbit/program@6.0.53
  - @peerbit/rpc@6.1.21

## 16.0.10

### Patch Changes

- Updated dependencies []:
  - @peerbit/log@6.2.20
  - @peerbit/rpc@6.1.20

## 16.0.9

### Patch Changes

- [#1312](https://github.com/dao-xyz/peerbit/pull/1312) [`f193261`](https://github.com/dao-xyz/peerbit/commit/f1932614febe65346c88c5e9357e7ce27e4fc247) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add local advisory replication status snapshots and transition-only status events for soft storage objectives and under-replication. Preserve exact u64 endpoint ordering when measuring minimum range coverage.

## 16.0.8

### Patch Changes

- [#1309](https://github.com/dao-xyz/peerbit/pull/1309) [`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound receive-side rateless range materialization in JavaScript and both native
  backends through an explicit limited-range capability, fall back to paged index
  iteration when an older native package lacks that capability, fall back to
  simple sync on overflow, and page simple coordinate lookups without using
  `iterator.all()`.
- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11
  - @peerbit/log@6.2.20
  - @peerbit/program@6.0.52
  - @peerbit/indexer-sqlite3@3.0.16
  - @peerbit/rpc@6.1.20

## 16.0.7

### Patch Changes

- [#1307](https://github.com/dao-xyz/peerbit/pull/1307) [`5ab6073`](https://github.com/dao-xyz/peerbit/commit/5ab607322d438a432a0724020dab93aa7cbab9a1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound native shared-log containment indexing for wide replication ranges while
  preserving exact owner-sampling membership and ordering.

- [#1307](https://github.com/dao-xyz/peerbit/pull/1307) [`3f065ee`](https://github.com/dao-xyz/peerbit/commit/3f065ee82fb1449f77a20995dd8da2f2443a535f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Extract canonical rebalance query geometry into fixed-size task pages while preserving existing execution and history commit semantics.

- [#1307](https://github.com/dao-xyz/peerbit/pull/1307) [`b776562`](https://github.com/dao-xyz/peerbit/commit/b7765624ab661dc826eafeb163495e8ae426b542) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound native shared-log fallback sampling to linear endpoint-index work per
  cursor while preserving deterministic owner selection. Replace the synthetic
  maximum metadata sentinel with coordinate-only partitions so maximum-timestamp,
  high-Unicode identifiers remain in their correct fallback segment, and apply
  metadata tie-breaking across circularly aliased zero/MAX endpoints. Split the
  TypeScript directional fallback into disjoint monotone phases, treat exact
  directional equality as zero distance, and exclude the current range from
  same-owner adjacency queries. Keep prefetched join rows visible to iterator
  completion and pending counts so batched fallback scans cannot truncate them,
  drain `all()` through the ordered merge, and release buffered rows on close.

- [#1284](https://github.com/dao-xyz/peerbit/pull/1284) [`b8eb614`](https://github.com/dao-xyz/peerbit/commit/b8eb614e8715d2e179304c910beec235a385f197) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid scanning every replication range during native append when the exact
  resident owner count proves full-replica delivery cannot apply.

- [#1307](https://github.com/dao-xyz/peerbit/pull/1307) [`a0b992e`](https://github.com/dao-xyz/peerbit/commit/a0b992eafaf84b789f76c4e1893fe68f5314b920) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Make shared-log owner sampling independent of mixed-maturity range order and
  align TypeScript fallback tie-breaking with the native deterministic order.
- Updated dependencies []:
  - @peerbit/log@6.2.19
  - @peerbit/rpc@6.1.19

## 16.0.6

### Patch Changes

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51
  - @peerbit/log@6.2.19
  - @peerbit/rpc@6.1.19

## 16.0.5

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

- [#1266](https://github.com/dao-xyz/peerbit/pull/1266) [`a43b838`](https://github.com/dao-xyz/peerbit/commit/a43b8383f1f6d0d1ab8fc612dce08e4b22d6f265) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Drop a redundant full encoder copy per rateless-IBLT sync.

  `decoderFromCachedEncoder` cloned the cached encoder before calling
  `to_decoder()`, then freed the clone. `to_decoder` takes `&self` and clones the
  encoder state internally, so this produced two copies of the same buffer where
  one suffices. The encoder is roughly 48 bytes per entry in range, so a
  100k-entry range copied ~4.8 MB per StartSync purely to discard it.

  Behaviour is unchanged: the borrow already guarantees the cached encoder
  survives, which is what the clone was defending.

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/blocks@4.2.11
  - @peerbit/crypto@3.1.6
  - @peerbit/log@6.2.18
  - @peerbit/logger@2.0.2
  - @peerbit/program@6.0.50
  - @peerbit/pubsub@5.4.2
  - @peerbit/pubsub-interface@5.2.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/rpc@6.1.18
  - @peerbit/blocks-interface@2.1.6
  - @peerbit/any-store@2.2.15
  - @peerbit/indexer-interface@3.0.10
  - @peerbit/indexer-sqlite3@3.0.15

## 16.0.4

### Patch Changes

- [#1243](https://github.com/dao-xyz/peerbit/pull/1243) [`afd495e`](https://github.com/dao-xyz/peerbit/commit/afd495ec103726641cdc041141f948535c9999b4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Document why the `_gidPeersHistory` map cannot be released from the trim path. Comment only; no behavior change. The note records the growth shape (one row per distinct gid ever held, released only by prune, last-peer-drop, an explicit cache-clearing rebalance, and close/reset), why copying prune's whole-row delete onto trim would drop a live suppression memo and pay for the freed memory in redundant delivery and repair traffic, and what a correct bound would require.

## 16.0.3

### Patch Changes

- [#1240](https://github.com/dao-xyz/peerbit/pull/1240) [`683cecb`](https://github.com/dao-xyz/peerbit/commit/683cecbe4e2f952c83d05661ccf511770f80ebf6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound the native coordinate mutation-generation map with a hold-counted settle.

  The map previously grew one row per distinct entry hash ever committed or
  received and had no removal path, so it was monotone in lifetime throughput for
  the life of a SharedLog instance. Each row is now hold-counted: taking a
  rollback snapshot takes one hold per hash, and the token is settled at every
  point where it can no longer be rolled back, deleting the row at zero holds.
  Rollback semantics are unchanged - the generation gate still makes a superseded
  rollback a strict no-op - and a token that is never settled simply retains its
  row, which is the previous behavior.

## 16.0.2

### Patch Changes

- [#1237](https://github.com/dao-xyz/peerbit/pull/1237) [`444bb71`](https://github.com/dao-xyz/peerbit/commit/444bb711d7f2ff38c6c570adddcd743f5ed4055d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop the entry recency map from growing without bound. `_entryKnownPeerObservedAt` records when each peer was last seen to know an entry, but it is only ever read through a 30-second window, and nothing removed rows on the entry dimension — so a node accumulated one row per (gossiped hash, peer) for its whole uptime, including hashes it never held. Rows past the longest read horizon are now dropped on the write path. Behaviour is unchanged: the sole reader already treats an over-age row and an absent row identically.

## 16.0.1

### Patch Changes

- [#1230](https://github.com/dao-xyz/peerbit/pull/1230) [`37ccb2b`](https://github.com/dao-xyz/peerbit/commit/37ccb2b0ac646874c2f63e8e28fe8fef0c1e13cf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Post-B12 residue cleanup. Internal only — no runtime behavior changes and nothing removed from the package's public entry.

  Retires the last three legacy-named symbols: `revokePeerCapability`'s `reopenLegacy` parameter (it defaulted to true, had no else-arm and no caller ever overrode it; the body it guarded now runs unconditionally), the no-op `releaseLegacyBarrier` handle method left behind by the two-phase capability barrier, and `allowLegacyOrderedReplacementPairs`, which is renamed to `allowOrderedReplacementPairs` because the relaxation is not legacy machinery but a live rolling-upgrade allowance on the V2 Added path. All three live on private methods or on types outside the `.` export map, so the emitted public `.d.ts` is unchanged.

  Also deletes write-only state with no readers anywhere in the repo or the native bindings: `SharedLog._replicatorsReconciled` (declaration, three writes, and the after-open guard whose entire body was one of those writes) and `PIDReplicationController.prevMemoryUsage` / `prevTotalFactor`. The PID fields differ from the rest of this change in that they ARE visible in the emitted `.d.ts` — `PIDReplicationController` is reachable through a public field — so a type-level consumer reading them would break. Patch is still the honest level for fields that were never written to be read, but the visibility is called out rather than glossed. Four inert orphan bindings in the deprecated `role.ts` (the free `overlaps` helper, which is unrelated to the `ReplicationRangeIndexable` method of the same name, and the three `*_TYPE_VARIANT` byte constants) go with them; `@variant` registration depends on the decorated classes and on `replication.ts` importing the module, not on these bindings, and `role.js` is not re-exported from the package entry.

## 16.0.0

### Major Changes

- [#1228](https://github.com/dao-xyz/peerbit/pull/1228) [`3fad511`](https://github.com/dao-xyz/peerbit/commit/3fad511d278c5196cee8ba3e4750227f9ddff17c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Collapse the retired compatibility plumbing (B12 stage 5, final cleanup): the always-`undefined` residual `compatibility` getter on `SharedLog` is deleted (the open option itself was removed and rejects with `CompatibilityModeRetiredError` since the B12 major), together with the permanently-false internal compat gates, the compatibility-coupled domain/synchronizer defaulting arms (defaults are now unconditionally u64 + RatelessIBLT; `ReplicationDomainTime`, `createReplicationDomainHash("u32")` and explicit `syncronizer: SimpleSyncronizer` remain first-class options), the caller-free legacy-fallback sidecar in the V2 receive coordinator, the two-phase legacy capability barrier (adverts now promote on ACK; the advertisement handle keeps `releaseLegacyBarrier()` as a no-op), the deprecated `getRoleFromReplicationSegments` helper and the announcement-session rotation shell. Wire tombstones stay registered and exported; fingerprint canonicalization still constructs the legacy canonical forms locally (byte-stable, never sent).

- [#1227](https://github.com/dao-xyz/peerbit/pull/1227) [`a65b174`](https://github.com/dao-xyz/peerbit/commit/a65b1747dfbc69b391682d7671032e33342a1af6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Delete the dead legacy inbound replication-info machinery (B12 stage 4): the ResponseRole/All/Added/Stopped dispatch arms below the unconditional default-mode drop, the legacy apply handlers, the per-peer ordering watermark and the legacy-cutover probe. Default-mode nodes have dropped these frames before any side effect since the V2 migration, and no compatibility mode can open. The wire tombstones stay registered and exported so old frames still decode; the only surface change is the removal of the deprecated `toReplicationInfoMessage()` helper from the exported `ResponseRoleMessage` tombstone (its class, variant and fields are unchanged; the sole caller was the deleted dispatch conversion). Folds into the B12 major release train.

### Patch Changes

- [#1225](https://github.com/dao-xyz/peerbit/pull/1225) [`a472c8e`](https://github.com/dao-xyz/peerbit/commit/a472c8e674b93c3ea58bbe9732357f90dc30e25b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Delete the dead legacy outbound replication-info machinery (B12 stage 3): the legacy announcement broadcast tail with its retry/repair workers, the startup All/ResponseRole sends and request polling on subscription change, the legacy waitForReplicator request arm, and the close/drop empty-All broadcasts. Default-mode nodes never executed these paths since compatibility opens were retired. Internal-only: no exported symbol changes; the wire tombstones stay registered and exported, the V2 announcement/recovery stack is unchanged.

## 15.0.0

### Major Changes

- [#1223](https://github.com/dao-xyz/peerbit/pull/1223) [`6de3dd0`](https://github.com/dao-xyz/peerbit/commit/6de3dd046be4b7fa7d9ddf2c2f99544981b8ea4a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Internal replication announcements now flow as a neutral full/added/stopped mutation union instead of the retired legacy wire classes. The advanced `announce` callback option on `replicate()`/`startAnnounceReplicating()` receives the tagged mutation objects (`{ full: { segments } }` / `{ added: { segments } }`) instead of `AllReplicatingSegmentsMessage`/`AddedReplicationSegmentMessage` instances, and the internal `LegacyReplicationInfoMessage` type alias is no longer exported from the (non re-exported) `replication-info-v2-send` module. Wire bytes, sequencing and coalescing are unchanged; the legacy classes remain exported decode tombstones.

## 14.0.0

### Major Changes

- [#1220](https://github.com/dao-xyz/peerbit/pull/1220) [`4b0fa5a`](https://github.com/dao-xyz/peerbit/commit/4b0fa5a49a019892133688519204658c72f6c4d1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retire the pre-v10 replication-info network compatibility modes. `SharedLogOptions.compatibility` is removed; any explicitly-defined value passed at open — including 10, which previously behaved like the default — now rejects with `CompatibilityModeRetiredError` before any open-time side effect (an explicitly-present `undefined` stays accepted). The legacy wire variants [1,0]-[1,4] remain registered decode tombstones and published exports, so frames from old peers still decode (and are dropped by the default inbound guard); `ReplicationPingMessage` ([1,5]) is unaffected.

## 13.2.36

### Patch Changes

- [#1215](https://github.com/dao-xyz/peerbit/pull/1215) [`b100d9a`](https://github.com/dao-xyz/peerbit/commit/b100d9a640267b1abd806d18b8cd6bd99f00a779) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Escalate the persistent V2 recovery unpark delay against silent-but-subscribed peers (doubling per fruitless cycle, capped at 5 minutes, reset on any applied V2 progress), stop rotating a still-current capability grant on unpark so in-flight Fulls answering the pre-park challenge still apply, and coalesce session-less capability-triggered subscriber snapshot requests to one in flight per peer.

## 13.2.35

### Patch Changes

- [#1212](https://github.com/dao-xyz/peerbit/pull/1212) [`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use authenticated replication-info V2 by default while retaining legacy fallback for explicit pre-v10 compatibility opens, bind subscription events to their signed transport generation so reconnect handshakes cannot inherit stale capabilities, and establish both document-index and shared-log topics before reporting peer readiness.

- [#1214](https://github.com/dao-xyz/peerbit/pull/1214) [`ab270aa`](https://github.com/dao-xyz/peerbit/commit/ab270aaa65a767855747b88ab6c507ab385c6ae2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bootstrap default V2 replication waits from an authoritative subscriber snapshot when the target's SharedLog subscription is missing or departing.

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub@5.4.1
  - @peerbit/pubsub-interface@5.2.1
  - @peerbit/program@6.0.49
  - @peerbit/rpc@6.1.17
  - @peerbit/log@6.2.17

## 13.2.34

### Patch Changes

- [#1210](https://github.com/dao-xyz/peerbit/pull/1210) [`b6353df`](https://github.com/dao-xyz/peerbit/commit/b6353df56fcbf7e8b21be1720326f3089c4c4b4a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Make authenticated replication-info V2 negotiation and destination streams recover independently of legacy sidecars.

## 13.2.33

### Patch Changes

- [#1207](https://github.com/dao-xyz/peerbit/pull/1207) [`d01bbf7`](https://github.com/dao-xyz/peerbit/commit/d01bbf756997bdc2698ec473f303296121565c06) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Activate authenticated replication-info V2 receive/apply with session-bound negotiation, sender sequence ordering, lifecycle recovery, and permanent per-session legacy cutover.

## 13.2.32

### Patch Changes

- [#1205](https://github.com/dao-xyz/peerbit/pull/1205) [`141e34d`](https://github.com/dao-xyz/peerbit/commit/141e34d8baf6465a5acfb12452b20825340f841c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add signed receiver-led replication-info V2 negotiation and bounded per-peer sender streams while retaining legacy announcements for mixed-version peers.

## 13.2.31

### Patch Changes

- [#1203](https://github.com/dao-xyz/peerbit/pull/1203) [`599c185`](https://github.com/dao-xyz/peerbit/commit/599c1852f3c180042eefe09f9bc90ceb2df4f04b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Register the challenge-bound replication-info V2 decoder while keeping all replication announcements on the legacy wire format.

## 13.2.30

### Patch Changes

- [#1201](https://github.com/dao-xyz/peerbit/pull/1201) [`d79b2c8`](https://github.com/dao-xyz/peerbit/commit/d79b2c89a8cf8eb58339ea647122466c529203b5) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add repeatable per-peer synchronization state benchmarks and lifecycle regression coverage.

## 13.2.29

### Patch Changes

- [#1199](https://github.com/dao-xyz/peerbit/pull/1199) [`e5fd560`](https://github.com/dao-xyz/peerbit/commit/e5fd5605a874a5f66f2edae32506f50e2837f602) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep raw entry synchronization behavior consistent while simplifying the receive pipeline.

## 13.2.28

### Patch Changes

- [#1193](https://github.com/dao-xyz/peerbit/pull/1193) [`e4f6669`](https://github.com/dao-xyz/peerbit/commit/e4f66695c9478bc329c928370e214f0f6ea9b27d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep replacement repair-frontier runners owned when cancelled predecessors settle.

## 13.2.27

### Patch Changes

- Updated dependencies [[`be89e5f`](https://github.com/dao-xyz/peerbit/commit/be89e5f0b00d19b5ac495aec7fc3442273110b0e)]:
  - @peerbit/indexer-sqlite3@3.0.14
  - @peerbit/log@6.2.16
  - @peerbit/rpc@6.1.16

## 13.2.26

### Patch Changes

- Updated dependencies [[`4f1d192`](https://github.com/dao-xyz/peerbit/commit/4f1d1924c37d2f2a179576df1af24c606d06f176), [`7111c4e`](https://github.com/dao-xyz/peerbit/commit/7111c4e19ef37c60e515a20ff46270c61020a244)]:
  - @peerbit/indexer-sqlite3@3.0.13
  - @peerbit/log@6.2.15
  - @peerbit/rpc@6.1.16

## 13.2.25

### Patch Changes

- [#1186](https://github.com/dao-xyz/peerbit/pull/1186) [`e3af5bc`](https://github.com/dao-xyz/peerbit/commit/e3af5bc7974ccd8ef3e7effe819c3a9bbefa4337) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep global synchronization work limits charged until non-abortable lookups and response shipments settle, while releasing disconnected peers' per-generation quota and lifecycle state immediately.

- [#1184](https://github.com/dao-xyz/peerbit/pull/1184) [`c28d40e`](https://github.com/dao-xyz/peerbit/commit/c28d40e988f6958df373269a22c6fb75c1fec4e7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove obsolete SharedLog facade methods now that lifecycle, peer-session, announcement, liveness, coordinate, checked-prune, and synchronization state has a single owner.

## 13.2.24

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- [#1170](https://github.com/dao-xyz/peerbit/pull/1170) [`64813c2`](https://github.com/dao-xyz/peerbit/commit/64813c237699fd31488f380ddab20f4bd17c96e2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Copy coordinate metadata into exact-sized owned buffers, compact leader-selection recheck inputs, and isolate receive-role observer closures so replication state does not retain oversized exchange-message backing stores.

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/log@6.2.14
  - @peerbit/blocks@4.2.10
  - @peerbit/pubsub@5.4.0
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-sqlite3@3.0.12
  - @peerbit/pubsub-interface@5.2.0
  - @peerbit/rpc@6.1.16
  - @peerbit/program@6.0.48
  - @peerbit/blocks-interface@2.1.5
  - @peerbit/stream-interface@6.0.15
  - @peerbit/any-store@2.2.14
  - @peerbit/indexer-interface@3.0.9

## 13.2.23

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.9
  - @peerbit/pubsub@5.3.12
  - @peerbit/log@6.2.13
  - @peerbit/rpc@6.1.15
  - @peerbit/program@6.0.47

## 13.2.22

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11
  - @peerbit/program@6.0.46
  - @peerbit/rpc@6.1.14
  - @peerbit/log@6.2.12

## 13.2.21

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10
  - @peerbit/program@6.0.45
  - @peerbit/rpc@6.1.13
  - @peerbit/log@6.2.12

## 13.2.20

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub-interface@5.1.9
  - @peerbit/pubsub@5.3.9
  - @peerbit/log@6.2.12
  - @peerbit/program@6.0.44
  - @peerbit/rpc@6.1.12

## 13.2.19

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8
  - @peerbit/program@6.0.43
  - @peerbit/rpc@6.1.11
  - @peerbit/log@6.2.11

## 13.2.18

### Patch Changes

- [#1144](https://github.com/dao-xyz/peerbit/pull/1144) [`ef37392`](https://github.com/dao-xyz/peerbit/commit/ef37392690a7f7a491cad55de0f5cdc710280006) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recheck receive-side prune ownership after joins and fence stale retry cleanup from newer work.

## 13.2.17

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/pubsub@5.3.7
  - @peerbit/log@6.2.11
  - @peerbit/program@6.0.42
  - @peerbit/rpc@6.1.10
  - @peerbit/blocks@4.2.8
  - @peerbit/blocks-interface@2.1.4
  - @peerbit/pubsub-interface@5.1.8

## 13.2.16

### Patch Changes

- [#1140](https://github.com/dao-xyz/peerbit/pull/1140) [`5e0d87a`](https://github.com/dao-xyz/peerbit/commit/5e0d87a263a27aaac1c584ba1374363f6163941e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Gate raw Simple sync request variants on each remote peer's advertised capability so mixed-version peers fall back to legacy messages.

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973)]:
  - @peerbit/pubsub@5.3.6
  - @peerbit/program@6.0.41
  - @peerbit/rpc@6.1.9
  - @peerbit/log@6.2.10

## 13.2.15

### Patch Changes

- [#1135](https://github.com/dao-xyz/peerbit/pull/1135) [`807ed08`](https://github.com/dao-xyz/peerbit/commit/807ed08f794fd59442e7bab4d81f1ac8c5c7a17c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound count-based lookahead for hash-resolved full entries and raw JS blocks while preserving order and deduplication when a batch falls back. Caller-owned entries and individual entry size remain outside this count bound.

## 13.2.14

### Patch Changes

- [#1133](https://github.com/dao-xyz/peerbit/pull/1133) [`5e8d7ad`](https://github.com/dao-xyz/peerbit/commit/5e8d7adea2655824dbea0de0e39dd06296bf8457) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid materializing ancestor payloads while constructing non-native exchange-head reference hints.

## 13.2.13

### Patch Changes

- [#1128](https://github.com/dao-xyz/peerbit/pull/1128) [`0b349d8`](https://github.com/dao-xyz/peerbit/commit/0b349d8e8a81bb610a4c1ddfb8b7a7afad6fd0e8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Serialize replication-range mutations, validate bounded owner snapshots, and reconcile ambiguous durable writes before publishing ownership changes. Fence append planning, checked-prune deletion and callbacks, adaptive role changes, explicit fixed-role replacements, repair, warmup, and announcements across ownership failure and close or reopen boundaries.

- [#1128](https://github.com/dao-xyz/peerbit/pull/1128) [`61c218a`](https://github.com/dao-xyz/peerbit/commit/61c218a91fe8598c5655d1ca1e8782757c6b6436) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Isolate Rateless IBLT synchronization by target and sender, route oversized boundary batches directly through Rateless sync, preserve an active per-target transfer across overlapping repair batches, bound process admissions, sequence gaps, symbol work, response inspection, and active response delivery, fall back to Simple sync on exhaustion or timeout, and reliably release native encoder and decoder resources. Oversized coded-symbol batches are rejected during deserialization before allocation.

- [#1132](https://github.com/dao-xyz/peerbit/pull/1132) [`5a10560`](https://github.com/dao-xyz/peerbit/commit/5a10560e3d09e41e671d78eb3fca149c538d5c15) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Correlate checked-prune grants with exact per-generation IDs and authenticated peers, then revalidate ownership and quorum at the serialized delete boundary. Revoke stale receipts across peer churn, retain expired background handoffs in a bounded low-rate audit, and prune newly exposed parents through independent nonrecursive generations.

  This is a fail-closed protocol cutover: legacy uncorrelated prune messages no longer authorize deletion. During a mixed-version rollout, peers retain extra copies until every participant in a handoff has upgraded.

- [#1128](https://github.com/dao-xyz/peerbit/pull/1128) [`5318cd5`](https://github.com/dao-xyz/peerbit/commit/5318cd5811b7d70adb7ba53398cbbf9700aa6953) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound Simple sync response authorization and active delivery, capacity waiters, coordinate resolution, incoming claim and resolver work, retry scans, and per-target retry fanout; give admitted new claimants a prompt request, propagate cancellation through delivery, and use indexed expiry and cleanup paths for abandoned work. Response authorization now follows cross-caller conflicts through request delivery and payload success or failure, retains non-abortable transport work across lifecycle rollover, and starts its response deadline only after a request is sent. Coordinate request frames are now limited to 1,024 symbols, and larger custom sender chunk settings are clamped to that receiver work limit.

- Updated dependencies []:
  - @peerbit/log@6.2.10
  - @peerbit/rpc@6.1.8

## 13.2.12

### Patch Changes

- [#1116](https://github.com/dao-xyz/peerbit/pull/1116) [`02efd08`](https://github.com/dao-xyz/peerbit/commit/02efd08c1d06a58ea8f42b5fbce7e62598cbad90) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound replication-range rebalance work during rapid replacement and full-reset bursts while preserving retired geometry, mode transitions, and deterministic range history.

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store@2.2.13
  - @peerbit/log@6.2.10
  - @peerbit/blocks@4.2.7
  - @peerbit/program@6.0.40
  - @peerbit/pubsub@5.3.5
  - @peerbit/rpc@6.1.8

## 13.2.11

### Patch Changes

- [#1088](https://github.com/dao-xyz/peerbit/pull/1088) [`92f4d9d`](https://github.com/dao-xyz/peerbit/commit/92f4d9d73ae2fd0a8477dc850829058943bf08cf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow directed shared-log delivery to select a transport priority.

- [#1108](https://github.com/dao-xyz/peerbit/pull/1108) [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound unsolicited raw direct-block responses by retained and pending entries
  and bytes, copy only the block range, and require CID integrity validation
  before cache admission or provider learning. Decoding codecs such as DAG-CBOR
  remain on the requested-read path and are never eagerly materialized. Add
  matching TypeScript/rust-core accounting and TTL behavior plus local telemetry.
  SharedLog now leaves eager retention off unless callers explicitly enable it;
  the requested-read path and wire protocol are unchanged.

- [#1109](https://github.com/dao-xyz/peerbit/pull/1109) [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose bounded eager block-cache telemetry and a detached native-graph runtime snapshot through the public shared-log API.

- [#1097](https://github.com/dao-xyz/peerbit/pull/1097) [`a21a308`](https://github.com/dao-xyz/peerbit/commit/a21a308310b9d50a3489f0fe1fbf3595b7c81f57) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Repair silently dropped best-effort replication announcements with an
  eight-peer, fairly rotating cohort of acknowledged full-state transport
  deliveries. Each mutation generation performs at most three attempts per
  target, and newer state preempts stale in-flight sends. Acknowledgement confirms
  delivery of the signed envelope rather than receiver-local application.

- [#1122](https://github.com/dao-xyz/peerbit/pull/1122) [`c3aa1ed`](https://github.com/dao-xyz/peerbit/commit/c3aa1ed8c7ea288b4172c2d4d3b71065b50e0faf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Serialize and coalesce delayed join-warmup retries per peer so large late-join synchronization does not accumulate overlapping full-backlog sends. The retry window and wire protocol remain unchanged. This releases the Peerbit-side fix from [#1117](https://github.com/dao-xyz/peerbit/issues/1117).

- [#1099](https://github.com/dao-xyz/peerbit/pull/1099) [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose a validated `pubsubUploadLimitBps` runtime option through `Peerbit.create` and the browser node `PeerProvider`, applying it to root and node pubsub shard channels and as the overridable default for opted-in SharedLog fanout channels.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/cache@3.1.1
  - @peerbit/blocks-interface@2.1.3
  - @peerbit/pubsub@5.3.4
  - @peerbit/log@6.2.9
  - @peerbit/program@6.0.39
  - @peerbit/rpc@6.1.7

## 13.2.10

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks@4.2.5
  - @peerbit/pubsub@5.3.3
  - @peerbit/log@6.2.8
  - @peerbit/rpc@6.1.6
  - @peerbit/program@6.0.38

## 13.2.9

### Patch Changes

- [#1062](https://github.com/dao-xyz/peerbit/pull/1062) [`4cd90bf`](https://github.com/dao-xyz/peerbit/commit/4cd90bf66218c48d59b13e89e1861268bc33291d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Drain admitted pubsub subscription callbacks and abort generation-owned replication-info sends before terminal teardown. Old request snapshots can no longer publish after reopen, and subscription plus legacy-role replies reuse one replication snapshot.

## 13.2.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/log@6.2.7
  - @peerbit/program@6.0.37
  - @peerbit/rpc@6.1.5
  - @peerbit/blocks@4.2.4
  - @peerbit/blocks-interface@2.1.2
  - @peerbit/pubsub@5.3.2
  - @peerbit/pubsub-interface@5.1.7
  - @peerbit/stream-interface@6.0.13
  - @peerbit/any-store@2.2.12
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/indexer-sqlite3@3.0.11

## 13.2.7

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

- [#1040](https://github.com/dao-xyz/peerbit/pull/1040) [`2e145c3`](https://github.com/dao-xyz/peerbit/commit/2e145c316ccc275006b5daa160f2165ca1c9f1a6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid rewriting the complete native durable block snapshot on every program close. Rust-backed sublevels can now defer close-time compaction below an explicit journal threshold while preserving crash-safe WAL recovery, generic store defaults, and immutable cached-sublevel policies.

- [#1041](https://github.com/dao-xyz/peerbit/pull/1041) [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retry timed-out replication announcements from an authoritative current-state snapshot while preserving explicit caller errors, adaptive scheduling, and shutdown ordering. Make fixed-interval debouncer shutdown terminal so queued work cannot restart after close.

- [#1052](https://github.com/dao-xyz/peerbit/pull/1052) [`8f14ebb`](https://github.com/dao-xyz/peerbit/commit/8f14ebbbb2ee529317e27e1f810d5541bb17cf05) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Route new entries to strict range replicators when they intersect the entry coordinates, even when strict ranges are excluded from the full-replica fallback. This restores live document-stream delivery without broadcasting each append to every peer.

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
- Updated dependencies [[`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`d6d5990`](https://github.com/dao-xyz/peerbit/commit/d6d5990be931ebd46cd4b433b294bb93ce1f5f91), [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - @peerbit/pubsub@5.3.1
  - @peerbit/rpc@6.1.4
  - @peerbit/program@6.0.36
  - @peerbit/log@6.2.6
  - @peerbit/blocks@4.2.3
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/indexer-sqlite3@3.0.10
  - @peerbit/any-store@2.2.11
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/blocks-interface@2.1.1
  - @peerbit/pubsub-interface@5.1.6
  - @peerbit/stream-interface@6.0.12
  - @peerbit/cache@3.1.0

## 13.2.6

### Patch Changes

- Updated dependencies [[`618299f`](https://github.com/dao-xyz/peerbit/commit/618299fcfc27ec7512e15b0395211b1ef9043613), [`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8), [`0d7f324`](https://github.com/dao-xyz/peerbit/commit/0d7f324cb28a759b0aa6d9b2c9d970a383849e08)]:
  - @peerbit/log@6.2.5
  - @peerbit/blocks@4.2.2
  - @peerbit/indexer-sqlite3@3.0.9
  - @peerbit/indexer-interface@3.0.6
  - @peerbit/program@6.0.35
  - @peerbit/rpc@6.1.3

## 13.2.5

### Patch Changes

- [#1016](https://github.com/dao-xyz/peerbit/pull/1016) [`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Durable persistence for native-backbone nodes: a native node started with a storage directory now survives a clean stop/restart with its replication coordinates and entry blocks intact.
  - Auto-derive per-program coordinate persistence from the client `directory` (previously only active if a caller passed `coordinatePersistence` explicitly). Namespaced per program under `<directory>/coordinates/<hex(log.id)>`; Node fs and browser OPFS backends. Backward-compatible: an explicitly-passed config still wins, and memory-only nodes are unchanged.
  - Make the native-backbone block store durable via a write-through wrapper over the wasm hot store and a durable `AnyBlockStore` (the same per-program `storage.sublevel("blocks")` the non-native path uses). The wasm store stays cold on open and is repopulated lazily from durable storage as log reads walk the DAG, preserving the resident-coordinate-state fast path. This closes the gap where entry blocks lived only in wasm memory when the native backbone was active, so a native node could not reopen its program after restart.
  - `@peerbit/program`: expose the optional `directory` on the `Client` interface (already set by `Peerbit`), so shared-log can derive durable per-program paths type-safely.

  Scope note: covers clean stop/restart. Hard-kill crash-consistency (flush ordering across the block store, heads index, and coordinate WAL) is a follow-up.

- [#1017](https://github.com/dao-xyz/peerbit/pull/1017) [`149ea9e`](https://github.com/dao-xyz/peerbit/commit/149ea9e79a1f1f08165d1eb8b2b0bcead62e68cb) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add a cross-backend wire conformance test: a pure-native (rust) peer and an all-default (JS) peer that sync over the frozen wire must converge to byte-identical log state (identical content-addressed entry hashes, gids, values and heads), not merely the same entry count. The existing mixed-pair test asserted `log.length` only, which would not catch a native encoder emitting a subtly different but still-valid frame. Test-only.

- [#1023](https://github.com/dao-xyz/peerbit/pull/1023) [`a4f8646`](https://github.com/dao-xyz/peerbit/commit/a4f864641eaa1cb3578a6cfb93a2ba66f58adaac) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Make the `getReceivedHeads` test helper backend-agnostic so the native
  `[default, native]` conformance leg (`PEERBIT_SHARED_LOG_RUST_CORE=1`) folds in
  the `redundancy > only sends entries once` family (4 variants × 2 setups). The
  helper now counts heads from both `ExchangeHeadsMessage` (JS wire) and
  `RawExchangeHeadsMessage` (native raw exchange) at the same per-entry
  granularity, and the companion repair-hint exclusion filter these tests use was
  made backend-agnostic (`isRepairHintExchangeHeadsMessage`) so native repair
  hints do not leak into the no-redundancy count. Both changes are no-ops for the
  default (JS) count; the native leg goes from 139 to 147 passing, 0 failing.
  Test-only.

- [#1022](https://github.com/dao-xyz/peerbit/pull/1022) [`b70ae74`](https://github.com/dao-xyz/peerbit/commit/b70ae7426b90a6077ce329ad119803b5a9d58e51) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Tolerate a block-less native graph head in `getHeads(true)` instead of crashing.

  The native log graph can list a HEAD whose block is not materialized in the store: pruning a child promotes its (possibly block-less) parent to a head (rust `LogGraphIndex.delete` -> `set_head`, which only consults the graph's entry map, never the block store). Resolving that head in full (`EntryIndex.getHeads(true)`, reached from `SharedLog.startAnnounceReplicating` -> `ensureCurrentHeadCoordinatesIndexed`) threw `Failed to load entry from head with hash: <h>` on the native backbone, where the JS path already tolerates a missing block. This was a hybrid-fleet robustness gap.
  - `@peerbit/log`: the native-graph head-resolution path (`EntryIndex.iterateNativeHashes`, the resolve-in-full branch) now defaults `ignoreMissing` to `true`, mirroring `resolveMany`'s own `ignoreMissing` branch and the shallow (`getShallow`) fallback the non-full path already uses. A block-less head is skipped (left non-authoritative, not force-materialized) rather than crashing. Callers that explicitly pass `ignoreMissing: false` still opt out. The change is confined to the native-graph branch and is a no-op for the default (JS) backend, which never enters it.
  - `@peerbit/shared-log`: make the native-backbone write-through block store's `has()` consistent with `getMany()`/`hasMany()` by falling back to the durable store on a native (wasm-map) miss, so presence checks and resolves agree. `Blocks.has` is declared `MaybePromise<boolean>`, so returning a promise is contract-compatible.

- [#1021](https://github.com/dao-xyz/peerbit/pull/1021) [`e072d9e`](https://github.com/dao-xyz/peerbit/commit/e072d9ea466fd09ee79ba6c488c91dd58852deaf) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-vs-default parity for live-replicated head entries.

  On the native shared-log path a live-replicated HEAD is cached in the entry index as a lazy `PreparedRawExchangeEntry` wrapper (it keeps the block bytes in wasm and only exposes generic getters). Its `_meta`/`_payload`/`_signatures` fields stay undefined, so a read of that head returned a hollow object: field consumers saw `undefined`, and because `EntryV0.equals` is gated on `other instanceof EntryV0`, comparisons were asymmetric (`jsEntry.equals(head)` was `false` while `head.equals(jsEntry)` was `true`). The default backend caches heads as full `EntryV0`, so this divergence was native-only. The underlying block was always fully present and decodable — only the cached JS object was hollow.
  - `@peerbit/log`: add a generic `Entry.toMaterialized()` capability (a no-op returning `this` on the concrete `EntryV0`, so the default backend is unchanged). The entry index calls it at the read/resolve cache boundary and writes the materialized entry back into the cache, so a resolved head is always a full entry and the hot head is not re-decoded on subsequent reads.
  - `@peerbit/shared-log`: `PreparedRawExchangeEntry` overrides `toMaterialized()` to decode itself into its full `EntryV0`.

  Materialization happens only at the read boundary; the wire/sync fusion path caches heads via `put` but never resolves them, so it stays lazy (no block-byte materialization on send/receive).

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4), [`b9059e2`](https://github.com/dao-xyz/peerbit/commit/b9059e209c540fd8434e42da70850ea8ac9f7493), [`b70ae74`](https://github.com/dao-xyz/peerbit/commit/b70ae7426b90a6077ce329ad119803b5a9d58e51), [`e072d9e`](https://github.com/dao-xyz/peerbit/commit/e072d9ea466fd09ee79ba6c488c91dd58852deaf)]:
  - @peerbit/program@6.0.34
  - @peerbit/log@6.2.4
  - @peerbit/rpc@6.1.2

## 13.2.4

### Patch Changes

- Updated dependencies []:
  - @peerbit/log@6.2.3
  - @peerbit/rpc@6.1.1

## 13.2.3

### Patch Changes

- [#1006](https://github.com/dao-xyz/peerbit/pull/1006) [`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fix native-backbone handling of entries with next-dependencies and surface RPC codec failures
  - blocks: RemoteBlocks exposes `putKnownManyColumns` (delegating to its local store) when the local store supports it, so the log's columnar raw-receive fast path keeps engaging through the wrapper.
  - shared-log: always open the log on RemoteBlocks (whose local layer already is the native block store when the backbone is active). A replicate:false observer previously got the raw native store, which drops the remote options joins rely on — syncing a head whose parents were not local reported "sync OK" while persisting nothing, so a subsequent `log.get(head)` missed and document resolution returned null (hit by any `remote: { replicate: true }` document query for a head with `meta.next`, e.g. file-share ready-manifests).
  - log: prepared native entries built with `cachePreparedEntries: false` now remember their signer, so `entry.publicKeys` works even while payload/signature bytes live only in the native store. Chained puts (`meta: { next: [...] }`) previously crashed with "Missing data" when the document index commit read the hollow entry's public keys.
  - document: the `keep: "self"` predicate now resolves signer keys via `getPublicKeys` (tolerant of prepared native entries) instead of the throwing `signatures` getter, and treats an unknowable signer as not-ours instead of failing the prune evaluation.
  - rpc: BorshErrors past the envelope decode are no longer swallowed as "message for a different namespace" — they are logged with their stage (request decode, response encode/decode) and dispatched as a typed `codecError` event, so payloads that fail to (de)serialize no longer disappear into silent request timeouts.

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1
  - @peerbit/log@6.2.3
  - @peerbit/rpc@6.1.1
  - @peerbit/program@6.0.33

## 13.2.2

### Patch Changes

- Updated dependencies []:
  - @peerbit/log@6.2.2
  - @peerbit/blocks@4.2.0
  - @peerbit/rpc@6.1.0

## 13.2.1

### Patch Changes

- Updated dependencies []:
  - @peerbit/log@6.2.1
  - @peerbit/rpc@6.1.0

## 13.2.0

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
  - @peerbit/log@6.2.0
  - @peerbit/blocks-interface@2.1.0
  - @peerbit/blocks@4.2.0
  - @peerbit/cache@3.1.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/rpc@6.1.0
  - @peerbit/program@6.0.32
  - @peerbit/pubsub-interface@5.1.5
  - @peerbit/stream-interface@6.0.11
  - @peerbit/any-store@2.2.10
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/indexer-sqlite3@3.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.0 to 1.0.1
    - @peerbit/log bumped from 1.0.0 to 1.0.1
    - @peerbit/rpc bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.0 to ^1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.1 to 1.0.2
    - @peerbit/rpc bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.1 to ^1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.2 to 1.0.3
    - @peerbit/rpc bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.2 to ^1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.1 to 1.0.2
    - @peerbit/log bumped from 1.0.3 to 1.0.4
    - @peerbit/rpc bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.3 to ^1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.5 to 1.0.6
    - @peerbit/rpc bumped from 1.0.5 to 1.0.6
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.5 to ^1.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.3 to 1.0.4
    - @peerbit/log bumped from 1.0.6 to 1.0.7
    - @peerbit/rpc bumped from 1.0.6 to 1.0.7
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.6 to ^1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.7 to 1.0.8
    - @peerbit/rpc bumped from 1.0.7 to 1.0.8
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.7 to ^1.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.8 to 1.0.9
    - @peerbit/rpc bumped from 1.0.8 to 1.0.9
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.8 to ^1.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 1.0.9 to 1.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.10 to 1.0.11
    - @peerbit/rpc bumped from 1.0.11 to 1.0.12
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.10 to ^1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 1.0.11 to 1.0.12
    - @peerbit/rpc bumped from 1.0.12 to 1.0.13
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.11 to ^1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.0.0 to 2.1.0
    - @peerbit/log bumped from 1.0.14 to 1.0.15
    - @peerbit/rpc bumped from 2.0.0 to 2.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.14 to ^1.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.0 to 2.2.1
    - @peerbit/log bumped from 2.0.0 to 2.0.1
    - @peerbit/rpc bumped from 2.1.0 to 2.1.1
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.16 to ^1.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.1 to 2.2.2
    - @peerbit/log bumped from 2.0.1 to 2.0.2
    - @peerbit/rpc bumped from 2.1.1 to 2.1.2
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.17 to ^1.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.0.2 to 2.0.3
    - @peerbit/rpc bumped from 2.1.2 to 2.1.3
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.18 to ^1.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.3 to 2.2.4
    - @peerbit/log bumped from 2.0.4 to 2.0.5
    - @peerbit/rpc bumped from 2.1.4 to 2.1.5
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.20 to ^1.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.4 to 2.2.5
    - @peerbit/log bumped from 2.0.5 to 2.0.6
    - @peerbit/rpc bumped from 2.1.5 to 2.1.6
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.21 to ^1.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.0.6 to 2.0.7
    - @peerbit/rpc bumped from 2.1.6 to 2.1.7
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.22 to ^1.0.23

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.1.1 to 2.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.1 to 2.3.2
    - @peerbit/log bumped from 2.1.3 to 2.1.4
    - @peerbit/rpc bumped from 2.1.10 to 2.1.11
    - @peerbit/time bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.26 to ^1.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.1.4 to 2.1.5
    - @peerbit/rpc bumped from 2.1.11 to 2.1.12
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.27 to ^1.0.28

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.1.5 to 2.1.6
    - @peerbit/rpc bumped from 2.1.12 to 2.1.13
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.28 to ^1.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.1.6 to 2.1.7
    - @peerbit/rpc bumped from 2.1.13 to 2.1.14
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.29 to ^1.0.30

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.0 to 2.4.1
    - @peerbit/log bumped from 2.1.8 to 2.1.9
    - @peerbit/rpc bumped from 2.1.15 to 2.1.16
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.31 to ^1.0.32

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.4.1 to 2.4.2
    - @peerbit/log bumped from 2.1.9 to 2.1.10
    - @peerbit/rpc bumped from 2.1.16 to 2.1.17
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.32 to ^1.0.33

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.0 to 3.0.1
    - @peerbit/log bumped from 3.0.0 to 3.0.1
    - @peerbit/rpc bumped from 3.0.0 to 3.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.0 to ^2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.2 to 3.0.3
    - @peerbit/log bumped from 3.0.2 to 3.0.3
    - @peerbit/rpc bumped from 3.0.2 to 3.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.2 to ^2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.3 to 3.0.4
    - @peerbit/log bumped from 3.0.3 to 3.0.4
    - @peerbit/rpc bumped from 3.0.3 to 3.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.3 to ^2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.4 to 3.0.5
    - @peerbit/rpc bumped from 3.0.4 to 3.0.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.4 to ^2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.7 to 3.0.8
    - @peerbit/rpc bumped from 3.0.7 to 3.0.8
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.7 to ^2.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.9 to 3.0.10
    - @peerbit/log bumped from 3.0.11 to 3.0.12
    - @peerbit/rpc bumped from 3.0.11 to 3.0.12
    - @peerbit/time bumped from 2.0.3 to 2.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.11 to ^2.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.15 to 3.0.16
    - @peerbit/log bumped from 3.0.18 to 3.0.19
    - @peerbit/rpc bumped from 3.0.18 to 3.0.19
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.18 to ^2.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.16 to 3.0.17
    - @peerbit/log bumped from 3.0.19 to 3.0.20
    - @peerbit/rpc bumped from 3.0.19 to 3.0.20
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.19 to ^2.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.17 to 3.0.18
    - @peerbit/log bumped from 3.0.21 to 3.0.22
    - @peerbit/rpc bumped from 3.0.20 to 3.0.21
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.20 to ^2.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.18 to 3.0.19
    - @peerbit/log bumped from 3.0.22 to 3.0.23
    - @peerbit/rpc bumped from 3.0.21 to 3.0.22
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.21 to ^2.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.24 to 3.0.25
    - @peerbit/rpc bumped from 3.0.23 to 3.0.24
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.23 to ^2.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.0 to 4.0.1
    - @peerbit/log bumped from 3.0.27 to 3.0.28
    - @peerbit/rpc bumped from 4.0.0 to 4.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.26 to ^2.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.2 to 4.0.3
    - @peerbit/log bumped from 3.0.29 to 3.0.30
    - @peerbit/rpc bumped from 4.0.2 to 4.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.28 to ^2.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.3 to 4.0.4
    - @peerbit/log bumped from 3.0.30 to 3.0.31
    - @peerbit/rpc bumped from 4.0.3 to 4.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.29 to ^2.0.30

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.4 to 4.0.5
    - @peerbit/log bumped from 3.0.31 to 3.0.32
    - @peerbit/rpc bumped from 4.0.4 to 4.0.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.30 to ^2.0.31

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.5 to 4.0.6
    - @peerbit/log bumped from 3.0.32 to 3.0.33
    - @peerbit/rpc bumped from 4.0.5 to 4.0.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.31 to ^2.0.32

## [13.1.18](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.17...shared-log-v13.1.18) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.1.1
    - @peerbit/program bumped to 6.0.31
    - @peerbit/rpc bumped to 6.0.35
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.35

## [13.1.17](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.16...shared-log-v13.1.17) (2026-05-26)

### Bug Fixes

- **shared-log:** dedupe sync coordinate aliases ([61a4b8d](https://github.com/dao-xyz/peerbit/commit/61a4b8d232cfb05b6a884062c80518dafe2afb46))
- **shared-log:** dedupe sync coordinate aliases ([359ccc3](https://github.com/dao-xyz/peerbit/commit/359ccc3366cbe5d1e34657bac605c8e1eb6ffdaa))
- **shared-log:** keep checked prune live through slow handoff ([fac9bb5](https://github.com/dao-xyz/peerbit/commit/fac9bb55f4b5b45c9c8d1249d90e32c59846b36d))
- **shared-log:** keep checked prune live through slow handoff ([524e7ae](https://github.com/dao-xyz/peerbit/commit/524e7aee067d1b55fdb839db21707b46c44c77c1))
- **shared-log:** prioritize foreground traffic over sync ([3521b8c](https://github.com/dao-xyz/peerbit/commit/3521b8c0ee7f7fe89afe16d4025360f0afa45bad))
- **shared-log:** prioritize foreground traffic over sync ([f0ecd02](https://github.com/dao-xyz/peerbit/commit/f0ecd028ef0db60cc2101f73823beed3d92b62c6))
- **shared-log:** stabilize part 7 replication churn ([6339e80](https://github.com/dao-xyz/peerbit/commit/6339e8039231e5fa87f3a57c59b631face8926ae))
- **shared-log:** stabilize part 7 replication churn ([64f4691](https://github.com/dao-xyz/peerbit/commit/64f4691cf98f7e6576273cd3736a5b5f12dd9f1e))

### Refactors

- **shared-log:** centralize priority semantics ([bd05005](https://github.com/dao-xyz/peerbit/commit/bd05005a50b0e0d98cb12a03d3227f7d6d2ed277))
- **shared-log:** centralize priority semantics ([041c962](https://github.com/dao-xyz/peerbit/commit/041c962be235749d35ca198592341623e9d649b5))
- **shared-log:** coordinate checked prune sessions ([583107a](https://github.com/dao-xyz/peerbit/commit/583107aa616138958258e088514e1644624a5756))
- **shared-log:** coordinate checked prune sessions ([2194576](https://github.com/dao-xyz/peerbit/commit/21945768db8d637e17bb84367981cf001e3425e2))
- **shared-log:** extract checked prune coordinator ([5569f12](https://github.com/dao-xyz/peerbit/commit/5569f120356b9ea76f147243ab81e0117ed06092))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/blocks-interface bumped to 2.0.12
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/indexer-sqlite3 bumped to 3.0.7
    - @peerbit/log bumped to 6.1.0
    - @peerbit/program bumped to 6.0.30
    - @peerbit/pubsub bumped to 5.2.11
    - @peerbit/pubsub-interface bumped to 5.1.4
    - @peerbit/rpc bumped to 6.0.34
    - @peerbit/stream-interface bumped to 6.0.10
  - devDependencies
    - @peerbit/indexer-rust bumped to 1.0.0
    - @peerbit/test-utils bumped to 3.0.34

## [13.1.16](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.15...shared-log-v13.1.16) (2026-05-05)

### Bug Fixes

- improve remote reads under contention ([db27286](https://github.com/dao-xyz/peerbit/commit/db27286a7b91a9ec9d53babb7cd48e2c9e58d0b9))
- prevent stream priority stalls under backpressure ([c0a7308](https://github.com/dao-xyz/peerbit/commit/c0a7308237573f6128de99c2a12eb1ee07a84ba5))
- **shared-log:** preserve churn repair frontier ([e1c061f](https://github.com/dao-xyz/peerbit/commit/e1c061fd9df283f559bac0785eb7301794d1a208))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
    - @peerbit/log bumped to 6.0.35
    - @peerbit/program bumped to 6.0.29
    - @peerbit/pubsub bumped to 5.2.10
    - @peerbit/rpc bumped to 6.0.33
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.33

## [13.1.15](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.14...shared-log-v13.1.15) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
    - @peerbit/log bumped to 6.0.34
    - @peerbit/program bumped to 6.0.28
    - @peerbit/pubsub bumped to 5.2.9
    - @peerbit/rpc bumped to 6.0.32
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.32

## [13.1.14](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.13...shared-log-v13.1.14) (2026-05-04)

### Bug Fixes

- **shared-log:** cancel stale checked prune on local leadership ([e5e5ce9](https://github.com/dao-xyz/peerbit/commit/e5e5ce9c9765fee1751583943f061e9159cbb908))
- **shared-log:** cancel stale checked prune on local leadership ([36b6d25](https://github.com/dao-xyz/peerbit/commit/36b6d2525d15f7a8f2ad2ca38c641979ad8bd09e))

## [13.1.13](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.12...shared-log-v13.1.13) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
    - @peerbit/log bumped to 6.0.33
    - @peerbit/program bumped to 6.0.27
    - @peerbit/pubsub bumped to 5.2.8
    - @peerbit/rpc bumped to 6.0.31
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.31

## [13.1.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.11...shared-log-v13.1.12) (2026-05-02)

### Bug Fixes

- stabilize file-share large transfer paths ([#762](https://github.com/dao-xyz/peerbit/issues/762)) ([66116f4](https://github.com/dao-xyz/peerbit/commit/66116f432279f4ed5e9b32abab041fa89ad3e22e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
    - @peerbit/log bumped to 6.0.32
    - @peerbit/program bumped to 6.0.26
    - @peerbit/pubsub bumped to 5.2.7
    - @peerbit/rpc bumped to 6.0.30
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.30

## [13.1.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.10...shared-log-v13.1.11) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/blocks-interface bumped to 2.0.11
    - @peerbit/log bumped to 6.0.31
    - @peerbit/program bumped to 6.0.25
    - @peerbit/pubsub bumped to 5.2.6
    - @peerbit/pubsub-interface bumped to 5.1.3
    - @peerbit/rpc bumped to 6.0.29
    - @peerbit/stream-interface bumped to 6.0.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.29

## [13.1.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.9...shared-log-v13.1.10) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.30

## [13.1.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.8...shared-log-v13.1.9) (2026-05-01)

### Bug Fixes

- **document:** classify remote results by shape ([6afe1c2](https://github.com/dao-xyz/peerbit/commit/6afe1c2e5814a4f2e47f11b30360fb7bb1905f09))
- **shared-log:** prune stale heads after topology changes ([89e20a2](https://github.com/dao-xyz/peerbit/commit/89e20a2e0b4050aefdf15c77b499e76b9f600618))

## [13.1.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.7...shared-log-v13.1.8) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.29
    - @peerbit/program bumped to 6.0.24
    - @peerbit/pubsub bumped to 5.2.5
    - @peerbit/rpc bumped to 6.0.28
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.28

## [13.1.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.6...shared-log-v13.1.7) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.28
    - @peerbit/program bumped to 6.0.23
    - @peerbit/pubsub bumped to 5.2.4
    - @peerbit/rpc bumped to 6.0.27
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.27

## [13.1.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.5...shared-log-v13.1.6) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/blocks-interface bumped to 2.0.10
    - @peerbit/log bumped to 6.0.27
    - @peerbit/program bumped to 6.0.22
    - @peerbit/pubsub bumped to 5.2.3
    - @peerbit/pubsub-interface bumped to 5.1.2
    - @peerbit/rpc bumped to 6.0.26
    - @peerbit/stream-interface bumped to 6.0.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.26

## [13.1.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.4...shared-log-v13.1.5) (2026-04-30)

### Bug Fixes

- **shared-log:** widen underfilled leader filters ([#748](https://github.com/dao-xyz/peerbit/issues/748)) ([dd690f7](https://github.com/dao-xyz/peerbit/commit/dd690f7386eb69928ecb11faa817e58b36256d4b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.26
    - @peerbit/program bumped to 6.0.21
    - @peerbit/pubsub bumped to 5.2.2
    - @peerbit/rpc bumped to 6.0.25
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.25

## [13.1.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.3...shared-log-v13.1.4) (2026-04-29)

### Bug Fixes

- **shared-log:** merge direct peers into subscriber discovery ([68c178e](https://github.com/dao-xyz/peerbit/commit/68c178e90dc77c306d7f5a719f705f267d4db936))
- **shared-log:** merge direct peers into subscriber discovery ([cc5d363](https://github.com/dao-xyz/peerbit/commit/cc5d3636485658028bdb4ab7ef66e9de05253037))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/blocks-interface bumped to 2.0.9
    - @peerbit/log bumped to 6.0.25
    - @peerbit/program bumped to 6.0.20
    - @peerbit/pubsub bumped to 5.2.1
    - @peerbit/rpc bumped to 6.0.24
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.24

## [13.1.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.2...shared-log-v13.1.3) (2026-04-28)

### Bug Fixes

- **blocks:** widen in-flight provider hints ([a4416b7](https://github.com/dao-xyz/peerbit/commit/a4416b752783bb4dd199f72d263916416e49c39f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1
    - @peerbit/log bumped to 6.0.24
    - @peerbit/program bumped to 6.0.19
    - @peerbit/rpc bumped to 6.0.23
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.23

## [13.1.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.1...shared-log-v13.1.2) (2026-04-27)

### Bug Fixes

- **shared-log:** preserve adaptive replication coverage ([e1e44d8](https://github.com/dao-xyz/peerbit/commit/e1e44d83bf988a09e39eb621afc2c1e5312608d6))
- **shared-log:** recover memory-limited adaptive replicas ([0cd22cf](https://github.com/dao-xyz/peerbit/commit/0cd22cf9ab2f8b58a02c61d128733c01412989a5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.23

## [13.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.1.0...shared-log-v13.1.1) (2026-04-25)

### Bug Fixes

- **shared-log:** self-heal late-join backfill ([b7828a6](https://github.com/dao-xyz/peerbit/commit/b7828a68619d87b557e3e341e09f682a5fc366e0))

## [13.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.24...shared-log-v13.1.0) (2026-04-14)

### Features

- **blocks:** wake pending gets from provider watches ([ffc0f93](https://github.com/dao-xyz/peerbit/commit/ffc0f9322056d466034c467ebf82a0b08cdd5c93))
- **blocks:** wake pending reads from provider watches ([0720fe5](https://github.com/dao-xyz/peerbit/commit/0720fe5f0c810f0aa256cd97794b171448b2bdcb))

### Bug Fixes

- **shared-log:** suppress late maybe-sync after assumeSynced join ([d922e1c](https://github.com/dao-xyz/peerbit/commit/d922e1c5033cf2986bd40fbd881a26ddddf81b8f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
    - @peerbit/log bumped to 6.0.22
    - @peerbit/program bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.2.0
    - @peerbit/rpc bumped to 6.0.22
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.22

## [13.0.24](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.23...shared-log-v13.0.24) (2026-04-12)

### Refactors

- **shared-log:** centralize subscriber cache invalidation ([#720](https://github.com/dao-xyz/peerbit/issues/720)) ([f734c9a](https://github.com/dao-xyz/peerbit/commit/f734c9a551a5414ab506ab6b047c7e5cc8b44d00))

## [13.0.23](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.22...shared-log-v13.0.23) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.21
    - @peerbit/program bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.6
    - @peerbit/rpc bumped to 6.0.21
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.21

## [13.0.22](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.21...shared-log-v13.0.22) (2026-03-30)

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
    - @peerbit/indexer-sqlite3 bumped to 3.0.6
    - @peerbit/log bumped to 6.0.20
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/program bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.5
    - @peerbit/pubsub-interface bumped to 5.1.1
    - @peerbit/rpc bumped to 6.0.20
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.20

## [13.0.21](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.20...shared-log-v13.0.21) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.19
    - @peerbit/program bumped to 6.0.15
    - @peerbit/rpc bumped to 6.0.19
    - @peerbit/pubsub bumped to 5.1.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.19

## [13.0.20](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.19...shared-log-v13.0.20) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.18
    - @peerbit/program bumped to 6.0.14
    - @peerbit/rpc bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.18

## [13.0.19](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.18...shared-log-v13.0.19) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.17
    - @peerbit/program bumped to 6.0.13
    - @peerbit/rpc bumped to 6.0.17
    - @peerbit/any-store bumped to 2.2.8
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/blocks-interface bumped to 2.0.7
    - @peerbit/indexer-sqlite3 bumped to 3.0.5
    - @peerbit/pubsub bumped to 5.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.17

## [13.0.18](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.17...shared-log-v13.0.18) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.16
    - @peerbit/program bumped to 6.0.12
    - @peerbit/rpc bumped to 6.0.16
    - @peerbit/blocks bumped to 4.0.9
    - @peerbit/pubsub bumped to 5.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.16

## [13.0.17](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.16...shared-log-v13.0.17) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.15
    - @peerbit/program bumped to 6.0.11
    - @peerbit/rpc bumped to 6.0.15
    - @peerbit/indexer-sqlite3 bumped to 3.0.4
    - @peerbit/pubsub bumped to 5.1.0
    - @peerbit/pubsub-interface bumped to 5.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.15

## [13.0.16](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.15...shared-log-v13.0.16) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.14
    - @peerbit/program bumped to 6.0.10
    - @peerbit/rpc bumped to 6.0.14
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/blocks-interface bumped to 2.0.6
    - @peerbit/pubsub bumped to 5.0.8
    - @peerbit/pubsub-interface bumped to 5.0.7
    - @peerbit/stream-interface bumped to 6.0.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.14

## [13.0.15](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.14...shared-log-v13.0.15) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.13
    - @peerbit/program bumped to 6.0.9
    - @peerbit/rpc bumped to 6.0.13
    - @peerbit/any-store bumped to 2.2.7
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/blocks-interface bumped to 2.0.5
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/indexer-sqlite3 bumped to 3.0.3
    - @peerbit/pubsub bumped to 5.0.7
    - @peerbit/pubsub-interface bumped to 5.0.6
    - @peerbit/stream-interface bumped to 6.0.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.13

## [13.0.14](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.13...shared-log-v13.0.14) (2026-03-17)

### Bug Fixes

- **shared-log:** keep visible replicators during liveness churn ([f9d52c7](https://github.com/dao-xyz/peerbit/commit/f9d52c7a9376f5567794c6d6f2b16135fcd30e2b))
- **shared-log:** keep visible replicators during liveness churn ([f0e5012](https://github.com/dao-xyz/peerbit/commit/f0e501276e2f03092ffa066e56485ffde7e08658))

## [13.0.13](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.12...shared-log-v13.0.13) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.12
    - @peerbit/rpc bumped to 6.0.12
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.12

## [13.0.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.11...shared-log-v13.0.12) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.11
    - @peerbit/program bumped to 6.0.8
    - @peerbit/rpc bumped to 6.0.11
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/blocks-interface bumped to 2.0.4
    - @peerbit/pubsub bumped to 5.0.6
    - @peerbit/pubsub-interface bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.11

## [13.0.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.10...shared-log-v13.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.10
    - @peerbit/program bumped to 6.0.7
    - @peerbit/rpc bumped to 6.0.10
    - @peerbit/any-store bumped to 2.2.6
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/blocks-interface bumped to 2.0.3
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/indexer-sqlite3 bumped to 3.0.2
    - @peerbit/pubsub bumped to 5.0.5
    - @peerbit/pubsub-interface bumped to 5.0.4
    - @peerbit/stream-interface bumped to 6.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.10

## [13.0.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.9...shared-log-v13.0.10) (2026-03-15)

### Bug Fixes

- stabilize relay liveness and prioritize ACK control traffic ([#661](https://github.com/dao-xyz/peerbit/issues/661)) ([590af40](https://github.com/dao-xyz/peerbit/commit/590af40823c12c2137d6b94bc65eb12438866190))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.9
    - @peerbit/program bumped to 6.0.6
    - @peerbit/rpc bumped to 6.0.9
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/blocks-interface bumped to 2.0.2
    - @peerbit/pubsub bumped to 5.0.4
    - @peerbit/pubsub-interface bumped to 5.0.3
    - @peerbit/stream-interface bumped to 6.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.9

## [13.0.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.8...shared-log-v13.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.8
    - @peerbit/rpc bumped to 6.0.8
    - @peerbit/indexer-sqlite3 bumped to 3.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.8

## [13.0.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.7...shared-log-v13.0.8) (2026-03-09)

### Bug Fixes

- **pubsub:** propagate relay child loss quickly ([#649](https://github.com/dao-xyz/peerbit/issues/649)) ([887f8e3](https://github.com/dao-xyz/peerbit/commit/887f8e3ea8872a85929e3e0fd2d7382e0e2bd911))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.7
    - @peerbit/program bumped to 6.0.5
    - @peerbit/rpc bumped to 6.0.7
    - @peerbit/pubsub bumped to 5.0.3
    - @peerbit/pubsub-interface bumped to 5.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.7

## [13.0.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.6...shared-log-v13.0.7) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.6
    - @peerbit/program bumped to 6.0.4
    - @peerbit/rpc bumped to 6.0.6
    - @peerbit/blocks bumped to 4.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.6

## [13.0.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.5...shared-log-v13.0.6) (2026-03-08)

### Bug Fixes

- recover file-share block fetches after refresh churn ([5d63b4f](https://github.com/dao-xyz/peerbit/commit/5d63b4f3c619c1965572ee8bc8d11e0a1c0d0360))
- **shared-log:** widen block retry provider fallbacks ([f0f53b3](https://github.com/dao-xyz/peerbit/commit/f0f53b3753c53e828197c31f0d155dcb28dc5ffc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.5
    - @peerbit/program bumped to 6.0.3
    - @peerbit/rpc bumped to 6.0.5
    - @peerbit/blocks bumped to 4.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.5

## [13.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.4...shared-log-v13.0.5) (2026-03-08)

### Bug Fixes

- **stream:** bound outbound queue backpressure ([73058b3](https://github.com/dao-xyz/peerbit/commit/73058b37117a02242079becc1bd900bf8d889b82))

### Refactors

- **stream:** add request transport context ([e7625b2](https://github.com/dao-xyz/peerbit/commit/e7625b281ec919c18c2ba28724a8eee02a3b3081))
- **stream:** inherit response transport hints from requests ([cc853c0](https://github.com/dao-xyz/peerbit/commit/cc853c087fd31a7f7b5964f8b05722f500a8d2f2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.4
    - @peerbit/program bumped to 6.0.2
    - @peerbit/rpc bumped to 6.0.4
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/blocks-interface bumped to 2.0.1
    - @peerbit/pubsub bumped to 5.0.2
    - @peerbit/pubsub-interface bumped to 5.0.1
    - @peerbit/stream-interface bumped to 6.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.4

## [13.0.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.3...shared-log-v13.0.4) (2026-03-07)

### Bug Fixes

- **pubsub:** handle session reset follow-up issues ([d7e845a](https://github.com/dao-xyz/peerbit/commit/d7e845ad2f42d11b75c4e929d7bebfcb790f789e))
- **pubsub:** ignore duplicate peer session resets ([89efa1b](https://github.com/dao-xyz/peerbit/commit/89efa1b4c77090769288798ae16ded068b507570))
- **pubsub:** retry hosting auto-selected shard roots ([90c22a0](https://github.com/dao-xyz/peerbit/commit/90c22a0dc3ff95099ec20899a8a4c96523f8151b))
- **shared-log:** target block responses over rpc ([10d008a](https://github.com/dao-xyz/peerbit/commit/10d008a2d6948227c257c8b4fba251ed0d5ce936))
- **shared-log:** target block responses over RPC ([e16fd7f](https://github.com/dao-xyz/peerbit/commit/e16fd7fefdb1b3a053ff39ac6f75ef11069f9a08))

### Refactors

- **rpc:** normalize targeted send options ([8c4e39b](https://github.com/dao-xyz/peerbit/commit/8c4e39bdc7da1f3a92dfa2f779b87c0b5f60f8b8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.3
    - @peerbit/program bumped to 6.0.1
    - @peerbit/rpc bumped to 6.0.3
    - @peerbit/pubsub bumped to 5.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.3

## [13.0.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.2...shared-log-v13.0.3) (2026-03-05)

### Bug Fixes

- **shared-log:** evict stale replicators on abrupt churn ([893c3b8](https://github.com/dao-xyz/peerbit/commit/893c3b89b0c778ef575486005d8985b86df028dc))
- **shared-log:** ping replicators for liveness ([9def613](https://github.com/dao-xyz/peerbit/commit/9def613ab2ec1fe105bff4fac181437fc4880eb0))
- **shared-log:** probe replicator liveness on idle peers ([2c6ff5f](https://github.com/dao-xyz/peerbit/commit/2c6ff5fc0b71316ba050163bc72d8808d4178a84))
- **shared-log:** soften liveness eviction ([8de888f](https://github.com/dao-xyz/peerbit/commit/8de888f20c7ca86ebe69d97f64f3a2e5049ff6b7))
- **shared-log:** split mixed maybe-sync batches by type ([adc743a](https://github.com/dao-xyz/peerbit/commit/adc743a0b73cc8d67748606acbfbba900fdf1621))
- **shared-log:** unicast ping for replicator liveness sweep ([a54459d](https://github.com/dao-xyz/peerbit/commit/a54459d2d8a60cb4a0ee04f999b068f3538634c0))

### Documentation

- **shared-log:** explain ping probe rationale ([47679a2](https://github.com/dao-xyz/peerbit/commit/47679a24f627867226cee1fbda73a2348990ef0b))

## [13.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.1...shared-log-v13.0.2) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.2
    - @peerbit/rpc bumped to 6.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.2

## [13.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v13.0.0...shared-log-v13.0.1) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.1
    - @peerbit/rpc bumped to 6.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.1

## [13.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.5...shared-log-v13.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Bug Fixes

- **pubsub:** treat pending subscriptions as local interest ([#602](https://github.com/dao-xyz/peerbit/issues/602)) ([14881a0](https://github.com/dao-xyz/peerbit/commit/14881a07efffc5dd0da404afa25dada687cb5492))
- **shared-log:** harden churn rebalance repair ([5e642f8](https://github.com/dao-xyz/peerbit/commit/5e642f85017093b3c44bf3182ca2b1d5d1c13893))
- **shared-log:** harden rebalance repair under churn ([42e98ce](https://github.com/dao-xyz/peerbit/commit/42e98ce55439678bd7dce42efd51ef4b6d97eddb))
- **shared-log:** harden wait-for-replicator error handling ([#612](https://github.com/dao-xyz/peerbit/issues/612)) ([c6403d3](https://github.com/dao-xyz/peerbit/commit/c6403d3d1378413bafebdbd731e4ce55810eeb44))
- **shared-log:** stabilize repair retries and fanout/test CI ([012387d](https://github.com/dao-xyz/peerbit/commit/012387df987ab0117cdb6fe6b8e43a47d4ae4d6a))

### Documentation

- **shared-log:** clarify rateless maybe-sync is best-effort ([af60ab4](https://github.com/dao-xyz/peerbit/commit/af60ab44768ba4d553500a18ae9f053936892ed5))

### Refactors

- **shared-log:** drop legacy delivery aliases and use timeout ([f44918f](https://github.com/dao-xyz/peerbit/commit/f44918f09b8f1f2fc95d9a24e6959dfb36580312))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 6.0.0
    - @peerbit/program bumped to 6.0.0
    - @peerbit/rpc bumped to 6.0.0
    - @peerbit/any-store bumped to 2.2.5
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/blocks-interface bumped to 2.0.0
    - @peerbit/cache bumped to 3.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/indexer-sqlite3 bumped to 3.0.0
    - @peerbit/pubsub bumped to 5.0.0
    - @peerbit/pubsub-interface bumped to 5.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.0

## [12.3.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.4...shared-log-v12.3.5) (2026-01-27)

### Bug Fixes

- **shared-log:** make waitForReplicators robust ([ad0f88c](https://github.com/dao-xyz/peerbit/commit/ad0f88c881aeea42f5fc07968648823ebad7a4a4))

## [12.3.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.3...shared-log-v12.3.4) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.10
    - @peerbit/program bumped to 5.6.3
    - @peerbit/rpc bumped to 5.4.20
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.19

## [12.3.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.2...shared-log-v12.3.3) (2026-01-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped to 5.4.19

## [12.3.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.1...shared-log-v12.3.2) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.9
    - @peerbit/program bumped to 5.6.2
    - @peerbit/rpc bumped to 5.4.18
    - @peerbit/blocks bumped to 3.1.8
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.18

## [12.3.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.3.0...shared-log-v12.3.1) (2026-01-23)

### Bug Fixes

- **shared-log:** increase waitForReplicator timeout ([52eac7b](https://github.com/dao-xyz/peerbit/commit/52eac7b76b653a97aec2704f3ce38a454c75030f))
- **shared-log:** increase waitForReplicator timeout ([11ea82e](https://github.com/dao-xyz/peerbit/commit/11ea82e83d0f12d59f249bfe0198b09587ae267e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.8
    - @peerbit/rpc bumped to 5.4.17
    - @peerbit/indexer-sqlite3 bumped to 2.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.17

## [12.3.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.2.0...shared-log-v12.3.0) (2026-01-22)

### Features

- **shared-log:** add sync prioritization options ([fee5046](https://github.com/dao-xyz/peerbit/commit/fee504636bd9900dda876499170087444c2b763a))
- **shared-log:** make waitForReplicator request loop configurable ([e0f68cd](https://github.com/dao-xyz/peerbit/commit/e0f68cd4def66b8a296ddbfd3ac42124a7b39c75))

### Bug Fixes

- **document:** forward shared-log sync options ([874976b](https://github.com/dao-xyz/peerbit/commit/874976b7c668b1dea86d7a88d3393bddf3448fd2))
- **shared-log:** apply replication segments without waitFor ([83bec78](https://github.com/dao-xyz/peerbit/commit/83bec7834299d877bdae85623daeeb01bcd6940c))
- **shared-log:** cover selection for wrapped start ([36ad887](https://github.com/dao-xyz/peerbit/commit/36ad887b15756ae6c51eb27bf604d874eab66212))
- **shared-log:** cover wrap + rebalance removals ([0536b98](https://github.com/dao-xyz/peerbit/commit/0536b981e9031f50b8b87c7c7a12c33f05eb5b1f))
- **shared-log:** ignore no-op replication resets ([d31c0ff](https://github.com/dao-xyz/peerbit/commit/d31c0ff885f7f5cf71fcd5507005cea5f15bbfce))
- **shared-log:** include last peer in cover set ([4a1b137](https://github.com/dao-xyz/peerbit/commit/4a1b13733f5e47bb68913fe96cb6e05bdbb942fa))
- **shared-log:** include peer on cover tie ([e6e0217](https://github.com/dao-xyz/peerbit/commit/e6e02177b1cdacefce8d236596ee6f47883e0df1))
- **shared-log:** keep requesting replication info ([74bcd55](https://github.com/dao-xyz/peerbit/commit/74bcd552a0348042f41f45b2315708b97b8e8242))
- **shared-log:** prevent cover wrap loops ([19a7e13](https://github.com/dao-xyz/peerbit/commit/19a7e13a48fd45d55bbd4658bbba2fa8a44acb42))
- **shared-log:** reachableOnly uses pubsub subscribers ([afdd8c0](https://github.com/dao-xyz/peerbit/commit/afdd8c0fb7eb5059a545530625dde0ab3dfe435e))
- **shared-log:** request replication info for joins ([ac7de22](https://github.com/dao-xyz/peerbit/commit/ac7de22c5cf831fc8cf3a2b59a24b157dbcdf4e2))
- **shared-log:** restore cover selection semantics ([fd6d8e7](https://github.com/dao-xyz/peerbit/commit/fd6d8e77b7cf04d7b9a1c6f59065a50944f9d9bb))
- **shared-log:** stabilize prune + reachableOnly ([55a0ebf](https://github.com/dao-xyz/peerbit/commit/55a0ebf221a5d9d5f10c0d60ebd4c2fc8d628c08))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.7
    - @peerbit/program bumped to 5.6.1
    - @peerbit/rpc bumped to 5.4.16
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/blocks-interface bumped to 1.5.2
    - @peerbit/indexer-sqlite3 bumped to 2.1.1
    - @peerbit/pubsub bumped to 4.1.4
    - @peerbit/pubsub-interface bumped to 4.1.2
    - @peerbit/stream-interface bumped to 5.4.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.16

## [12.2.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.1.3...shared-log-v12.2.0) (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.6
    - @peerbit/program bumped to 5.6.0
    - @peerbit/riblt bumped to 1.2.0
    - @peerbit/rpc bumped to 5.4.15
    - @peerbit/indexer-sqlite3 bumped to 2.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.15

## [12.1.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.1.2...shared-log-v12.1.3) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.5
    - @peerbit/program bumped to 5.5.2
    - @peerbit/rpc bumped to 5.4.14
    - @peerbit/blocks bumped to 3.1.6
    - @peerbit/pubsub bumped to 4.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.14

## [12.1.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.1.1...shared-log-v12.1.2) (2026-01-02)

### Bug Fixes

- settle append delivery to current replicators ([63c6b11](https://github.com/dao-xyz/peerbit/commit/63c6b1195e7116876e1f357a7112b9f1b33d4658))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.4
    - @peerbit/rpc bumped to 5.4.13
    - @peerbit/indexer-sqlite3 bumped to 2.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.13

## [12.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.1.0...shared-log-v12.1.1) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.3
    - @peerbit/program bumped to 5.5.1
    - @peerbit/rpc bumped to 5.4.12
    - @peerbit/any-store bumped to 2.2.4
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/blocks-interface bumped to 1.5.1
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/indexer-sqlite3 bumped to 2.0.1
    - @peerbit/pubsub bumped to 4.1.2
    - @peerbit/pubsub-interface bumped to 4.1.1
    - @peerbit/stream-interface bumped to 5.3.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.12

## [12.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.0.1...shared-log-v12.1.0) (2025-12-30)

### Features

- delivery options for ops ([921fd05](https://github.com/dao-xyz/peerbit/commit/921fd052b452e3d67583f54f2b815eebda6181e1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.2
    - @peerbit/rpc bumped to 5.4.11
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.11

## [12.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v12.0.0...shared-log-v12.0.1) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 5.0.1
    - @peerbit/program bumped to 5.5.0
    - @peerbit/rpc bumped to 5.4.10
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.10

## [12.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.9...shared-log-v12.0.0) (2025-12-23)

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
    - @peerbit/any-store bumped to 2.2.3
    - @peerbit/blocks bumped to 3.1.4
    - @peerbit/indexer-sqlite3 bumped to 2.0.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.9

## [11.6.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.8...shared-log-v11.6.9) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.8
    - @peerbit/rpc bumped to 5.4.8
    - @peerbit/indexer-sqlite3 bumped to 1.3.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.8

## [11.6.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.7...shared-log-v11.6.8) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.7
    - @peerbit/rpc bumped to 5.4.7
    - @peerbit/indexer-sqlite3 bumped to 1.3.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.7

## [11.6.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.6...shared-log-v11.6.7) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.6
    - @peerbit/program bumped to 5.4.4
    - @peerbit/rpc bumped to 5.4.6
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.6

## [11.6.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.5...shared-log-v11.6.6) (2025-12-16)

### Bug Fixes

- handle lifecycle errors and abort signals in getCover method ([ef15683](https://github.com/dao-xyz/peerbit/commit/ef1568368416615f9fc63942093dcc5ff4540db7))

## [11.6.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.4...shared-log-v11.6.5) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.5
    - @peerbit/program bumped to 5.4.3
    - @peerbit/rpc bumped to 5.4.5
    - @peerbit/any-store bumped to 2.2.2
    - @peerbit/blocks bumped to 3.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.5

## [11.6.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.3...shared-log-v11.6.4) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.4
    - @peerbit/program bumped to 5.4.2
    - @peerbit/rpc bumped to 5.4.4
    - @peerbit/blocks bumped to 3.1.2
    - @peerbit/pubsub bumped to 4.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.4

## [11.6.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.2...shared-log-v11.6.3) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.3
    - @peerbit/program bumped to 5.4.1
    - @peerbit/rpc bumped to 5.4.3
    - @peerbit/any-store bumped to 2.2.1
    - @peerbit/blocks bumped to 3.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.3

## [11.6.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.1...shared-log-v11.6.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.2
    - @peerbit/program bumped to 5.4.0
    - @peerbit/rpc bumped to 5.4.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.2

## [11.6.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.6.0...shared-log-v11.6.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.1
    - @peerbit/program bumped to 1.1.0
    - @peerbit/rpc bumped to 5.4.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.1

## [11.6.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.8...shared-log-v11.6.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- flaky timer ([1338dc3](https://github.com/dao-xyz/peerbit/commit/1338dc3dd75463a99ed2b66bf142da96d0152000))
- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.2.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/program bumped to 1.0.0
    - @peerbit/riblt bumped to 1.1.0
    - @peerbit/rpc bumped to 5.4.0
    - @peerbit/any-store bumped to 2.2.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/blocks-interface bumped to 1.5.0
    - @peerbit/cache bumped to 2.2.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/indexer-sqlite3 bumped to 1.3.0
    - @peerbit/pubsub bumped to 4.1.0
    - @peerbit/pubsub-interface bumped to 4.1.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/time bumped to 2.3.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.0

## [11.5.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.7...shared-log-v11.5.8) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.1.11
    - @peerbit/program bumped to 5.3.6
    - @peerbit/rpc bumped to 5.3.29
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.11

## [11.5.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.6...shared-log-v11.5.7) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.1.10
    - @peerbit/program bumped to 5.3.5
    - @peerbit/rpc bumped to 5.3.28
    - @peerbit/any-store bumped to 2.1.16
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/blocks-interface bumped to 1.4.14
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/indexer-sqlite3 bumped to 1.2.30
    - @peerbit/pubsub bumped to 4.0.18
    - @peerbit/pubsub-interface bumped to 4.0.9
    - @peerbit/stream-interface bumped to 5.2.10
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.10

## [11.5.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.5...shared-log-v11.5.6) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- domain default any ([a5aea70](https://github.com/dao-xyz/peerbit/commit/a5aea702064f5cfd8ba1ce5779130b3a68e43ce8))
- iblt fallback sync naive ([a6d3538](https://github.com/dao-xyz/peerbit/commit/a6d3538f8b0e80e93bca81acedab2ff29f2d923b))
- listener leak ([37b3a70](https://github.com/dao-xyz/peerbit/commit/37b3a70f75933d881bcc0875c32983fde033d39d))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped to 4.1.9
    - @peerbit/program bumped to 5.3.4
    - @peerbit/riblt bumped to 1.0.8
    - @peerbit/rpc bumped to 5.3.27
    - @peerbit/any-store bumped to 2.1.15
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/blocks-interface bumped to 1.4.13
    - @peerbit/cache bumped to 2.1.5
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/indexer-sqlite3 bumped to 1.2.29
    - @peerbit/pubsub bumped to 4.0.17
    - @peerbit/pubsub-interface bumped to 4.0.8
    - @peerbit/stream-interface bumped to 5.2.9
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.9

## [11.5.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.4...shared-log-v11.5.5) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.1.7 to 4.1.8
    - @peerbit/rpc bumped from 5.3.25 to 5.3.26
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.7 to ^2.2.8

## [11.5.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.3...shared-log-v11.5.4) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.1.6 to 4.1.7
    - @peerbit/rpc bumped from 5.3.24 to 5.3.25
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.6 to ^2.2.7

## [11.5.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.2...shared-log-v11.5.3) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.2 to 5.3.3
    - @peerbit/log bumped from 4.1.5 to 4.1.6
    - @peerbit/rpc bumped from 5.3.23 to 5.3.24
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.5 to ^2.2.6

## [11.5.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.1...shared-log-v11.5.2) (2025-09-24)

### Bug Fixes

- correctly handle end condition ([363f6a8](https://github.com/dao-xyz/peerbit/commit/363f6a883b866c1cc0397445d1ca58cb3c17f993))

### Refactors

- streamline message processing in RatelessIBLTSynchronizer and better handling for InvalidDegree error ([0fddff8](https://github.com/dao-xyz/peerbit/commit/0fddff89119fe8f826b1831ed7e358ef7c257b4b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.6 to 1.0.7

## [11.5.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.5.0...shared-log-v11.5.1) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.1 to 5.3.2
    - @peerbit/log bumped from 4.1.4 to 4.1.5
    - @peerbit/rpc bumped from 5.3.22 to 5.3.23
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.4 to ^2.2.5

## [11.5.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.4.3...shared-log-v11.5.0) (2025-09-24)

### Features

- improve waitForReplicator functionality to support eager options ([b17572b](https://github.com/dao-xyz/peerbit/commit/b17572bae447104d60b47dc19dde356f168bb9f3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.3.0 to 5.3.1
    - @peerbit/log bumped from 4.1.3 to 4.1.4
    - @peerbit/rpc bumped from 5.3.21 to 5.3.22
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.3 to ^2.2.4

## [11.4.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.4.2...shared-log-v11.4.3) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.1.2 to 4.1.3
    - @peerbit/rpc bumped from 5.3.20 to 5.3.21
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.2 to ^2.2.3

## [11.4.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.4.1...shared-log-v11.4.2) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.1.1 to 4.1.2
    - @peerbit/rpc bumped from 5.3.19 to 5.3.20
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.1 to ^2.2.2

## [11.4.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.4.0...shared-log-v11.4.1) (2025-09-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.1.0 to 4.1.1
    - @peerbit/rpc bumped from 5.3.18 to 5.3.19
  - devDependencies
    - @peerbit/test-utils bumped from ^2.2.0 to ^2.2.1

## [11.4.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.8...shared-log-v11.4.0) (2025-09-16)

### Features

- make keychain libp2p compatible ([00aecf1](https://github.com/dao-xyz/peerbit/commit/00aecf1be807368b11800948cbc92ca03f8eb5c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.17 to 5.3.0
    - @peerbit/log bumped from 4.0.72 to 4.1.0
    - @peerbit/rpc bumped from 5.3.17 to 5.3.18
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.60 to ^2.2.0

## [11.3.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.7...shared-log-v11.3.8) (2025-09-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.71 to 4.0.72
    - @peerbit/rpc bumped from 5.3.16 to 5.3.17
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.59 to ^2.1.60

## [11.3.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.6...shared-log-v11.3.7) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.70 to 4.0.71
    - @peerbit/rpc bumped from 5.3.15 to 5.3.16
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.58 to ^2.1.59

## [11.3.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.5...shared-log-v11.3.6) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.16 to 5.2.17
    - @peerbit/log bumped from 4.0.69 to 4.0.70
    - @peerbit/rpc bumped from 5.3.14 to 5.3.15
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.57 to ^2.1.58

## [11.3.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.4...shared-log-v11.3.5) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.3 to 1.0.4
    - @peerbit/program bumped from 5.2.15 to 5.2.16
    - @peerbit/log bumped from 4.0.68 to 4.0.69
    - @peerbit/rpc bumped from 5.3.13 to 5.3.14
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.56 to ^2.1.57

## [11.3.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.3...shared-log-v11.3.4) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.67 to 4.0.68
    - @peerbit/rpc bumped from 5.3.12 to 5.3.13
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.55 to ^2.1.56

## [11.3.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.2...shared-log-v11.3.3) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.66 to 4.0.67
    - @peerbit/rpc bumped from 5.3.11 to 5.3.12
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.54 to ^2.1.55

## [11.3.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.1...shared-log-v11.3.2) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.14 to 5.2.15
    - @peerbit/log bumped from 4.0.65 to 4.0.66
    - @peerbit/rpc bumped from 5.3.10 to 5.3.11
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.53 to ^2.1.54

## [11.3.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.3.0...shared-log-v11.3.1) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.64 to 4.0.65
    - @peerbit/rpc bumped from 5.3.9 to 5.3.10
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.52 to ^2.1.53

## [11.3.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.9...shared-log-v11.3.0) (2025-08-12)

### Features

- getCover reachableOnly option ([5ff4c5b](https://github.com/dao-xyz/peerbit/commit/5ff4c5b750357595e8b9c6bd2434e38ab5de7ca1))

## [11.2.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.8...shared-log-v11.2.9) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.13 to 5.2.14
    - @peerbit/log bumped from 4.0.63 to 4.0.64
    - @peerbit/rpc bumped from 5.3.8 to 5.3.9
    - @peerbit/time bumped from 2.1.0 to 2.2.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.51 to ^2.1.52

## [11.2.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.7...shared-log-v11.2.8) (2025-06-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.62 to 4.0.63
    - @peerbit/rpc bumped from 5.3.7 to 5.3.8
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.50 to ^2.1.51

## [11.2.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.6...shared-log-v11.2.7) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.61 to 4.0.62
    - @peerbit/rpc bumped from 5.3.6 to 5.3.7
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.49 to ^2.1.50

## [11.2.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.5...shared-log-v11.2.6) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.12 to 5.2.13
    - @peerbit/log bumped from 4.0.60 to 4.0.61
    - @peerbit/rpc bumped from 5.3.5 to 5.3.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.48 to ^2.1.49

## [11.2.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.4...shared-log-v11.2.5) (2025-06-04)

### Documentation

- rm comment ([dca68d7](https://github.com/dao-xyz/peerbit/commit/dca68d764d9f60a88cd14d1fc59bef498a14910f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.11 to 5.2.12
    - @peerbit/log bumped from 4.0.59 to 4.0.60
    - @peerbit/rpc bumped from 5.3.4 to 5.3.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.47 to ^2.1.48

## [11.2.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.3...shared-log-v11.2.4) (2025-06-04)

### Bug Fixes

- waitForReplicator add AbortSignal ([f646907](https://github.com/dao-xyz/peerbit/commit/f646907292750df4331149a9f912847f46031d75))
- waitForReplicator event based ([94e2bf6](https://github.com/dao-xyz/peerbit/commit/94e2bf6ce1816c96321aead431919ecc453d6cb8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.58 to 4.0.59
    - @peerbit/rpc bumped from 5.3.3 to 5.3.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.46 to ^2.1.47

## [11.2.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.2...shared-log-v11.2.3) (2025-05-16)

### Bug Fixes

- waitForReplicators wait for self maturity ([2292bf0](https://github.com/dao-xyz/peerbit/commit/2292bf052020e5b2dd638a2df61d75d2f2bd6b3b))

## [11.2.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.1...shared-log-v11.2.2) (2025-05-14)

### Bug Fixes

- don't deliver when missing to in set on append ([902158c](https://github.com/dao-xyz/peerbit/commit/902158c54b7dcbd15e23fff7c0815de1a5c11cc4))

## [11.2.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.2.0...shared-log-v11.2.1) (2025-05-13)

### Bug Fixes

- waitForReplicators wait for remote peers if not replicating by default ([719b001](https://github.com/dao-xyz/peerbit/commit/719b0011c7ae5973ebfc33121b521564bbf806ae))

## [11.2.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.5...shared-log-v11.2.0) (2025-05-08)

### Features

- rn 'sync' to 'keep', and filter entries using keep before pruning ([56eb14d](https://github.com/dao-xyz/peerbit/commit/56eb14dd9d95133cbb6f5ab587bfed5565b51713))

## [11.1.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.4...shared-log-v11.1.5) (2025-05-05)

### Bug Fixes

- waitForReplicators, reject early if no peers ([6c5db3c](https://github.com/dao-xyz/peerbit/commit/6c5db3ce99d15e318a28d9bcc7737cf4f793a63b))

## [11.1.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.3...shared-log-v11.1.4) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.10 to 5.2.11
    - @peerbit/log bumped from 4.0.57 to 4.0.58
    - @peerbit/rpc bumped from 5.3.2 to 5.3.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.45 to ^2.1.46

## [11.1.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.2...shared-log-v11.1.3) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.9 to 5.2.10
    - @peerbit/log bumped from 4.0.56 to 4.0.57
    - @peerbit/rpc bumped from 5.3.1 to 5.3.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.44 to ^2.1.45

## [11.1.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.1...shared-log-v11.1.2) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.8 to 5.2.9
    - @peerbit/log bumped from 4.0.55 to 4.0.56
    - @peerbit/rpc bumped from 5.3.0 to 5.3.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.43 to ^2.1.44

## [11.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.1.0...shared-log-v11.1.1) (2025-04-28)

### Bug Fixes

- correctly handle default case for resume ([2f92713](https://github.com/dao-xyz/peerbit/commit/2f9271312ac79c045917eb50ec4cc1670cf6ce19))

## [11.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.8...shared-log-v11.1.0) (2025-04-28)

### Features

- add 'default' fallback property for resumable replication ([249b71a](https://github.com/dao-xyz/peerbit/commit/249b71ae9c256ce0ea92f0212a24dc4b493b21ff))

### Bug Fixes

- rpc event timestamp type ([d8644b4](https://github.com/dao-xyz/peerbit/commit/d8644b43c8fac4ed64c1afe37ee391e98d1e7dae))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.7 to 5.2.8
    - @peerbit/log bumped from 4.0.54 to 4.0.55
    - @peerbit/rpc bumped from 5.2.9 to 5.3.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.42 to ^2.1.43

## [11.0.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.7...shared-log-v11.0.8) (2025-04-23)

### Bug Fixes

- getCoverage handle edge case when self is unmature and replicating full width ([3a4b77c](https://github.com/dao-xyz/peerbit/commit/3a4b77c98d8629379864b2a0c8560235c429dc74))

## [11.0.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.6...shared-log-v11.0.7) (2025-04-22)

### Bug Fixes

- waitForReplicators coverage threshold ([6c5c73e](https://github.com/dao-xyz/peerbit/commit/6c5c73eeddacb0df4fc9f243694e372a895240e7))

## [11.0.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.5...shared-log-v11.0.6) (2025-04-19)

### Bug Fixes

- add method for waiting for coverage ([d8e5bfb](https://github.com/dao-xyz/peerbit/commit/d8e5bfb9165c91433b323566971da970767b6ce5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.6 to 5.2.7
    - @peerbit/log bumped from 4.0.53 to 4.0.54
    - @peerbit/rpc bumped from 5.2.8 to 5.2.9
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.41 to ^2.1.42

## [11.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.4...shared-log-v11.0.5) (2025-04-17)

### Bug Fixes

- return true for failing sync process so that MoreSymbols message get ignored ([cd90eb0](https://github.com/dao-xyz/peerbit/commit/cd90eb08865324a6efac85a5b043ab05e58f2f36))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.5 to 5.2.6
    - @peerbit/log bumped from 4.0.52 to 4.0.53
    - @peerbit/rpc bumped from 5.2.7 to 5.2.8
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.40 to ^2.1.41

## [11.0.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.3...shared-log-v11.0.4) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.4 to 5.2.5
    - @peerbit/log bumped from 4.0.51 to 4.0.52
    - @peerbit/rpc bumped from 5.2.6 to 5.2.7
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.39 to ^2.1.40

## [11.0.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.2...shared-log-v11.0.3) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.3 to 5.2.4
    - @peerbit/log bumped from 4.0.50 to 4.0.51
    - @peerbit/rpc bumped from 5.2.5 to 5.2.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.38 to ^2.1.39

## [11.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.1...shared-log-v11.0.2) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.2 to 5.2.3
    - @peerbit/log bumped from 4.0.49 to 4.0.50
    - @peerbit/rpc bumped from 5.2.4 to 5.2.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.37 to ^2.1.38

## [11.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v11.0.0...shared-log-v11.0.1) (2025-04-03)

### Bug Fixes

- refactor debounce logic ([03882df](https://github.com/dao-xyz/peerbit/commit/03882dfbfae4112405db8929ccdc1a2a15aaff1b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.1 to 5.2.2
    - @peerbit/log bumped from 4.0.48 to 4.0.49
    - @peerbit/rpc bumped from 5.2.3 to 5.2.4
    - @peerbit/time bumped from 2.0.8 to 2.1.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.36 to ^2.1.37

## [11.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.12...shared-log-v11.0.0) (2025-03-31)

### ⚠ BREAKING CHANGES

- iblt sync using hash instead of gid

### Bug Fixes

- iblt sync using hash instead of gid ([fbb4e31](https://github.com/dao-xyz/peerbit/commit/fbb4e318f46e4968e21765a8f7e271bb61c244cb))

## [10.4.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.11...shared-log-v10.4.12) (2025-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.2.0 to 5.2.1
    - @peerbit/log bumped from 4.0.47 to 4.0.48
    - @peerbit/rpc bumped from 5.2.2 to 5.2.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.35 to ^2.1.36

## [10.4.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.10...shared-log-v10.4.11) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.10 to 5.2.0
    - @peerbit/log bumped from 4.0.46 to 4.0.47
    - @peerbit/rpc bumped from 5.2.1 to 5.2.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.34 to ^2.1.35

## [10.4.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.9...shared-log-v10.4.10) (2025-03-29)

### Bug Fixes

- open indexer once on client ([48b4568](https://github.com/dao-xyz/peerbit/commit/48b45685e09dda68dce0cb0e03e88096a4a36609))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.9 to 5.1.10
    - @peerbit/log bumped from 4.0.45 to 4.0.46
    - @peerbit/rpc bumped from 5.2.0 to 5.2.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.33 to ^2.1.34

## [10.4.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.8...shared-log-v10.4.9) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.8 to 5.1.9
    - @peerbit/log bumped from 4.0.44 to 4.0.45
    - @peerbit/rpc bumped from 5.1.2 to 5.2.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.32 to ^2.1.33

## [10.4.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.7...shared-log-v10.4.8) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.1.1 to 5.1.2

## [10.4.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.6...shared-log-v10.4.7) (2025-03-28)

### Bug Fixes

- simple sync if riblt fails ([4682419](https://github.com/dao-xyz/peerbit/commit/4682419f724528ddf88b589fe181b115cf27e43f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.1.0 to 5.1.1

## [10.4.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.5...shared-log-v10.4.6) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/rpc bumped from 5.0.42 to 5.1.0

## [10.4.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.4...shared-log-v10.4.5) (2025-03-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.43 to 4.0.44
    - @peerbit/rpc bumped from 5.0.41 to 5.0.42
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.31 to ^2.1.32

## [10.4.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.3...shared-log-v10.4.4) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.7 to 5.1.8
    - @peerbit/log bumped from 4.0.42 to 4.0.43
    - @peerbit/rpc bumped from 5.0.40 to 5.0.41
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.30 to ^2.1.31

## [10.4.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.2...shared-log-v10.4.3) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.6 to 5.1.7
    - @peerbit/log bumped from 4.0.41 to 4.0.42
    - @peerbit/rpc bumped from 5.0.39 to 5.0.40
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.29 to ^2.1.30

## [10.4.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.1...shared-log-v10.4.2) (2025-03-10)

### Bug Fixes

- allow passing range as args for getCover ([109adba](https://github.com/dao-xyz/peerbit/commit/109adba7040a982f4adc9da9df551c23817003b0))

## [10.4.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.4.0...shared-log-v10.4.1) (2025-03-10)

### Bug Fixes

- prevent invalid approximative head count calculation for large replication ranges ([6f22b3e](https://github.com/dao-xyz/peerbit/commit/6f22b3ec844ded2fa2a7bef1f7f88fe51b1813f8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.40 to 4.0.41
    - @peerbit/rpc bumped from 5.0.38 to 5.0.39
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.28 to ^2.1.29

## [10.4.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.23...shared-log-v10.4.0) (2025-03-10)

### Features

- add approximative count heads method ([857e90b](https://github.com/dao-xyz/peerbit/commit/857e90bb278cd77e5b14dec4c87603f0648e6e3a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.39 to 4.0.40
    - @peerbit/rpc bumped from 5.0.37 to 5.0.38
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.27 to ^2.1.28

## [10.3.23](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.22...shared-log-v10.3.23) (2025-03-08)

### Bug Fixes

- return on closed in afterOpen ([bf9c70f](https://github.com/dao-xyz/peerbit/commit/bf9c70f69e9354151dc232ad2a909c3d81698b5a))

## [10.3.22](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.21...shared-log-v10.3.22) (2025-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.38 to 4.0.39
    - @peerbit/rpc bumped from 5.0.36 to 5.0.37
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.26 to ^2.1.27

## [10.3.21](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.20...shared-log-v10.3.21) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.37 to 4.0.38
    - @peerbit/rpc bumped from 5.0.35 to 5.0.36
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.25 to ^2.1.26

## [10.3.20](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.19...shared-log-v10.3.20) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.36 to 4.0.37
    - @peerbit/rpc bumped from 5.0.34 to 5.0.35
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.24 to ^2.1.25

## [10.3.19](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.18...shared-log-v10.3.19) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.5 to 5.1.6
    - @peerbit/log bumped from 4.0.35 to 4.0.36
    - @peerbit/rpc bumped from 5.0.33 to 5.0.34
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.23 to ^2.1.24

## [10.3.18](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.17...shared-log-v10.3.18) (2025-02-25)

### Bug Fixes

- replicate entries while dynamically replicating ([078a794](https://github.com/dao-xyz/peerbit/commit/078a79440b8b1a15e991fb7a86bfbe9b802a4afb))

## [10.3.17](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.16...shared-log-v10.3.17) (2025-02-23)

### Bug Fixes

- InvalidDegree error log correctly ([baf4bd8](https://github.com/dao-xyz/peerbit/commit/baf4bd8fad2cae2abb3d0d9583b5fd0fa9133c77))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.34 to 4.0.35
    - @peerbit/rpc bumped from 5.0.32 to 5.0.33
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.22 to ^2.1.23

## [10.3.16](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.15...shared-log-v10.3.16) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.4 to 5.1.5
    - @peerbit/log bumped from 4.0.33 to 4.0.34
    - @peerbit/rpc bumped from 5.0.31 to 5.0.32
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.21 to ^2.1.22

## [10.3.15](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.14...shared-log-v10.3.15) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.32 to 4.0.33
    - @peerbit/rpc bumped from 5.0.30 to 5.0.31
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.20 to ^2.1.21

## [10.3.14](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.13...shared-log-v10.3.14) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.3 to 5.1.4
    - @peerbit/log bumped from 4.0.31 to 4.0.32
    - @peerbit/rpc bumped from 5.0.29 to 5.0.30
    - @peerbit/time bumped from 2.0.7 to 2.0.8
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.19 to ^2.1.20

## [10.3.13](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.12...shared-log-v10.3.13) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.5 to 1.0.6

## [10.3.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.11...shared-log-v10.3.12) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.4 to 1.0.5

## [10.3.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.10...shared-log-v10.3.11) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.2 to 5.1.3
    - @peerbit/log bumped from 4.0.30 to 4.0.31
    - @peerbit/rpc bumped from 5.0.28 to 5.0.29
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.18 to ^2.1.19

## [10.3.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.9...shared-log-v10.3.10) (2025-02-18)

### Bug Fixes

- add start and end parameter for calculating coverage ([d8eb9b0](https://github.com/dao-xyz/peerbit/commit/d8eb9b03f5d1c3a6dd01fac12433844044e30a23))

## [10.3.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.8...shared-log-v10.3.9) (2025-02-17)

### Bug Fixes

- add calculateCoverage method ([03f5b18](https://github.com/dao-xyz/peerbit/commit/03f5b189ddcdbdbf170adf82325f54c3f465ae25))
- catch Invalid Degree error ([91b73bd](https://github.com/dao-xyz/peerbit/commit/91b73bdf5882c4e80970ebc666947403c809c2e2))

## [10.3.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.7...shared-log-v10.3.8) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.1 to 5.1.2
    - @peerbit/log bumped from 4.0.29 to 4.0.30
    - @peerbit/rpc bumped from 5.0.27 to 5.0.28
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.17 to ^2.1.18

## [10.3.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.6...shared-log-v10.3.7) (2025-02-09)

### Bug Fixes

- prevent pruneOfflineReplicators to throw errors on program closing before resolving ([837e7f1](https://github.com/dao-xyz/peerbit/commit/837e7f19fccc69250d5fe9f4476e21c71384251b))

## [10.3.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.5...shared-log-v10.3.6) (2025-02-07)

### Bug Fixes

- handle no-op for removeReplicationRanges ([5d427a8](https://github.com/dao-xyz/peerbit/commit/5d427a8f179476797bf475d9ca2c6f45d2b91fac))

## [10.3.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.4...shared-log-v10.3.5) (2025-02-06)

### Bug Fixes

- don't block open when waiting for old replicators ([da51255](https://github.com/dao-xyz/peerbit/commit/da51255210f5fbe3337860222fe03ec4a08b3fba))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.28 to 4.0.29
    - @peerbit/rpc bumped from 5.0.26 to 5.0.27
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.16 to ^2.1.17

## [10.3.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.3...shared-log-v10.3.4) (2025-02-02)

### Bug Fixes

- persist separate replication segments when can not merge ([2ec6eb5](https://github.com/dao-xyz/peerbit/commit/2ec6eb5047ce2679dc16cdc3bd0eb17c42dc5abe))

## [10.3.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.2...shared-log-v10.3.3) (2025-02-01)

### Bug Fixes

- correctly merge overlapping segments ([6b5241d](https://github.com/dao-xyz/peerbit/commit/6b5241de467f57de5acd9573b9e9f103721eb3fe))

## [10.3.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.1...shared-log-v10.3.2) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.27 to 4.0.28
    - @peerbit/rpc bumped from 5.0.25 to 5.0.26
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.15 to ^2.1.16

## [10.3.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.3.0...shared-log-v10.3.1) (2025-01-23)

### Bug Fixes

- don't rebalance on strict range maturity ([038d05b](https://github.com/dao-xyz/peerbit/commit/038d05bdd7f82faf23634ae854c829fb010b9c8e))
- don't throw on Invalid degree error ([f130f6a](https://github.com/dao-xyz/peerbit/commit/f130f6a185677b46509a068b7191a0eccbac9c25))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.26 to 4.0.27
    - @peerbit/rpc bumped from 5.0.24 to 5.0.25
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.14 to ^2.1.15

## [10.3.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.2.0...shared-log-v10.3.0) (2025-01-17)

### Features

- add options for caching early blocks ([3f42f1b](https://github.com/dao-xyz/peerbit/commit/3f42f1bda75ab7d0f5e726765c80deb0faeb5adc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.1.0 to 5.1.1
    - @peerbit/log bumped from 4.0.25 to 4.0.26
    - @peerbit/rpc bumped from 5.0.23 to 5.0.24
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.13 to ^2.1.14

## [10.2.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.1.0...shared-log-v10.2.0) (2025-01-14)

### Features

- replicate: 'resume' ([9af6cc5](https://github.com/dao-xyz/peerbit/commit/9af6cc58c0848e0e8f9f9e02e6eda8ceacce8201))

## [10.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.6...shared-log-v10.1.0) (2025-01-12)

### Features

- add replaction segment merging functionality ([630a761](https://github.com/dao-xyz/peerbit/commit/630a761a0a8ccda29090ee6dd62110051c7e701a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.24 to 4.0.25
    - @peerbit/rpc bumped from 5.0.22 to 5.0.23
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.12 to ^2.1.13

## [10.0.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.5...shared-log-v10.0.6) (2024-12-30)

### Bug Fixes

- remove wasm init call ([96db150](https://github.com/dao-xyz/peerbit/commit/96db1508398a415a9ca2afc9d7d3a01fd2d620a2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.23 to 4.0.24
    - @peerbit/rpc bumped from 5.0.21 to 5.0.22
    - @peerbit/riblt bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.11 to ^2.1.12

## [10.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.4...shared-log-v10.0.5) (2024-12-30)

### Bug Fixes

- more sparse handling of RequestIPrune ([39e9da6](https://github.com/dao-xyz/peerbit/commit/39e9da6d397ea3edaa019167f774509213e31bc9))
- reduce priority for exchange heads message ([5e48036](https://github.com/dao-xyz/peerbit/commit/5e480364d4b5a4b1f77154f2c83c40f352ed1b4a))

## [10.0.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.3...shared-log-v10.0.4) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.22 to 4.0.23
    - @peerbit/rpc bumped from 5.0.20 to 5.0.21
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.10 to ^2.1.11

## [10.0.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.2...shared-log-v10.0.3) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.2 to 1.0.3

## [10.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.1...shared-log-v10.0.2) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.1 to 1.0.2

## [10.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v10.0.0...shared-log-v10.0.1) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/riblt bumped from 1.0.0 to 1.0.1

## [10.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.13...shared-log-v10.0.0) (2024-12-28)

### ⚠ BREAKING CHANGES

- rateless-iblt-sync protocol

### Features

- rateless-iblt-sync protocol ([43c3c9c](https://github.com/dao-xyz/peerbit/commit/43c3c9c0c250a2bc8787ae8bb0f125637fec364b))

### Bug Fixes

- Merge branch 'master' into rateless ([01d5af7](https://github.com/dao-xyz/peerbit/commit/01d5af70d493c782a21e80733ec34007d33f843a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.8 to 5.1.0
    - @peerbit/log bumped from 4.0.21 to 4.0.22
    - @peerbit/rpc bumped from 5.0.19 to 5.0.20
    - @peerbit/riblt bumped from 0.0.1 to 1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.9 to ^2.1.10

## [9.2.13](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.12...shared-log-v9.2.13) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.20 to 4.0.21
    - @peerbit/rpc bumped from 5.0.18 to 5.0.19
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.8 to ^2.1.9

## [9.2.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.11...shared-log-v9.2.12) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.19 to 4.0.20
    - @peerbit/rpc bumped from 5.0.17 to 5.0.18
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.7 to ^2.1.8

## [9.2.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.10...shared-log-v9.2.11) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.7 to 5.0.8
    - @peerbit/log bumped from 4.0.18 to 4.0.19
    - @peerbit/rpc bumped from 5.0.16 to 5.0.17
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.6 to ^2.1.7

## [9.2.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.9...shared-log-v9.2.10) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.17 to 4.0.18
    - @peerbit/rpc bumped from 5.0.15 to 5.0.16
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.5 to ^2.1.6

## [9.2.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.8...shared-log-v9.2.9) (2024-10-28)

### Bug Fixes

- correctly handle unreplicated content where new participants join with non-covering segments ([56ea8ee](https://github.com/dao-xyz/peerbit/commit/56ea8eeb88e83c9998d3ff2ce4d17a5c4911074e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.6 to 5.0.7
    - @peerbit/log bumped from 4.0.16 to 4.0.17
    - @peerbit/rpc bumped from 5.0.14 to 5.0.15
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.4 to ^2.1.5

## [9.2.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.7...shared-log-v9.2.8) (2024-10-21)

### Bug Fixes

- remove gid parent cache feature when exchanging heads ([5614dfb](https://github.com/dao-xyz/peerbit/commit/5614dfb0f292e2c5c71a07037cf95af05f9ab537))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.5 to 5.0.6
    - @peerbit/log bumped from 4.0.15 to 4.0.16
    - @peerbit/rpc bumped from 5.0.13 to 5.0.14
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.3 to ^2.1.4

## [9.2.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.6...shared-log-v9.2.7) (2024-10-19)

### Bug Fixes

- re-check remote replicators on restart ([958fad7](https://github.com/dao-xyz/peerbit/commit/958fad7e7c5ef760275cbcfbbe6b1710f4f9448a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.4 to 5.0.5
    - @peerbit/log bumped from 4.0.14 to 4.0.15
    - @peerbit/rpc bumped from 5.0.12 to 5.0.13
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.2 to ^2.1.3

## [9.2.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.5...shared-log-v9.2.6) (2024-10-19)

### Bug Fixes

- dont throw on empty addReplicationRange updates ([01f2c90](https://github.com/dao-xyz/peerbit/commit/01f2c909265bd47444d63d8b926002ef78b50cef))

## [9.2.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.4...shared-log-v9.2.5) (2024-10-19)

### Bug Fixes

- export ReplicationRangeIndexable ([514afbe](https://github.com/dao-xyz/peerbit/commit/514afbe46bfcc719afc76145d0089574711f7e13))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.13 to 4.0.14
    - @peerbit/rpc bumped from 5.0.11 to 5.0.12
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.1 to ^2.1.2

## [9.2.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.3...shared-log-v9.2.4) (2024-10-16)

### Bug Fixes

- rn reload to reset ([8e56194](https://github.com/dao-xyz/peerbit/commit/8e56194fee25611071c38ec633cf47160a172bd6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.12 to 4.0.13

## [9.2.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.2...shared-log-v9.2.3) (2024-10-13)

### Bug Fixes

- add option to reset cache when rebalancing all ([21532c7](https://github.com/dao-xyz/peerbit/commit/21532c780b332777d5231611592501f1e285056f))
- clear cache when rebalancing after each iteration ([30a09f9](https://github.com/dao-xyz/peerbit/commit/30a09f9263aa87ad42869484dde18fbd7a411b40))
- make sure replicator join and leave events are emitted correctly ([a2cffec](https://github.com/dao-xyz/peerbit/commit/a2cffecc4c59906468c8cdb79dd0b9b4e67945d3))
- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.3 to 5.0.4
    - @peerbit/log bumped from 4.0.11 to 4.0.12
    - @peerbit/rpc bumped from 5.0.10 to 5.0.11
  - devDependencies
    - @peerbit/test-utils bumped from ^2.1.0 to ^2.1.1

## [9.2.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.1...shared-log-v9.2.2) (2024-10-12)

### Bug Fixes

- limit memory consumption when exchanging heads ([29dd1b8](https://github.com/dao-xyz/peerbit/commit/29dd1b871003ed14cd09ac9ab0dbbea69d121dc9))

## [9.2.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.2.0...shared-log-v9.2.1) (2024-10-11)

### Bug Fixes

- reduce batch sizes when rebalancing ([0b8baa8](https://github.com/dao-xyz/peerbit/commit/0b8baa87b7e0d2f145b276944ff869bbfd1e02ea))

## [9.2.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.1.2...shared-log-v9.2.0) (2024-10-11)

### Features

- efficient replication rebalancing with head indexes ([41bb417](https://github.com/dao-xyz/peerbit/commit/41bb417dbe2e817ca5504131ea768a9ad2e655c0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.2 to 5.0.3
    - @peerbit/log bumped from 4.0.10 to 4.0.11
    - @peerbit/rpc bumped from 5.0.9 to 5.0.10
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.43 to ^2.1.0

## [9.1.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.1.1...shared-log-v9.1.2) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.9 to 4.0.10
    - @peerbit/rpc bumped from 5.0.8 to 5.0.9
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.42 to ^2.0.43

## [9.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.1.0...shared-log-v9.1.1) (2024-09-01)

### Bug Fixes

- add eager option for searching remote ([57b8640](https://github.com/dao-xyz/peerbit/commit/57b8640ee53a25d81695f7175ca6747aa9dfe58a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.1 to 5.0.2
    - @peerbit/log bumped from 4.0.8 to 4.0.9
    - @peerbit/rpc bumped from 5.0.7 to 5.0.8
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.41 to ^2.0.42

## [9.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.10...shared-log-v9.1.0) (2024-08-25)

### Features

- allow custom replication domains ([8466830](https://github.com/dao-xyz/peerbit/commit/846683037d6c93110b635310b0b904ff986017bf))

### Bug Fixes

- add method for join + replicate ([b9b1e73](https://github.com/dao-xyz/peerbit/commit/b9b1e73ce9c1fd3a3f7cb50c454a3896858a0d3f))
- add null check ([4f6c376](https://github.com/dao-xyz/peerbit/commit/4f6c376b07aa5cbc2edba69f3f6c780ba9b1fe33))
- make replication range depuplication to also consider covering ranges ([bcbdc56](https://github.com/dao-xyz/peerbit/commit/bcbdc56b0b5c0d929a52a96e300787a8877f5411))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.7 to 4.0.8

## [9.0.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.9...shared-log-v9.0.10) (2024-08-15)

### Bug Fixes

- correctly override canAppend on append ([31bca3b](https://github.com/dao-xyz/peerbit/commit/31bca3b4be04f10546c75b6a991a8d970411c24f))
- dont pre-calculate total participation ([42268a2](https://github.com/dao-xyz/peerbit/commit/42268a21271075d9e36397d88cb6858a178bd5e7))

## [9.0.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.8...shared-log-v9.0.9) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.6 to 4.0.7
    - @peerbit/rpc bumped from 5.0.6 to 5.0.7
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.40 to ^2.0.41

## [9.0.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.7...shared-log-v9.0.8) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.5 to 4.0.6
    - @peerbit/rpc bumped from 5.0.5 to 5.0.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.39 to ^2.0.40

## [9.0.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.6...shared-log-v9.0.7) (2024-08-12)

### Bug Fixes

- add compatibility get api ([5b477ce](https://github.com/dao-xyz/peerbit/commit/5b477ceff7ab490c95bbf60063748ff2f61ed7bb))
- add compatibility with v6 ([2360045](https://github.com/dao-xyz/peerbit/commit/23600457e8765f173773dcffff9a8e2ca90b18e1))
- backward compatibility for replication roles ([5d729be](https://github.com/dao-xyz/peerbit/commit/5d729be81022e0a49699969aabe1287322033d79))
- rename compatibility property ([06ea243](https://github.com/dao-xyz/peerbit/commit/06ea243f0ca2acd5827b7118590105bee11d28cf))

## [9.0.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.5...shared-log-v9.0.6) (2024-08-11)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.4 to 4.0.5
    - @peerbit/rpc bumped from 5.0.4 to 5.0.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.38 to ^2.0.39

## [9.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.4...shared-log-v9.0.5) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.3 to 4.0.4
    - @peerbit/rpc bumped from 5.0.3 to 5.0.4
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.37 to ^2.0.38

## [9.0.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.3...shared-log-v9.0.4) (2024-07-28)

### Bug Fixes

- disable self-replicating when not allowed ([2b760c3](https://github.com/dao-xyz/peerbit/commit/2b760c3660f9556cee1e5a29ae378c028f64972a))

## [9.0.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.2...shared-log-v9.0.3) (2024-07-28)

### Bug Fixes

- custom Error for doing operations when closed ([bf3e3ed](https://github.com/dao-xyz/peerbit/commit/bf3e3ed6059ccbbcaf21b818f6dab3571c76e67c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 5.0.0 to 5.0.1
    - @peerbit/log bumped from 4.0.2 to 4.0.3
    - @peerbit/rpc bumped from 5.0.2 to 5.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.36 to ^2.0.37

## [9.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.1...shared-log-v9.0.2) (2024-07-21)

### Bug Fixes

- revert to not used cached total participation value ([3f7bbdd](https://github.com/dao-xyz/peerbit/commit/3f7bbddcc005fd26a96b1abc3df5f81be5372199))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.1 to 4.0.2
    - @peerbit/rpc bumped from 5.0.1 to 5.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.35 to ^2.0.36

## [9.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v9.0.0...shared-log-v9.0.1) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 4.0.0 to 4.0.1
    - @peerbit/rpc bumped from 5.0.0 to 5.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.34 to ^2.0.35

## [9.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v8.0.7...shared-log-v9.0.0) (2024-07-20)

### ⚠ BREAKING CHANGES

- support for indexer

### Bug Fixes

- correctly handle canReplicate false when opening dbs ([4b88aa6](https://github.com/dao-xyz/peerbit/commit/4b88aa64b3d88567e529d9c122c3bf05d746b986))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- getDefaultMinRoleAge() evaluates to 0 if not replicating ([dd99cb1](https://github.com/dao-xyz/peerbit/commit/dd99cb1675b727c4ddd6418c0dfe81626b44ab7f))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- support for indexer ([8fbf266](https://github.com/dao-xyz/peerbit/commit/8fbf26684139f4c9e4522dde3abccbadf7d2e827))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))
- update cache parameters ([8c52a86](https://github.com/dao-xyz/peerbit/commit/8c52a86a8285ed2939530e78e78647fd7a4484d3))

### Refactors

- onChange and canAppend refactor ([04e5e4c](https://github.com/dao-xyz/peerbit/commit/04e5e4c789f22043fc0dc5e11862952989e00726))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.2 to 1.0.3
    - @peerbit/program bumped from 4.0.7 to 5.0.0
    - @peerbit/log bumped from 3.0.34 to 4.0.0
    - @peerbit/rpc bumped from 4.0.7 to 5.0.0
    - @peerbit/time bumped from 2.0.6 to 2.0.7
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.33 to ^2.0.34

## [8.0.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v8.0.6...shared-log-v8.0.7) (2024-02-26)

### Bug Fixes

- ignore abort errors when waiting for replicator ([6e52d0d](https://github.com/dao-xyz/peerbit/commit/6e52d0dfb4cde6877694eac889a71a20b14791b4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.6 to 4.0.7
    - @peerbit/log bumped from 3.0.33 to 3.0.34
    - @peerbit/rpc bumped from 4.0.6 to 4.0.7
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.32 to ^2.0.33

## [8.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v8.0.1...shared-log-v8.0.2) (2024-02-02)

### Bug Fixes

- add option to control distribution debounce time ([437043e](https://github.com/dao-xyz/peerbit/commit/437043ea96d1782544451df9137065dc9516e608))
- distribute sync requests with lower priority ([29ec5b5](https://github.com/dao-xyz/peerbit/commit/29ec5b59d7075ec0bf4324186dd0279b86690a45))
- make distribute timeout dependent on log length ([dbe1834](https://github.com/dao-xyz/peerbit/commit/dbe1834886e0c5b852b4285f4ad17b3e9f45c59d))
- set higher priority for meta messages ([1c1793f](https://github.com/dao-xyz/peerbit/commit/1c1793fccb665f6d31cfff0ab5583f72932f95b6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 4.0.1 to 4.0.2
    - @peerbit/log bumped from 3.0.28 to 3.0.29
    - @peerbit/rpc bumped from 4.0.1 to 4.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.27 to ^2.0.28

## [8.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.11...shared-log-v8.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- discrete message prioritization protocol
- rename node "memory" property to "storage"
- rename limit "memory" property to "storage"

### Features

- discrete message prioritization protocol ([33af845](https://github.com/dao-xyz/peerbit/commit/33af8455ddf918e04a3832b50e27e51700994a76))

### Bug Fixes

- reduce MAX_EXCHANGE_MESSAGE_SIZE to 100kb ([7dbb6f9](https://github.com/dao-xyz/peerbit/commit/7dbb6f9a4e60bfd662fbeb5e063f328f258b7804))
- rename limit "memory" property to "storage" ([5c147eb](https://github.com/dao-xyz/peerbit/commit/5c147eb088dd38ce1ed8b4a258f99c465a6ea306))
- rename node "memory" property to "storage" ([815f30c](https://github.com/dao-xyz/peerbit/commit/815f30c9250768acfd384e0249f9c5133bf1c7e1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.20 to 4.0.0
    - @peerbit/log bumped from 3.0.26 to 3.0.27
    - @peerbit/rpc bumped from 3.0.25 to 4.0.0
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.25 to ^2.0.26

## [7.0.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.10...shared-log-v7.0.11) (2024-01-30)

### Bug Fixes

- clear sync in flight after join ([4d19d4b](https://github.com/dao-xyz/peerbit/commit/4d19d4b0a04bfe2858a5fd78607e179259d2c56d))
- getDefaultMinRoleAge to be used both for replicator union and samples ([ac26950](https://github.com/dao-xyz/peerbit/commit/ac269505b700a24a643c042e3e1776d6d037da79))
- improve search node aggregation to find a smaller set ([aa0c46a](https://github.com/dao-xyz/peerbit/commit/aa0c46af1976217c2d86f71e6be65a828cdf5a9e))
- make getDefaultMinRoleAge adaptive ([5a8ac1d](https://github.com/dao-xyz/peerbit/commit/5a8ac1d760f586ec3984d5f8a6f7f4b12647e279))
- make union include nodes who have entries you are waiting for ([a661408](https://github.com/dao-xyz/peerbit/commit/a6614087093892fab2dcd463c8a22188dc5d95c2))
- wait for maturity when waiting for replicator ([61c2c23](https://github.com/dao-xyz/peerbit/commit/61c2c2333ca72dfff749165b328c817820d8cda5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.25 to 3.0.26
    - @peerbit/rpc bumped from 3.0.24 to 3.0.25
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.24 to ^2.0.25

## [7.0.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.8...shared-log-v7.0.9) (2024-01-27)

### Bug Fixes

- dont use waitFor in modifyReplicators to ensure ordering ([81794c2](https://github.com/dao-xyz/peerbit/commit/81794c2bddb6cf81b4089c2753798e9ed4f16671))
- use yamux only ([dfd1652](https://github.com/dao-xyz/peerbit/commit/dfd16520fdd02fa21334cad3b6a5c0e5b33d2040))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.19 to 3.0.20
    - @peerbit/log bumped from 3.0.23 to 3.0.24
    - @peerbit/rpc bumped from 3.0.22 to 3.0.23
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.22 to ^2.0.23

## [7.0.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.7...shared-log-v7.0.8) (2024-01-26)

### Bug Fixes

- make sure entries are not requested if already have them ([ee1902b](https://github.com/dao-xyz/peerbit/commit/ee1902b2ad50d0ced2e22e0a8a436544c7a1bf22))

## [7.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.4...shared-log-v7.0.5) (2024-01-25)

### Bug Fixes

- make sure union calculation respects boundaries and skips unmature nodes ([1daf279](https://github.com/dao-xyz/peerbit/commit/1daf2799526d1c53b6c4e901f9b3de268d2873b0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.20 to 3.0.21

## [7.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.1...shared-log-v7.0.2) (2024-01-22)

### Bug Fixes

- make geteReplicatorUnion respect if canReplicate is false for this node ([69eac97](https://github.com/dao-xyz/peerbit/commit/69eac97f4370ce26e18835c1eea52c5936a25f28))
- start replicate with factor 0 only if limited ([1eb0770](https://github.com/dao-xyz/peerbit/commit/1eb07700f6b89677dc196e95921d7615f2b1c667))
- start replicating with a factor of 0 when adaptive ([7927230](https://github.com/dao-xyz/peerbit/commit/7927230cb42167d336ac25c42a75a336d8bdea6a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.14 to 3.0.15
    - @peerbit/log bumped from 3.0.17 to 3.0.18
    - @peerbit/rpc bumped from 3.0.17 to 3.0.18
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.17 to ^2.0.18

## [7.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v7.0.0...shared-log-v7.0.1) (2024-01-21)

### Bug Fixes

- deduplicate heads exchange when there are many replicators ([81d9d21](https://github.com/dao-xyz/peerbit/commit/81d9d212d96ab8509f63dccb7612669449d4118b))
- make sure manually synced entries don't get pruned ([8ee3773](https://github.com/dao-xyz/peerbit/commit/8ee3773d75dde2ff9577c4dc5ce7eb2ffd057634))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 3.0.16 to 3.0.17
    - @peerbit/rpc bumped from 3.0.16 to 3.0.17
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.16 to ^2.0.17

## [7.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v6.1.1...shared-log-v7.0.0) (2024-01-20)

### ⚠ BREAKING CHANGES

- request missing hashes before exchanging heads

### Features

- request missing hashes before exchanging heads ([908e5a5](https://github.com/dao-xyz/peerbit/commit/908e5a5aaeaa310277aefe76328852ab99ec6e0a))

### Bug Fixes

- improve perf and change default window size ([80f271b](https://github.com/dao-xyz/peerbit/commit/80f271bccb30eda84d7f42e210379894efdb3622))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.13 to 3.0.14
    - @peerbit/log bumped from 3.0.15 to 3.0.16
    - @peerbit/rpc bumped from 3.0.15 to 3.0.16
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.15 to ^2.0.16

## [6.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v6.1.0...shared-log-v6.1.1) (2024-01-19)

### Bug Fixes

- CPUUsage monitor optional ([cde096f](https://github.com/dao-xyz/peerbit/commit/cde096fa46e929692fadfb4206e37b7f8b3597b9))
- make sliding window forget old items ([934d11c](https://github.com/dao-xyz/peerbit/commit/934d11cd3967d8086c39664e2e38a5109b07d69c))
- relax test memory underflow constraints ([aca5465](https://github.com/dao-xyz/peerbit/commit/aca5465e7fc3a73dd6f9a0e12c6953d0f5ddbd3d))

## [6.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v6.0.1...shared-log-v6.1.0) (2024-01-19)

### Features

- limit replication by cpu usage ([b933ee4](https://github.com/dao-xyz/peerbit/commit/b933ee40c7fb33c37c94f2cfa6e283742693efb3))

### Bug Fixes

- rm import ([662b9dd](https://github.com/dao-xyz/peerbit/commit/662b9dd12698de40d9ac003d3056f707954920f0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.12 to 3.0.13
    - @peerbit/log bumped from 3.0.14 to 3.0.15
    - @peerbit/rpc bumped from 3.0.14 to 3.0.15
    - @peerbit/time bumped from 2.0.5 to 2.0.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.14 to ^2.0.15

## [6.0.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v6.0.0...shared-log-v6.0.1) (2024-01-18)

### Bug Fixes

- add replication test for large heads ([6abfdbb](https://github.com/dao-xyz/peerbit/commit/6abfdbbfd49c8ed2121f2cb3b84faef0fcfeb361))
- reset size counter correctly when building messages ([7f70351](https://github.com/dao-xyz/peerbit/commit/7f70351c2506fd827e5e1b910c1664f3c8e358f0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.11 to 3.0.12
    - @peerbit/log bumped from 3.0.13 to 3.0.14
    - @peerbit/rpc bumped from 3.0.13 to 3.0.14
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.13 to ^2.0.14

## [6.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v5.0.1...shared-log-v6.0.0) (2024-01-17)

### ⚠ BREAKING CHANGES

- make sure that old leaders get new heads

### Bug Fixes

- adjust pid parameters ([37bac7f](https://github.com/dao-xyz/peerbit/commit/37bac7f9cb57eb46b1d3ebc6a3099aebe064e52d))
- adjut beta ([e5a4d64](https://github.com/dao-xyz/peerbit/commit/e5a4d64d8d5caddc36f37e847f873db4c565acb1))
- distribute on interval ([79c9219](https://github.com/dao-xyz/peerbit/commit/79c9219df3575c1fb65930f807066198bac7653e))
- increase timeout ([863a536](https://github.com/dao-xyz/peerbit/commit/863a536dc398d6fa7eaeb57d63470cdbd28c86ce))
- make convergence test easier ([84c8034](https://github.com/dao-xyz/peerbit/commit/84c8034803ccd793e350203fa7bd4aa75a3dcce8))
- make sure that old leaders get new heads ([3c58469](https://github.com/dao-xyz/peerbit/commit/3c584694e51a8c59b7f4b1cee6f9085b3c065113))
- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.10 to 3.0.11
    - @peerbit/log bumped from 3.0.12 to 3.0.13
    - @peerbit/rpc bumped from 3.0.12 to 3.0.13
    - @peerbit/time bumped from 2.0.4 to 2.0.5
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.12 to ^2.0.13

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.1.0...shared-log-v5.0.0) (2024-01-15)

### ⚠ BREAKING CHANGES

- force replicators to provide segment offset by default

### Bug Fixes

- force replicators to provide segment offset by default ([1577762](https://github.com/dao-xyz/peerbit/commit/15777623c54a7f6d994329db3d30f8d87e6567c8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.8 to 3.0.9
    - @peerbit/log bumped from 3.0.10 to 3.0.11
    - @peerbit/rpc bumped from 3.0.10 to 3.0.11
    - @peerbit/time bumped from 2.0.2 to 2.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.10 to ^2.0.11

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.12...shared-log-v4.1.0) (2024-01-12)

### Features

- add option for targeting observers when appending ([0b994e7](https://github.com/dao-xyz/peerbit/commit/0b994e74094ad73b1e544915672e8cf469aca926))

## [4.0.12](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.11...shared-log-v4.0.12) (2024-01-12)

### Bug Fixes

- clear gidPeerHistory on unsubscription ([4a33030](https://github.com/dao-xyz/peerbit/commit/4a3303017389ddf05ca51d37eebd978a95477814))

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.10...shared-log-v4.0.11) (2024-01-12)

### Bug Fixes

- prevent block on distribute ([63c02e0](https://github.com/dao-xyz/peerbit/commit/63c02e05412b2c4f66688733e7a8d855ac025f4a))

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.9...shared-log-v4.0.10) (2024-01-12)

### Bug Fixes

- bump timeout ([33a87b4](https://github.com/dao-xyz/peerbit/commit/33a87b4fcb62ad93ee57419750d87d7db4a29847))
- load log before open ([d0d0e60](https://github.com/dao-xyz/peerbit/commit/d0d0e6090be1625c77ee99a7bab1c3e6bdebe114))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.7 to 3.0.8
    - @peerbit/log bumped from 3.0.9 to 3.0.10
    - @peerbit/rpc bumped from 3.0.9 to 3.0.10
    - @peerbit/time bumped from 2.0.1 to 2.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.9 to ^2.0.10

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.8...shared-log-v4.0.9) (2024-01-10)

### Bug Fixes

- add extra delay ([6cb5322](https://github.com/dao-xyz/peerbit/commit/6cb5322cab6dee79b7175ed0079ee2159d1aef30))
- comment ([e750a96](https://github.com/dao-xyz/peerbit/commit/e750a9678282a3cc39322e166a1e8b0e7b9165c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.6 to 3.0.7
    - @peerbit/log bumped from 3.0.8 to 3.0.9
    - @peerbit/rpc bumped from 3.0.8 to 3.0.9
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.8 to ^2.0.9

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.6...shared-log-v4.0.7) (2024-01-08)

### Bug Fixes

- improve adaptive replication performance ([e4576b8](https://github.com/dao-xyz/peerbit/commit/e4576b8c0fdcfe1497217a9b1bcaf1cba65065f5))
- only prune peers from gidPeerHistory when they are to prune ([4b23eca](https://github.com/dao-xyz/peerbit/commit/4b23eca3edfa8420eb25b6be43cf73ad984de42e))
- refactor tests ([30a7366](https://github.com/dao-xyz/peerbit/commit/30a736614d534a0dbcccaf4887e783e27c766c36))
- rm log ([49b9b98](https://github.com/dao-xyz/peerbit/commit/49b9b988cceb5a0185cc9e157c273f39582024c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.5 to 3.0.6
    - @peerbit/log bumped from 3.0.6 to 3.0.7
    - @peerbit/rpc bumped from 3.0.6 to 3.0.7
    - @peerbit/time bumped from 2.0.0 to 2.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.6 to ^2.0.7

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.5...shared-log-v4.0.6) (2024-01-03)

### Bug Fixes

- add can wait for replicator as observer test ([a387df2](https://github.com/dao-xyz/peerbit/commit/a387df2c553dcd4bb85c7b19d3a4decb7f318ad6))
- initialize remoteBlocks before handling subscription changes ([0f7a530](https://github.com/dao-xyz/peerbit/commit/0f7a5306a95417b70db1b66a0810ecde90f4f17c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.4 to 3.0.5
    - @peerbit/log bumped from 3.0.5 to 3.0.6
    - @peerbit/rpc bumped from 3.0.5 to 3.0.6
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.5 to ^2.0.6

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/shared-log-v4.0.1...shared-log-v4.0.2) (2024-01-01)

### Bug Fixes

- calculate total participation only when participation changes ([dddf804](https://github.com/dao-xyz/peerbit/commit/dddf8040acfb6e421762b895d269c035d3fe7291))
- refactor ReplicationController ([e9b59ba](https://github.com/dao-xyz/peerbit/commit/e9b59ba3e16813e93f1262bf165430e7e1b6ed81))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 3.0.1 to 3.0.2
    - @peerbit/log bumped from 3.0.1 to 3.0.2
    - @peerbit/rpc bumped from 3.0.1 to 3.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^2.0.1 to ^2.0.2

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.1.10...shared-log-v4.0.0) (2023-12-31)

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

- add timeout ([12a203a](https://github.com/dao-xyz/peerbit/commit/12a203aa194a96fe02ca08e90c6861346dfe5926))
- allow update role while closed ([cafe432](https://github.com/dao-xyz/peerbit/commit/cafe432edfe722b9b7004d0436b09253756f0b21))
- correctly handle role updates on pruning ([380468e](https://github.com/dao-xyz/peerbit/commit/380468e8bbf90f1a24566c2ef56c0f570d41a8d6))
- debug error ([fa8c045](https://github.com/dao-xyz/peerbit/commit/fa8c045788b33d629411f76434b4de7b76fea753))
- dont load log on updateRole when closed ([110517f](https://github.com/dao-xyz/peerbit/commit/110517fb426e2ef6916b96a6147a5e85d3f3747c))
- improve assertion ([eae57b5](https://github.com/dao-xyz/peerbit/commit/eae57b5ea7dc6b3e044417fd517294e459190d04))
- improve assertion ([ab72362](https://github.com/dao-xyz/peerbit/commit/ab7236211bec09ad310cd0db863d5c8377e08f8a))
- improve assertion ([7c22c83](https://github.com/dao-xyz/peerbit/commit/7c22c83967242a58e58f737b2a0848cdde3ad2e6))
- improve assertions ([6cbceb4](https://github.com/dao-xyz/peerbit/commit/6cbceb4ed68b79c5ba9dc97faf3c459353ac980b))
- improve waitForIsLeader performance ([08469c0](https://github.com/dao-xyz/peerbit/commit/08469c0a57d2c6236fd6e2ac8587c43610ed08ea))
- increase 'wait for replicator' timeout ([8b2673d](https://github.com/dao-xyz/peerbit/commit/8b2673d0a75269c28fa31365a57569f51a81b64a))
- increase timeout ([b389cd3](https://github.com/dao-xyz/peerbit/commit/b389cd3f9cc842e3b1c211530385306c04b6c130))
- refactor ([018b344](https://github.com/dao-xyz/peerbit/commit/018b344553befc65ccea821ce83d553bbfba87f6))
- remove event listeners first on close ([6b107e4](https://github.com/dao-xyz/peerbit/commit/6b107e42428a20d01cbf03eb192b8656ecc139bc))
- rm distribute override ([4f3df49](https://github.com/dao-xyz/peerbit/commit/4f3df492b50c848da81807e0498cc70a5ad0fb25))
- rm unused imports ([89837fe](https://github.com/dao-xyz/peerbit/commit/89837fe869ad14e322c74389cdd6a35f4622c4c7))
- update compare limit ([fd727e0](https://github.com/dao-xyz/peerbit/commit/fd727e0f5033ef2a932cb8a9544800d8edc21d49))
- update error function ([ba1e907](https://github.com/dao-xyz/peerbit/commit/ba1e907daa132762696378d71d445d016faf5d8d))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- update test limits ([72617fa](https://github.com/dao-xyz/peerbit/commit/72617fa9cfde84cdab6f0f5cf046178d48e4406d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.1 to 1.0.2
    - @peerbit/program bumped from 2.4.2 to 3.0.0
    - @peerbit/log bumped from 2.1.10 to 3.0.0
    - @peerbit/rpc bumped from 2.1.17 to 3.0.0
    - @peerbit/time bumped from 1.0.4 to 2.0.0
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.33 to ^2.0.0

## [3.1.8](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.1.7...shared-log-v3.1.8) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.2 to 2.4.0
    - @peerbit/log bumped from 2.1.7 to 2.1.8
    - @peerbit/rpc bumped from 2.1.14 to 2.1.15
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.30 to ^1.0.31

## [3.1.3](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.1.2...shared-log-v3.1.3) (2023-09-07)

### Bug Fixes

- rm type casting when calling decodeReplicas ([0616d30](https://github.com/dao-xyz/peerbit/commit/0616d30cd16734bbfa6b0751fbde46bea3b408aa))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/log bumped from 2.1.2 to 2.1.3
    - @peerbit/rpc bumped from 2.1.9 to 2.1.10
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.25 to ^1.0.26

## [3.1.1](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.1.0...shared-log-v3.1.1) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.3.0 to 2.3.1
    - @peerbit/log bumped from 2.1.0 to 2.1.1
    - @peerbit/rpc bumped from 2.1.8 to 2.1.9
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.24 to ^1.0.25

## [3.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.0.7...shared-log-v3.1.0) (2023-09-06)

### Features

- support recovery of heads ([968b780](https://github.com/dao-xyz/peerbit/commit/968b780f315454f8e18d81f37f3e8a5c885b272d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.5 to 2.3.0
    - @peerbit/log bumped from 2.0.7 to 2.1.0
    - @peerbit/rpc bumped from 2.1.7 to 2.1.8
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.23 to ^1.0.24

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/shared-log-v3.0.3...shared-log-v3.0.4) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.2.2 to 2.2.3
    - @peerbit/log bumped from 2.0.3 to 2.0.4
    - @peerbit/rpc bumped from 2.1.3 to 2.1.4
    - @peerbit/time bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.19 to ^1.0.20

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v2.0.1...shared-log-v3.0.0) (2023-08-06)

### ⚠ BREAKING CHANGES

- canPerform callback that allows peers to filter allowed operations
- replication degree on commit level

### Features

- allow updating role while open ([4fe384d](https://github.com/dao-xyz/peerbit/commit/4fe384d079d2bc3afeb2294d024eb8b49009ea00))
- canPerform callback that allows peers to filter allowed operations ([923908d](https://github.com/dao-xyz/peerbit/commit/923908d22d2c1aeceba62cb598deab6c417ba669))
- replication degree on commit level ([cba04ef](https://github.com/dao-xyz/peerbit/commit/cba04efe955b67df73256b23ecb5a13ba6b76ee5))
- support for canReplicate filter ([432e6a5](https://github.com/dao-xyz/peerbit/commit/432e6a55b88eac5dd2d036338bf2e51cef2670f3))

### Bug Fixes

- add replication re-organization checks ([03954ba](https://github.com/dao-xyz/peerbit/commit/03954badc55c4e36e3459cc13be7b711b61e1cb5))
- cache resolving parents with unique gids ([128a2ea](https://github.com/dao-xyz/peerbit/commit/128a2ea426843bf3326340cf25508a8cec82cb8a))
- export append options ([44b7a2e](https://github.com/dao-xyz/peerbit/commit/44b7a2ecbf69d8915d6797a5abdb2b7b25596b08))
- make sure pendingDeletes are not interfering with reopens ([b8f3bb4](https://github.com/dao-xyz/peerbit/commit/b8f3bb4b2c6edbb75c655bb7f4972d654f85bbf9))
- remove pending IHave response handlers after timeout ([1a65fb8](https://github.com/dao-xyz/peerbit/commit/1a65fb8aaf31ef253a74eff5135cfdb481892f96))
- rename replication types ([42ade4f](https://github.com/dao-xyz/peerbit/commit/42ade4fe45a5139c72019de8b982589a83731954))
- simplify QueryContext ([86ae518](https://github.com/dao-xyz/peerbit/commit/86ae5187bf6cc8a894a6b7f160415ceb6b3cb64d))
- simplify tests ([a73b33f](https://github.com/dao-xyz/peerbit/commit/a73b33f53b83bf12e89d4c02a473b7abe7777a9d))
- typo change recieve to receive ([9b05cfc](https://github.com/dao-xyz/peerbit/commit/9b05cfc9220f6d8206626f5208724e3d0f34abe2))
- update error message ([8c90343](https://github.com/dao-xyz/peerbit/commit/8c90343236011d835b7739c8da7c69b1ee3d0582))
- verify remote signatures by default ([ce96816](https://github.com/dao-xyz/peerbit/commit/ce968166d9d1b168cc5087052427ba9de33b4d2a))
- wait for replicating entry before notifying peers ([2b79612](https://github.com/dao-xyz/peerbit/commit/2b79612766437fd51e48dcad0b7c624b6e322145))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 2.1.0 to 2.2.0
    - @peerbit/log bumped from 1.0.15 to 2.0.0
    - @peerbit/rpc bumped from 2.0.1 to 2.1.0
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.15 to ^1.0.16

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v1.1.9...shared-log-v2.0.0) (2023-07-18)

### ⚠ BREAKING CHANGES

- remove ComposableProgram type

### Features

- remove ComposableProgram type ([4ccf6c2](https://github.com/dao-xyz/peerbit/commit/4ccf6c2ce07d7edfe1608e9bd5adfa03cf587dd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.6 to 2.0.0
    - @peerbit/log bumped from 1.0.13 to 1.0.14
    - @peerbit/rpc bumped from 1.0.14 to 2.0.0
    - @peerbit/time bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.13 to ^1.0.14

## [1.1.9](https://github.com/dao-xyz/peerbit/compare/shared-log-v1.1.8...shared-log-v1.1.9) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from 1.0.0 to 1.0.1
    - @peerbit/program bumped from 1.0.5 to 1.0.6
    - @peerbit/log bumped from 1.0.12 to 1.0.13
    - @peerbit/rpc bumped from 1.0.13 to 1.0.14
    - @peerbit/time bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.12 to ^1.0.13

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/shared-log-v1.1.5...shared-log-v1.1.6) (2023-07-03)

### Bug Fixes

- check super drop before dropping log ([2218b00](https://github.com/dao-xyz/peerbit/commit/2218b0041973aa1311477fb96f661ec94804e723))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.4 to 1.0.5
    - @peerbit/log bumped from 1.0.9 to 1.0.10
    - @peerbit/rpc bumped from 1.0.10 to 1.0.11
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.9 to ^1.0.10

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/shared-log-v1.0.5...shared-log-v1.1.0) (2023-06-29)

### Features

- include age in replicator info ([2adf246](https://github.com/dao-xyz/peerbit/commit/2adf246637ea42c7ce4b21db6cd48a8e9d24faf3))

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/shared-log-v1.0.4...shared-log-v1.0.5) (2023-06-29)

### Bug Fixes

- rn SubscriptionType to Role ([c92c83f](https://github.com/dao-xyz/peerbit/commit/c92c83f8a991995744401c56018d2a800d9b235e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.2 to 1.0.3
    - @peerbit/log bumped from 1.0.4 to 1.0.5
    - @peerbit/rpc bumped from 1.0.4 to 1.0.5
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.4 to ^1.0.5

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- Uint8array as default encoding for logs
- client abstraction

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))
- Uint8array as default encoding for logs ([f87f594](https://github.com/dao-xyz/peerbit/commit/f87f5940e1ae0406c4b2a715449b68079f50df5c))

### Bug Fixes

- remove uneccessary interface module ([1a24f62](https://github.com/dao-xyz/peerbit/commit/1a24f62f77fe6777628512fbb719bd78ad9080af))
- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped from 1.0.4 to 1.0.0
    - @peerbit/log bumped from 1.0.4 to 1.0.0
    - @peerbit/rpc bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/test-utils bumped from ^1.0.4 to ^1.0.0
