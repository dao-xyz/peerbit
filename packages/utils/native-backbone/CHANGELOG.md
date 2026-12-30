# @peerbit/native-backbone

## 0.3.0

### Minor Changes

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

- [#1652](https://github.com/dao-xyz/peerbit/pull/1652) [`19aa81f`](https://github.com/dao-xyz/peerbit/commit/19aa81f69258b580e7cc1387970b0bf38ac41373) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an experimental Unix Rust journal writer with incremental validation, bounded storage and process-crash recovery. The Cargo feature is opt-in and does not change Node or Wasm persistence.

- [#1654](https://github.com/dao-xyz/peerbit/pull/1654) [`67305f5`](https://github.com/dao-xyz/peerbit/commit/67305f50781581a45430f7452f1d2c4249ddffa4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add compact current-state checkpoints and signed graph recovery to the opt-in Rust projection journal.

- [#1643](https://github.com/dao-xyz/peerbit/pull/1643) [`3758fbb`](https://github.com/dao-xyz/peerbit/commit/3758fbb8567395e24aefb77e381a85459b31bbf6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Wait for outstanding snapshot and journal reads after a recovery error before allowing close or retry.

- [#1632](https://github.com/dao-xyz/peerbit/pull/1632) [`c667447`](https://github.com/dao-xyz/peerbit/commit/c66744709197eef37b889ecf17ded30c5bad722e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Serialize manual Node write-buffer flushes with journal writes so a failed append cannot be acknowledged. Wait for all WAL syncs and closes to settle before reporting a failure.

- [#1649](https://github.com/dao-xyz/peerbit/pull/1649) [`9bb94dd`](https://github.com/dao-xyz/peerbit/commit/9bb94dd6593c6e8baa3184d08088b1f840703c80) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reject conflicting appends during Node coordinate file replacement or removal so later journal writes cannot sync a detached file handle.

- [#1630](https://github.com/dao-xyz/peerbit/pull/1630) [`202896e`](https://github.com/dao-xyz/peerbit/commit/202896e85a9bccf66c198e97b8077b12c174b7f2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep persisted receipts tied to the native blocks and coordinates covered by their durability barriers. Serialize reentrant journal flushes and reject queued recovery after failed writes so pending records cannot be silently lost.

- [#1614](https://github.com/dao-xyz/peerbit/pull/1614) [`cfc17d7`](https://github.com/dao-xyz/peerbit/commit/cfc17d79a3573042f6416fa8de034339306289c8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Grow the memory of the WebAssembly modules by at least an eighth at a time instead of 64 KiB. Once a module used more than 64 MiB, V8 answered almost every growth with a full garbage collection, which took most of the CPU time of devices with large logs.

- [#1648](https://github.com/dao-xyz/peerbit/pull/1648) [`b321451`](https://github.com/dao-xyz/peerbit/commit/b321451d52d7cf7cf9a193b539d4e7903a3b46ec) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve queued journal bytes when a Node file open fails before writing. Retrying a buffered barrier or close now keeps the original byte order. Reject uncertain retries and discard failed strict journal writes during shutdown.

- [#1629](https://github.com/dao-xyz/peerbit/pull/1629) [`ef006c9`](https://github.com/dao-xyz/peerbit/commit/ef006c9a37f64a458e5193fd1c7675da5e5da7e3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Overlap file and directory syncs on repeated Node journal appends after the first ordered sync on the same handle. Each barrier still waits for both operations, including directory close.

- [#1591](https://github.com/dao-xyz/peerbit/pull/1591) [`00f20eb`](https://github.com/dao-xyz/peerbit/commit/00f20eba57dd9bd5dfd6eea638ba031d457bf87d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Overlap negotiated persisted-entry receipt requests with transfer admission, share durability work across adjacent requests, and avoid a redundant buffered Node journal sync. Older peers and explicit deadlines retain the paced transfer path.

- [#1647](https://github.com/dao-xyz/peerbit/pull/1647) [`2ef9fec`](https://github.com/dao-xyz/peerbit/commit/2ef9fec0e3f8a2309bb9529c0278f1d31ce9aed1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Enable CPU-accelerated SHA-2 for native Rust log and backbone builds on Apple Silicon Macs. WebAssembly builds and the entry format are unchanged.

- [#1644](https://github.com/dao-xyz/peerbit/pull/1644) [`c4aec88`](https://github.com/dao-xyz/peerbit/commit/c4aec88f7f59e94540b001efcab45d1f46aca527) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep Node SQLite's advertised FULL durability settings across opens and reject durability barriers after a failed initialization. Prevent queued recovery from discarding pending changes after an uncertain Node or OPFS journal append.

- [#1634](https://github.com/dao-xyz/peerbit/pull/1634) [`b40f2de`](https://github.com/dao-xyz/peerbit/commit/b40f2de1ce23e7b18c98b9239bf057c032fb46aa) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Let the Node journal store retry a failed open before any write starts. Keep rejecting later appends after an uncertain write or durability failure even when the backend supplied no rejection reason.

- [#1653](https://github.com/dao-xyz/peerbit/pull/1653) [`3a074e6`](https://github.com/dao-xyz/peerbit/commit/3a074e6283d118898d3dc17e04f0060b574352d4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Support explicit, crash-safe checkpoint rotation and checkpoint-aware replay in the opt-in native Rust journal writer.

- [#1599](https://github.com/dao-xyz/peerbit/pull/1599) [`f770593`](https://github.com/dao-xyz/peerbit/commit/f77059327a8a8f76b5464b6a1f0e1826e170363a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Allow concurrent strict appends to share their first journal sync on automatically configured Node storage. Each append still waits for a durable cut covering its own records.

## 0.2.19

### Patch Changes

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- Updated dependencies []:
  - @peerbit/blocks-interface@2.2.3

## 0.2.18

### Patch Changes

- [#1515](https://github.com/dao-xyz/peerbit/pull/1515) [`6e6c5f7`](https://github.com/dao-xyz/peerbit/commit/6e6c5f7477e3332c3c65e2084db3722b7a0b0488) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use exclusive circular range endpoints consistently in rateless synchronization so a receiver that already holds the sender's entries does not report the last entry as missing. Include the maximum hash coordinate in wrapped ranges in both indexed and native resolution, preserving receive limits and collision multiplicity. Hash-number range resolvers now interpret a nonzero start with end zero as the high segment through the ring maximum; `(0, 0)` remains empty. Update custom range resolvers and deploy the coherent JavaScript/WASM cohort together.

- Updated dependencies []:
  - @peerbit/blocks-interface@2.2.2

## 0.2.17

### Patch Changes

- [#1456](https://github.com/dao-xyz/peerbit/pull/1456) [`5c696a3`](https://github.com/dao-xyz/peerbit/commit/5c696a316e7e555eb8e536455c30127dc6ed9197) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep coordinate-selected young replicas in leader plans when a mature-only full-replica shortcut is incomplete. Preserve existing mature fallback owners, strict-range policy, peer filters, and maturity thresholds. Apply the same routing rule to TypeScript, Rust range planning, and the native backbone's embedded planner, including batch and local-leader checks. Persisted receipts remain the durability proof; this routing correction does not itself establish the cause of intermittent delivery timeouts.

## 0.2.16

### Patch Changes

- [#1451](https://github.com/dao-xyz/peerbit/pull/1451) [`ea1739c`](https://github.com/dao-xyz/peerbit/commit/ea1739c1a7a7b8d35b2c1ec9f83b37c4d0ed9146) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use existing reverse-edge and head membership indexes to avoid unrelated CUT-head scans during native log join planning. Retain the amortized batch scan when estimated relevant adjacency work is larger. Preserve exact tombstone coverage and join decisions without removing history or changing storage or wire formats.

## 0.2.15

### Patch Changes

- Updated dependencies [[`dcd06c8`](https://github.com/dao-xyz/peerbit/commit/dcd06c8368a1773b5a475205637bb3a05fd2700f)]:
  - @peerbit/blocks-interface@2.2.1

## 0.2.14

### Patch Changes

- [#1427](https://github.com/dao-xyz/peerbit/pull/1427) [`07effe8`](https://github.com/dao-xyz/peerbit/commit/07effe83bc1e3fa63c0b29536032d131b154efe2) Thanks [@marcus-pousette](https://github.com/marcus-pousette)! - Open existing coordinate files and atomic-replacement temporary files with non-truncating writable handles before syncing. This fixes Windows permission failures during durable native-coordinate reopen while preserving missing-file and real sync failures.

## 0.2.13

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks-interface@2.2.0

## 0.2.12

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015)]:
  - @peerbit/blocks-interface@2.1.8

## 0.2.11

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
  - @peerbit/blocks-interface@2.1.7

## 0.2.10

### Patch Changes

- [#1327](https://github.com/dao-xyz/peerbit/pull/1327) [`dfc9bcd`](https://github.com/dao-xyz/peerbit/commit/dfc9bcd7e8269c5f618442ec88c355c62dbbac2a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Carry compact trimmed-entry GIDs through specialized native document-index append facts so shared-log can reclaim bounded peer history without materializing removed entries.

- [#1329](https://github.com/dao-xyz/peerbit/pull/1329) [`a33357a`](https://github.com/dao-xyz/peerbit/commit/a33357a01d2c9b5500ad24be1ce9cb3556837d10) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add opt-in crash-safe checkpoint compaction for the Node coordinate,
  document-value, and document-signer WALs. Legacy directories migrate when their
  first checkpoint is published, and migrated directories fail closed on older
  package versions to prevent stale replay.

- [#1326](https://github.com/dao-xyz/peerbit/pull/1326) [`17b0eaf`](https://github.com/dao-xyz/peerbit/commit/17b0eafdd6b8c2bdd1a6451cce7ab588498303cc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound shared-log gid peer history after trimming by carrying compact removed-gid facts through general native append transactions and reclaiming dead rows in bounded batches. Specialized document-index facts fallbacks remain unchanged for a follow-up slice.

## 0.2.9

### Patch Changes

- [#1313](https://github.com/dao-xyz/peerbit/pull/1313) [`223a2d0`](https://github.com/dao-xyz/peerbit/commit/223a2d097fac79652ca89b699f0c16951988e074) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an explicit bounded named-file read capability to native persistence stores while preserving the existing unlimited read API.

## 0.2.8

### Patch Changes

- [#1309](https://github.com/dao-xyz/peerbit/pull/1309) [`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound receive-side rateless range materialization in JavaScript and both native
  backends through an explicit limited-range capability, fall back to paged index
  iteration when an older native package lacks that capability, fall back to
  simple sync on overflow, and page simple coordinate lookups without using
  `iterator.all()`.

## 0.2.7

### Patch Changes

- [#1284](https://github.com/dao-xyz/peerbit/pull/1284) [`b8eb614`](https://github.com/dao-xyz/peerbit/commit/b8eb614e8715d2e179304c910beec235a385f197) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Avoid scanning every replication range during native append when the exact
  resident owner count proves full-replica delivery cannot apply.

## 0.2.6

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.6

## 0.2.5

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.5

## 0.2.4

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.4

## 0.2.3

### Patch Changes

- [#1131](https://github.com/dao-xyz/peerbit/pull/1131) [`65c3320`](https://github.com/dao-xyz/peerbit/commit/65c3320b4a2d0927647e37e3cb0da23e6df01463) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Preserve the native WASM receiver when reading batched entry metadata hints.

## 0.2.2

### Patch Changes

- Updated dependencies [[`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253)]:
  - @peerbit/blocks-interface@2.1.3

## 0.2.1

### Patch Changes

- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.2

## 0.2.0

### Minor Changes

- [#1037](https://github.com/dao-xyz/peerbit/pull/1037) [`b35ae07`](https://github.com/dao-xyz/peerbit/commit/b35ae07cff65237e7de2cd37345cb9ec174e3ea8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add inert Node-first primitives for a crash-safe local transaction journal,
  including fail-closed frame validation, transaction-private staging, strictly
  synced checkpoint generations, typed barrier receipts, and a crash-released
  directory lease. Existing append and open behavior is unchanged.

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
- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.1

## 0.1.4

### Patch Changes

- [#1014](https://github.com/dao-xyz/peerbit/pull/1014) [`6294dd4`](https://github.com/dao-xyz/peerbit/commit/6294dd4201aa0d2bab4290fbce459ffc13dab851) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Typed native error paths for the backbone core (final slice)

  Eliminates the last `Result<_, JsValue>` error surface in the crate: the four
  `document_index_*_append_commit` builders and
  `validate_document_index_required_previous_signer` in documents.rs now report a
  typed `BackboneError` instead of constructing `JsValue`s. These were the only
  paths still pinned to `JsValue` by the frozen
  `make_document_index_commit` closure contract in
  `append_tx/committed_latest`; that contract is retyped to
  `-> Result<DocumentIndexAppendCommit, BackboneError>` in the same change, so the
  builders and their closures now type-check end to end without a JsValue seam.

  The required-previous-signer validator's two error literals become dedicated
  variants (`PreviousDocumentSignerPublicKeyUnavailable` and
  `PreviousDocumentSignerPublicKeyPolicyMismatch`) rendering their historical
  strings byte-for-byte. With every caller now typed, the local
  `js_wrapper_error` verbatim-forward seam in committed_latest.rs is dead and is
  removed. Every `#[wasm_bindgen]` export keeps its exact signature and reaches JS
  only through the single `From<BackboneError> for JsValue` conversion.

## 0.1.3

### Patch Changes

- [#1010](https://github.com/dao-xyz/peerbit/pull/1010) [`9d6c006`](https://github.com/dao-xyz/peerbit/commit/9d6c006f0d43a4568f91e34836a414148a269e3d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Typed native error paths for the backbone core (part 2)

  Completes the JsValue→typed-error refactor started in the previous release:
  the append transaction modules (append_tx/storage, facts, committed_no_next,
  committed_latest, mod), the document projection/query/index paths
  (documents.rs) and the raw-receive verify/commit hot path (raw_receive.rs)
  now report a typed `BackboneError` internally instead of constructing
  `JsValue`s, so the crate no longer aborts on error when consumed as a native
  rlib. Every `#[wasm_bindgen]` export keeps its exact signature and every
  error message string is reproduced byte-for-byte.

  Notable non-mechanical changes, each behavior-preserving:
  - Four append dispatch paths now call log-rust's typed `_core` builders
    directly instead of its JsValue wrappers, rebuilding the frozen result-row
    layouts locally (facts rows via the pre-existing `committed_entry_facts_to_row`,
    trim rows via a byte-identical replica of `log_trim_entries_to_rows` fed by
    the same `trim_oldest_log_entries_core`).
  - The pending latest-batch append state no longer captures `js_sys::Array`
    handles: it holds owned facts and trimmed entries, and the JS rows are built
    at the emit boundary. The log append/commit/trim side effects still happen at
    the same point; only row construction is deferred (skipped entirely when a
    later fallible planning step aborts the append).
  - Two `expect()` calls that trapped the whole wasm instance (in wire-sync, and
    a partial-verify-hashes invariant in raw-receive) became typed errors.
  - The duplicate `js_error`/`decode_error` funnels in documents.rs were deleted
    once all their call sites were typed.

  The two Ed25519 verification `.ok()` fallbacks in raw-receive are intentionally
  preserved as documented, control-flow-unchanged swallows: their only error is a
  signature-slice parse failure (a non-Ed25519 scheme or malformed bytes), and
  deferring to the TypeScript verification fallback is correct for mixed-scheme
  verification. The swallow is now explicit and commented rather than a bare
  `.ok()`.

- [#1008](https://github.com/dao-xyz/peerbit/pull/1008) [`9fc576f`](https://github.com/dao-xyz/peerbit/commit/9fc576f3e7c357fe840433a73aeb2ba3225cc1e2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Typed native error paths for the backbone core (part 1)
  - native-backbone: new `BackboneError` enum (Display reproduces the exact
    message strings historically thrown across the wasm boundary; single
    `From<BackboneError> for JsValue` touchpoint). The js_interop helpers,
    leaf modules (coordinates, sync_send, wire_sync), graph/profile paths and
    the shared-log planner glue now report typed errors internally; every
    `#[wasm_bindgen]` export keeps its exact signature. All 159
    `js_sys::Date::now()` profiling sites now go through a
    `cfg(target_arch)` clock shim so the crate can compile natively.
  - Deliberate validation hardening in the JS marshaling helpers: byte
    fields reject non-Uint8Array values instead of coercing garbage, f64
    integer conversions reject non-finite/negative/fractional/out-of-range
    values (including the 2^64 rounding trap) instead of truncating, and
    present-but-non-string optional fields error instead of reading as
    absent. Two `expect()` aborts in wire-sync became typed errors.
  - shared-log-rust: new `SharedLogError` enum following the same pattern;
    internal planner/parsing helpers are typed, wasm surface unchanged, and
    a typed `put_entry_coordinates_core` lets dependants skip the
    string/Array round-trip.

## 0.1.2

### Patch Changes

- [#1001](https://github.com/dao-xyz/peerbit/pull/1001) [`8e672ca`](https://github.com/dao-xyz/peerbit/commit/8e672ca92fd2b2d42a407b0947d04508ae5166eb) Thanks [@Faolain](https://github.com/Faolain)! - Serialize wasm init to fix a double-init race under concurrent loads (browser use-after-free).

## 0.1.1

### Patch Changes

- [#1000](https://github.com/dao-xyz/peerbit/pull/1000) [`81b5a4c`](https://github.com/dao-xyz/peerbit/commit/81b5a4c60813e49986663e8dbe3718a11937f8c3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use non-literal specifiers for the node-only fs/path dynamic imports so browser bundlers (esbuild `--platform=browser`) no longer fail resolving `node:fs/promises` and `node:path` when bundling the package

## 0.1.0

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

- Updated dependencies []:
  - @peerbit/blocks-interface@2.1.0
