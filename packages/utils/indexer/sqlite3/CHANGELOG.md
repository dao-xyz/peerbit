# Changelog

## 4.0.0

### Major Changes

- [#1622](https://github.com/dao-xyz/peerbit/pull/1622) [`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.
  - When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
  - A document that can not be transformed or stored does not keep the others of a message out of the index.
  - Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
  - `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
  - `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.

- [#1623](https://github.com/dao-xyz/peerbit/pull/1623) [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Remove `scanKeyPrimitives`, an inventory of all keys that every write had to invalidate. The synchronizers that used it are gone.

### Patch Changes

- [#1615](https://github.com/dao-xyz/peerbit/pull/1615) [`01306eb`](https://github.com/dao-xyz/peerbit/commit/01306eb9bf77e371eaad47ace34b28a5f866f0c6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Let SQLite collect 32 MB of changes in its write-ahead log before it copies them into the database file, instead of 4 MB, and don't force such a copy before every delivery receipt. Commits are synced to the log as before. Receiving a large log spends about 40% less time in commits.

- [#1644](https://github.com/dao-xyz/peerbit/pull/1644) [`c4aec88`](https://github.com/dao-xyz/peerbit/commit/c4aec88f7f59e94540b001efcab45d1f46aca527) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep Node SQLite's advertised FULL durability settings across opens and reject durability barriers after a failed initialization. Prevent queued recovery from discarding pending changes after an uncertain Node or OPFS journal append.

- [#1582](https://github.com/dao-xyz/peerbit/pull/1582) [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Index child rows by parent on open so full point reads, replacements and deletes do not scan child tables before the first query. Existing databases build missing indexes on first open.

- [#1651](https://github.com/dao-xyz/peerbit/pull/1651) [`7fdd363`](https://github.com/dao-xyz/peerbit/commit/7fdd36356d42957b60d1d1a27d4fa31cfe559b1e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Wait for outstanding SQLite child reads after a sibling fails so later operations and durability barriers cannot overtake them on the same connection.

- [#1613](https://github.com/dao-xyz/peerbit/pull/1613) [`1121f51`](https://github.com/dao-xyz/peerbit/commit/1121f51c8310995e14fd5502cd3d9b845f2823b3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Read rows through a decoder compiled once per table, which makes opening a large log about a third faster. This also fixes values that were stored correctly but read back wrong: two inlined fields of the same class, and optional objects, polymorphic objects, 64-bit integers and bytes inside array elements. An optional inlined object that contains another inlined object can now be stored.

- [#1611](https://github.com/dao-xyz/peerbit/pull/1611) [`bbe75c6`](https://github.com/dao-xyz/peerbit/commit/bbe75c63fc0dde267b223e153d93b9b755a2805e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Create one index per query shape instead of up to six column orders of it. SQLite writes every index with every row: writing 6,000 file versions through shared-fs takes 10.0 → 7.8 s, and the database shrinks from 34.9 to 26.2 MB. Queries also no longer hash their shape or time their indexes. Databases that already have the extra indexes keep them.

- [#1633](https://github.com/dao-xyz/peerbit/pull/1633) [`497a414`](https://github.com/dao-xyz/peerbit/commit/497a414ac79b2cc71b0e0b2203aa64bdb3d8e20e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reject the Node SQLite durability barrier while a transaction is still open, so a failed rollback cannot cause uncommitted writes in another scope to be confirmed as durable.

- [#1582](https://github.com/dao-xyz/peerbit/pull/1582) [`a0e54b8`](https://github.com/dao-xyz/peerbit/commit/a0e54b85451fcd7a063f1f7153e106a430326a74) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Write large scalar vectors in bounded SQLite statements without exceeding the parameter limit. Reuse prepared statements across vector lengths while preserving element order and the enclosing write's rollback behavior.

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555)]:
  - @peerbit/indexer-interface@4.0.0

## 3.0.26

### Patch Changes

- [#1555](https://github.com/dao-xyz/peerbit/pull/1555) [`08adbc1`](https://github.com/dao-xyz/peerbit/commit/08adbc1bb97d5736d6e879c2ed7eb89fde26a080) Thanks [@peerbit-org](https://github.com/peerbit-org)! - SQLite iterators no longer page with OFFSET. Short reads stay cheap: a search over one root table, without a child table or an Or of two or three terms in its query (and, when sorted, over rows without a child table), reads its first page with one statement and one extra row (which tells whether more remain), and in primary-key order the next pages continue after the last key returned, while nothing is written or marked, for up to 2,048 rows. Every other read lists the keys of the matching rows once, in the search's order with the primary key as the tiebreak, and reads each page's rows by key. After rows change between two calls, each call re-checks only the changed rows (an iterator that was reading by pages first lists the keys of all matching rows once), instead of reading every earlier row again on each page. Each call (`next`, `pending`, `all`) runs in one database admission, so a delete that was queued before the next page can no longer make that page skip a live row. Also:
  - `done()` is true right after the call that returns the last row, without one more empty call, and it is `false` rather than `undefined` after a first `pending()`;
  - `next(Infinity)` works on a fresh iterator (it threw "datatype mismatch");
  - a search over several root tables (a polymorphic schema), a sorted `all()` included, is ordered across the tables by its sort and then by key, and a key present in more than one of them is returned once;
  - `markYielded` matches a row by its key as stored: a mark of an integer key takes its row whether the key is given as a number or as a bigint, and so does a mark of a string with a lone surrogate (stored with U+FFFD), and a mark that arrives while a call runs takes its row out of that call's result;
  - on Node 22, a string with a lone surrogate (an unpaired UTF-16 code unit) is now stored with U+FFFD in its place, as on Node 24 and in the browser. better-sqlite3 stored the surrogate's own three bytes on Node 22, which read back as three U+FFFD, so an iterator could not find such a row again by its key. A row stored that way by an earlier release is no longer found by the original string, as on Node 24. Iterators that list keys do not return it either, and pages in primary-key order return it but then skip any key that sorts between its stored bytes and the three U+FFFD it reads back as, such as the same string with one U+FFFD.

  The rest of the mutable iterator contract is unchanged: rows inserted or moved behind the cursor come at the front of the next call, an exhausted iterator sees later writes, `pending()` counts the rows still to come, and `close()` with a call in flight behaves as before.

  A key list costs memory and time per open iterator: each iterator that lists keys holds its own list until it is done, closed or expires, and on Node the listing runs synchronously in better-sqlite3, so it holds the event loop meanwhile. After one write, 20 open iterators over 100,000 rows with 46-character keys held 7.3 MB each (147 MB in all, against 0.5 MB before this release), and listing their keys took about 23 ms each. A budget per database that drops idle key lists is planned.

## 3.0.25

### Patch Changes

- [#1552](https://github.com/dao-xyz/peerbit/pull/1552) [`20c3a4d`](https://github.com/dao-xyz/peerbit/commit/20c3a4d4a626534251e8d248442b797e4a631a2f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add an internal change journal to the SQLite index, for the paged iterators that will re-check only the rows changed between two calls. While a reader is registered, it records the root table and primary key of every committed put, putBatch chunk, ordered write session row and delete, and drops the keys of writes that roll back. Readers are told to rebase when they fall behind its bounded window or when the index stops and starts. No behaviour change: nothing registers a reader yet, so nothing is recorded, and query results, counts and write paths are unchanged.

- [#1546](https://github.com/dao-xyz/peerbit/pull/1546) [`48b0bf1`](https://github.com/dao-xyz/peerbit/commit/48b0bf11d426d99c507fd928c780d173dca8a02a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add internal statement builders that read a search in its order key (the sort terms, then the primary key) without OFFSET: a head page, its continuation after a cursor, a key list, a re-check of listed keys, and rows by key. Nothing uses them yet, so the SQL the index runs and the results it returns are unchanged.

## 3.0.24

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/time@3.0.2

## 3.0.23

### Patch Changes

- [#1497](https://github.com/dao-xyz/peerbit/pull/1497) [`27cdf2f`](https://github.com/dao-xyz/peerbit/commit/27cdf2f61d1e1ac8d5c501f293237a2a7fb0dba0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Commit an index value and its nested rows in one SQLite transaction. A failed insert or replacement rolls back completely, so a replacement leaves the previous value intact, and the rollback waits for nested writes that have already started. A value and its nested rows now share one durable commit instead of one commit per nested write; the configured durability mode is unchanged.

  The crash-safe durability barrier now runs after the writes already queued on the connection. Its checkpoint fails inside an open write transaction, which every put now holds while it writes its nested rows.

- [#1524](https://github.com/dao-xyz/peerbit/pull/1524) [`f902c41`](https://github.com/dao-xyz/peerbit/commit/f902c41b9402428daa4089c3f0a0d113fde92eaa) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Implement bounded key-only inventory pages through the existing `scanKeyPrimitives` capability. Scans invalidate on admitted writes or lifecycle changes and release cursor resources on completion, cancellation, or failure. SQLite uses primary-key seeks; Rust visits native keys directly without decoding documents or retaining a whole-inventory key set. SQLite multi-root schemas and non-authoritative Rust backbone mirrors remain unsupported. This is an inventory primitive, not a replication-completeness or durability guarantee.

- [#1520](https://github.com/dao-xyz/peerbit/pull/1520) [`3e54d21`](https://github.com/dao-xyz/peerbit/commit/3e54d211601c402724064f13417a26423d450f14) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep the ORDER BY when a query skips an OR arm, or a root table of a polymorphic schema, that lacks a queried field. A skipped arm could drop the ORDER BY (always with one root table), so `all()` and every `next()` page came back unsorted, and paged reads lost their default id order. The ORDER BY now uses the sort column of the first SELECT that remains in the query. Queries that skip no arm build the same SQL as before, and missing-field errors are unchanged.

  This does not fix ordering between rows of different root tables: when the selected fields include the sort key, the ORDER BY binds to the first participating table's column and the other tables' rows sort as NULL, as they already did in queries that skip no arm. The id is always selected, so this also applies to the default id order of paged reads.

- [#1545](https://github.com/dao-xyz/peerbit/pull/1545) [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add the `repository` field to `package.json`, so npm trusted publishing and provenance can match the published package to the dao-xyz/peerbit repository.

- [#1490](https://github.com/dao-xyz/peerbit/pull/1490) [`a919a34`](https://github.com/dao-xyz/peerbit/commit/a919a341fa35479958d60c7db99be94d34d6cd8b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Resolve terminal fields against their declaring schema variant, excluding unrelated flattened child fields, and bind explicit nested inline-field queries to their physical table. Preserve missing-field validation.

- [#1537](https://github.com/dao-xyz/peerbit/pull/1537) [`b0bc133`](https://github.com/dao-xyz/peerbit/commit/b0bc1338ff80315f9ebab506420dc2c2feb12bf9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Create no planner indexes for a query that matches the primary key by equality. The primary key already reaches the row, so such indexes only added storage and write cost: a delete of one named version (`DocumentIndex.delIfHead`) created two composite indexes on the document table.

- [#1488](https://github.com/dao-xyz/peerbit/pull/1488) [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reset browser and worker SQLite statements after failed reads or writes so cached statements remain reusable and their prior execution errors do not prevent database shutdown. Preserve the original execution error and report distinct reset failures.

- [#1488](https://github.com/dao-xyz/peerbit/pull/1488) [`d55509a`](https://github.com/dao-xyz/peerbit/commit/d55509aeb2db9d9f848fcc48a871d6de63284432) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep explicitly closed iterators terminal while a page or pending count is in flight. Discard late results and stop further page reads at cooperative await boundaries; already-admitted database work still settles under its existing barrier. Preserve normal iteration, query errors on open iterators, and existing pagination semantics.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/indexer-interface@3.1.2

## 3.0.22

### Patch Changes

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/indexer-interface@3.1.1

## 3.0.21

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0

## 3.0.20

### Patch Changes

- [#1393](https://github.com/dao-xyz/peerbit/pull/1393) [`7e50719`](https://github.com/dao-xyz/peerbit/commit/7e50719f87b39ca10bb6fc6e66f1f0e68ff52c5e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prevent admitted scope and index initialization from racing SQLite shutdown by sealing lifecycle admission, binding nested work to ancestor startup, and draining registered startup before closing the database.

  Work submitted after shutdown begins now rejects with `NotStartedError`. A `drop()` that conflicts with an already-running `stop()` rejects the same way because the native adapter cannot delete its database after the stop closes the handle.

## 3.0.19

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

## 3.0.18

### Patch Changes

- [#1340](https://github.com/dao-xyz/peerbit/pull/1340) [`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add bounded ordered index write sessions with successful-prefix and cross-scope isolation guarantees.

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12

## 3.0.17

### Patch Changes

- [#1332](https://github.com/dao-xyz/peerbit/pull/1332) [`b53f77c`](https://github.com/dao-xyz/peerbit/commit/b53f77cca577b17d19f3e67cc1610c7fa6c69a9f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add bounded transactional `putBatch` writes shared safely across SQLite scopes.

## 3.0.16

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11

## 3.0.15

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/indexer-interface@3.0.10

## 3.0.14

### Patch Changes

- [#1190](https://github.com/dao-xyz/peerbit/pull/1190) [`be89e5f`](https://github.com/dao-xyz/peerbit/commit/be89e5f0b00d19b5ac495aec7fc3442273110b0e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep the public SQLite browser module and prebuilt worker out of Vite's development transforms while preserving strict CSP and Trusted Types compatibility.

## 3.0.13

### Patch Changes

- [#1188](https://github.com/dao-xyz/peerbit/pull/1188) [`4f1d192`](https://github.com/dao-xyz/peerbit/commit/4f1d1924c37d2f2a179576df1af24c606d06f176) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Load SQLite's initialization module as a published browser asset so Vite
  consumers no longer resolve the unused and unpublished `sqlite3-worker1.js`
  asset from the upstream worker-promiser side effect.

## 3.0.12

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/indexer-interface@3.0.9

## 3.0.11

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/indexer-interface@3.0.8

## 3.0.10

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
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1

## 3.0.9

### Patch Changes

- [#957](https://github.com/dao-xyz/peerbit/pull/957) [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep paginated sorted iterators complete and duplicate-free when indexed rows are inserted, updated, or deleted between pages.

  After observing a mutation, an iterator keeps the ids it has already yielded and rescans the current result set. This costs O(N) query work per subsequent page and O(yielded ids) memory; consuming a large changing result set in many small pages can therefore approach O(N²) work.

  Allow live-query layers to mark externally delivered ids as yielded so mutable index iterators do not count or emit the same update twice.

- Updated dependencies [[`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/indexer-interface@3.0.6

## 3.0.8

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2
  - @peerbit/indexer-interface@3.0.5

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.6...indexer-sqlite3-v3.0.7) (2026-05-26)

### Bug Fixes

- **indexer-sqlite3:** prevent crashes during and after shutdown ([00a3185](https://github.com/dao-xyz/peerbit/commit/00a318585e7ec5441859c874f55e46f6b2d2d959))
- **indexer-sqlite3:** prevent crashes during and after shutdown ([94e8ff9](https://github.com/dao-xyz/peerbit/commit/94e8ff9aa189cac3e80afd1a06a3d3d5bab89705))
- **indexer-sqlite3:** return dead iterators when closed ([90d9015](https://github.com/dao-xyz/peerbit/commit/90d9015df6435e755de1b5770889a610108e34c6))
- **indexer:** distinguish closing from closed APIs ([c59300f](https://github.com/dao-xyz/peerbit/commit/c59300f3e47c5c390ff63b14d1a4d8edbba1bf68))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.4
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.4

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.5...indexer-sqlite3-v3.0.6) (2026-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/crypto bumped to 3.1.1
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.3

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.4...indexer-sqlite3-v3.0.5) (2026-03-27)

### Bug Fixes

- anchor aegir root lookup to config path ([708a7bc](https://github.com/dao-xyz/peerbit/commit/708a7bc9ba5c2d3ce3830ce1c52382bb5f3a9239))
- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))
- support file and directory git roots in aegir ([20b8404](https://github.com/dao-xyz/peerbit/commit/20b84044710a92633d14df4c2e6bb13b1a11a7f8))
- support git worktrees in aegir configs ([6e184da](https://github.com/dao-xyz/peerbit/commit/6e184da2528df6bbf216fc688176ea91a47c761a))

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.3...indexer-sqlite3-v3.0.4) (2026-03-18)

### Bug Fixes

- **indexer-sqlite3:** coerce structural query instances ([47409ee](https://github.com/dao-xyz/peerbit/commit/47409eed03aa560b4b8e448d0d638822d78d5afc))

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.2...indexer-sqlite3-v3.0.3) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/crypto bumped to 3.1.0
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.2

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.1...indexer-sqlite3-v3.0.2) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/crypto bumped to 3.0.1
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.1

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v3.0.0...indexer-sqlite3-v3.0.1) (2026-03-15)

### Refactors

- **indexer-sqlite3:** rename SQLiteIndex class ([dac5207](https://github.com/dao-xyz/peerbit/commit/dac520749b2057635debc81266d86132960585d1))
- **indexer-sqlite3:** rename SQLiteIndex class ([b0e963a](https://github.com/dao-xyz/peerbit/commit/b0e963ab907f043c818977cd636d6ad15fd39a49))

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.1.2...indexer-sqlite3-v3.0.0) (2026-03-04)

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
  - devDependencies
    - @peerbit/indexer-tests bumped to 3.0.0

## [2.1.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.1.1...indexer-sqlite3-v2.1.2) (2026-01-23)

### Bug Fixes

- **indexer-sqlite3:** map fixedArray(u8) parent ids as BLOB ([91f84d0](https://github.com/dao-xyz/peerbit/commit/91f84d093594f8c092d0b5e74c4c8c578e504867))
- **indexer-sqlite3:** map fixedArray(u8) parent ids as BLOB ([227fffe](https://github.com/dao-xyz/peerbit/commit/227fffe5e8c5afe669ffcd42c732ede8b2b9168a))

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.1.0...indexer-sqlite3-v2.1.1) (2026-01-22)

### Bug Fixes

- **indexer-sqlite3:** correct child FK generation ([369b236](https://github.com/dao-xyz/peerbit/commit/369b236630c8e15da88f2ee7e4f64ed385c39ed2))
- **indexer-sqlite3:** correct child FK generation ([e2f14de](https://github.com/dao-xyz/peerbit/commit/e2f14dec400b5aa693a1d2caa65e0f0902d5c459))

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.0.2...indexer-sqlite3-v2.1.0) (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

## [2.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.0.1...indexer-sqlite3-v2.0.2) (2026-01-02)

### Bug Fixes

- **indexer-sqlite3:** support nested POJOs; reject ambiguous polymorphism ([530bc4d](https://github.com/dao-xyz/peerbit/commit/530bc4d22711b08d174a726de4059bcd41d61236))

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v2.0.0...indexer-sqlite3-v2.0.1) (2025-12-30)

### Bug Fixes

- force libsodium 0.7.15 tmp ([663c997](https://github.com/dao-xyz/peerbit/commit/663c997100237cebcfc28bd782cd4057ab22e8d6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.1.1
    - @peerbit/crypto bumped to 2.4.1
  - devDependencies
    - @peerbit/indexer-tests bumped to 2.0.1

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.3.2...indexer-sqlite3-v2.0.0) (2025-12-23)

### ⚠ BREAKING CHANGES

- force variant on classes to prevent undefined behaviour when classnames get minified

### Features

- force variant on classes to prevent undefined behaviour when classnames get minified ([cba3a28](https://github.com/dao-xyz/peerbit/commit/cba3a281ecca2f6be0eec4c76f562659ddb8cd45))

### Bug Fixes

- refactor sqlite3 module loading to prevent concurrent initializations ([6605c73](https://github.com/dao-xyz/peerbit/commit/6605c73a486768f920fbb54fbf8e80a539d2e4cf))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped to 2.0.0

## [1.3.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.3.1...indexer-sqlite3-v1.3.2) (2025-12-19)

### Bug Fixes

- make sure sqlite3 is initialized from /peerbit/sqlite/ ([a230c4a](https://github.com/dao-xyz/peerbit/commit/a230c4a6d5389c358b8abd1edef82ca490fa22a1))

## [1.3.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.3.0...indexer-sqlite3-v1.3.1) (2025-12-18)

### Bug Fixes

- update sqlite ([bdbcc4c](https://github.com/dao-xyz/peerbit/commit/bdbcc4c6cffca19122f7a2c2d9618d2e8a872ec2))

## [1.3.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.30...indexer-sqlite3-v1.3.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))
- unify asset bundling into dist/assets for asset generating packages ([5d6612c](https://github.com/dao-xyz/peerbit/commit/5d6612c726f5eebbf5e05cc082a1fca16831e9e2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.1.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/time bumped to 2.3.0
  - devDependencies
    - @peerbit/indexer-tests bumped to 1.2.0
    - @peerbit/build-assets bumped to 1.1.0

## [1.2.30](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.29...indexer-sqlite3-v1.2.30) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.0.14
    - @peerbit/crypto bumped to 2.3.13
  - devDependencies
    - @peerbit/indexer-tests bumped to 1.1.20

## [1.2.29](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.28...indexer-sqlite3-v1.2.29) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- clearup vfs pool on drop ([e5a07a4](https://github.com/dao-xyz/peerbit/commit/e5a07a403330656ab1210b460dbf04596eff5257))
- handle missing deps ([1249ff6](https://github.com/dao-xyz/peerbit/commit/1249ff601602d274c3c4bd81ed811667288d3985))
- rever preserveDbFile flag ([4dac27a](https://github.com/dao-xyz/peerbit/commit/4dac27ad0d31fba0b31a0f53d734ad1d38ad5e3b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped to 2.0.13
    - @peerbit/crypto bumped to 2.3.12
  - devDependencies
    - @peerbit/indexer-tests bumped to 1.1.19
    - @peerbit/build-assets bumped to 1.0.0

## [1.2.28](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.27...indexer-sqlite3-v1.2.28) (2025-09-25)

### Bug Fixes

- update better-sqlite3 ([fe122f7](https://github.com/dao-xyz/peerbit/commit/fe122f7026d41cb9f6cd0208c772cdd0d4a729c1))

## [1.2.27](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.26...indexer-sqlite3-v1.2.27) (2025-08-26)

### Bug Fixes

- correctly handle put/del race condition with nested documents and arrays ([90b1269](https://github.com/dao-xyz/peerbit/commit/90b12699a0ae6d5bf7b7258b2f0758e693cdc831))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.17 to ^1.1.18

## [1.2.26](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.25...indexer-sqlite3-v1.2.26) (2025-08-19)

### Bug Fixes

- support deeply nested inlining ([5e3fbc8](https://github.com/dao-xyz/peerbit/commit/5e3fbc8881346a1a0bdf23d258aab2c596d9aacd))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.16 to ^1.1.17

## [1.2.25](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.24...indexer-sqlite3-v1.2.25) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.11 to ^2.0.12
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.15 to ^1.1.16

## [1.2.24](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.23...indexer-sqlite3-v1.2.24) (2025-08-19)

### Bug Fixes

- add fully qualified name on get primary key to prevent ambigious situations where nested documents have the same primery key ([1beb9da](https://github.com/dao-xyz/peerbit/commit/1beb9dac5d0f0b52affa4839fba206a0727e26bf))
- add primary table identifiers for count and get to prevent ambigious statements ([7c84377](https://github.com/dao-xyz/peerbit/commit/7c843775e5dca82e27e787ed065a82dcf6fb4bbb))

## [1.2.23](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.22...indexer-sqlite3-v1.2.23) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.10 to ^2.0.11
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.14 to ^1.1.15

## [1.2.22](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.21...indexer-sqlite3-v1.2.22) (2025-06-17)

### Bug Fixes

- bump sqlite3 ([07e54b4](https://github.com/dao-xyz/peerbit/commit/07e54b4bad4fd4eb5125cc31385f4ec278741369))

## [1.2.21](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.20...indexer-sqlite3-v1.2.21) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.9 to ^2.0.10
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.13 to ^1.1.14

## [1.2.20](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.19...indexer-sqlite3-v1.2.20) (2025-06-04)

### Bug Fixes

- bump sqlite3 ([29724c7](https://github.com/dao-xyz/peerbit/commit/29724c73602ec1dfe0fab251d46be4673dcbe952))

## [1.2.19](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.18...indexer-sqlite3-v1.2.19) (2025-04-28)

### Bug Fixes

- bump sqlite3 ([9c181d3](https://github.com/dao-xyz/peerbit/commit/9c181d39404c7fee71c1fc4719bf2d838cd12df6))

## [1.2.18](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.17...indexer-sqlite3-v1.2.18) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.8 to ^2.0.9
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.12 to ^1.1.13

## [1.2.17](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.16...indexer-sqlite3-v1.2.17) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.7 to ^2.0.8
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.11 to ^1.1.12

## [1.2.16](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.15...indexer-sqlite3-v1.2.16) (2025-03-29)

### Bug Fixes

- ensure open is not called on db unecessarely ([87d8ff6](https://github.com/dao-xyz/peerbit/commit/87d8ff6355f8fae9f8be268fd4db4dd81d49a1a2))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.10 to ^1.1.11

## [1.2.15](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.14...indexer-sqlite3-v1.2.15) (2025-03-21)

### Bug Fixes

- update better-sqlite3 ([a2796fd](https://github.com/dao-xyz/peerbit/commit/a2796fd586e6060785984b6528787b0fc2907af7))

## [1.2.14](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.13...indexer-sqlite3-v1.2.14) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.6 to ^2.0.7
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.9 to ^1.1.10

## [1.2.13](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.12...indexer-sqlite3-v1.2.13) (2025-03-10)

### Bug Fixes

- bump sqlite ([b4531d8](https://github.com/dao-xyz/peerbit/commit/b4531d8fa85a3abea5da87af45bd4d2a13395168))

## [1.2.12](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.11...indexer-sqlite3-v1.2.12) (2025-03-10)

### Bug Fixes

- distinct on id when counting ([5b27470](https://github.com/dao-xyz/peerbit/commit/5b2747053609c524c788fef7331f05ca50889af9))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.8 to ^1.1.9

## [1.2.11](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.10...indexer-sqlite3-v1.2.11) (2025-03-07)

### Documentation

- add comment ([d4aee05](https://github.com/dao-xyz/peerbit/commit/d4aee05960dddfa8c143022e817bfd2ec3c980dd))

## [1.2.10](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.9...indexer-sqlite3-v1.2.10) (2025-02-27)

### Bug Fixes

- make opfs pool to be installed on a unique place to the directory ([b731f3d](https://github.com/dao-xyz/peerbit/commit/b731f3d7bf4e605053ffa3422190f98902badb5d))

## [1.2.9](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.8...indexer-sqlite3-v1.2.9) (2025-02-27)

### Bug Fixes

- handle race-condition where multiple invocations to queryplanner yields index creation ([61693b7](https://github.com/dao-xyz/peerbit/commit/61693b796a1bf56eeac9e476c43757096b1b2006))

## [1.2.8](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.7...indexer-sqlite3-v1.2.8) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.5 to ^2.0.6
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.7 to ^1.1.8

## [1.2.7](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.6...indexer-sqlite3-v1.2.7) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.4 to ^2.0.5
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.6 to ^1.1.7

## [1.2.6](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.5...indexer-sqlite3-v1.2.6) (2025-02-06)

### Bug Fixes

- update sqlite ([b241f57](https://github.com/dao-xyz/peerbit/commit/b241f572f4b4bbf55ad83efcbbb8da1dbb96281a))

## [1.2.5](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.4...indexer-sqlite3-v1.2.5) (2025-01-28)

### Bug Fixes

- prevent kept count to become negative in case of concurrent database mutation ([de947ae](https://github.com/dao-xyz/peerbit/commit/de947ae774f2062afafcfae98a8c43d8be48c152))

## [1.2.4](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.3...indexer-sqlite3-v1.2.4) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.3 to ^2.0.4
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.5 to ^1.1.6

## [1.2.3](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.2...indexer-sqlite3-v1.2.3) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.2 to ^2.0.3
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.4 to ^1.1.5

## [1.2.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.1...indexer-sqlite3-v1.2.2) (2025-01-12)

### Bug Fixes

- handle many or conditions ([4395991](https://github.com/dao-xyz/peerbit/commit/439599115aa3553f94d9190be7a677ffd84bace6))

## [1.2.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.2.0...indexer-sqlite3-v1.2.1) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.1 to ^2.0.2
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.3 to ^1.1.4

## [1.2.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.1.4...indexer-sqlite3-v1.2.0) (2024-12-28)

### Features

- query planner ([04264c6](https://github.com/dao-xyz/peerbit/commit/04264c66ef120ee0a3fd1d295411018163248fa8))

### Bug Fixes

- Merge branch 'master' into rateless ([01d5af7](https://github.com/dao-xyz/peerbit/commit/01d5af70d493c782a21e80733ec34007d33f843a))

## [1.1.4](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.1.3...indexer-sqlite3-v1.1.4) (2024-11-08)

### Bug Fixes

- revert i64 -&gt; u64 shifting changes ([4d7d8ba](https://github.com/dao-xyz/peerbit/commit/4d7d8ba0a90e147ed1c8bffbf55219db521dc853))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^2.0.0 to ^2.0.1
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.2 to ^1.1.3

## [1.1.3](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.1.2...indexer-sqlite3-v1.1.3) (2024-11-07)

### Bug Fixes

- apply default sorting to make iterators stable ([d6b4d16](https://github.com/dao-xyz/peerbit/commit/d6b4d1642ff30b0e40065397349f0f7bd0600aa5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.1 to ^2.0.0
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.1 to ^1.1.2

## [1.1.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.1.1...indexer-sqlite3-v1.1.2) (2024-10-28)

### Bug Fixes

- update sqlite ([9aa0186](https://github.com/dao-xyz/peerbit/commit/9aa018610e2c9d49680173a7be430d7e4e2a03d2))

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.1.0...indexer-sqlite3-v1.1.1) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.1.0 to ^1.1.1
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.1.0 to ^1.1.1

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.7...indexer-sqlite3-v1.1.0) (2024-10-11)

### Features

- skip calculating iterator sizes on next calls ([a87469d](https://github.com/dao-xyz/peerbit/commit/a87469d4cadb8b8ec988e609ea39f97e40033c4e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.3 to ^1.1.0
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.0.4 to ^1.1.0

## [1.0.7](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.6...indexer-sqlite3-v1.0.7) (2024-09-26)

### Bug Fixes

- update sqlite3 dependency version ([88f45c3](https://github.com/dao-xyz/peerbit/commit/88f45c3da090ad6ed05b43479e4695fc6b6c8e3c))

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.5...indexer-sqlite3-v1.0.6) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.2 to ^1.0.3
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.0.3 to ^1.0.4

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.4...indexer-sqlite3-v1.0.5) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.1 to ^1.0.2
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.0.2 to ^1.0.3

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.3...indexer-sqlite3-v1.0.4) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^1.0.0 to ^1.0.1
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.0.1 to ^1.0.2

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.2...indexer-sqlite3-v1.0.3) (2024-08-11)

### Bug Fixes

- support polymorphism at root level ([99834e5](https://github.com/dao-xyz/peerbit/commit/99834e501009cb22455bba663f6d42b9a28b018e))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/indexer-tests bumped from ^1.0.0 to ^1.0.1

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.1...indexer-sqlite3-v1.0.2) (2024-07-21)

### Documentation

- add sqlite3 topic ([1e96df1](https://github.com/dao-xyz/peerbit/commit/1e96df1b11a84a0a98050eeabc5b17960caa0286))
- rm comment ([f29c5ec](https://github.com/dao-xyz/peerbit/commit/f29c5ecef13c8e993f2e487e32af0d4d433c5a2d))

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/indexer-sqlite3-v1.0.0...indexer-sqlite3-v1.0.1) (2024-07-21)

### Bug Fixes

- make statement unique in worker ([2480ea7](https://github.com/dao-xyz/peerbit/commit/2480ea7a12061c650a0bf19a4469e1a5528e5e1e))

## 1.0.0 (2024-07-20)

### ⚠ BREAKING CHANGES

- add indexer implementations

### Features

- add indexer implementations ([b53c08a](https://github.com/dao-xyz/peerbit/commit/b53c08a01bcf24cf1832619b469b0f9f564f669d))

### Bug Fixes

- allow to provide a custom indexer ([ba924c5](https://github.com/dao-xyz/peerbit/commit/ba924c5317a32c7a85ace963a92ba3c1965d52f9))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- handle fixed size uint8arrays correctly ([1f263d0](https://github.com/dao-xyz/peerbit/commit/1f263d0a3fae50bb9d7f9d3f9fc28c9904b7b0ad))
- increase iterator timeout ([cffbe25](https://github.com/dao-xyz/peerbit/commit/cffbe25b55639555f7ab94832bbccf09f6bf54d4))
- make dir before copy ([a26a57e](https://github.com/dao-xyz/peerbit/commit/a26a57e47e9452deebe260da77abe96db12950c6))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- remove try catch and logging from table creation ([47bed56](https://github.com/dao-xyz/peerbit/commit/47bed56e835bb02ff6e97fd4a118846013536742))
- support reserved column names ([3eb6132](https://github.com/dao-xyz/peerbit/commit/3eb6132322be55c0dd00a29a4a5b2115df3a2b00))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/indexer-interface bumped from ^0.0.1 to ^1.0.0
  - devDependencies
    - @peerbit/indexer-tests bumped from ^0.0.1 to ^1.0.0
