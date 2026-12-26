---
"@peerbit/document": major
"@peerbit/indexer-cache": minor
"@peerbit/indexer-interface": major
"@peerbit/indexer-rust": major
"@peerbit/indexer-simple": minor
"@peerbit/indexer-sqlite3": major
"@peerbit/indexer-tests": major
---

Look up and write the documents of a received message together, with one query and one transaction. A new device syncs 21,000 entries in 4.3 instead of 5.0 seconds with the default engine.

- When two versions of a document were written without knowing of each other, a device that got both in one message, or at the same time, could show the older one and never corrected that. Changes to one document are now applied one after another, and the newest version wins.
- A document that can not be transformed or stored does not keep the others of a message out of the index.
- Every index has `getMany(ids, options?)`, which reads several rows by id. It replaces `withOrderedWriteSession`, which only the SQLite index had.
- `putBatch` of the SQLite index writes all rows or none. Before, it committed every 64 rows.
- `DocumentIndex.putManyWithContext` returns an outcome for each document. `DocumentIndex.put` is gone, use `putWithContext`.
