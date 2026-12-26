---
"@peerbit/document": major
"@peerbit/indexer-rust": major
"@peerbit/shared-log": patch
---

Remove a document only together with the entry that it shows.

When an entry left the log, because of `trim` or `log.remove`, the document store loaded the entry, took the id from its content and deleted the document with that id. That was wrong in several cases, which are fixed:

- A document disappeared when an old version of it was trimmed or removed, although a newer version was still in the log.
- A document that was deleted and put again disappeared when the old delete was trimmed.
- `del` failed when it made the log drop entries that were too old, because they could not be loaded any more.
- In native mode documents stayed behind when a delete pushed their entries out of the log, and with a change listener also when a batch did.

Now the store deletes the rows that show one of the removed entries, and never loads those entries. The lookups that the old way needed are gone from `DocumentIndex` (`del`, `delMany`, `delManyMaybe` and the ones that find a key or a document by head) and from the Rust index (`getByContextHeadBatch`, `getIdByContextHead`).
