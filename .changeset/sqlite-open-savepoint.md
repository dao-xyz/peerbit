---
"@peerbit/indexer-sqlite3": patch
---

Reject the Node SQLite durability barrier while a transaction is still open, so a failed rollback cannot cause uncommitted writes in another scope to be confirmed as durable.
