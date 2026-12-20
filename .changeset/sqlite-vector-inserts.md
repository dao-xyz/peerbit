---
"@peerbit/indexer-sqlite3": patch
---

Write large scalar vectors in bounded SQLite statements without exceeding the parameter limit. Reuse prepared statements across vector lengths while preserving element order and the enclosing write's rollback behavior.
