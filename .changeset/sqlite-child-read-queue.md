---
"@peerbit/indexer-sqlite3": patch
---

Wait for outstanding SQLite child reads after a sibling fails so later operations and durability barriers cannot overtake them on the same connection.
