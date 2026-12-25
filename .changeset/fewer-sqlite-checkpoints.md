---
"@peerbit/indexer-sqlite3": patch
---

Let SQLite collect 32 MB of changes in its write-ahead log before it copies them into the database file, instead of 4 MB, and don't force such a copy before every delivery receipt. Commits are synced to the log as before. Receiving a large log spends about 40% less time in commits.
