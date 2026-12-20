---
"@peerbit/indexer-sqlite3": patch
---

Index child rows by parent on open so full point reads, replacements and deletes do not scan child tables before the first query. Existing databases build missing indexes on first open.
