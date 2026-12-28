---
"@peerbit/indexer-sqlite3": patch
"@peerbit/native-backbone": patch
---

Keep Node SQLite's advertised FULL durability settings across opens and reject durability barriers after a failed initialization. Prevent queued recovery from discarding pending changes after an uncertain Node or OPFS journal append.
