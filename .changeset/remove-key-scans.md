---
"@peerbit/indexer-cache": minor
"@peerbit/indexer-interface": major
"@peerbit/indexer-rust": major
"@peerbit/indexer-simple": major
"@peerbit/indexer-sqlite3": major
---

Remove `scanKeyPrimitives`, an inventory of all keys that every write had to invalidate. The synchronizers that used it are gone.
