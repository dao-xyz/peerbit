---
"@peerbit/indexer-sqlite3": patch
---

Read rows through a decoder compiled once per table, which makes opening a large log about a third faster. This also fixes values that were stored correctly but read back wrong: two inlined fields of the same class, and optional objects, polymorphic objects, 64-bit integers and bytes inside array elements. An optional inlined object that contains another inlined object can now be stored.
