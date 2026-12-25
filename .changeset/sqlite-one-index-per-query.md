---
"@peerbit/indexer-sqlite3": patch
---

Create one index per query shape instead of up to six column orders of it. SQLite writes every index with every row: writing 6,000 file versions through shared-fs takes 10.0 → 7.8 s, and the database shrinks from 34.9 to 26.2 MB. Queries also no longer hash their shape or time their indexes. Databases that already have the extra indexes keep them.
