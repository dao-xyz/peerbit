---
"@peerbit/shared-log": patch
---

Keep a replicator's ranges when it restarts with the same role. Every restart used to pick a new range, so the log and each of its peers examined every entry several times, and a partial replicator could move data. A peer that connects while the log is still opening also no longer sees the range as mature.
