---
"@peerbit/stream": patch
---

Track active outbound queue bytes incrementally so fanout admission no longer scans every peer for every recipient. Recheck node capacity after waiting for a peer, release cancelled or closed writes, and reject payloads that cannot fit even an empty queue at their priority.
