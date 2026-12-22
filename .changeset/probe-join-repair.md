---
"@peerbit/shared-log": patch
---

Reduce duplicate join-repair traffic during concurrent writes by checking which entries a peer already holds before retrying with full payloads. Missing or unanswered entries still use the normal repair path.
