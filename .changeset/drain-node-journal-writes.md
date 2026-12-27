---
"@peerbit/native-backbone": patch
---

Serialize manual Node write-buffer flushes with journal writes so a failed append cannot be acknowledged. Wait for all WAL syncs and closes to settle before reporting a failure.
