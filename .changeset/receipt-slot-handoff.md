---
"@peerbit/shared-log": patch
---

Let a persisted receipt briefly wait for an occupied inventory slot instead of silently missing the sender's first request during concurrent writes.
