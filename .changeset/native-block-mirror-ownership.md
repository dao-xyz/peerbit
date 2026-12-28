---
"@peerbit/shared-log": patch
---

Preserve the original block bytes when a caller reuses its buffers after a synchronous native columnar write but before the durable mirror finishes.
