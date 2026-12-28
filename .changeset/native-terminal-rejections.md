---
"@peerbit/program": patch
"@peerbit/shared-log": patch
---

Preserve close and drop failures even when a cleanup promise rejects without a reason. Retrying shutdown no longer flushes unpublished coordinates through an already closed adapter.
