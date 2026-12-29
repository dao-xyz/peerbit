---
"@peerbit/blocks": patch
"@peerbit/shared-log": patch
---

Report failed block-store shutdown and native rollback even when the adapter rejects without a reason. Retry failed shutdown instead of treating it as complete.
