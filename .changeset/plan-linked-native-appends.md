---
"@peerbit/shared-log": patch
---

Avoid a redundant subscriber lookup when planning small single-parent persisted appends with a complete native replica set. Delivery still requires fresh confirmation for each update.
