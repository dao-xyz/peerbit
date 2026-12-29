---
"@peerbit/native-backbone": patch
---

Preserve queued journal bytes when a Node file open fails before writing. Retrying a buffered barrier or close now keeps the original byte order. Reject uncertain retries and discard failed strict journal writes during shutdown.
