---
"@peerbit/shared-log": patch
---

Reduce persisted delivery stalls during concurrent writes. Compatible small batches can share a bounded receipt request without sharing their quorum decisions. Transfer confirmations wake waiting senders sooner while preserving session checks, fallback polling and durable receipt requirements.
