---
"@peerbit/document": patch
---

Report failed document projections even when a transform or index write rejects without an error value. A denied document no longer masks these failures in a batch.
