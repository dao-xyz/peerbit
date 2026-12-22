---
"@peerbit/native-backbone": patch
"@peerbit/shared-log": patch
---

Allow concurrent strict appends to share their first journal sync on automatically configured Node storage. Each append still waits for a durable cut covering its own records.
