---
"@peerbit/native-backbone": patch
---

Overlap file and directory syncs on repeated Node journal appends after the first ordered sync on the same handle. Each barrier still waits for both operations, including directory close.
