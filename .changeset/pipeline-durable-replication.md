---
"@peerbit/shared-log": patch
"@peerbit/native-backbone": patch
---

Overlap negotiated persisted-entry receipt requests with transfer admission, share durability work across adjacent requests, and avoid a redundant buffered Node journal sync. Older peers and explicit deadlines retain the paced transfer path.
