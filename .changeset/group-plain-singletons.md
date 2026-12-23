---
"@peerbit/shared-log": patch
---

Group initial plain transfers of small independent persisted writes when both peers opt in and the receiver advertises standalone grouping. Keep one application callback and a separate durability result per write.
