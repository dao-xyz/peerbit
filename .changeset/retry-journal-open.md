---
"@peerbit/native-backbone": patch
---

Let the Node journal store retry a failed open before any write starts. Keep rejecting later appends after an uncertain write or durability failure even when the backend supplied no rejection reason.
