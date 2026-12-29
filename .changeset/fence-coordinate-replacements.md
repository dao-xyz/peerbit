---
"@peerbit/native-backbone": patch
---

Reject conflicting appends during Node coordinate file replacement or removal so later journal writes cannot sync a detached file handle.
