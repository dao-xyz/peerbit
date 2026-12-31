---
"@peerbit/native-backbone": patch
---

Add opt-in packed checkpoints for the native Rust projection journal so rotations retain signed blocks without rewriting them. Existing inline projections remain unchanged until explicit conversion.
