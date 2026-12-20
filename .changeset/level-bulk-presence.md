---
"@peerbit/any-store": patch
---

Use LevelDB's native bulk presence check when supported so block stores can check multiple keys without loading their values.
