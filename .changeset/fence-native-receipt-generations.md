---
"@peerbit/shared-log": patch
"@peerbit/native-backbone": patch
---

Keep persisted receipts tied to the native blocks and coordinates covered by their durability barriers. Serialize reentrant journal flushes and reject queued recovery after failed writes so pending records cannot be silently lost.
