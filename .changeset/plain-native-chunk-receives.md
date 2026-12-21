---
"@peerbit/log": patch
"@peerbit/shared-log": patch
"@peerbit/document": minor
---

Add a receiver-local `batchIndependentPuts` option for Documents in auto mode with persistent native storage. Distinct signed PUT roots in plain exchange frames can share durable writes. Enable it only when authorization and projection do not need to observe earlier entries in the same frame and a grouped change event is acceptable. The default remains off.
