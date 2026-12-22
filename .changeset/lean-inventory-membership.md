---
"@peerbit/log": patch
"@peerbit/shared-log": patch
---

Reduce receiver work for join repair and reconnect inventory by checking pending or indexed hash membership without loading full entry and replication metadata.
