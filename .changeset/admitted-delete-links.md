---
"@peerbit/log": patch
---

Keep recursive deletion within the indexed log. A delayed CUT or stale removal request can no longer delete an ancestor through an entry that has left the log.
