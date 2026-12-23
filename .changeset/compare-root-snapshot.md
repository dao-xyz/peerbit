---
"@peerbit/log": patch
---

Reduce CPU spent rechecking independent root entries after admission callbacks while still comparing the entire stored entry against its snapshot.
