---
"@peerbit/shared-log": patch
---

Reduce redundant join repairs on large backlogs by using spare final inventory capacity when the peer confirmed every initial page. Missing or unconfirmed entries still follow the original retry schedule.
