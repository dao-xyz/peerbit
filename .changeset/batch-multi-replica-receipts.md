---
"@peerbit/shared-log": patch
---

Batch compatible default-deadline singleton receipt requests per replica when all candidates fit in one scheduling wave. Each write still requires its own current remote quorum.
