---
"@peerbit/shared-log": patch
---

Group compatible persisted receipt queries for concurrent single-entry writes to one peer at the default deadline. Each write still requires its own confirmed hash, current session and fresh leader validation.
