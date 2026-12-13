---
"@peerbit/document": patch
"@peerbit/log": patch
---

Keep log counts and heads consistent when a single index write fails and its outcome can be verified. Preserve the committed hash for a one-item batch. Check the indexed head before returning a cached document so a rejected update cannot replace the last readable value.
