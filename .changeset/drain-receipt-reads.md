---
"@peerbit/shared-log": patch
---

Wait for outstanding storage reads when a persisted receipt check fails, so later mutations and shutdown cannot overtake the failed check.
