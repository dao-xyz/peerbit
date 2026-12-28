---
"@peerbit/log": patch
---

Keep deferred index writes on their original idle deadline when a persisted receipt flushes other hashes, even if the receipt write fails.
