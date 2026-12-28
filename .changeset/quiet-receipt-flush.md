---
"@peerbit/log": patch
---

Keep repeated receipt checks from delaying unrelated deferred index writes and avoid copying the entire pending key set on targeted flushes.
