---
"@peerbit/shared-log": patch
---

Reject terminal close and drop attempts while a local append's canAppend or onChange hook is running, before stopping or erasing live storage. Retry after the hook completes.
