---
"@peerbit/shared-log": patch
---

Leave room for one in-flight request when pacing persisted receipts. Give pending replication confirmations an extra retry at 100 ms when possible, and keep accepting the original reply if that retry fails. Receipt validation, sustained rates and explicit timeouts are unchanged.
