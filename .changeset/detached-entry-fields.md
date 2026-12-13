---
"@peerbit/document": patch
---

Isolate the hash, encoder, signed bytes and decoded fields of materialized
entries used by document callbacks. Retaining a callback entry can no longer
redirect a prepared write or change how the next entry is encoded.
