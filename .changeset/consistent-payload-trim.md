---
"@peerbit/log": patch
---

Count plaintext payload bytes consistently on append, ordinary replay and prepared replication when trimming by byte length. Newly indexed entries exclude the five-byte V0 payload wrapper. Existing index rows retain their stored sizes until rebuilt. Encrypted payload sizes are unchanged.
