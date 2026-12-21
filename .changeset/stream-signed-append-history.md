---
"@peerbit/shared-log": patch
---

Stream large appendMany histories in bounded batches to current leaders. Avoid redundant parent fetches while a batch is arriving and keep only current head coordinates during overlapping receives.
