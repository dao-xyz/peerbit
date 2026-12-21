---
"@peerbit/shared-log": patch
"@peerbit/log": patch
---

Stream large appendMany histories in bounded batches to current leaders. Avoid redundant parent fetches while a batch is arriving, prefer the active sending author on a missing-parent read, and keep only current head coordinates during overlapping receives.
