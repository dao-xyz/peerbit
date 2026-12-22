---
"@peerbit/log": patch
"@peerbit/shared-log": patch
---

Allow non-durable inventory probes to confirm entries while unrelated joins and native append coordinate writes are in progress. Overlapping pages and new mutations still invalidate the probe.
