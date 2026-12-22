---
"@peerbit/shared-log": patch
---

Recheck entries requeued by overlapping join repairs before resending their payloads. Only a fresh inventory response can retire work, and missing entries still follow the existing retry schedule.
