---
"@peerbit/shared-log": patch
"@peerbit/log": patch
"@peerbit/document": patch
---

Coalesce small standalone persisted appends to raw peers that opt into independent PUT grouping. Check signed roots on the receiver, isolate admission decisions and keep confirmations and repairs per hash. Avoid redundant subscriber discovery for native persisted appends when a complete zero-maturity replica plan is available.
