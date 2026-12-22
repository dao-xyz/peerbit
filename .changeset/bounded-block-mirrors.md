---
"@peerbit/shared-log": patch
---

Batch native block writes while the preceding disk sync is busy. Avoid redundant peer discovery during immediate admission of plain and raw entries when the native planner proves complete replica coverage.
