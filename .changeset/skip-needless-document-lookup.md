---
"@peerbit/document": patch
---

Look up the existing version of a received document only when `strictHistory` is enabled, which is the only case that uses it. For other stores this saves one index query for each document, on every device that receives it.
