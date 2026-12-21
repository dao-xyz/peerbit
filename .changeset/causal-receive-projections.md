---
"@peerbit/log": patch
---

Apply linked appends in causal order when program admission depends on earlier commits, and avoid retaining obsolete heads when a batch arrives newest first. This keeps replicated document overwrites and their indexes consistent after restart.
