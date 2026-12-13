---
"@peerbit/log": patch
---

Count and report each received log entry once when concurrent deliveries overlap
or a single batch contains repeated hashes. Use available parent references when
another delivery cannot fetch an ancestor. A child can proceed once its parent
commits, even while the parent's change callback is running.
