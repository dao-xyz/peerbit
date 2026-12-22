---
"@peerbit/shared-log": patch
---

Keep join repairs retired when a peer confirms an early batch while the same sweep is still scanning. Later batches and unconfirmed entries remain eligible for repair.
