---
"@peerbit/pubsub": patch
---

Recover a live topic root after a relay reconnects by checking for a fresh signed reply before joining the shard. This avoids waiting for the next lease renewal when peers disagree on the root.
