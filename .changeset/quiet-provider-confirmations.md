---
"@peerbit/shared-log": patch
"@peerbit/pubsub": patch
---

Keep pending persisted-receipt readiness confirmations alive across unchanged replication snapshots. Batch one-shot provider announcements on negotiated fanout streams, with individual announcements for older trackers.
