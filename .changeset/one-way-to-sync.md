---
"@peerbit/document": patch
"@peerbit/log": patch
"@peerbit/native-backbone": minor
"@peerbit/shared-log": major
"@peerbit/shared-log-rust": patch
---

There is one way to bring a peer up to date: offer entries to it, send those it lacks, and offer them again unless it confirms them. When a peer connects or starts to replicate, both sides first compare the sums of small groups of entries, and only groups that differ are offered. This replaces the warmup and repair after a join, the inventory recovery after a reconnect and the timed repeats, including the changes to them that other notes of this release describe.

- Entries are sent once. Before, a new device received most entries two or three times, and a device that came back received all entries again although it already had them.
- All devices that share a log need this version, because older ones do not answer offers.
- The first open of an existing store writes the placement of all entries again, about 17 seconds for 100,000 entries. Stores that an older version wrote with the native Rust engine can not be opened.
- A device that restarts counts as a replicator from the start, so entries that arrive while it opens are kept.
- Entries outside the ranges of all devices move to another device when its range becomes the closest one. Before, some stayed behind.
- Document stores with `mode: "native"` send their writes to the other replicas. Before, writes only spread during the first seconds after a device joined.
- In document stores, a device with a strict range is no longer sent every write, only those in its range.
