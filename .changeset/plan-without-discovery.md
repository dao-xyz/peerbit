---
"@peerbit/shared-log": patch
---

Appending and receiving entries no longer wait for the trackers. To decide who should have an entry, a device asked the trackers for the peers of the log, up to four times a second and whenever it knew fewer than 64. With a tracker that is 100 ms away, a small write took ten times as long as without one. It now uses what it knows itself: the peers it is connected to and those that take part in the topic.
