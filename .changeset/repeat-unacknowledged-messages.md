---
"@peerbit/stream": patch
---

When a new stream to a peer opens, repeat the messages that this peer has not acknowledged yet. Before, a message that was sent before that stream existed could be lost, and its sender waited 10 seconds before it tried again.
