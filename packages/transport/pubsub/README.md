# PubSub Transport

This package contains two related building blocks that both run on top of
[`@peerbit/stream`](../stream/README.md):

## `TopicControlPlane` (`/peerbit/topic-control-plane/1.0.0`)

A DirectStream-based topic membership and forwarding layer.

This is useful for small to medium overlays and targeted messaging (explicit receiver
lists) where you can tolerate subscription gossip and do not need the strict fanout
economics of a tree.

## `FanoutTree` (`/peerbit/fanout-tree/0.6.0`, also accepts `0.5.0`)

A scalable fanout tree for 1 writer to many subscribers (and tree-local unicast using
route tokens).

This is the intended mechanism for very large audiences where you must cap per-node
upload and avoid gossip-style explosion.

`FanoutChannel` is a small convenience wrapper around `FanoutTree` for channel-scoped
usage.

Version 0.6 adds one-shot provider batches (kind 42). Each frame contains a
32-byte first namespace key, a one-byte total count (2–64), the remaining
32-byte keys and the same TTL and address list as a single announcement.
Frames are limited to 8 KiB, 16 addresses and a 120-second TTL. A zero TTL
withdraws every listed namespace. Receivers validate the whole frame first.
All outbound streams to a tracker must negotiate 0.6 before batching; older
or mixed connections, single keys and renewable leases use kind 34 as before.
Discovery still uses individual namespaces. A lost batch can lose several
best-effort hints; these are not persistence acknowledgements.

## `TopicRootControlPlane`

A small helper to resolve a topic root from:

- An explicit mapping (topic -> root)
- A set of default candidates (deterministic choice per topic)
- Optional trackers (if configured by the application)
