---
"@peerbit/rpc": minor
"@peerbit/pubsub": minor
"@peerbit/stream": patch
---

A program opens without waiting until pubsub has joined its topics, so it no longer takes several round trips per topic to a distant root, or minutes when the root does not answer. A message without recipients is sent directly to connected subscribers that have not been heard on the topic's overlay, so it reaches them while they still join it and also when they use another root.

`subscribe` takes effect at once, and only telling others about it is batched, as it already was for `unsubscribe`. A topic whose overlay cannot be joined no longer holds back the announcement of topics that are subscribed to later. `RPC.subscribe()` returns nothing instead of a promise, and `unsubscribe` returns `true` also for a topic that has not been announced yet.
