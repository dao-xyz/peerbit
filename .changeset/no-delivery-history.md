---
"@peerbit/shared-log": major
"@peerbit/document": patch
"@peerbit/log": patch
"@peerbit/log-rust": minor
"@peerbit/native-backbone": minor
"@peerbit/shared-log-rust": minor
---

Stop remembering which peers already have which entries. When ranges change, entries are offered to the peers that lead them, and those answer which ones they lack. When every replicator covers everything, a peer that joins or leaves moves no entry, so the rows are no longer read to find that out. `addPeersToGidPeerHistory` and the `clearCache` option of `rebalanceAll` are gone, and so are the engine functions that reported the graph ids of trimmed entries.
