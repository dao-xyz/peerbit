---
"@peerbit/document": major
"@peerbit/native-backbone": minor
"@peerbit/shared-log": major
"@peerbit/shared-log-rust": minor
---

The synchronizers `SimpleSyncronizer` and `RatelessIBLTSynchronizer` are gone. Nothing has used them since peers are offered the entries they lack.

A device no longer keeps a list of every entry that each of its peers has. After 105,020 entries were synced, that frees about 110 MB on both sides.

- These options are gone: `syncronizer`, also in `setup`, and `sync.priority`, `sync.maxSimpleEntries`, `sync.maxRatelessReceiveRangeEntries`, `sync.maxSimpleHashesPerMessage`, `sync.maxSimpleCoordinatesPerMessage`, `sync.maxConvergentTrackedHashes` and `sync.repairSweepTargetBufferSize`.
- `log.syncronizer` and the types of its interface are gone.
- The Rust planner and the native backbone no longer mirror which peers know an entry or a gid, and no longer plan repairs. `planRequestPruneAllConfirmed` takes no peer and returns the gids or undefined.
