---
"@peerbit/shared-log": major
"@peerbit/shared-log-rust": minor
"@peerbit/native-backbone": minor
---

Keep placement rows only in the index. The default engine no longer mirrors every row in WebAssembly memory, and no longer reads all rows to fill that mirror when a log opens. The join that admits an entry writes its row, and nothing writes it again. `NativeSharedLogState` and the planning functions that only it used are no longer exported.
