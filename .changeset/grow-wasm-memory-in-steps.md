---
"@peerbit/any-store-rust": patch
"@peerbit/indexer-rust": patch
"@peerbit/log-rust": patch
"@peerbit/native-backbone": patch
"@peerbit/shared-log-rust": patch
---

Grow the memory of the WebAssembly modules by at least an eighth at a time instead of 64 KiB. Once a module used more than 64 MiB, V8 answered almost every growth with a full garbage collection, which took most of the CPU time of devices with large logs.
