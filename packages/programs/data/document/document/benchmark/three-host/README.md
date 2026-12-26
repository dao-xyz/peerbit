# Confirmed three-writer benchmark

Run in a built Peerbit checkout with the native backbone available (tested with Node 22.22.2). This uses Documents and the shared-fs fixture, not a mounted filesystem. No release, host discovery, provisioning, or installation. Run these commands separately from the repository root:

```sh
pnpm run build
node --test packages/programs/data/document/document/benchmark/three-host/*.test.mjs
node packages/programs/data/document/document/benchmark/three-host/run.mjs
node packages/programs/data/document/document/benchmark/three-host/run.mjs /absolute/path/to/config.json
```

The standalone Node scripts import the built JavaScript directly. They are excluded from TypeScript emit so a repeat build never treats its own declarations as input.

By default one machine runs three Node workers with separate temporary stores and an emulated 50 ms loopback TCP RTT. No SSH or external listen address. Each worker simultaneously writes 768 different 64 KiB chunks, four outstanding calls of four documents each. Write success requires two persisted acknowledgements for each signed hash. Default delivery deadlines apply. Nothing is retried at application level.

A small local example:

```json
{"kind":"linked","count":24,"width":4,"bytes":1024,"wire":"plain","lag":50,"crash":true}
```

- `kind: "linked"` defaults to 192 versions per writer across four files (48 per file); one outstanding update per file, never unique/batched. A child waits for the parent's persisted confirmations. `kind: "chunks"` uses distinct IDs and explicit required batching with `unique: true`. Each writer owns separate keys. Payloads are deterministic and low-compressibility.
- `count` is per writer, includes roots and must be divisible by `width × batch`. `width` and `batch` are 1–32. Linked requires batch 1 and at least two versions. Up to 8,192 documents and 128 MiB useful payload per writer, 8 bytes to 1 MiB per document in multiples of four.
- `wire` selects plain (default), raw, or mixed (two raw-enabled peers, third plain). All three use native storage and opt into grouping independent puts. Mixed does **not** substitute a JS storage peer. `lag` is local added RTT in ms, 0–500, zero for direct connections.
- `crash: true` kills each writer process after all calls have succeeded and the controller has collected stats and checked the exact confirmations. This tests a post-workload process crash, **not** immediate-at-ack or mid-commit failure, hardware power loss, or physical storage isolation. Otherwise workers close cleanly. In both cases each endpoint then reopens its store in a fresh disconnected process.

## Edits during uploads

Run this configuration three times, changing only `kind` between `edit-only`, `bulk-only` and `concurrent`. Repeat in reverse order. All three peers still store and verify all entries. Peer 0 writes `edits` serial 1 KiB versions of one file (2–8192 including the root, fitting the per-writer payload budget); peers 1 and 2 use the chunk settings. The controls disable the other workload. Counts are input limits; choose a size that fits the ten-minute stage timeout, especially for serial edits.

```json
{"kind":"concurrent","edits":112,"count":1024,"width":4,"batch":4,"bytes":65536,"wire":"raw","lag":50,"crash":true}
```

Compare `result.bulkPerSecond` (confirmed chunks over both uploaders' makespan) and `bulkReceiverMs`, not the combined rate. In concurrent runs `updateMs` includes only non-root edits **issued** during verified overlap, even when they finish later. Use `editIndices` to select the same versions from the edit-only run's `writes[0].latenciesMs` before comparing p95. Check sample counts and duration; a short overlap is not a sustained result. Passive peers have no local-write CPU window; their per-receiver summary is null only if there are no incoming writes.

## Optional, explicitly authorized inventory

Use only a private test network. The controller starts the same endpoint via noninteractive SSH on exactly three preconfigured hosts with pinned known host keys. No control service is exposed: one JSON stream on standard input/output per host. Only the data-plane TCP ports below need to be reachable between the peers; restrict them to those peers. Use an existing disposable scratch directory **on a separate local disk on each machine**. Every run creates and removes only its own fresh subdirectory. A hard interruption can leave one of these directories for manual cleanup. Budget ample temporary space (several times total logical bytes) and 10 minutes per stage. Do not use production stores or untrusted inventories. Remote hosts need the same built revision, Node version and compatible native dependencies.

Example configuration (placeholders only; replace the aliases, private IPv4 addresses, disk labels and absolute paths; no shell expressions):

```json
{
 "kind":"chunks","wire":"raw","lag":0,
 "inventory":[
  {"alias":"bench-a","host":"10.12.0.11","disk":"local-a","port":9700,"workspace":"/opt/peerbit","node":"/usr/bin/node","scratch":"/mnt/bench"},
  {"alias":"bench-b","host":"10.12.0.12","disk":"local-b","port":9700,"workspace":"/opt/peerbit","node":"/usr/bin/node","scratch":"/mnt/bench"},
  {"alias":"bench-c","host":"10.12.0.13","disk":"local-c","port":9700,"workspace":"/opt/peerbit","node":"/usr/bin/node","scratch":"/mnt/bench"}
 ]
}
```

The operator must verify physical separation and build provenance. Duplicate aliases, addresses, declared disk names or salted hostname tags are rejected; these checks cannot detect shared hardware, remote mounts or all stale artifacts. The partial fingerprint compares worker scripts and selected compiled modules, not every dependency or native binary. Record the actual revision, host specifications, filesystem, network conditions and load alongside raw JSON. Keep raw results private (addresses and peer IDs).

## Reading the result

- A successful run prints one JSON object. A refused write, timeout, incorrect final confirmation set, connection change, missing entry, mismatched signer, byte, projection head or length, tip or edge fails the run. Keep failed launches in the experiment record. Repeat each case in alternating order; do not infer steady state from a short smoke.
- `rttMs` samples eight one-byte round trips per direction on the existing data streams after warmup. `info[].syncMs` is a preflight sample of 24 local 64 KiB writes + file sync, **not** per-operation journal latency or proof of media durability. `verified[].diskBytes` counts allocated storage after stop and before reopen. Only local emulated links report `tcpBytes`, both directions during the write/stats interval including background traffic.
- Clocks use the best of seven controller round trips to estimate offsets and scheduling uncertainty. Require >80% overlap of the shortest writer interval after accounting for those bounds. This assumes clocks remain stable. Compare `result.makespanRate` (aggregate success count / estimated first start to last finish) with `writesPerSecond` (same count / slowest writer duration, for older fixtures).
- `result.receiverMs`: nearest-rank percentiles across first observed heads or receipt request to first positive handler response for each source and hash, measured **entirely on the receiving peer**. Includes waiting between transfer and request. Not network round-trip or caller latency. `callerMs` measures each successful call, not per-item time inside a batch; `updateMs` excludes linked roots.
- Confirmations are checked by exact writer, hash and destination after the sender's normal session-aware validator. `stats` counts probe validations, not all RPC attempts. Incomplete probes are allowed; a missing final confirmation is not. Full signed history, resolved documents and projected tip hashes and lengths are independently verified on every offline reopen. Do not equate signed ancestry with an acknowledged ancestor.
