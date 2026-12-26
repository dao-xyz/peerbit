# Changelog

## 5.2.8

### Patch Changes

- [#1618](https://github.com/dao-xyz/peerbit/pull/1618) [`d4b12d0`](https://github.com/dao-xyz/peerbit/commit/d4b12d0cd045973063236360f645de9d03599b8f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - When a new stream to a peer opens, repeat the messages that this peer has not acknowledged yet. Before, a message that was sent before that stream existed could be lost, and its sender waited 10 seconds before it tried again.

- [#1581](https://github.com/dao-xyz/peerbit/pull/1581) [`7e5463d`](https://github.com/dao-xyz/peerbit/commit/7e5463d4377a218b40de69a869e7000c15563d0f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Track active outbound queue bytes incrementally so fanout admission no longer scans every peer for every recipient. Recheck node capacity after waiting for a peer, release cancelled or closed writes, and reject payloads that cannot fit even an empty queue at their priority.

## 5.2.7

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/cache@3.1.2
  - @peerbit/time@3.0.2

## 5.2.6

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- [#1522](https://github.com/dao-xyz/peerbit/pull/1522) [`abd53f2`](https://github.com/dao-xyz/peerbit/commit/abd53f2f09ae4cf4fe7fea57760edd17fff13ad7) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep unexpired relay routes and the remote session when only a direct connection closes, instead of dropping the peer. A peer is reported unreachable when its last usable route is lost. A relay route whose session was already invalidated (for example by another relay's departure hint) is not usable, so that peer is still reported at the disconnect. A kept relay route must then pass the liveness probe sent on the disconnect: if the probe fails, the peer is removed, unless it reconnected or a route to it was learned after the probe was sent. So a peer that itself went away while a relay route to it was still recorded is now reported unreachable when that probe times out (`seekTimeout`, 10 s by default), or earlier if the probe fails sooner (for example on a write to a closing neighbour), not at the disconnect. The departure hint (Goodbye) to peers that reached the lost peer through this node is held back while another path remains, and is sent if that path then fails the probe, so their routes cannot keep looping back through this node. A peer that learns of the departure only from that Goodbye stops treating the lost peer as reachable when it arrives and reports it unreachable after its own probe, about twice `seekTimeout` after the peer left. Applies to both JavaScript and Rust-backed routing.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/logger@2.0.4
  - @peerbit/stream-interface@6.0.18

## 5.2.5

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- [#1511](https://github.com/dao-xyz/peerbit/pull/1511) [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Wake pending replication-info recovery when a peer's new transport stream becomes writable. Keep retry work bound to its current peer session and receive generation, and ignore callbacks from superseded retry timers. Writable readiness remains a scheduling hint, not replication confirmation or a persisted delivery receipt.

- [#1493](https://github.com/dao-xyz/peerbit/pull/1493) [`d666bc6`](https://github.com/dao-xyz/peerbit/commit/d666bc6de100c49333323d5a7981a77affcc4d32) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Notify all active protocols when a shared route becomes unreachable, so a disconnect cannot leave stale subscriber state in another service. Preserve alternate routes and replacement sessions, and finish route cleanup when closing an empty peer stream re-enters removal.

- [#1516](https://github.com/dao-xyz/peerbit/pull/1516) [`04d6450`](https://github.com/dao-xyz/peerbit/commit/04d6450c01ecaef4c23c5a299d7e4feb6d2eaf58) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Notify every active protocol sharing local routes when a route or session change makes a peer reachable. Wake existing waiters when a route becomes distance-zero eligible without repeating notifications for equivalent additional paths. Preserve protocol-local isolation and ignore obsolete notifications after synchronous route removal or service shutdown.

- [#1511](https://github.com/dao-xyz/peerbit/pull/1511) [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221) Thanks [@peerbit-org](https://github.com/peerbit-org)! - End an unresolved single-recipient direct delivery wait when its closed stream has a current writable replacement, allowing caller recovery without waiting for the obsolete ACK timeout. Preserve authenticated peer sessions and normal ACK handling for relayed, redundant, explicit and shared same-ID deliveries. This does not change persisted-receipt guarantees.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/logger@2.0.3
  - @peerbit/stream-interface@6.0.17

## 5.2.4

### Patch Changes

- [#1477](https://github.com/dao-xyz/peerbit/pull/1477) [`9e23a57`](https://github.com/dao-xyz/peerbit/commit/9e23a570147e7efaafba19d998c05a6a101dd1be) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Release cancelled or failed ACK waits' route-health checks without cancelling other active waits or pruning replacement routes. Keep cleanup bound to the original wait when a later message reuses its ID.

## 5.2.3

### Patch Changes

- [#1451](https://github.com/dao-xyz/peerbit/pull/1451) [`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fence fanout payload verification, dispatch and reply fallbacks to their exact channel and lifecycle. Stale verification cannot update peer sessions or consume the replacement channel's dedupe slot. Observe asynchronous payload failures while suppressing only expected not-started errors after their owner becomes stale; active and unexpected failures remain logged.

## 5.2.2

### Patch Changes

- [#1436](https://github.com/dao-xyz/peerbit/pull/1436) [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep same-identity stream replacements independent of obsolete close, reader, and
  disconnect callbacks. Preserve negotiated session state and reattach pubsub
  readiness listeners to the replacement. Pending retired closes remain bounded
  and owned by the network shutdown barrier.

- [#1432](https://github.com/dao-xyz/peerbit/pull/1432) [`284f5c0`](https://github.com/dao-xyz/peerbit/commit/284f5c026574983dea2f7a041b96b9f14fd45251) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel inbound pruning when peer streams close and reject late inbound or outbound attachments, disposing their raw streams so shutdown cannot retain timers or revive a closed peer.

  Drain stream shutdown during libp2p's before-stop phase, before connection shutdown begins. Await existing peer closes and pending outbound opens while preserving subclass cleanup in the normal stop phase. Abort rejected, previously pruned connections before removing their peer-store state so concurrent protocol negotiation cannot race a graceful TCP shutdown.

  Recover transient outbound negotiation resets within the existing attempt budget, and discard definitively closed connections or multiplexers so subsequent dials can reconnect.

## 5.2.1

### Patch Changes

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/logger@2.0.2
  - @peerbit/stream-interface@6.0.16

## 5.2.0

### Minor Changes

- [#1167](https://github.com/dao-xyz/peerbit/pull/1167) [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Authenticate automatic topic-root candidate provenance with bounded, expiring self-claims on the dual-stack 2.1 control protocol. Claims use a canonical 90-second signed lifetime and refresh every 30–35 seconds; the 30-second accepted clock skew makes the receiver-relative worst case 120 seconds, enforced by a monotonic deadline while the process is running. A process-lifetime replay floor retains the highest accepted timestamp for each of the lowest 64 origins, so expiry or a rolled-back wall clock cannot re-admit an identical or older claim. Lower origins deterministically displace higher floors. Once 64 floors exist, any unknown origin above the retained maximum—including a displaced origin or a higher newcomer—remains ineligible until restart, so honest churn can leave fewer than 64 active automatic candidates. This bounds memory but does not make auto mode Sybil-resistant; hostile deployments should use explicit candidates or an authority-backed resolver. Because a newer canonical claim always expires after an older one, replaying an older claim cannot extend candidate admission under a stable wall clock after process state is cleared; a restart necessarily trusts the host wall clock again. Expiry removes a candidate immediately instead of waiting behind candidate-update batching, and a connected 2.1 node never substitutes an unsigned self-candidate if local claim refresh fails.

  Add `expiresInMs` to `@peerbit/stream` publish and message creation options so callers can derive a signed expiry exactly from the captured header timestamp.

  A directly connected legacy 2.0 peer can contribute only its authenticated stream identity, not transitively advertised hashes. Upgrade relays first or configure explicit candidates during rolling upgrades because sparse mixed-version auto-mode topologies cannot forward 2.1 claims through legacy relays. Claims prove key ownership, freshness, and configuration scope—not current liveness, authorization, deployment identity, or Sybil resistance—so hostile deployments should configure explicit candidates or an authority-backed resolver.

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/stream-interface@6.0.15

## 5.1.6

### Patch Changes

- [#1161](https://github.com/dao-xyz/peerbit/pull/1161) [`2a59f05`](https://github.com/dao-xyz/peerbit/commit/2a59f05cfd40b4f9b05d7ef200b256597877cb91) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Coalesce stream shutdown and prevent disconnect callbacks from starting goodbye publication after teardown begins.

## 5.1.5

### Patch Changes

- [#1142](https://github.com/dao-xyz/peerbit/pull/1142) [`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Classify delivery modes by their canonical Borsh wire schema so duplicate JavaScript module instances cannot silently drop targeted messages or misroute acknowledgements.

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14

## 5.1.4

### Patch Changes

- [#1108](https://github.com/dao-xyz/peerbit/pull/1108) [`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound unsolicited raw direct-block responses by retained and pending entries
  and bytes, copy only the block range, and require CID integrity validation
  before cache admission or provider learning. Decoding codecs such as DAG-CBOR
  remain on the requested-read path and are never eagerly materialized. Add
  matching TypeScript/rust-core accounting and TTL behavior plus local telemetry.
  SharedLog now leaves eager retention off unless callers explicitly enable it;
  the requested-read path and wire protocol are unchanged.

- [#1089](https://github.com/dao-xyz/peerbit/pull/1089) [`8fce4d2`](https://github.com/dao-xyz/peerbit/commit/8fce4d2c4e188590ebde4cc3c88c1005715c6e0f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Handle rejected best-effort raw stream closes during stream pruning without emitting uncaught browser errors.

- [#1101](https://github.com/dao-xyz/peerbit/pull/1101) [`562b6d7`](https://github.com/dao-xyz/peerbit/commit/562b6d7519854249e3a69d139cbc421cc134e356) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep distinct outbound streams when mux-local IDs collide, and reliably reschedule candidate pruning as connections arrive during the grace period.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651)]:
  - @peerbit/cache@3.1.1

## 5.1.3

### Patch Changes

- [#1077](https://github.com/dao-xyz/peerbit/pull/1077) [`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Require Node.js 22 or newer to match the supported runtime dependency graph.

## 5.1.2

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/stream-interface@6.0.13

## 5.1.1

### Patch Changes

- [#1045](https://github.com/dao-xyz/peerbit/pull/1045) [`7f0805a`](https://github.com/dao-xyz/peerbit/commit/7f0805a523ddaa3bea7f0a11d4abb47e391997e9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reject direct and queued writes to closed peer streams, including writes that were waiting for outbound queue capacity when the stream closed.

- Updated dependencies [[`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/stream-interface@6.0.12
  - @peerbit/cache@3.1.0

## 5.1.0

### Minor Changes

- [#988](https://github.com/dao-xyz/peerbit/pull/988) [`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Native network plane: Rust/WASM-backed stream, pubsub, and block-exchange path.

  Adds an optional native execution path that offloads the hot network code
  paths (direct-stream routing, fanout-tree/topic control, block exchange, and
  fused send/receive) to a Rust/WASM backbone while keeping the existing
  JavaScript implementations as the default. The native path is opt-in and
  defaults off; with it disabled every flag-off TS path, wire format, protocol
  id, and observable behavior is byte- and semantics-identical, so JS-path and
  native-path nodes remain interoperable.

  New package:
  - `@peerbit/network-rust` — Rust/WASM network backbone (`peerbit_wire` crate):
    native direct-stream, fanout-tree, topic-control, and block-exchange kernels
    with their TS bindings, consumed via the new `rustCore` option on the
    transport packages.

  Additive public API on existing packages:
  - `@peerbit/native-backbone` — new `NativeBackboneWireSyncSession` receive-fusion
    session plus wire-sync counter/meta types and native raw-receive / sync-send
    wire helpers.
  - `@peerbit/shared-log` — new fused send/receive path and sync capability
    handshake: exported `SyncCapabilitiesMessage` and `RawExchangeHeadsMessage`,
    a `SharedLogNativeDefaults` type, and additive `nativeBackbone` / `nativeGraph`
    / raw-exchange `sync` options. Also routes `onChange` dispatch through the
    fused receive path.
  - `@peerbit/pubsub` — rust-core `TopicControlPlane` and `FanoutTree` via a new
    `FanoutWireCodec` seam (`fanoutWire` / `fanoutParentUpgrade` exports); the
    native directory adoption and `subscribeShouldReplace` route through the
    native core when `rustCore` is enabled.
  - `@peerbit/stream` — new `rustCore` option and exported `RustCoreStream` /
    `PushableLanes` types, plus public `routes` and `wireCounters` surface for the
    native lane scheduler and out-of-band envelope verification.
  - `@peerbit/blocks` — `DirectBlock` gains an optional `rustCore` option and a
    `getBlockResponsePayload` hook so block exchange can run through the native
    core.
  - `@peerbit/rpc` — new optional `resolveRequest` hook that lets a caller supply
    a pre-resolved request (used by the native path), falling back to decode when
    it is absent or throws.
  - `peerbit` — new `NativeNetworkRuntime` client wiring (`nativeNetwork` option)
    for selecting the native network preset.
  - `@peerbit/log` — new `Entry.prepareMultihashBytesLazy` static that defers
    materializing prepared entry-block bytes, so the native commit path does not
    force stash-backed heads to build block bytes it never reads.
  - `@peerbit/test-utils` — new optional `nativeWire` option on the test session
    `CreateOptions`, threaded into the DirectStream setup for native-path tests.

### Patch Changes

- Updated dependencies []:
  - @peerbit/cache@3.1.0
  - @peerbit/crypto@3.1.2
  - @peerbit/stream-interface@6.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.0 to 1.0.1
    - @peerbit/stream-interface bumped from ^1.0.0 to ^1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.1 to 1.0.2
    - @peerbit/stream-interface bumped from ^1.0.1 to ^1.0.2

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.0.0 to 2.1.0
    - @peerbit/stream-interface bumped from ^2.0.0 to ^2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.2 to 2.0.3
    - @peerbit/crypto bumped from 2.1.2 to 2.1.3
    - @peerbit/stream-interface bumped from ^3.0.1 to ^3.0.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^4.0.0 to ^5.0.0

## [5.0.17](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.16...stream-v5.0.17) (2026-05-26)

### Refactors

- **shared-log:** centralize priority semantics ([bd05005](https://github.com/dao-xyz/peerbit/commit/bd05005a50b0e0d98cb12a03d3227f7d6d2ed277))
- **shared-log:** centralize priority semantics ([041c962](https://github.com/dao-xyz/peerbit/commit/041c962be235749d35ca198592341623e9d649b5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.10

## [5.0.16](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.15...stream-v5.0.16) (2026-05-05)

### Bug Fixes

- prevent stream priority stalls under backpressure ([c0a7308](https://github.com/dao-xyz/peerbit/commit/c0a7308237573f6128de99c2a12eb1ee07a84ba5))
- prevent stream priority stalls under backpressure ([679da82](https://github.com/dao-xyz/peerbit/commit/679da820e712a4ef9f9791b9cc98379ad0417b02))

### Documentation

- **stream:** clarify priority peek decode fallback ([0d38b80](https://github.com/dao-xyz/peerbit/commit/0d38b80c4959526ff21ef1ca5d6749e43750b5ec))

## [5.0.15](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.14...stream-v5.0.15) (2026-05-04)

### Bug Fixes

- **rpc:** bound requests during slow publish ([743644a](https://github.com/dao-xyz/peerbit/commit/743644a727d25c5c935104cdde8369d2aa09845a))
- **rpc:** bound requests during slow publish ([beaec62](https://github.com/dao-xyz/peerbit/commit/beaec624304042384cb341247445acfeeadd5fd6))

## [5.0.14](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.13...stream-v5.0.14) (2026-05-03)

### Bug Fixes

- **stream:** handle internal delivery rejections ([058d2dc](https://github.com/dao-xyz/peerbit/commit/058d2dcc8e04a0a51306fb96c461cb9f407d8720))

## [5.0.13](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.12...stream-v5.0.13) (2026-05-02)

### Bug Fixes

- stabilize file-share large transfer paths ([#762](https://github.com/dao-xyz/peerbit/issues/762)) ([66116f4](https://github.com/dao-xyz/peerbit/commit/66116f432279f4ed5e9b32abab041fa89ad3e22e))

## [5.0.12](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.11...stream-v5.0.12) (2026-05-01)

### Bug Fixes

- **stream:** stabilize delivery error identity ([2d32ba7](https://github.com/dao-xyz/peerbit/commit/2d32ba7c388e7dda5ee4eec10bc776bca45fba31))
- **stream:** stabilize delivery error identity ([e65fbb2](https://github.com/dao-xyz/peerbit/commit/e65fbb2b9be00fa14393d3c39bd4a4e6ac62349a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.9

## [5.0.11](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.10...stream-v5.0.11) (2026-04-30)

### Bug Fixes

- **stream:** materialize list-like message payloads ([#749](https://github.com/dao-xyz/peerbit/issues/749)) ([2464485](https://github.com/dao-xyz/peerbit/commit/246448591b7437c4597ae712cdce0eb00eff20dc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.8

## [5.0.10](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.9...stream-v5.0.10) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.5

## [5.0.9](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.8...stream-v5.0.9) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.4

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.7...stream-v5.0.8) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.3

## [5.0.7](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.6...stream-v5.0.7) (2026-03-22)

### Bug Fixes

- **stream:** add publishMaybe for tolerated delivery errors ([5366f65](https://github.com/dao-xyz/peerbit/commit/5366f65c99d8091ca93fe23c582579dd2f928335))
- **stream:** add publishMaybe for tolerated delivery errors ([4933cf2](https://github.com/dao-xyz/peerbit/commit/4933cf21f149f2ee4f93dd1a0b770dca0f65139d))

## [5.0.6](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.5...stream-v5.0.6) (2026-03-17)

### Bug Fixes

- **stream-interface:** accept structural public keys ([7804d37](https://github.com/dao-xyz/peerbit/commit/7804d370161a7634155f252539736c83ef657fa2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.6

## [5.0.5](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.4...stream-v5.0.5) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/stream-interface bumped to 6.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.2

## [5.0.4](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.3...stream-v5.0.4) (2026-03-15)

### Bug Fixes

- **stream-interface:** normalize foreign signatures before serialize ([3d780a7](https://github.com/dao-xyz/peerbit/commit/3d780a708dd71176fc46eb7f5f9f2a443ed85323))
- **stream-interface:** normalize foreign signatures before serialize ([f91b676](https://github.com/dao-xyz/peerbit/commit/f91b67644d3fa816d6b592beaa83f4a0f2e0c051))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.4

## [5.0.3](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.2...stream-v5.0.3) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/stream-interface bumped to 6.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.1

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.1...stream-v5.0.2) (2026-03-15)

### Bug Fixes

- stabilize relay liveness and prioritize ACK control traffic ([#661](https://github.com/dao-xyz/peerbit/issues/661)) ([590af40](https://github.com/dao-xyz/peerbit/commit/590af40823c12c2137d6b94bc65eb12438866190))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.2

## [5.0.1](https://github.com/dao-xyz/peerbit/compare/stream-v5.0.0...stream-v5.0.1) (2026-03-08)

### Bug Fixes

- **stream:** add node-wide outbound backpressure ([a7a021c](https://github.com/dao-xyz/peerbit/commit/a7a021caf9fde238aaa736338bc462a295dd8551))
- **stream:** bound outbound queue backpressure ([73058b3](https://github.com/dao-xyz/peerbit/commit/73058b37117a02242079becc1bd900bf8d889b82))
- **stream:** bound outbound queue backpressure ([998da70](https://github.com/dao-xyz/peerbit/commit/998da70c276382bbfe896a87d6ea9b7697008653))

### Refactors

- **stream:** inherit response transport hints from requests ([cc853c0](https://github.com/dao-xyz/peerbit/commit/cc853c087fd31a7f7b5964f8b05722f500a8d2f2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 6.0.1

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.6.0...stream-v5.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))
- **transport:** unify directstream and fanout route hints ([#614](https://github.com/dao-xyz/peerbit/issues/614)) ([4783d05](https://github.com/dao-xyz/peerbit/commit/4783d057edb7122426d63b323d2bd35195f36416))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 3.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.0

## [4.6.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.5.3...stream-v4.6.0) (2026-01-22)

### Features

- **stream:** add numeric priority lanes ([5818dd4](https://github.com/dao-xyz/peerbit/commit/5818dd449a108c98f202100d5170ba6e49e95c6a))

### Bug Fixes

- **stream:** cleanup waitForEvent listeners ([e0a0fef](https://github.com/dao-xyz/peerbit/commit/e0a0fef1dcceb75f4af327baf3157f75d214a620))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped to 5.4.0

## [4.5.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.5.2...stream-v4.5.3) (2026-01-16)

### Bug Fixes

- avoid removing peers on partial disconnect ([0734a85](https://github.com/dao-xyz/peerbit/commit/0734a8572f2ac4670017b1c9e549bdee633d02bf))
- **stream:** avoid removing peer when other connections remain ([f0943dc](https://github.com/dao-xyz/peerbit/commit/f0943dccf26659bb9e2d7b7709ae2a75da6f4c26))
- **stream:** avoid removing peer with active connections ([f098901](https://github.com/dao-xyz/peerbit/commit/f098901a444dca8dcef011cbaf549956c9d3f219))

## [4.5.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.5.1...stream-v4.5.2) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/stream-interface bumped to 5.3.1

## [4.5.1](https://github.com/dao-xyz/peerbit/compare/stream-v4.5.0...stream-v4.5.1) (2025-12-01)

### Bug Fixes

- rm "useDefineForClassFields" property ([298c1bf](https://github.com/dao-xyz/peerbit/commit/298c1bff734804cb8143ab802cb942265cde7db4))

## [4.5.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.7...stream-v4.5.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- inline reporter ([ef667d8](https://github.com/dao-xyz/peerbit/commit/ef667d8d3ff4e603efe18fbf09a27e22f0824784))
- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 2.2.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/time bumped to 2.3.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.2.0

## [4.4.7](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.6...stream-v4.4.7) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/stream-interface bumped to 5.2.10

## [4.4.6](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.5...stream-v4.4.6) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- handle missing deps ([1249ff6](https://github.com/dao-xyz/peerbit/commit/1249ff601602d274c3c4bd81ed811667288d3985))
- migrate to libp2p v3 ([6f8f7b0](https://github.com/dao-xyz/peerbit/commit/6f8f7b0b286d43c4363e02b7e4ca88d22c04c2b3))
- migrate to libp2p v3 ([9a8bbf9](https://github.com/dao-xyz/peerbit/commit/9a8bbf9d494064908194e8ee17643089c8273a80))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))
- update devDependencies and include test directory in tsconfig ([c159a45](https://github.com/dao-xyz/peerbit/commit/c159a457eab7d419c64696512eaacab6fcb1ab87))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped to 2.1.5
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/stream-interface bumped to 5.2.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.1.21

## [4.4.5](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.4...stream-v4.4.5) (2025-09-25)

### Bug Fixes

- update vite ([7a5df57](https://github.com/dao-xyz/peerbit/commit/7a5df5757a21f29c1cd7f8bf4d4a8387c3393b0d))

## [4.4.4](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.3...stream-v4.4.4) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.2.7 to ^5.2.8

## [4.4.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.2...stream-v4.4.3) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.2.6 to ^5.2.7

## [4.4.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.1...stream-v4.4.2) (2025-09-24)

### Bug Fixes

- improved waitFor api to handle ([967dd46](https://github.com/dao-xyz/peerbit/commit/967dd46c77f18f2830b0e50813ad974da044b985))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.2.5 to ^5.2.6

## [4.4.1](https://github.com/dao-xyz/peerbit/compare/stream-v4.4.0...stream-v4.4.1) (2025-09-19)

### Bug Fixes

- Allow new outbound streams to be created even if previously failed half way. Allow fairness in the priority queue to not starve slow lanes ([780f7ce](https://github.com/dao-xyz/peerbit/commit/780f7cef4b1eb3422e59ec43c839369d78e7e32d))

## [4.4.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.10...stream-v4.4.0) (2025-09-10)

### Features

- implement support for multiple inbound streams with pruning and activity tracking ([0a48d65](https://github.com/dao-xyz/peerbit/commit/0a48d658ba314d55fd8fb36457d9e4ef970251d8))
- refactor outbound stream handling to support multiple streams and improve error management ([ce52b58](https://github.com/dao-xyz/peerbit/commit/ce52b58a4b1ad1413e4037019c398b8522150312))

### Bug Fixes

- replace stale outbound stream on new attachOutboundStream ([b9eff78](https://github.com/dao-xyz/peerbit/commit/b9eff78e442a500880c72e65beafb6b3031c0dff))

### Refactors

- simplify data processing loop in DirectStream class ([f95be98](https://github.com/dao-xyz/peerbit/commit/f95be98b175b640c62f2c46717a3c3266fc4ffda))

## [4.3.10](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.9...stream-v4.3.10) (2025-09-09)

### Bug Fixes

- bump libp2p ([48b50ce](https://github.com/dao-xyz/peerbit/commit/48b50ce26c19c12fcda0b099587e801d196dce54))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.19 to 2.1.20

## [4.3.9](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.8...stream-v4.3.9) (2025-09-04)

### Bug Fixes

- cleanup empty route map correctly ([4ba0a8d](https://github.com/dao-xyz/peerbit/commit/4ba0a8d1638fe5a2e0eca2717f5fb6892e991d07))
- close outbound stream if stream already exist ([9d4b5be](https://github.com/dao-xyz/peerbit/commit/9d4b5be201dd3db1336e1e51bf8cbfae9181f31e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/logger bumped from ^1.0.3 to ^1.0.4

## [4.3.8](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.7...stream-v4.3.8) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.10 to 2.3.11
    - @peerbit/stream-interface bumped from ^5.2.4 to ^5.2.5

## [4.3.7](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.6...stream-v4.3.7) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.3 to 2.1.4
    - @peerbit/crypto bumped from 2.3.9 to 2.3.10
    - @peerbit/stream-interface bumped from ^5.2.3 to ^5.2.4
    - @peerbit/time bumped from ^2.1.0 to ^2.2.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.18 to 2.1.19

## [4.3.6](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.5...stream-v4.3.6) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.17 to 2.1.18

## [4.3.5](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.4...stream-v4.3.5) (2025-06-04)

### Bug Fixes

- bump libp2p ([9ef01e7](https://github.com/dao-xyz/peerbit/commit/9ef01e7055c08e1a4fc0fe284d96d8ed6eaf3074))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.8 to 2.3.9
    - @peerbit/stream-interface bumped from ^5.2.2 to ^5.2.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.16 to 2.1.17

## [4.3.4](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.3...stream-v4.3.4) (2025-04-28)

### Bug Fixes

- cleanup event listeners correctly ([1a2531d](https://github.com/dao-xyz/peerbit/commit/1a2531d704f2272e503442b94e7f25653d2f42a6))

## [4.3.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.2...stream-v4.3.3) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.7 to 2.3.8
    - @peerbit/stream-interface bumped from ^5.2.1 to ^5.2.2

## [4.3.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.1...stream-v4.3.2) (2025-04-14)

### Bug Fixes

- update libp2p ([c842f92](https://github.com/dao-xyz/peerbit/commit/c842f9282c6697dd864b731d7c333abcaf16023d))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.15 to 2.1.16

## [4.3.1](https://github.com/dao-xyz/peerbit/compare/stream-v4.3.0...stream-v4.3.1) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.2 to 2.1.3
    - @peerbit/crypto bumped from 2.3.6 to 2.3.7
    - @peerbit/stream-interface bumped from ^5.2.0 to ^5.2.1
    - @peerbit/time bumped from ^2.0.8 to ^2.1.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.14 to 2.1.15

## [4.3.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.6...stream-v4.3.0) (2025-03-28)

### Features

- support adding extraSigner ([61928d4](https://github.com/dao-xyz/peerbit/commit/61928d422cea398c8a5f4c806b8df4b22fbd70e8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.1.5 to ^5.2.0

## [4.2.6](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.5...stream-v4.2.6) (2025-03-13)

### Bug Fixes

- bump libp2p ([a1dd3d8](https://github.com/dao-xyz/peerbit/commit/a1dd3d8306448e2ee97dd9a224ff7d9aafa149da))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.5 to 2.3.6
    - @peerbit/stream-interface bumped from ^5.1.4 to ^5.1.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.13 to 2.1.14

## [4.2.5](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.4...stream-v4.2.5) (2025-02-23)

### Bug Fixes

- don't throw on deliveryError when non directly publishing ([2bf70ff](https://github.com/dao-xyz/peerbit/commit/2bf70ffea65b5d3bede0e9ea981d552d291d5765))
- sort addresses before directly dialing ([da013fc](https://github.com/dao-xyz/peerbit/commit/da013fc0cceb7d7d21b453fde2740ec4cdaf67c3))

## [4.2.4](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.3...stream-v4.2.4) (2025-02-21)

### Bug Fixes

- add abort ([1d0cad3](https://github.com/dao-xyz/peerbit/commit/1d0cad3eb5fac25a2010e37fabecbdb09896f560))
- bump libp2p ([41cc3d3](https://github.com/dao-xyz/peerbit/commit/41cc3d3bc98f0bac7c56f6489d9c706dcb2e98c5))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.12 to 2.1.13

## [4.2.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.2...stream-v4.2.3) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.1 to 2.1.2
    - @peerbit/crypto bumped from 2.3.4 to 2.3.5
    - @peerbit/stream-interface bumped from ^5.1.3 to ^5.1.4
    - @peerbit/time bumped from ^2.0.7 to ^2.0.8
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.11 to 2.1.12

## [4.2.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.1...stream-v4.2.2) (2025-02-20)

### Bug Fixes

- prevent unecessary message publishing when there are no remote recipents ([e6e9b55](https://github.com/dao-xyz/peerbit/commit/e6e9b55304858f1955fecd1195527377dad0dad1))
- update libp2p ([8911d7f](https://github.com/dao-xyz/peerbit/commit/8911d7fb8d4329f32bbaf9d6872a2761ffb1d80e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.3 to 2.3.4
    - @peerbit/stream-interface bumped from ^5.1.2 to ^5.1.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.10 to 2.1.11

## [4.2.1](https://github.com/dao-xyz/peerbit/compare/stream-v4.2.0...stream-v4.2.1) (2025-02-09)

### Bug Fixes

- waitFor self resolves immediately ([4d8f105](https://github.com/dao-xyz/peerbit/commit/4d8f105c9ba1a48e01f43c5f3f200c60e563835b))

## [4.2.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.1.4...stream-v4.2.0) (2025-01-17)

### Features

- allow publihing to neighbour and also setting message recipent ([e188d55](https://github.com/dao-xyz/peerbit/commit/e188d558437eed88d6acd46b3b2db8ece51bf10f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.1.0 to 2.1.1
    - @peerbit/crypto bumped from 2.3.2 to 2.3.3
    - @peerbit/stream-interface bumped from ^5.1.1 to ^5.1.2

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/stream-v4.1.3...stream-v4.1.4) (2024-12-30)

### Bug Fixes

- vite 6 ([39e4541](https://github.com/dao-xyz/peerbit/commit/39e4541074a2d3f8ab03b3ce01947aaad7f31a99))

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.1.2...stream-v4.1.3) (2024-12-28)

### Bug Fixes

- handle intermediate relay route state correctly ([a8e4ed5](https://github.com/dao-xyz/peerbit/commit/a8e4ed58c8fc1e57da40bb02e31a68abb4369235))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.9 to 2.1.10

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.1.1...stream-v4.1.2) (2024-10-28)

### Bug Fixes

- update libp2p ([c679a0d](https://github.com/dao-xyz/peerbit/commit/c679a0df22e2c2927421f16ff7ddd061e514a28a))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.8 to 2.1.9

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/stream-v4.1.0...stream-v4.1.1) (2024-10-28)

### Bug Fixes

- always negotiateFully to ensure streams are usuable when ready ([7295b96](https://github.com/dao-xyz/peerbit/commit/7295b96ad64615815736f27d06d779cd874b0e90))
- make sure old routes that are added after new are expired ([2636260](https://github.com/dao-xyz/peerbit/commit/26362603b1758a77786eff7c90a5d911e3458d53))
- return type for getPublicKey ([74b99cb](https://github.com/dao-xyz/peerbit/commit/74b99cb0f2bb9b9f5d626da044b9e74dcef1000a))
- update libp2p ([c577601](https://github.com/dao-xyz/peerbit/commit/c577601f95d1db6de37a40c5367806ad6dbe15f7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.1.0 to ^5.1.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.7 to 2.1.8

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.10...stream-v4.1.0) (2024-10-19)

### Features

- add method for resolving publickey from hash ([8ec159b](https://github.com/dao-xyz/peerbit/commit/8ec159b3df85eb5cf6aad57181c4b425e147872a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.0.5 to ^5.1.0

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.9...stream-v4.0.10) (2024-10-13)

### Bug Fixes

- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.6 to 2.1.7

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.8...stream-v4.0.9) (2024-10-11)

### Bug Fixes

- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.1 to 2.3.2
    - @peerbit/stream-interface bumped from ^5.0.4 to ^5.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.5 to 2.1.6

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.7...stream-v4.0.8) (2024-09-01)

### Bug Fixes

- bump libp2p ([b064d22](https://github.com/dao-xyz/peerbit/commit/b064d228eaf7da2ef9da3dff95616dc00a31d9de))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.3.0 to 2.3.1
    - @peerbit/stream-interface bumped from ^5.0.3 to ^5.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.4 to 2.1.5

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.6...stream-v4.0.7) (2024-07-31)

### Bug Fixes

- add missing dependency ([baf2750](https://github.com/dao-xyz/peerbit/commit/baf275084398b6919627662c454113d69c10b52c))
- remove logging messages for closing events ([5a4ff82](https://github.com/dao-xyz/peerbit/commit/5a4ff826eabb63eb7236d7c7940271b131487b33))
- sequalize outbound stream creation ([375252f](https://github.com/dao-xyz/peerbit/commit/375252fe5387c01f1d93a4849231bac9c5ef7993))

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.5...stream-v4.0.6) (2024-07-20)

### Bug Fixes

- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- update borsh ([7d9bc1b](https://github.com/dao-xyz/peerbit/commit/7d9bc1b7b321ce5d3d74d12019ff51ff68eb047d))
- update libp2p ([87c3374](https://github.com/dao-xyz/peerbit/commit/87c33746b3fe9643327f7b7229e97c7028b8f844))

### Documentation

- add protocol info ([218a5bb](https://github.com/dao-xyz/peerbit/commit/218a5bb2ba2c6c254343a8299ef0528393872fef))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.6 to 2.1.0
    - @peerbit/crypto bumped from 2.2.0 to 2.3.0
    - @peerbit/stream-interface bumped from ^5.0.2 to ^5.0.3
    - @peerbit/logger bumped from ^1.0.2 to ^1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.3 to 2.1.4

## [4.0.5](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.4...stream-v4.0.5) (2024-02-26)

### Bug Fixes

- prevent pending timeout when seek publishing when no neighbours are present ([c88fe07](https://github.com/dao-xyz/peerbit/commit/c88fe07a3978f4cdbea90694dea13f2d6d0229ef))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.7 to 2.2.0
    - @peerbit/stream-interface bumped from ^5.0.1 to ^5.0.2

## [4.0.4](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.3...stream-v4.0.4) (2024-02-10)

### Bug Fixes

- update libp2p ([46bfe1b](https://github.com/dao-xyz/peerbit/commit/46bfe1bf513c5932eee8428f9390509978e09f43))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.2 to 2.1.3

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.2...stream-v4.0.3) (2024-02-02)

### Bug Fixes

- ignore write errors on close ([11cd158](https://github.com/dao-xyz/peerbit/commit/11cd158f9fd7b186353d871942eef3bc34bbc9da))

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/stream-v4.0.1...stream-v4.0.2) (2024-02-02)

### Bug Fixes

- add id option when publishing ([739b39a](https://github.com/dao-xyz/peerbit/commit/739b39a48f5d8ab3b74545d93789bd9a1d45a2ed))
- typo ([1d9dac1](https://github.com/dao-xyz/peerbit/commit/1d9dac16f1f6e641d0741059e86a8b625f3e29ca))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^5.0.0 to ^5.0.1

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/stream-v3.1.2...stream-v4.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- discrete message prioritization protocol

### Features

- discrete message prioritization protocol ([33af845](https://github.com/dao-xyz/peerbit/commit/33af8455ddf918e04a3832b50e27e51700994a76))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^3.0.9 to ^4.0.0

## [3.1.2](https://github.com/dao-xyz/peerbit/compare/stream-v3.1.1...stream-v3.1.2) (2024-01-30)

### Bug Fixes

- just do relay activities on old routes ([d9a2b2c](https://github.com/dao-xyz/peerbit/commit/d9a2b2cc231c86ff3a4112a05e2c7e85e310376e))
- reduce route retention period ([c8ad5e1](https://github.com/dao-xyz/peerbit/commit/c8ad5e1b5613202cede265f57d5be37fcb53c23d))

## [3.1.1](https://github.com/dao-xyz/peerbit/compare/stream-v3.1.0...stream-v3.1.1) (2024-01-28)

### Bug Fixes

- dont throw error when getting size after pushable end or error ([6efc72b](https://github.com/dao-xyz/peerbit/commit/6efc72bfa8536602f062b252af1187552bea2819))

## [3.1.0](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.11...stream-v3.1.0) (2024-01-27)

### Features

- higher prioritization for message with Seed, Acknowledge, Trace message modes ([3759be6](https://github.com/dao-xyz/peerbit/commit/3759be62dbe3456709bf7ccffa455330acf4fa65))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.1 to 2.1.2

## [3.0.11](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.10...stream-v3.0.11) (2024-01-26)

### Bug Fixes

- don't remove route to unresponsive neighbour until connection drop ([734419e](https://github.com/dao-xyz/peerbit/commit/734419ece5bc344e2526716422b8f6c756db8e1a))
- log if stream already exist, instead of terminating it ([a035365](https://github.com/dao-xyz/peerbit/commit/a03536510291cfe850c1aaeb3307e75a50e4a617))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^3.0.8 to ^3.0.9

## [3.0.10](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.9...stream-v3.0.10) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 2.1.6 to 2.1.7
    - @peerbit/stream-interface bumped from ^3.0.7 to ^3.0.8
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.0 to 2.1.1

## [3.0.9](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.8...stream-v3.0.9) (2024-01-22)

### Bug Fixes

- onPeerDisconnected remove route connection before emitting goodbyes to other ([e493984](https://github.com/dao-xyz/peerbit/commit/e493984ddac5bf3de2edbbd53d8d293403ff5d28))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^3.0.6 to ^3.0.7

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.7...stream-v3.0.8) (2024-01-21)

### Bug Fixes

- dont listen for unreachable events on relayed messages ([64aab0b](https://github.com/dao-xyz/peerbit/commit/64aab0b7628fa1d8e4e39ba5c4a7260b5cb308ac))

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.6...stream-v3.0.7) (2024-01-20)

### Bug Fixes

- check if neighbours are reachable even if the connection closes ([436ed2e](https://github.com/dao-xyz/peerbit/commit/436ed2ecac75ae1dd71d0508d923a1aaa428d6b0))
- re-seek alternative routes on neighbour connection drop ([f2adc12](https://github.com/dao-xyz/peerbit/commit/f2adc1298c489f1f6624fa3e401d3e96ef17d5fd))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.6 to 2.1.0

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.5...stream-v3.0.6) (2024-01-19)

### Bug Fixes

- make sure stream bandwidth tracker to eventually ([f49e1c4](https://github.com/dao-xyz/peerbit/commit/f49e1c4e7b7266cfba8914df7ecf4456c68a677d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.5 to 2.0.6
    - @peerbit/crypto bumped from 2.1.5 to 2.1.6
    - @peerbit/stream-interface bumped from ^3.0.5 to ^3.0.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.5 to 2.0.6

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.4...stream-v3.0.5) (2024-01-18)

### Bug Fixes

- cleanly close protocol ([7bb41fc](https://github.com/dao-xyz/peerbit/commit/7bb41fc8f148d5ff6f32f6e8824556d0e585aea2))
- don't log NotStarted errors when relaying ([057762a](https://github.com/dao-xyz/peerbit/commit/057762a72873d9a26a615a8631607254b891cf94))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^3.0.4 to ^3.0.5

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.3...stream-v3.0.4) (2024-01-17)

### Bug Fixes

- make bandwidth tracker to reset to 0 after a while ([ec552c9](https://github.com/dao-xyz/peerbit/commit/ec552c903e993223fe86fc14e74aadc3359ee8e7))
- update borsh ([cb1429a](https://github.com/dao-xyz/peerbit/commit/cb1429a22dfa304a83164678b2926d4325aa4eaf))
- update inbound and outbound limits ([a2f2495](https://github.com/dao-xyz/peerbit/commit/a2f249570f1c8cc7ad6e2f5f3acc715968172e7d))
- use NotStartedError ([5a15540](https://github.com/dao-xyz/peerbit/commit/5a155406ab5782f84dfc73ccec78333528f566f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.4 to 2.0.5
    - @peerbit/crypto bumped from 2.1.4 to 2.1.5
    - @peerbit/stream-interface bumped from ^3.0.3 to ^3.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.4 to 2.0.5

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.2...stream-v3.0.3) (2024-01-16)

### Bug Fixes

- improved route invalidation ([2467ff7](https://github.com/dao-xyz/peerbit/commit/2467ff7d59e7c7319dd15930474c28da53e49f06))
- lower default seek timeout ([5d28120](https://github.com/dao-xyz/peerbit/commit/5d281204f367eb6a3b524f6c12c12ddde19d91a5))
- move movering average tracker to time package ([0376928](https://github.com/dao-xyz/peerbit/commit/0376928b6929e97366e993ca3e927348d804ae32))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.3 to 2.0.4
    - @peerbit/crypto bumped from 2.1.3 to 2.1.4
    - @peerbit/stream-interface bumped from ^3.0.2 to ^3.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.3 to 2.0.4

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/stream-v3.0.0...stream-v3.0.1) (2024-01-12)

### Bug Fixes

- rm log ([e297925](https://github.com/dao-xyz/peerbit/commit/e297925ce22aab8da1c2e17a8e1c1c3e96b5ea72))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.1 to 2.0.2
    - @peerbit/crypto bumped from 2.1.1 to 2.1.2
    - @peerbit/stream-interface bumped from ^3.0.0 to ^3.0.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.1 to 2.0.2

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.6...stream-v3.0.0) (2024-01-10)

### ⚠ BREAKING CHANGES

- use session info to invalidate routes

### Bug Fixes

- ensure routes.remove only returns unreachable targets ([bc42787](https://github.com/dao-xyz/peerbit/commit/bc4278790662052feee09515d77c2fb0fd5afe2a))
- use session info to invalidate routes ([390112a](https://github.com/dao-xyz/peerbit/commit/390112a6e567ebd1085fdb2a8e1176c08dc43875))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^2.0.2 to ^3.0.0

## [2.0.6](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.5...stream-v2.0.6) (2024-01-08)

### Bug Fixes

- add p-queue dep ([587427f](https://github.com/dao-xyz/peerbit/commit/587427f8194e74664e3318722d8c9af36b3f94cf))

## [2.0.5](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.4...stream-v2.0.5) (2024-01-08)

### Bug Fixes

- continously update and invalidate routes ([26b424b](https://github.com/dao-xyz/peerbit/commit/26b424b3616869f6c10260a04817167b03d431a1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 2.0.0 to 2.0.1
    - @peerbit/crypto bumped from 2.1.0 to 2.1.1
    - @peerbit/stream-interface bumped from ^2.0.1 to ^2.0.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.0 to 2.0.1

## [2.0.4](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.3...stream-v2.0.4) (2024-01-03)

### Bug Fixes

- canRelayTrue by default ([6af9d9f](https://github.com/dao-xyz/peerbit/commit/6af9d9fc3af10fab936da6e2c4677f429796a9e1))

## [2.0.3](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.2...stream-v2.0.3) (2024-01-02)

### Bug Fixes

- waitFor behaviour, only wait for reachable ([9935618](https://github.com/dao-xyz/peerbit/commit/9935618a8969e448775f7baab2773dc6e1034ace))

## [2.0.1](https://github.com/dao-xyz/peerbit/compare/stream-v2.0.0...stream-v2.0.1) (2023-12-31)

### Bug Fixes

- add wildcard dependency on test lib ([17ee002](https://github.com/dao-xyz/peerbit/commit/17ee002b7417e45a7c45dba280d02d07e5a14c27))
- remove stream dep ([c632688](https://github.com/dao-xyz/peerbit/commit/c6326885b27ddabe5d9dca436ab3f238bcc87820))

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.20...stream-v2.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- refactor delivery modes
- lazy stream routing protocol

### Features

- add connection pruner in pubsub ([8b4c095](https://github.com/dao-xyz/peerbit/commit/8b4c095b6073ebb454be3370420d372ab77dcaf9))
- add countAll method for routes ([e5d19a3](https://github.com/dao-xyz/peerbit/commit/e5d19a3e6fe700a2aa4cc108e01d2ae9c8df268d))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))
- refactor delivery modes ([9b366c0](https://github.com/dao-xyz/peerbit/commit/9b366c037521ddd9f80315836585e8d8fe587a09))

### Bug Fixes

- assert paths ([4f35dd2](https://github.com/dao-xyz/peerbit/commit/4f35dd2bc5ba2941a7270e7f931751338d156724))
- cleanup comments ([21cca12](https://github.com/dao-xyz/peerbit/commit/21cca1216499a4db430de7e093e6f4c31e0fcef6))
- clear healtcheck on reconnect ([035d47c](https://github.com/dao-xyz/peerbit/commit/035d47cc446293b0d9de3ce1c7eb58b66d4e75e7))
- collect uniqueAcks by message id ([3e6976b](https://github.com/dao-xyz/peerbit/commit/3e6976bc636e08d4b1221f141f8fe1d6564f214e))
- correctly handle ack cache cb ([ab1f8ce](https://github.com/dao-xyz/peerbit/commit/ab1f8ce9a456955afd9503578b4b5861c23a4512))
- correctly handle routing when doing ack delivery ([a22021c](https://github.com/dao-xyz/peerbit/commit/a22021c85bd6c7cb9f831f9a8fa54161c1095dc5))
- correctly ignore already seen messages ([3bf4fec](https://github.com/dao-xyz/peerbit/commit/3bf4fec81da428874259b0b1fe0344b76fd867f0))
- disable route updates for redundance message checks ([241d009](https://github.com/dao-xyz/peerbit/commit/241d00916338c67a1ce9f1e2a565fafc18abb4af))
- don't process messages if closed ([0888f53](https://github.com/dao-xyz/peerbit/commit/0888f53509864ead2c9addcbff9f546acc685e5d))
- don't wait for readable ([854ced3](https://github.com/dao-xyz/peerbit/commit/854ced33799c84dea54c888d73c63e29289353a0))
- dont process messages if not started ([6275062](https://github.com/dao-xyz/peerbit/commit/6275062b6a4e1425b48ed9dc3cde8e6e21df75bf))
- force messages to be provessed slowly to ensure topology ([8a2b69e](https://github.com/dao-xyz/peerbit/commit/8a2b69e8c0707a72aac0906c506b82918569d6fb))
- increase seek timeout ([d4cf164](https://github.com/dao-xyz/peerbit/commit/d4cf1641774f1f559c5da6e564bfb17c47fedd1c))
- prevent route loss on commit on target route ([087e38b](https://github.com/dao-xyz/peerbit/commit/087e38b82b44489dd0454eb4ab09b01e8a7c92be))
- remove log ([7768e13](https://github.com/dao-xyz/peerbit/commit/7768e139913ab03fc429ebc4c1fcfcd499e81a51))
- remove log ([b6e92fe](https://github.com/dao-xyz/peerbit/commit/b6e92fed444fadad38e00b0950b8995b7165b559))
- rm comment ([9bde1a8](https://github.com/dao-xyz/peerbit/commit/9bde1a86f71d3e8e5e8d93be3a5ac4d75c05840f))
- test add delay ([410be43](https://github.com/dao-xyz/peerbit/commit/410be43bcec5de21051d39713a26aa23dbd0ff45))
- test add delay ([daa9a13](https://github.com/dao-xyz/peerbit/commit/daa9a13a782271e059adb3a807ea188c97572ce2))
- try to dial directly through all neighbours ([63802e4](https://github.com/dao-xyz/peerbit/commit/63802e4a133f1f4065e6320d0d4d95dc1ea7e906))
- update libp2p ([d555de1](https://github.com/dao-xyz/peerbit/commit/d555de1e3c3f306277cb1cdc22b69a9c3ffd3f86))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- update routing periodically ([e4f52df](https://github.com/dao-xyz/peerbit/commit/e4f52dfb9364e7ad251299f942ab3756bbdc6708))
- update vite ([371bb8b](https://github.com/dao-xyz/peerbit/commit/371bb8b089873df36ff9e591b67046a7e8dab6ea))
- use yamux ([8dd2dac](https://github.com/dao-xyz/peerbit/commit/8dd2dac5bf19e5fa6cbe2fb3ed89197af896ffc3))
- wait for peer check ([a6a48e9](https://github.com/dao-xyz/peerbit/commit/a6a48e9d3456cdc2c42313d815f2a7a5ab62d5ef))
- wait for routes ([e744096](https://github.com/dao-xyz/peerbit/commit/e7440963bd8b37e88599ccffbd261e34db58a52b))
- wait until timeout for relayed ACKs ([398105e](https://github.com/dao-xyz/peerbit/commit/398105e7b39d56da2cf503f1f31365e91e47b72c))
- waitFor timeout ([5407016](https://github.com/dao-xyz/peerbit/commit/540701683aed5227e165442440d15766641d057a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.1.1 to 2.0.0
    - @peerbit/crypto bumped from 1.0.10 to 2.0.0
    - @peerbit/stream-interface bumped from ^1.0.11 to ^2.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.8 to 2.0.0

## [1.0.20](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.19...stream-v1.0.20) (2023-09-24)

### Bug Fixes

- don't wait for direct dials ([89fd6ba](https://github.com/dao-xyz/peerbit/commit/89fd6ba557806fc8a8229006099b9ca654eb9fe4))

## [1.0.19](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.18...stream-v1.0.19) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.9 to 1.0.10
    - @peerbit/stream-interface bumped from ^1.0.10 to ^1.0.11
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.7 to 1.0.8

## [1.0.18](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.17...stream-v1.0.18) (2023-09-13)

### Bug Fixes

- correctly return on missing protocols ([105bc24](https://github.com/dao-xyz/peerbit/commit/105bc2476b661e02d3e7fab8d5a11ac0c11c37f1))
- refactor test ([39ce150](https://github.com/dao-xyz/peerbit/commit/39ce150222f760707cb690b7e7784ac3a33b6c28))

## [1.0.17](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.16...stream-v1.0.17) (2023-09-12)

### Bug Fixes

- only listen to webrtc connection-open events ([8c8718a](https://github.com/dao-xyz/peerbit/commit/8c8718a81ff44fb03a948bc284429123a05945dd))
- wait for webrtc directions to support protocol ([987c457](https://github.com/dao-xyz/peerbit/commit/987c457707cf7e6c7e4239f67720dab358ac0815))

## [1.0.16](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.15...stream-v1.0.16) (2023-09-10)

### Bug Fixes

- listen for new connections outside topology to capture webrtc connection ([5a50682](https://github.com/dao-xyz/peerbit/commit/5a50682e5b1e9fd1d77c1d2bfc1d29bea908d608))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.1.0 to 1.1.1
    - @peerbit/crypto bumped from 1.0.8 to 1.0.9
    - @peerbit/stream-interface bumped from ^1.0.9 to ^1.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.6 to 1.0.7

## [1.0.15](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.14...stream-v1.0.15) (2023-09-07)

### Bug Fixes

- allow incoming streams to run on transient connection ([ece5005](https://github.com/dao-xyz/peerbit/commit/ece5005fbaaf32fe82cb0456f56b05d841f494b9))

## [1.0.14](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.13...stream-v1.0.14) (2023-09-06)

### Bug Fixes

- handle overflow from invalid payload decoding ([d19b2e7](https://github.com/dao-xyz/peerbit/commit/d19b2e79597111cc47592e85d577d8456571c4b2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.7 to 1.0.8
    - @peerbit/stream-interface bumped from ^1.0.8 to ^1.0.9

## [1.0.13](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.12...stream-v1.0.13) (2023-09-06)

### Bug Fixes

- update to 0.46.9 ([f6bf439](https://github.com/dao-xyz/peerbit/commit/f6bf4398e4caf7472cdfa4296990d0518c295e4c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.6 to 1.0.7
    - @peerbit/stream-interface bumped from ^1.0.7 to ^1.0.8
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.5 to 1.0.6

## [1.0.12](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.11...stream-v1.0.12) (2023-09-03)

### Bug Fixes

- prevent slow writes to block fast writes ([b01eecc](https://github.com/dao-xyz/peerbit/commit/b01eeccf992bbda45886644df352e7accf66c819))

## [1.0.11](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.10...stream-v1.0.11) (2023-09-03)

### Bug Fixes

- downgrade to libp2p 0.46.6 ([bd7418e](https://github.com/dao-xyz/peerbit/commit/bd7418e0f36867ea5995abde98ecfd3880ccfaaf))

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.5

## [1.0.10](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.9...stream-v1.0.10) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.2 to 1.1.0
    - @peerbit/crypto bumped from 1.0.5 to 1.0.6
    - @peerbit/stream-interface bumped from ^1.0.6 to ^1.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

## [1.0.8](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.7...stream-v1.0.8) (2023-08-06)

### Bug Fixes

- typo change recieve to receive ([9b05cfc](https://github.com/dao-xyz/peerbit/commit/9b05cfc9220f6d8206626f5208724e3d0f34abe2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.4 to 1.0.5
    - @peerbit/stream-interface bumped from ^1.0.5 to ^1.0.6

## [1.0.7](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.6...stream-v1.0.7) (2023-07-28)

### Bug Fixes

- fix graphology version ([aa549c9](https://github.com/dao-xyz/peerbit/commit/aa549c9a1fcfb0b78ba30a9a555e5e952634681b))

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.5...stream-v1.0.6) (2023-07-18)

### Bug Fixes

- correctly ignore undefined stream ([b297c19](https://github.com/dao-xyz/peerbit/commit/b297c190dde46617a158e8bd5bb182ac5dbe71af))
- refactor ([751a3f3](https://github.com/dao-xyz/peerbit/commit/751a3f365f405b332a227203f65d4b3e278ca49d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.1 to 1.0.2
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
    - @peerbit/stream-interface bumped from ^1.0.4 to ^1.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.1 to 1.0.2

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.4...stream-v1.0.5) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 1.0.0 to 1.0.1
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
    - @peerbit/stream-interface bumped from ^1.0.3 to ^1.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.0 to 1.0.1

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.3...stream-v1.0.4) (2023-06-30)

### Bug Fixes

- purge old hellos ([46da9dc](https://github.com/dao-xyz/peerbit/commit/46da9dc22e7c94d12c61cc0b5ffc4d1eff487300))

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/stream-v1.0.2...stream-v1.0.3) (2023-06-29)

### Bug Fixes

- peer stream event types ([7607d7d](https://github.com/dao-xyz/peerbit/commit/7607d7de837813441a81f477b91ceeaba65a108f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream-interface bumped from ^1.0.2 to ^1.0.3

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- rename org on utility modules
- reuse pubsub message id on rpc messages
- client abstraction

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))
- reuse pubsub message id on rpc messages ([57bede7](https://github.com/dao-xyz/peerbit/commit/57bede71cd822c71b439bd8011b6f25bff1da5cb))

### Bug Fixes

- rename org on utility modules ([0e09c8a](https://github.com/dao-xyz/peerbit/commit/0e09c8a29487205e02e45cc7f1e214450f96cb38))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 0.0.7 to 1.0.0
    - @peerbit/crypto bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.0

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-stream-v1.0.3...libp2p-direct-stream-v1.0.4) (2023-06-15)

### Bug Fixes

- bump dependencies ([8a8fd44](https://github.com/dao-xyz/peerbit/commit/8a8fd440149a966337382db77afe1071141e5c74))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/cache bumped from 0.0.6 to 0.0.7
    - @peerbit/crypto bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-stream-v1.0.0-alpha1...libp2p-direct-stream-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))
- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

## [1.0.0-alpha1](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-stream-v1.0.0-alpha1...libp2p-direct-stream-v1.0.0-alpha1) (2023-06-14)

### Bug Fixes

- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- simplified identity handling

### Features

- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped from 0.1.16 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 0.5.3 to 1.0.0-alpha1

## @peerbit/stream [0.5.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/stream@0.5.2...@peerbit/stream@0.5.3) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/cache:** upgraded to 0.0.6
- **@peerbit/crypto:** upgraded to 0.1.16
- **@peerbit/libp2p-test-utils:** upgraded to 0.5.3
