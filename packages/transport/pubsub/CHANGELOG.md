# Changelog

## 5.4.18

### Patch Changes

- [#1586](https://github.com/dao-xyz/peerbit/pull/1586) [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep pending persisted-receipt readiness confirmations alive across unchanged replication snapshots. Batch one-shot provider announcements on negotiated fanout streams, with individual announcements for older trackers.

- [#1572](https://github.com/dao-xyz/peerbit/pull/1572) [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover a live topic root after a relay reconnects by checking for a fresh signed reply before joining the shard. This avoids waiting for the next lease renewal when peers disagree on the root.

- Updated dependencies [[`d4b12d0`](https://github.com/dao-xyz/peerbit/commit/d4b12d0cd045973063236360f645de9d03599b8f), [`7e5463d`](https://github.com/dao-xyz/peerbit/commit/7e5463d4377a218b40de69a869e7000c15563d0f)]:
  - @peerbit/stream@5.2.8

## 5.4.17

### Patch Changes

- [#1548](https://github.com/dao-xyz/peerbit/pull/1548) [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - `FanoutTree.announceProvider` and `announceProviders` accept a `signal` that cancels the announcement, including a pending bootstrap dial and a control send that waits for queue capacity. Stopping the service still cancels it as well.

## 5.4.16

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87), [`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/any-store-interface@1.1.5
  - @peerbit/time@3.0.2
  - @peerbit/stream@5.2.7

## 5.4.15

### Patch Changes

- [#1492](https://github.com/dao-xyz/peerbit/pull/1492) [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop provider queries from renewing cached provider hints that no tracker reported again. When the cache held fewer candidates than requested, `queryProviderCandidates` stored every merged candidate, cached hints included, with a new expiry, so repeated queries kept a stopped provider listed indefinitely. A tracker's directory is the same cache, so a tracker that queried one of its own namespaces kept announced providers past their announce TTL and served them to other peers. Now only providers in a fresh tracker reply are renewed, with the requested `cacheTtlMs` as before; other cached hints keep their expiry. The cache also keeps the addresses from a fresh reply instead of overwriting them with the older cached copy.

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- [#1495](https://github.com/dao-xyz/peerbit/pull/1495) [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retire a provider query's request records and cancel its unsent query frames when `queryProviderCandidates` (and so `queryProviders`) ends by reply timeout, caller abort or service stop. Before, an abort or a stop left the request records behind. A query frame still being signed at a reply timeout or an abort was sent after the query had returned, and one still being signed at a stop failed as an unhandled promise rejection. A query send that throws, for example when signing fails, now rejects the awaited query with that error at once and cancels the query's other tracker attempts, so their answers are not returned. Before, the error was an unhandled promise rejection, which ends a Node.js process by default, and the query waited for its reply timeout, then resolved with the other trackers' answers. Delivery failures still do not fail a query, a tracker that does not answer in time still adds no candidates, and default timeouts are unchanged.

- [#1542](https://github.com/dao-xyz/peerbit/pull/1542) [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop closing a healthy connection after an event-loop stall. When several fanout channels were joining through the same peer, one stall fired all of their join-request timers in the same tick. Each timeout counted toward that peer's reset threshold, so the join loop closed the connection to a peer that was still answering. Join timeouts now count once per request window, however many channels were waiting, and an answer that arrives before its request times out starts the count over. The connection is reset after three consecutive windows in which nothing arrived from the peer, or after six consecutive windows with no answer in time while the peer keeps sending other frames (a connection that loses or badly delays only our frames).

  Resets of an unresponsive peer take longer. With the default join timing, a silent peer is reset after about 14 s however many channels join through it (before, three channels timing out together reset it after about 2 s). A peer that keeps sending frames but answers no join in time is reset after about 32 s (before, about 14 s with one channel joining and about 2 s with three). That now includes a peer whose answers all come after the join timeout: before, with one channel joining, such a peer was never reset if its answers came less than about 14 s late.

- [#1532](https://github.com/dao-xyz/peerbit/pull/1532) [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prefer ready bootstrap trackers for provider announcements so unavailable trackers do not delay block admission while a live tracker is available.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`abd53f2`](https://github.com/dao-xyz/peerbit/commit/abd53f2f09ae4cf4fe7fea57760edd17fff13ad7)]:
  - @peerbit/crypto@3.1.8
  - @peerbit/logger@2.0.4
  - @peerbit/pubsub-interface@5.2.4
  - @peerbit/stream@5.2.6
  - @peerbit/stream-interface@6.0.18

## 5.4.14

### Patch Changes

- [#1509](https://github.com/dao-xyz/peerbit/pull/1509) [`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Apply the existing per-address dial timeout and lifecycle cancellation to fanout bootstrap and candidate connections even without join diagnostics. Dialing and stream readiness share the same abort budget, so best-effort provider announcements do not wait indefinitely on an abort-aware bootstrap dial. Provider hooks remain awaited, and bootstrap selection and registration policies are unchanged.

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- [#1494](https://github.com/dao-xyz/peerbit/pull/1494) [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel fanout control sends when message creation outlives the sending service, preventing provider-watch teardown from publishing after shutdown. Do not renew closed provider watches after pending bootstrap discovery completes, or let obsolete cleanup unsubscribe a replacement watch after restart. Active-service errors and awaited cancellation remain observable.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221), [`d666bc6`](https://github.com/dao-xyz/peerbit/commit/d666bc6de100c49333323d5a7981a77affcc4d32), [`04d6450`](https://github.com/dao-xyz/peerbit/commit/04d6450c01ecaef4c23c5a299d7e4feb6d2eaf58), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/logger@2.0.3
  - @peerbit/pubsub-interface@5.2.3
  - @peerbit/stream@5.2.5
  - @peerbit/stream-interface@6.0.17

## 5.4.13

### Patch Changes

- [#1479](https://github.com/dao-xyz/peerbit/pull/1479) [`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Ignore relayed unavailability hints for subscribers with a live bidirectional direct stream, while preserving explicit unsubscribe and disconnected-peer cleanup.

## 5.4.12

### Patch Changes

- [#1502](https://github.com/dao-xyz/peerbit/pull/1502) [`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Re-register the fanout tree's underlay `peer:disconnect` listener when the service starts again after `stop()`, so a restarted instance handles peer disconnects again.

## 5.4.11

### Patch Changes

- [#1496](https://github.com/dao-xyz/peerbit/pull/1496) [`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound fanout state that bootstrap trackers and relays accumulate from remote peers. Per-key control metrics for keys without an open channel now live in a capped LRU. Provider control frames, which are keyed per provider namespace (often one per block), now count into a single aggregate, so a long-running relay no longer keeps metrics for every block it ever saw. Provider watch registrations are capped and dropped when the watching peer disconnects. Provider namespace names are capped, and so are per-channel ingress token buckets on long-lived roots. Counters for open channels are unchanged and remain readable after close.

## 5.4.10

### Patch Changes

- [#1476](https://github.com/dao-xyz/peerbit/pull/1476) [`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover idle fanout channels whose parent stops responding while its transport still appears open. Reuse the existing join loop and parent-probe protocol, requiring two consecutive missed probes of the same attachment before rejoining. Healthy full parents remain attached, and late results cannot detach replacement channels or streams.

  Bound parent probes across signing, sending and reply waits; cancel outstanding work and reject replies from the wrong or superseded stream.

  Ignore delayed kicks from former parents or superseded streams so they cannot detach a replacement attachment.

  Distinguish current-parent health probes from proactive upgrade probes in diagnostic counters and benchmark policy checks, while retaining total traffic and control-cost accounting.

- [#1475](https://github.com/dao-xyz/peerbit/pull/1475) [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Re-announce local subscriptions after shard attachment or child attachment, coalesce recovery work, and apply signed root-claim batches before remapping shards. Announce successful shard subscriptions independently when another shard join fails. Exchange signed subscription state with direct neighbours so bootstrap/dial root-policy differences do not prevent direct discovery, while preserving configured roots and lifecycle fencing.

  Retain bounded unsubscribe timestamps so delayed Subscribe messages from the other delivery path cannot immediately restore a departed subscription. Clear these timestamps when the local topic is removed or the service stops.

- [#1478](https://github.com/dao-xyz/peerbit/pull/1478) [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover automatic shard discovery from stale relay-learned root leases with bounded, coalesced reachability checks. Preserve signed claims and replay protection, configured root policy, and cancelled opening ownership while remapping unreachable origins locally.

- Updated dependencies [[`9e23a57`](https://github.com/dao-xyz/peerbit/commit/9e23a570147e7efaafba19d998c05a6a101dd1be)]:
  - @peerbit/stream@5.2.4

## 5.4.9

### Patch Changes

- [#1463](https://github.com/dao-xyz/peerbit/pull/1463) [`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep ephemeral fanout idle timers owned by their exact channel and lifecycle. Prevent pending publish completions from rearming timers during shutdown or touching replacement channels after restart, and ignore stale timer callbacks without changing idle deadlines or delivery behavior.

## 5.4.8

### Patch Changes

- [#1452](https://github.com/dao-xyz/peerbit/pull/1452) [`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Renew subscription batching after a completed stop/start of the same service. Preserve queued reference counts on repeated start, and prevent already-flushing subscription announcements from publishing to or closing a replacement lifecycle's fanout channel.

## 5.4.7

### Patch Changes

- [#1451](https://github.com/dao-xyz/peerbit/pull/1451) [`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fence fanout payload verification, dispatch and reply fallbacks to their exact channel and lifecycle. Stale verification cannot update peer sessions or consume the replacement channel's dedupe slot. Observe asynchronous payload failures while suppressing only expected not-started errors after their owner becomes stale; active and unexpected failures remain logged.

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/stream@5.2.3

## 5.4.6

### Patch Changes

- [#1436](https://github.com/dao-xyz/peerbit/pull/1436) [`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Keep same-identity stream replacements independent of obsolete close, reader, and
  disconnect callbacks. Preserve negotiated session state and reattach pubsub
  readiness listeners to the replacement. Pending retired closes remain bounded
  and owned by the network shutdown barrier.
- Updated dependencies [[`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b), [`284f5c0`](https://github.com/dao-xyz/peerbit/commit/284f5c026574983dea2f7a041b96b9f14fd45251)]:
  - @peerbit/stream@5.2.2

## 5.4.5

### Patch Changes

- [#1407](https://github.com/dao-xyz/peerbit/pull/1407) [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Prefer live fanout join candidates, bound cold-open dial, join, and topic-root
  query waits by overall deadlines, keep proactive shard-host scans local and
  bounded, suppress a directly departed origin's current signed auto-root claim,
  and expose aggregate fanout-open profile diagnostics.

## 5.4.4

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store-interface@1.1.4

## 5.4.3

### Patch Changes

- [#1357](https://github.com/dao-xyz/peerbit/pull/1357) [`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Add session-bound persisted delivery receipts so document and shared-log writers
  can wait for an exact entry to be crash-safe on a requested number of current
  remote replicas before retiring. Level-backed block stores and SQLite index
  stores now expose the durability barriers required to issue these receipts;
  backends without the complete barrier set fail closed. Independent
  payload-only append batches also retain their replication metadata, so remote
  peers can admit and persist every entry in the batch. Persisted delivery also
  reuses one native full-replica routing plan across gid-independent batches.
  Multi-block provider discovery now publishes one renewable log-wide lease while
  retaining batched, wire-compatible per-CID announcements for mixed-version
  readers.
- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/any-store-interface@1.1.3

## 5.4.2

### Patch Changes

- [#1263](https://github.com/dao-xyz/peerbit/pull/1263) [`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Refresh the libp2p stack to a single deduplicated resolution.

  The lockfile held every libp2p package at the floor of its own caret range, so
  `@libp2p/interface` sat at 3.1.1 while the current stack is on 3.2.5. Updating
  the family in one resolution moves `libp2p` to 3.3.8, `@libp2p/webrtc` to
  6.0.29, and `@libp2p/interface` to a single 3.2.5 copy, which removes the
  duplicate branded `Transport` type that made an isolated webrtc bump fail.

  `uint8arraylist` and `it-length-prefixed` move to their v3/v11 lines to match,
  and the `node-datachannel` override is dropped: webrtc 6.0.29 requires a
  prebuilt `^0.32.3` on its own, so the workspace now resolves what a consumer of
  the published manifests already resolved.

  No source or public API changes.

- Updated dependencies [[`6e13606`](https://github.com/dao-xyz/peerbit/commit/6e1360642fe2e31f5996ab3dcddb877401f4f6b1)]:
  - @peerbit/crypto@3.1.6
  - @peerbit/logger@2.0.2
  - @peerbit/pubsub-interface@5.2.2
  - @peerbit/stream-interface@6.0.16
  - @peerbit/stream@5.2.1

## 5.4.1

### Patch Changes

- [#1212](https://github.com/dao-xyz/peerbit/pull/1212) [`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Use authenticated replication-info V2 by default while retaining legacy fallback for explicit pre-v10 compatibility opens, bind subscription events to their signed transport generation so reconnect handshakes cannot inherit stale capabilities, and establish both document-index and shared-log topics before reporting peer readiness.

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub-interface@5.2.1

## 5.4.0

### Minor Changes

- [#1167](https://github.com/dao-xyz/peerbit/pull/1167) [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Authenticate automatic topic-root candidate provenance with bounded, expiring self-claims on the dual-stack 2.1 control protocol. Claims use a canonical 90-second signed lifetime and refresh every 30–35 seconds; the 30-second accepted clock skew makes the receiver-relative worst case 120 seconds, enforced by a monotonic deadline while the process is running. A process-lifetime replay floor retains the highest accepted timestamp for each of the lowest 64 origins, so expiry or a rolled-back wall clock cannot re-admit an identical or older claim. Lower origins deterministically displace higher floors. Once 64 floors exist, any unknown origin above the retained maximum—including a displaced origin or a higher newcomer—remains ineligible until restart, so honest churn can leave fewer than 64 active automatic candidates. This bounds memory but does not make auto mode Sybil-resistant; hostile deployments should use explicit candidates or an authority-backed resolver. Because a newer canonical claim always expires after an older one, replaying an older claim cannot extend candidate admission under a stable wall clock after process state is cleared; a restart necessarily trusts the host wall clock again. Expiry removes a candidate immediately instead of waiting behind candidate-update batching, and a connected 2.1 node never substitutes an unsigned self-candidate if local claim refresh fails.

  Add `expiresInMs` to `@peerbit/stream` publish and message creation options so callers can derive a signed expiry exactly from the captured header timestamp.

  A directly connected legacy 2.0 peer can contribute only its authenticated stream identity, not transitively advertised hashes. Upgrade relays first or configure explicit candidates during rolling upgrades because sparse mixed-version auto-mode topologies cannot forward 2.1 claims through legacy relays. Claims prove key ownership, freshness, and configuration scope—not current liveness, authorization, deployment identity, or Sybil resistance—so hostile deployments should configure explicit candidates or an authority-backed resolver.

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - @peerbit/stream@5.2.0
  - @peerbit/crypto@3.1.5
  - @peerbit/pubsub-interface@5.2.0
  - @peerbit/stream-interface@6.0.15

## 5.3.12

### Patch Changes

- Updated dependencies [[`2a59f05`](https://github.com/dao-xyz/peerbit/commit/2a59f05cfd40b4f9b05d7ef200b256597877cb91)]:
  - @peerbit/stream@5.1.6

## 5.3.11

### Patch Changes

- [#1159](https://github.com/dao-xyz/peerbit/pull/1159) [`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel fanout provider announce, provider watch, and channel background-loop sleeps during close and stop.

## 5.3.10

### Patch Changes

- [#1154](https://github.com/dao-xyz/peerbit/pull/1154) [`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Coalesce automatic topic-root candidate generations to bound reconciliation, hosting, and gossip work under update bursts.

- [#1157](https://github.com/dao-xyz/peerbit/pull/1157) [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel obsolete topic-root resolver, tracker, peer-query, and shard-hosting work when callers abort, Pubsub stops, or root candidates change.

## 5.3.9

### Patch Changes

- [#1152](https://github.com/dao-xyz/peerbit/pull/1152) [`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Bound automatic topic-root candidate frames and managed state to canonical SHA-256 hashes, with matching TypeScript and native validation and no-op reconciliation guards.

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub-interface@5.1.9

## 5.3.8

### Patch Changes

- [#1149](https://github.com/dao-xyz/peerbit/pull/1149) [`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Cancel stale fanout shard joins when automatic topic-root candidates change so subscription reconciliation can retry the current root without waiting for the old join timeout.

## 5.3.7

### Patch Changes

- [#1142](https://github.com/dao-xyz/peerbit/pull/1142) [`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Classify delivery modes by their canonical Borsh wire schema so duplicate JavaScript module instances cannot silently drop targeted messages or misroute acknowledgements.

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream-interface@6.0.14
  - @peerbit/stream@5.1.5
  - @peerbit/pubsub-interface@5.1.8

## 5.3.6

### Patch Changes

- [#1138](https://github.com/dao-xyz/peerbit/pull/1138) [`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Converge auto-discovered shard roots across late peer joins and bind direct root-control messages to their verified transport peer.

  Leaves that use a queried gateway's internal shard roots must disable automatic candidates with `setTopicRootCandidates([])`; locally configured roots, resolvers, and trackers remain authoritative.

## 5.3.5

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store-interface@1.1.2

## 5.3.4

### Patch Changes

- [#1109](https://github.com/dao-xyz/peerbit/pull/1109) [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Expose a bounded, read-only runtime snapshot for effective root and node fanout upload limits.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`8fce4d2`](https://github.com/dao-xyz/peerbit/commit/8fce4d2c4e188590ebde4cc3c88c1005715c6e0f), [`562b6d7`](https://github.com/dao-xyz/peerbit/commit/562b6d7519854249e3a69d139cbc421cc134e356)]:
  - @peerbit/stream@5.1.4

## 5.3.3

### Patch Changes

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - @peerbit/stream@5.1.3

## 5.3.2

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/pubsub-interface@5.1.7
  - @peerbit/stream@5.1.2
  - @peerbit/stream-interface@6.0.13

## 5.3.1

### Patch Changes

- [#1044](https://github.com/dao-xyz/peerbit/pull/1044) [`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Reset peer connections when fanout KICK control delivery fails so removed children cannot retain a stale parent.

- [#1043](https://github.com/dao-xyz/peerbit/pull/1043) [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Recover initial fanout joins when a direct root has not opened its shard yet or an apparently connected stream stops delivering control responses.

- Updated dependencies [[`7f0805a`](https://github.com/dao-xyz/peerbit/commit/7f0805a523ddaa3bea7f0a11d4abb47e391997e9), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329)]:
  - @peerbit/stream@5.1.1
  - @peerbit/any-store-interface@1.1.1
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1
  - @peerbit/pubsub-interface@5.1.6
  - @peerbit/stream-interface@6.0.12

## 5.3.0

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

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - @peerbit/crypto@3.1.2
  - @peerbit/stream@5.1.0
  - @peerbit/pubsub-interface@5.1.5
  - @peerbit/stream-interface@6.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.3 to 1.0.4
    - @peerbit/logger bumped from 0.0.7 to 1.0.0
    - @peerbit/uint8arrays bumped from 0.0.4 to 1.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.0 to 1.0.1
    - @peerbit/uint8arrays bumped from 1.0.0 to 2.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.1 to 1.0.2
    - @peerbit/uint8arrays bumped from 2.0.0 to 3.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.8 to 1.0.9
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.11 to 1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.13 to 1.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.14 to 1.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.15 to 1.0.16
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.16 to 1.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.17 to 1.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.19 to 1.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.0 to 3.0.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.1 to 3.0.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.2 to 3.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.5 to 3.0.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.6 to 3.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.6 to 2.1.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.7 to 3.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.0 to 3.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.1 to 3.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.0 to 4.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.2 to 4.0.3

## [5.2.11](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.10...pubsub-v5.2.11) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.1.4
    - @peerbit/stream bumped to 5.0.17
    - @peerbit/stream-interface bumped to 6.0.10

## [5.2.10](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.9...pubsub-v5.2.10) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.16

## [5.2.9](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.8...pubsub-v5.2.9) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.15

## [5.2.8](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.7...pubsub-v5.2.8) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.14

## [5.2.7](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.6...pubsub-v5.2.7) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.13

## [5.2.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.5...pubsub-v5.2.6) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.1.3
    - @peerbit/stream bumped to 5.0.12
    - @peerbit/stream-interface bumped to 6.0.9

## [5.2.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.4...pubsub-v5.2.5) (2026-04-30)

### Bug Fixes

- **pubsub:** classify fanout attachment timeout ([f81e673](https://github.com/dao-xyz/peerbit/commit/f81e6739d41f9809000e4273ef24cd1938ca4ce3))

## [5.2.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.3...pubsub-v5.2.4) (2026-04-30)

### Bug Fixes

- **pubsub:** normalize byte sources across package boundaries ([#751](https://github.com/dao-xyz/peerbit/issues/751)) ([9092c6c](https://github.com/dao-xyz/peerbit/commit/9092c6c36485358911af43eec51587d56134a80d))

## [5.2.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.2...pubsub-v5.2.3) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.1.2
    - @peerbit/stream bumped to 5.0.11
    - @peerbit/stream-interface bumped to 6.0.8

## [5.2.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.1...pubsub-v5.2.2) (2026-04-30)

### Bug Fixes

- **shared-log:** widen underfilled leader filters ([#748](https://github.com/dao-xyz/peerbit/issues/748)) ([dd690f7](https://github.com/dao-xyz/peerbit/commit/dd690f7386eb69928ecb11faa817e58b36256d4b))

## [5.2.1](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.2.0...pubsub-v5.2.1) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.5

## [5.2.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.6...pubsub-v5.2.0) (2026-04-14)

### Features

- **blocks:** wake pending gets from provider watches ([ffc0f93](https://github.com/dao-xyz/peerbit/commit/ffc0f9322056d466034c467ebf82a0b08cdd5c93))
- **blocks:** wake pending reads from provider watches ([0720fe5](https://github.com/dao-xyz/peerbit/commit/0720fe5f0c810f0aa256cd97794b171448b2bdcb))

## [5.1.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.5...pubsub-v5.1.6) (2026-04-03)

### Bug Fixes

- **pubsub:** tolerate closed channels in maybe publish ([3277917](https://github.com/dao-xyz/peerbit/commit/3277917bb10a419c7d04886737c071d07baf7817))
- **pubsub:** tolerate closed channels in maybe publish ([a195954](https://github.com/dao-xyz/peerbit/commit/a1959545b8cff0377c816500747be566a9879e16))

## [5.1.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.4...pubsub-v5.1.5) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/logger bumped to 2.0.1
    - @peerbit/pubsub-interface bumped to 5.1.1
    - @peerbit/stream bumped to 5.0.9
    - @peerbit/stream-interface bumped to 6.0.7
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.4

## [5.1.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.3...pubsub-v5.1.4) (2026-03-29)

### Bug Fixes

- **pubsub:** avoid missed attachment races ([7a5582c](https://github.com/dao-xyz/peerbit/commit/7a5582cd9b63417cd7cdf22e28cc0b8179683d11))
- **pubsub:** avoid missed attachment races ([d7eadd7](https://github.com/dao-xyz/peerbit/commit/d7eadd70e996c5b714bb84166d4666905da5f9e3))

## [5.1.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.2...pubsub-v5.1.3) (2026-03-27)

### Bug Fixes

- **pubsub:** host shard roots before advertising them ([9b9155a](https://github.com/dao-xyz/peerbit/commit/9b9155aec0df5e4a67ba56b4018ef7ca025e932c))
- **pubsub:** host shard roots before advertising them ([4b86411](https://github.com/dao-xyz/peerbit/commit/4b8641187e79e84df72e997ae3b83755ad835e58))

## [5.1.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.1...pubsub-v5.1.2) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.8
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.3

## [5.1.1](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.1.0...pubsub-v5.1.1) (2026-03-22)

### Bug Fixes

- **program:** emit joins for snapshot-discovered peers ([0c0603d](https://github.com/dao-xyz/peerbit/commit/0c0603d4f0eb9877e32c5de37b43f52ddf259aaf))
- **pubsub:** resolve rebase conflict with shard root queries ([9c8dae8](https://github.com/dao-xyz/peerbit/commit/9c8dae88240ea87373ebf44463555710e0f41818))
- **stream:** add publishMaybe for tolerated delivery errors ([5366f65](https://github.com/dao-xyz/peerbit/commit/5366f65c99d8091ca93fe23c582579dd2f928335))
- **stream:** add publishMaybe for tolerated delivery errors ([4933cf2](https://github.com/dao-xyz/peerbit/commit/4933cf21f149f2ee4f93dd1a0b770dca0f65139d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 5.0.7

## [5.1.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.8...pubsub-v5.1.0) (2026-03-18)

### Features

- **pubsub:** resolve shard roots through dialed peers ([#683](https://github.com/dao-xyz/peerbit/issues/683)) ([881a0a3](https://github.com/dao-xyz/peerbit/commit/881a0a312b3b5b29f0226f154176c58e8152169f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.1.0

## [5.0.8](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.7...pubsub-v5.0.8) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.7
    - @peerbit/stream bumped to 5.0.6
    - @peerbit/stream-interface bumped to 6.0.6

## [5.0.7](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.6...pubsub-v5.0.7) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/pubsub-interface bumped to 5.0.6
    - @peerbit/stream bumped to 5.0.5
    - @peerbit/stream-interface bumped to 6.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.2

## [5.0.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.5...pubsub-v5.0.6) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.5
    - @peerbit/stream bumped to 5.0.4
    - @peerbit/stream-interface bumped to 6.0.4

## [5.0.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.4...pubsub-v5.0.5) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/pubsub-interface bumped to 5.0.4
    - @peerbit/stream bumped to 5.0.3
    - @peerbit/stream-interface bumped to 6.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.1

## [5.0.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.3...pubsub-v5.0.4) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.3
    - @peerbit/stream bumped to 5.0.2
    - @peerbit/stream-interface bumped to 6.0.2

## [5.0.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.2...pubsub-v5.0.3) (2026-03-09)

### Bug Fixes

- **pubsub-bench:** unblock scale fanout sims ([#650](https://github.com/dao-xyz/peerbit/issues/650)) ([40dcd79](https://github.com/dao-xyz/peerbit/commit/40dcd79b92947def70dd13afcd3bf5cceb8e6045))
- **pubsub:** propagate relay child loss quickly ([#649](https://github.com/dao-xyz/peerbit/issues/649)) ([887f8e3](https://github.com/dao-xyz/peerbit/commit/887f8e3ea8872a85929e3e0fd2d7382e0e2bd911))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.2

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.1...pubsub-v5.0.2) (2026-03-08)

### Bug Fixes

- **stream:** bound outbound queue backpressure ([73058b3](https://github.com/dao-xyz/peerbit/commit/73058b37117a02242079becc1bd900bf8d889b82))

### Refactors

- **stream:** inherit response transport hints from requests ([cc853c0](https://github.com/dao-xyz/peerbit/commit/cc853c087fd31a7f7b5964f8b05722f500a8d2f2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 5.0.1
    - @peerbit/stream bumped to 5.0.1
    - @peerbit/stream-interface bumped to 6.0.1

## [5.0.1](https://github.com/dao-xyz/peerbit/compare/pubsub-v5.0.0...pubsub-v5.0.1) (2026-03-07)

### Bug Fixes

- **pubsub:** clean up relay-only subscriber state ([c89b0fa](https://github.com/dao-xyz/peerbit/commit/c89b0fa245ca8383f2615a1f3bdb27159579abd2))
- **pubsub:** clean up relay-only subscriber state ([5b9e861](https://github.com/dao-xyz/peerbit/commit/5b9e861fb599399ec9724cc4e9c0736691515117))
- **pubsub:** handle session reset follow-up issues ([d7e845a](https://github.com/dao-xyz/peerbit/commit/d7e845ad2f42d11b75c4e929d7bebfcb790f789e))
- **pubsub:** ignore duplicate peer session resets ([89efa1b](https://github.com/dao-xyz/peerbit/commit/89efa1b4c77090769288798ae16ded068b507570))
- **pubsub:** ignore duplicate peer session resets ([1f25cea](https://github.com/dao-xyz/peerbit/commit/1f25cea7c91317399f39f71a3cab72a36050a8f8))
- **pubsub:** retry hosting auto-selected shard roots ([90c22a0](https://github.com/dao-xyz/peerbit/commit/90c22a0dc3ff95099ec20899a8a4c96523f8151b))
- **pubsub:** retry hosting auto-selected shard roots ([9523b54](https://github.com/dao-xyz/peerbit/commit/9523b544d4556cfc5acf48f8ef4555223a85b8ee))

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.1.4...pubsub-v5.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))
- **pubsub:** add typed unsubscribe reason metadata ([280983c](https://github.com/dao-xyz/peerbit/commit/280983c37da68590740de7c142adf01db04f8d71))
- **pubsub:** add typed unsubscribe reasons ([82ac0a1](https://github.com/dao-xyz/peerbit/commit/82ac0a1c5e3174d745517bb908e79009342a2497))
- **transport:** unify directstream and fanout route hints ([#614](https://github.com/dao-xyz/peerbit/issues/614)) ([4783d05](https://github.com/dao-xyz/peerbit/commit/4783d057edb7122426d63b323d2bd35195f36416))

### Bug Fixes

- **pubsub:** treat pending subscriptions as local interest ([#602](https://github.com/dao-xyz/peerbit/issues/602)) ([14881a0](https://github.com/dao-xyz/peerbit/commit/14881a07efffc5dd0da404afa25dada687cb5492))
- **shared-log:** harden rebalance repair under churn ([42e98ce](https://github.com/dao-xyz/peerbit/commit/42e98ce55439678bd7dce42efd51ef4b6d97eddb))
- **shared-log:** stabilize repair retries and fanout/test CI ([012387d](https://github.com/dao-xyz/peerbit/commit/012387df987ab0117cdb6fe6b8e43a47d4ae4d6a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/pubsub-interface bumped to 5.0.0
    - @peerbit/stream bumped to 5.0.0
    - @peerbit/stream-interface bumped to 6.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 3.0.0

## [4.1.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.1.3...pubsub-v4.1.4) (2026-01-22)

### Bug Fixes

- **pubsub:** cleanup waitForSubscribers abort/timeout ([ff789fe](https://github.com/dao-xyz/peerbit/commit/ff789fe7b2ba5f3cdb75a53ced4da0351e77f657))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/pubsub-interface bumped to 4.1.2
    - @peerbit/stream bumped to 4.6.0
    - @peerbit/stream-interface bumped to 5.4.0

## [4.1.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.1.2...pubsub-v4.1.3) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 4.5.3

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.1.1...pubsub-v4.1.2) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/pubsub-interface bumped to 4.1.1
    - @peerbit/stream bumped to 4.5.2
    - @peerbit/stream-interface bumped to 5.3.1

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.1.0...pubsub-v4.1.1) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped to 4.5.1

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.18...pubsub-v4.1.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Bug Fixes

- use libp2p based logger ([5ffd22b](https://github.com/dao-xyz/peerbit/commit/5ffd22b2ddcfcc133fe025fcfb399461ef2fe266))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/logger bumped to 2.0.0
    - @peerbit/pubsub-interface bumped to 4.1.0
    - @peerbit/stream bumped to 4.5.0
    - @peerbit/stream-interface bumped to 5.3.0
    - @peerbit/time bumped to 2.3.0
    - @peerbit/any-store-interface bumped to 1.1.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.2.0

## [4.0.18](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.17...pubsub-v4.0.18) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/pubsub-interface bumped to 4.0.9
    - @peerbit/stream bumped to 4.4.7
    - @peerbit/stream-interface bumped to 5.2.10

## [4.0.17](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.16...pubsub-v4.0.17) (2025-10-03)

### Bug Fixes

- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- handle missing deps ([1249ff6](https://github.com/dao-xyz/peerbit/commit/1249ff601602d274c3c4bd81ed811667288d3985))
- migrate to libp2p v3 ([6f8f7b0](https://github.com/dao-xyz/peerbit/commit/6f8f7b0b286d43c4363e02b7e4ca88d22c04c2b3))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/pubsub-interface bumped to 4.0.8
    - @peerbit/stream bumped to 4.4.6
    - @peerbit/stream-interface bumped to 5.2.9
    - @peerbit/any-store-interface bumped to 1.0.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped to 2.1.21

## [4.0.16](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.15...pubsub-v4.0.16) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.4 to 4.4.5

## [4.0.15](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.14...pubsub-v4.0.15) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.3 to 4.4.4
    - @peerbit/pubsub-interface bumped from ^4.0.6 to ^4.0.7

## [4.0.14](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.13...pubsub-v4.0.14) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.2 to 4.4.3
    - @peerbit/pubsub-interface bumped from ^4.0.5 to ^4.0.6

## [4.0.13](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.12...pubsub-v4.0.13) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.1 to 4.4.2
    - @peerbit/pubsub-interface bumped from ^4.0.4 to ^4.0.5

## [4.0.12](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.11...pubsub-v4.0.12) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.4.0 to 4.4.1

## [4.0.11](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.10...pubsub-v4.0.11) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.10 to 4.4.0

## [4.0.10](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.9...pubsub-v4.0.10) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.9 to 4.3.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.19 to 2.1.20

## [4.0.9](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.8...pubsub-v4.0.9) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.8 to 4.3.9
    - @peerbit/logger bumped from 1.0.3 to 1.0.4

## [4.0.8](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.7...pubsub-v4.0.8) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.7 to 4.3.8
    - @peerbit/pubsub-interface bumped from ^4.0.3 to ^4.0.4

## [4.0.7](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.6...pubsub-v4.0.7) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.6 to 4.3.7
    - @peerbit/pubsub-interface bumped from ^4.0.2 to ^4.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.18 to 2.1.19

## [4.0.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.5...pubsub-v4.0.6) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.5 to 4.3.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.17 to 2.1.18

## [4.0.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.4...pubsub-v4.0.5) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.4 to 4.3.5
    - @peerbit/pubsub-interface bumped from ^4.0.1 to ^4.0.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.16 to 2.1.17

## [4.0.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.3...pubsub-v4.0.4) (2025-04-30)

### Bug Fixes

- correctly handle debounced unsubscription event when multiple topics ([3ef611f](https://github.com/dao-xyz/peerbit/commit/3ef611f3520d7c25030f8559f4bf3c803e9ac14b))

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.2...pubsub-v4.0.3) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.3 to 4.3.4

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.1...pubsub-v4.0.2) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.2 to 4.3.3
    - @peerbit/pubsub-interface bumped from ^4.0.0 to ^4.0.1

## [4.0.1](https://github.com/dao-xyz/peerbit/compare/pubsub-v4.0.0...pubsub-v4.0.1) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.1 to 4.3.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.15 to 2.1.16

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.1.0...pubsub-v4.0.0) (2025-04-03)

### ⚠ BREAKING CHANGES

- debounce subscription and unsubscription

### Bug Fixes

- debounce subscription and unsubscription ([19917a6](https://github.com/dao-xyz/peerbit/commit/19917a6e8313083963bd0f878818cdab46c7d813))
- reduce default debounce time ([c5f9b43](https://github.com/dao-xyz/peerbit/commit/c5f9b43e124e9189d089dabe5dba113ab68e172e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.3.0 to 4.3.1
    - @peerbit/pubsub-interface bumped from ^3.2.0 to ^4.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.14 to 2.1.15

## [3.1.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.23...pubsub-v3.1.0) (2025-03-28)

### Features

- support adding extraSigner ([61928d4](https://github.com/dao-xyz/peerbit/commit/61928d422cea398c8a5f4c806b8df4b22fbd70e8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.6 to 4.3.0
    - @peerbit/pubsub-interface bumped from ^3.1.5 to ^3.2.0

## [3.0.23](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.22...pubsub-v3.0.23) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.5 to 4.2.6
    - @peerbit/pubsub-interface bumped from ^3.1.4 to ^3.1.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.13 to 2.1.14

## [3.0.22](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.21...pubsub-v3.0.22) (2025-02-23)

### Bug Fixes

- don't throw on deliveryError when non directly publishing ([2bf70ff](https://github.com/dao-xyz/peerbit/commit/2bf70ffea65b5d3bede0e9ea981d552d291d5765))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.4 to 4.2.5

## [3.0.21](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.20...pubsub-v3.0.21) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.3 to 4.2.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.12 to 2.1.13

## [3.0.20](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.19...pubsub-v3.0.20) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.2 to 4.2.3
    - @peerbit/pubsub-interface bumped from ^3.1.3 to ^3.1.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.11 to 2.1.12

## [3.0.19](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.18...pubsub-v3.0.19) (2025-02-20)

### Bug Fixes

- prevent unecessary message publishing when there are no remote recipents ([e6e9b55](https://github.com/dao-xyz/peerbit/commit/e6e9b55304858f1955fecd1195527377dad0dad1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.1 to 4.2.2
    - @peerbit/pubsub-interface bumped from ^3.1.2 to ^3.1.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.10 to 2.1.11

## [3.0.18](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.17...pubsub-v3.0.18) (2025-02-09)

### Bug Fixes

- throw Abort and Timeout errors when waitForSubscribers rejects ([06e2bd8](https://github.com/dao-xyz/peerbit/commit/06e2bd8151ff6b54c190d45f81db5e3f9c8683cf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.2.0 to 4.2.1

## [3.0.17](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.16...pubsub-v3.0.17) (2025-02-06)

### Bug Fixes

- waitForSubscribers abortable ([cba571d](https://github.com/dao-xyz/peerbit/commit/cba571d8072106d3f2060a6fba3583efb536a7e2))

## [3.0.16](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.15...pubsub-v3.0.16) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.4 to 4.2.0
    - @peerbit/pubsub-interface bumped from ^3.1.1 to ^3.1.2

## [3.0.15](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.14...pubsub-v3.0.15) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.3 to 4.1.4

## [3.0.14](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.13...pubsub-v3.0.14) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.2 to 4.1.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.9 to 2.1.10

## [3.0.13](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.12...pubsub-v3.0.13) (2024-10-28)

### Bug Fixes

- update libp2p ([c679a0d](https://github.com/dao-xyz/peerbit/commit/c679a0df22e2c2927421f16ff7ddd061e514a28a))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.1 to 4.1.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.8 to 2.1.9

## [3.0.12](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.11...pubsub-v3.0.12) (2024-10-28)

### Bug Fixes

- update libp2p ([c577601](https://github.com/dao-xyz/peerbit/commit/c577601f95d1db6de37a40c5367806ad6dbe15f7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.1.0 to 4.1.1
    - @peerbit/pubsub-interface bumped from ^3.1.0 to ^3.1.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.7 to 2.1.8

## [3.0.11](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.10...pubsub-v3.0.11) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.10 to 4.1.0
    - @peerbit/pubsub-interface bumped from ^3.0.6 to ^3.1.0

## [3.0.10](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.9...pubsub-v3.0.10) (2024-10-13)

### Bug Fixes

- update libp2p ([e5a3d3f](https://github.com/dao-xyz/peerbit/commit/e5a3d3f138e3ede880e4691a0ebb977e12d8fe98))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.9 to 4.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.6 to 2.1.7

## [3.0.9](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.8...pubsub-v3.0.9) (2024-10-11)

### Bug Fixes

- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.8 to 4.0.9
    - @peerbit/pubsub-interface bumped from ^3.0.5 to ^3.0.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.5 to 2.1.6

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.7...pubsub-v3.0.8) (2024-09-01)

### Bug Fixes

- bump libp2p ([b064d22](https://github.com/dao-xyz/peerbit/commit/b064d228eaf7da2ef9da3dff95616dc00a31d9de))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.7 to 4.0.8
    - @peerbit/pubsub-interface bumped from ^3.0.4 to ^3.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.4 to 2.1.5

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.6...pubsub-v3.0.7) (2024-07-31)

### Bug Fixes

- add missing dependency ([baf2750](https://github.com/dao-xyz/peerbit/commit/baf275084398b6919627662c454113d69c10b52c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.6 to 4.0.7

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.5...pubsub-v3.0.6) (2024-07-20)

### Bug Fixes

- flaky test ([d8775d3](https://github.com/dao-xyz/peerbit/commit/d8775d3303947910e8b11f2d298bfaf852a07615))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- update libp2p ([87c3374](https://github.com/dao-xyz/peerbit/commit/87c33746b3fe9643327f7b7229e97c7028b8f844))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.5 to 4.0.6
    - @peerbit/logger bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.3 to 2.1.4

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.4...pubsub-v3.0.5) (2024-02-26)

### Bug Fixes

- don't throw when failing to deliver silently and mode was upgraded ([eec77e0](https://github.com/dao-xyz/peerbit/commit/eec77e0d246b01f96b5cbc198a7442e31cf9b285))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.4 to 4.0.5

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.3...pubsub-v3.0.4) (2024-02-10)

### Bug Fixes

- update libp2p ([46bfe1b](https://github.com/dao-xyz/peerbit/commit/46bfe1bf513c5932eee8428f9390509978e09f43))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.3 to 4.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.2 to 2.1.3

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v3.0.1...pubsub-v3.0.2) (2024-02-02)

### Bug Fixes

- add id option when publishing ([739b39a](https://github.com/dao-xyz/peerbit/commit/739b39a48f5d8ab3b74545d93789bd9a1d45a2ed))
- increase priority of pubsub meta data messages ([2d28912](https://github.com/dao-xyz/peerbit/commit/2d28912f1a4767669f43aaf3f889afe7e7d6d52d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 4.0.1 to 4.0.2

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.21...pubsub-v3.0.0) (2024-02-01)

### ⚠ BREAKING CHANGES

- discrete message prioritization protocol

### Features

- discrete message prioritization protocol ([33af845](https://github.com/dao-xyz/peerbit/commit/33af8455ddf918e04a3832b50e27e51700994a76))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.1.2 to 4.0.0

## [2.0.19](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.18...pubsub-v2.0.19) (2024-01-27)

### Bug Fixes

- dontThrowIfDeliveryError for reachable response ([719a8a1](https://github.com/dao-xyz/peerbit/commit/719a8a138795b926b5f8a60b14148d229c3f3ff1))
- use yamux only ([dfd1652](https://github.com/dao-xyz/peerbit/commit/dfd16520fdd02fa21334cad3b6a5c0e5b33d2040))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.11 to 3.1.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.1 to 2.1.2

## [2.0.18](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.17...pubsub-v2.0.18) (2024-01-26)

### Bug Fixes

- dont throw when failing to deliver GetSubscribers response ([6c583bd](https://github.com/dao-xyz/peerbit/commit/6c583bd1f8b3d5558b945a209fdd30a4c26dd212))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.10 to 3.0.11

## [2.0.17](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.16...pubsub-v2.0.17) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.9 to 3.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.0 to 2.1.1

## [2.0.16](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.15...pubsub-v2.0.16) (2024-01-22)

### Bug Fixes

- make sure subscriptions are recovered after a neighbour connection drop ([67acb52](https://github.com/dao-xyz/peerbit/commit/67acb525511ab9ba1e688ece6fb73550877d74de))
- prevent deadlock on suback ([8a6c7c2](https://github.com/dao-xyz/peerbit/commit/8a6c7c2253d6f002a15963a5214fef697468b916))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.8 to 3.0.9

## [2.0.12](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.11...pubsub-v2.0.12) (2024-01-18)

### Bug Fixes

- don't log NotStarted errors when relaying ([057762a](https://github.com/dao-xyz/peerbit/commit/057762a72873d9a26a615a8631607254b891cf94))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.4 to 3.0.5

## [2.0.11](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.10...pubsub-v2.0.11) (2024-01-17)

### Bug Fixes

- use NotStartedError ([5a15540](https://github.com/dao-xyz/peerbit/commit/5a155406ab5782f84dfc73ccec78333528f566f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 3.0.3 to 3.0.4
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.4 to 2.0.5

## [2.0.7](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.6...pubsub-v2.0.7) (2024-01-10)

### Bug Fixes

- reset subscription on remote session updates ([3eea1c4](https://github.com/dao-xyz/peerbit/commit/3eea1c453232bfb27e1e72a5b59042f6790290b3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.6 to 3.0.0

## [2.0.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.4...pubsub-v2.0.5) (2024-01-08)

### Bug Fixes

- remove 'to' from publish api ([0b19120](https://github.com/dao-xyz/peerbit/commit/0b1912017d15eecaf6d12cc64c637d82e8a26a0d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.4 to 2.0.5
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.0 to 2.0.1

## [2.0.4](https://github.com/dao-xyz/peerbit/compare/pubsub-v2.0.3...pubsub-v2.0.4) (2024-01-03)

### Bug Fixes

- request subscribers in the Subscribe message ([53c81b0](https://github.com/dao-xyz/peerbit/commit/53c81b0c38181c3e58e2171caa2b1d124474f3aa))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 2.0.3 to 2.0.4

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.13...pubsub-v2.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- refactor delivery modes
- simplify subscribe/unsubscribe messages
- lazy stream routing protocol

### Features

- add connection pruner in pubsub ([8b4c095](https://github.com/dao-xyz/peerbit/commit/8b4c095b6073ebb454be3370420d372ab77dcaf9))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))
- refactor delivery modes ([9b366c0](https://github.com/dao-xyz/peerbit/commit/9b366c037521ddd9f80315836585e8d8fe587a09))
- replace emitSelf property with publish event ([2230c75](https://github.com/dao-xyz/peerbit/commit/2230c75adf2d513b302101e69e0f8f1139ab4595))

### Bug Fixes

- correctly handle routing when doing ack delivery ([a22021c](https://github.com/dao-xyz/peerbit/commit/a22021c85bd6c7cb9f831f9a8fa54161c1095dc5))
- correctly ignore already seen messages ([3bf4fec](https://github.com/dao-xyz/peerbit/commit/3bf4fec81da428874259b0b1fe0344b76fd867f0))
- make sure my subscriptions are returned on Subscription message ([2b0c1f8](https://github.com/dao-xyz/peerbit/commit/2b0c1f86c9cc5490efb2708891cc4ed9bfa31eac))
- remove level dep ([422822a](https://github.com/dao-xyz/peerbit/commit/422822a8c6a7b6f2ed0ceea53680833b4f81b758))
- set seekTimeout ([07c80ee](https://github.com/dao-xyz/peerbit/commit/07c80eec08e5e48f09a4244011560545ea8f9c6a))
- simplify subscribe/unsubscribe messages ([47577fe](https://github.com/dao-xyz/peerbit/commit/47577fed7dd943d748ded3d00a6e54fefeb2cff5))
- test add delay ([410be43](https://github.com/dao-xyz/peerbit/commit/410be43bcec5de21051d39713a26aa23dbd0ff45))
- update libp2p ([d555de1](https://github.com/dao-xyz/peerbit/commit/d555de1e3c3f306277cb1cdc22b69a9c3ffd3f86))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.20 to 2.0.0
    - @peerbit/logger bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.8 to 2.0.0

## [1.1.12](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.11...pubsub-v1.1.12) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.18 to 1.0.19
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.7 to 1.0.8

## [1.1.11](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.10...pubsub-v1.1.11) (2023-09-15)

### Bug Fixes

- force publisher to only stream to subscribers by default ([5228808](https://github.com/dao-xyz/peerbit/commit/52288082b345a88169ad73968a04c5138dd026a9))

## [1.1.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.4...pubsub-v1.1.5) (2023-09-06)

### Bug Fixes

- update to 0.46.9 ([f6bf439](https://github.com/dao-xyz/peerbit/commit/f6bf4398e4caf7472cdfa4296990d0518c295e4c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.12 to 1.0.13
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.5 to 1.0.6

## [1.1.3](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.2...pubsub-v1.1.3) (2023-09-03)

### Bug Fixes

- downgrade to libp2p 0.46.6 ([bd7418e](https://github.com/dao-xyz/peerbit/commit/bd7418e0f36867ea5995abde98ecfd3880ccfaaf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.10 to 1.0.11
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.5

## [1.1.2](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.1.1...pubsub-v1.1.2) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.9 to 1.0.10
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.0.7...pubsub-v1.1.0) (2023-08-06)

### Features

- support for canReplicate filter ([432e6a5](https://github.com/dao-xyz/peerbit/commit/432e6a55b88eac5dd2d036338bf2e51cef2670f3))

### Bug Fixes

- typo change recieve to receive ([9b05cfc](https://github.com/dao-xyz/peerbit/commit/9b05cfc9220f6d8206626f5208724e3d0f34abe2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.7 to 1.0.8

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.0.5...pubsub-v1.0.6) (2023-07-18)

### Bug Fixes

- refactor ([751a3f3](https://github.com/dao-xyz/peerbit/commit/751a3f365f405b332a227203f65d4b3e278ca49d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.5 to 1.0.6
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.1 to 1.0.2

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/pubsub-v1.0.4...pubsub-v1.0.5) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.4 to 1.0.5
    - @peerbit/logger bumped from 1.0.0 to 1.0.1
    - @peerbit/uint8arrays bumped from 3.0.0 to 3.0.1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.0 to 1.0.1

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
    - @peerbit/stream bumped from 1.0.4 to 1.0.0
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.0

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-sub-v1.0.0-alpha1...libp2p-direct-sub-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))
- update to libp2p 0.45.9 ([0420543](https://github.com/dao-xyz/peerbit/commit/0420543084d82ab08084894f24c1dff340ba6c9b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/stream bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3

## [1.0.0-alpha1](https://github.com/dao-xyz/peerbit/compare/libp2p-direct-sub-v1.0.0-alpha1...libp2p-direct-sub-v1.0.0-alpha1) (2023-06-14)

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
    - @peerbit/stream bumped from 0.5.3 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/libp2p-test-utils bumped from 0.5.3 to 1.0.0-alpha1

## @peerbit/pubsub [0.5.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/pubsub@0.5.2...@peerbit/pubsub@0.5.3) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/stream:** upgraded to 0.5.3
- **@peerbit/logger:** upgraded to 0.0.7
- **@peerbit/uint8arrays:** upgraded to 0.0.4
- **@peerbit/libp2p-test-utils:** upgraded to 0.5.3
