# Changelog

## 8.0.48

### Patch Changes

- Updated dependencies [[`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915)]:
  - @peerbit/blocks@4.3.9
  - @peerbit/program@6.0.74
  - @peerbit/pubsub@5.4.18
  - peerbit@5.4.17

## 8.0.47

### Patch Changes

- [#1569](https://github.com/dao-xyz/peerbit/pull/1569) [`e74c687`](https://github.com/dao-xyz/peerbit/commit/e74c687df1157e0aab1f57b721cd4bdad9c2d787) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Fixes for `peerbit domain configure`, which `peerbit domain lease claim --configure` also runs:
  - The UI, readiness token and NGINX config that configure stages for the new container now get folder mode 0755 and file mode 0644. They were created under the caller's umask, and the copied UI kept the modes of the installed package, so under a restrictive umask such as 077 or 027 NGINX's worker processes could not read them. HTTPS then answered 403 or 404, the readiness check failed for 5 minutes, and configure rolled back.
  - The readiness check now gives up after three 403 or 404 answers in a row from the new container, so configure rolls back within seconds instead of after 5 minutes when NGINX cannot serve the staged files. Connection errors, TLS errors and other answers are still retried until the deadline, so a first-time setup, whose HTTPS port stays closed until its certificate is issued, waits as before.
  - When `docker run` fails, the error no longer contains the Let's Encrypt email. It quotes the command with each `--env` value redacted.

## 8.0.46

### Patch Changes

- [#1566](https://github.com/dao-xyz/peerbit/pull/1566) [`9f248fd`](https://github.com/dao-xyz/peerbit/commit/9f248fd71021f182c18d1e8d1b31fe1ff98095d8) Thanks [@peerbit-org](https://github.com/peerbit-org)! - `peerbit domain configure` and `peerbit domain lease claim` now start the managed NGINX and Certbot container from `jonasal/nginx-certbot:6.2.0-nginx1.31.9`, pinned by digest, instead of `6.2.0-nginx1.31.2`. This moves NGINX from 1.31.2 to 1.31.9 and Certbot from 5.6.0 to 5.10.0, and brings in the NGINX security fixes released in 1.31.3 through 1.31.9. Among them is the fix for CVE-2026-118899 (infinite loop while reading client request body over TLS 1.3). The managed configuration uses the setup that advisory names, `listen` with `ssl` in the `http` block and TLS 1.3 enabled, on ports 443, 4003 and 9002. NGINX 1.31.10 had no `jonasal/nginx-certbot` build when this image was chosen; its one security fix, CVE-2026-132779 (excessive CPU usage in TLS 1.3 with `ssl_early_data`), applies only with `ssl_early_data on`, which the managed configuration does not set. The NGINX configuration Peerbit writes is unchanged, but NGINX 1.31.9 now rejects header lines without a colon and chunked request bodies with too much framing overhead.

  Existing domains keep running their current container, on the image it was created from, until the domain is configured again; updating or restarting the server does not replace it. To move a domain to the new image, run `peerbit domain configure` for it again on the server, as in the setup guide (`sudo peerbit domain configure node.example.com --email you@example.com --wait`). For a managed DNS lease, pass the leased domain name: running `peerbit domain lease claim` again does not reconfigure a lease that is already configured. With the default `--wait`, the previous container is kept as a rollback backup until the new one passes the HTTPS readiness check; `--no-wait` skips that check and removes the backup once the new container is running. HTTPS is briefly unavailable while the container restarts.

## 8.0.45

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.16
  - @peerbit/blocks@4.3.8
  - @peerbit/program@6.0.73

## 8.0.44

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.15

## 8.0.43

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b)]:
  - @peerbit/blocks@4.3.7
  - peerbit@5.4.14
  - @peerbit/pubsub@5.4.17
  - @peerbit/program@6.0.72

## 8.0.42

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/time@3.0.2
  - @peerbit/program@6.0.71
  - @peerbit/blocks@4.3.6
  - @peerbit/pubsub@5.4.16
  - peerbit@5.4.13

## 8.0.41

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27)]:
  - @peerbit/program@6.0.70
  - @peerbit/pubsub@5.4.15
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - peerbit@5.4.12

## 8.0.40

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/program@6.0.69
  - peerbit@5.4.11

## 8.0.39

### Patch Changes

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359)]:
  - @peerbit/pubsub@5.4.13
  - peerbit@5.4.10
  - @peerbit/program@6.0.68

## 8.0.38

### Patch Changes

- Updated dependencies [[`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/pubsub@5.4.12
  - peerbit@5.4.9
  - @peerbit/program@6.0.67

## 8.0.37

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11
  - peerbit@5.4.8
  - @peerbit/program@6.0.66

## 8.0.36

### Patch Changes

- Updated dependencies [[`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/pubsub@5.4.10
  - @peerbit/program@6.0.65
  - @peerbit/blocks@4.3.3
  - peerbit@5.4.7

## 8.0.35

### Patch Changes

- [#1463](https://github.com/dao-xyz/peerbit/pull/1463) [`20d873a`](https://github.com/dao-xyz/peerbit/commit/20d873a0e439438fda4b39f2c2b8d20b9de08f49) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Replace the terminal table renderer with cli-table3 so server remote listings and memory reports no longer bring in tty-table's unused CSV parser dependency chain. Preserve table fields, multiline values and ANSI-colored content without changing networking or authorization behavior.

  Wrap long values to the terminal width without truncating ANSI-colored content, using wrap-ansi. Exclude compiled server tests from published tarballs while retaining the source tests.

- Updated dependencies [[`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/pubsub@5.4.9
  - peerbit@5.4.6
  - @peerbit/program@6.0.64

## 8.0.34

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.5
  - @peerbit/program@6.0.63

## 8.0.33

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8
  - peerbit@5.4.4
  - @peerbit/program@6.0.62

## 8.0.32

### Patch Changes

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/pubsub@5.4.7
  - peerbit@5.4.3
  - @peerbit/program@6.0.61
  - @peerbit/blocks@4.3.2

## 8.0.31

### Patch Changes

- Updated dependencies [[`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b)]:
  - @peerbit/pubsub@5.4.6
  - @peerbit/program@6.0.60
  - @peerbit/blocks@4.3.1
  - peerbit@5.4.2

## 8.0.30

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.1

## 8.0.29

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks@4.3.0
  - peerbit@5.4.0
  - @peerbit/program@6.0.59

## 8.0.28

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015), [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b)]:
  - @peerbit/blocks@4.2.16
  - peerbit@5.3.38
  - @peerbit/pubsub@5.4.5
  - @peerbit/program@6.0.58

## 8.0.27

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.37

## 8.0.26

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.57
  - @peerbit/blocks@4.2.15
  - @peerbit/pubsub@5.4.4
  - peerbit@5.3.36

## 8.0.25

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/blocks@4.2.14
  - @peerbit/pubsub@5.4.3
  - @peerbit/program@6.0.56
  - peerbit@5.3.35

## 8.0.24

### Patch Changes

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13
  - peerbit@5.3.34
  - @peerbit/program@6.0.55

## 8.0.23

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.33
  - @peerbit/program@6.0.54

## 8.0.22

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.32

## 8.0.21

### Patch Changes

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - @peerbit/blocks@4.2.12
  - peerbit@5.3.31
  - @peerbit/program@6.0.53

## 8.0.20

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.30

## 8.0.19

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.29

## 8.0.18

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.28

## 8.0.17

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.27
  - @peerbit/program@6.0.52

## 8.0.16

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.26

## 8.0.15

### Patch Changes

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51
  - peerbit@5.3.25

## 8.0.14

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
  - @peerbit/blocks@4.2.11
  - @peerbit/crypto@3.1.6
  - @peerbit/program@6.0.50
  - @peerbit/pubsub@5.4.2
  - peerbit@5.3.24

## 8.0.13

### Patch Changes

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub@5.4.1
  - peerbit@5.3.23
  - @peerbit/program@6.0.49

## 8.0.12

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.22

## 8.0.11

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.21

## 8.0.10

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - peerbit@5.3.20
  - @peerbit/blocks@4.2.10
  - @peerbit/pubsub@5.4.0
  - @peerbit/crypto@3.1.5
  - @peerbit/program@6.0.48

## 8.0.9

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.19
  - @peerbit/blocks@4.2.9
  - @peerbit/pubsub@5.3.12
  - @peerbit/program@6.0.47

## 8.0.8

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11
  - peerbit@5.3.18
  - @peerbit/program@6.0.46

## 8.0.7

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10
  - peerbit@5.3.17
  - @peerbit/program@6.0.45

## 8.0.6

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub@5.3.9
  - peerbit@5.3.16
  - @peerbit/program@6.0.44

## 8.0.5

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8
  - peerbit@5.3.15
  - @peerbit/program@6.0.43

## 8.0.4

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/pubsub@5.3.7
  - peerbit@5.3.14
  - @peerbit/program@6.0.42
  - @peerbit/blocks@4.2.8

## 8.0.3

### Patch Changes

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973)]:
  - @peerbit/pubsub@5.3.6
  - peerbit@5.3.13
  - @peerbit/program@6.0.41

## 8.0.2

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.12

## 8.0.1

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.11
  - @peerbit/blocks@4.2.7
  - @peerbit/program@6.0.40
  - @peerbit/pubsub@5.3.5

## 8.0.0

### Major Changes

- [#1106](https://github.com/dao-xyz/peerbit/pull/1106) [`c97020d`](https://github.com/dao-xyz/peerbit/commit/c97020d5fba5fc35c5735622df95c76c05530c89) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Replace the legacy replayable HTTP administration signature with strict
  signed-request v2. Requests are now framed unambiguously, bound to a pinned
  server identity and per-process boot ID, freshness checked, protected by
  single-use nonces, and verified against the exact request target and raw body
  digest. Remote records persist the server identity used for audience pinning.
  Existing remote names retain that pin until explicitly removed, so routine
  re-enrollment cannot silently accept a substituted server identity.

  Legacy signed requests are intentionally rejected. Upgrade remote servers
  before their administrator clients, then reconnect with the server peer ID
  pinned.

### Patch Changes

- [#1105](https://github.com/dao-xyz/peerbit/pull/1105) [`9d33c80`](https://github.com/dao-xyz/peerbit/commit/9d33c80994372bfbf98061b87ee0157483ed347d) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Persist trust-list removals so revoked administrator keys remain revoked after a server restart, and report whether API revocation removed an existing key.

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551), [`82c3e80`](https://github.com/dao-xyz/peerbit/commit/82c3e802b713426f51a1884c370a582fa1b6eba1), [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/pubsub@5.3.4
  - peerbit@5.3.10
  - @peerbit/program@6.0.39

## 7.0.2

### Patch Changes

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - peerbit@5.3.9
  - @peerbit/blocks@4.2.5
  - @peerbit/pubsub@5.3.3
  - @peerbit/program@6.0.38

## 7.0.1

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - peerbit@5.3.8
  - @peerbit/program@6.0.37
  - @peerbit/blocks@4.2.4
  - @peerbit/pubsub@5.3.2

## 7.0.0

### Major Changes

- [#1049](https://github.com/dao-xyz/peerbit/pull/1049) [`05a9ebf`](https://github.com/dao-xyz/peerbit/commit/05a9ebfc8192231b44957e86edb17c40c51e5b41) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Retire provider-managed VM and DNS provisioning together with the hosted test-domain flow. Add a provider-neutral `peerbit domain configure` command for domains users control, retain cleanup of legacy Hetzner remotes, and report actionable manual cleanup details for legacy AWS remotes.

  Make domain reconfiguration transactional: serialize concurrent replacements, preserve and recover the previous certificate container, verify stable Docker and HTTPS readiness before activation, and retain bounded configuration history for rollback diagnostics.

  Add an invite-gated `peerbit domain lease` lifecycle for managed `nodes.peerchecker.com` names, including direct-IP ownership challenges, crash-safe local credentials, explicit renew/release/status commands, and background renewal while a configured node is running.

### Patch Changes

- [#1056](https://github.com/dao-xyz/peerbit/pull/1056) [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Raise vulnerable direct runtime dependency floors and replace the legacy
  elliptic secp256k1 implementation with the maintained noble-curves
  implementation. Raw (`PreHash.NONE`) secp256k1 signing and recovery now require
  an exact 32-byte prepared digest; verification rejects every other length.
  The package's direct `@noble/curves` edge stays on the secure Node 18-compatible
  1.9.7 line. The wider libp2p graph still carries an upstream transitive noble
  2.0.1 engine constraint; removing that separate dependency debt is outside this
  direct crypto replacement.

  Repository development-tool pins are scoped to their compatible parent lines.
  Those root `pnpm` overrides are not published, so applications upgrading these
  packages should refresh their own lockfiles to pick up the patched transitive
  versions.

- Updated dependencies [[`019cc7a`](https://github.com/dao-xyz/peerbit/commit/019cc7a270e51c4aaf83ac23bcad7e169f78e0b6), [`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`c57de9d`](https://github.com/dao-xyz/peerbit/commit/c57de9d4fbf5045f7a3ccbf9855ef34d6485a71a), [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0a5a9a0`](https://github.com/dao-xyz/peerbit/commit/0a5a9a0c0690a310e141b80bcb84ba04fd48b329), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - peerbit@5.3.7
  - @peerbit/pubsub@5.3.1
  - @peerbit/program@6.0.36
  - @peerbit/blocks@4.2.3
  - @peerbit/crypto@3.1.3
  - @peerbit/time@3.0.1

## 6.0.42

### Patch Changes

- Updated dependencies [[`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5)]:
  - @peerbit/blocks@4.2.2
  - peerbit@5.3.6
  - @peerbit/program@6.0.35

## 6.0.41

### Patch Changes

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4)]:
  - @peerbit/program@6.0.34
  - peerbit@5.3.5

## 6.0.40

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.4

## 6.0.39

### Patch Changes

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1
  - peerbit@5.3.3
  - @peerbit/program@6.0.33

## 6.0.38

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.2
  - @peerbit/blocks@4.2.0

## 6.0.37

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.1

## 6.0.36

### Patch Changes

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - peerbit@5.3.0
  - @peerbit/blocks@4.2.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/program@6.0.32

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.0-alpha1 to 1.0.1-alpha1
  - devDependencies
    - @peerbit/string bumped from 1.0.0-alpha1 to 1.0.1-alpha1
    - @peerbit/test-utils bumped from 1.0.0-alpha1 to 1.0.1-alpha1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.0 to 1.0.1
  - devDependencies
    - @peerbit/string bumped from 1.0.0 to 1.0.1
    - @peerbit/test-utils bumped from 1.0.0 to 1.0.1

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/string bumped from 1.0.1 to 1.0.2
    - @peerbit/test-utils bumped from 1.0.1 to 1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.1 to 1.0.2
  - devDependencies
    - @peerbit/string bumped from 1.0.2 to 1.0.3
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/string bumped from 1.0.3 to 1.0.4
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/string bumped from 1.0.4 to 1.0.5
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.5

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/string bumped from 1.0.5 to 1.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.4 to 1.0.5
  - devDependencies
    - @peerbit/string bumped from 1.0.6 to 1.0.7
    - @peerbit/test-utils bumped from 1.0.5 to 1.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.5 to 1.1.0
  - devDependencies
    - @peerbit/string bumped from 1.0.7 to 1.0.8
    - @peerbit/test-utils bumped from 1.0.6 to 1.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.0 to 1.1.1
  - devDependencies
    - @peerbit/string bumped from 1.0.8 to 1.0.9
    - @peerbit/test-utils bumped from 1.0.7 to 1.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.1 to 1.1.2
  - devDependencies
    - @peerbit/string bumped from 1.0.9 to 1.0.10
    - @peerbit/test-utils bumped from 1.0.8 to 1.0.9

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/string bumped from 1.0.10 to 1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.2 to 1.1.3
  - devDependencies
    - @peerbit/string bumped from 1.0.11 to 1.0.12
    - @peerbit/test-utils bumped from 1.0.9 to 1.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.3 to 1.1.4
  - devDependencies
    - @peerbit/string bumped from 1.0.12 to 1.0.13
    - @peerbit/test-utils bumped from 1.0.10 to 1.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.4 to 1.1.5
  - devDependencies
    - @peerbit/string bumped from 1.0.13 to 1.0.14
    - @peerbit/test-utils bumped from 1.0.11 to 1.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.6 to 1.1.7
  - devDependencies
    - @peerbit/string bumped from 1.0.15 to 2.0.0
    - @peerbit/test-utils bumped from 1.0.13 to 1.0.14

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/string bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/string bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.3 to 2.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.21 to 1.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.4 to 2.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.22 to 1.0.23

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.5 to 2.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.23 to 1.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.6 to 2.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.24 to 1.0.25

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.7 to 2.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.25 to 1.0.26

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.8 to 2.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.26 to 1.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.10 to 2.0.11
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.28 to 1.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.13 to 2.0.14
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.31 to 1.0.32

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.14 to 2.0.15
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.32 to 1.0.33

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.0 to 3.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.2 to 3.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.3 to 3.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.4 to 3.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.5 to 3.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.6 to 3.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.6 to 2.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.7 to 3.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.7 to 2.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.8 to 3.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.8 to 2.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.9 to 3.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.9 to 2.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.10 to 3.0.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.10 to 2.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.11 to 3.0.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.11 to 2.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.12 to 3.0.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.12 to 2.0.13

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.13 to 3.0.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.13 to 2.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.14 to 3.0.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.14 to 2.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.15 to 3.0.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.15 to 2.0.16

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.16 to 3.0.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.16 to 2.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.17 to 3.0.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.17 to 2.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.18 to 3.0.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.18 to 2.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.19 to 3.0.20
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.19 to 2.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.21 to 3.0.22
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.21 to 2.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.22 to 3.0.23
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.22 to 2.0.23

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.23 to 3.0.24
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.23 to 2.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.24 to 3.0.25
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.24 to 2.0.25

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.25 to 4.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.25 to 2.0.26

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.0 to 4.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.26 to 2.0.27

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.2 to 4.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.28 to 2.0.29

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.3 to 4.0.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.29 to 2.0.30

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.4 to 4.0.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.30 to 2.0.31

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.5 to 4.0.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.31 to 2.0.32

## [6.0.35](https://github.com/dao-xyz/peerbit/compare/server-v6.0.34...server-v6.0.35) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.31
    - peerbit bumped to 5.2.20
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.35

## [6.0.34](https://github.com/dao-xyz/peerbit/compare/server-v6.0.33...server-v6.0.34) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/program bumped to 6.0.30
    - @peerbit/pubsub bumped to 5.2.11
    - peerbit bumped to 5.2.19
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.34

## [6.0.33](https://github.com/dao-xyz/peerbit/compare/server-v6.0.32...server-v6.0.33) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
    - @peerbit/program bumped to 6.0.29
    - @peerbit/pubsub bumped to 5.2.10
    - peerbit bumped to 5.2.18
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.33

## [6.0.32](https://github.com/dao-xyz/peerbit/compare/server-v6.0.31...server-v6.0.32) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
    - @peerbit/program bumped to 6.0.28
    - @peerbit/pubsub bumped to 5.2.9
    - peerbit bumped to 5.2.17
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.32

## [6.0.31](https://github.com/dao-xyz/peerbit/compare/server-v6.0.30...server-v6.0.31) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
    - @peerbit/program bumped to 6.0.27
    - @peerbit/pubsub bumped to 5.2.8
    - peerbit bumped to 5.2.16
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.31

## [6.0.30](https://github.com/dao-xyz/peerbit/compare/server-v6.0.29...server-v6.0.30) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
    - @peerbit/program bumped to 6.0.26
    - @peerbit/pubsub bumped to 5.2.7
    - peerbit bumped to 5.2.15
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.30

## [6.0.29](https://github.com/dao-xyz/peerbit/compare/server-v6.0.28...server-v6.0.29) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/program bumped to 6.0.25
    - @peerbit/pubsub bumped to 5.2.6
    - peerbit bumped to 5.2.14
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.29

## [6.0.28](https://github.com/dao-xyz/peerbit/compare/server-v6.0.27...server-v6.0.28) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.24
    - @peerbit/pubsub bumped to 5.2.5
    - peerbit bumped to 5.2.13
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.28

## [6.0.27](https://github.com/dao-xyz/peerbit/compare/server-v6.0.26...server-v6.0.27) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.23
    - @peerbit/pubsub bumped to 5.2.4
    - peerbit bumped to 5.2.12
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.27

## [6.0.26](https://github.com/dao-xyz/peerbit/compare/server-v6.0.25...server-v6.0.26) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/program bumped to 6.0.22
    - @peerbit/pubsub bumped to 5.2.3
    - peerbit bumped to 5.2.11
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.26

## [6.0.25](https://github.com/dao-xyz/peerbit/compare/server-v6.0.24...server-v6.0.25) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.21
    - @peerbit/pubsub bumped to 5.2.2
    - peerbit bumped to 5.2.10
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.25

## [6.0.24](https://github.com/dao-xyz/peerbit/compare/server-v6.0.23...server-v6.0.24) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/program bumped to 6.0.20
    - @peerbit/pubsub bumped to 5.2.1
    - peerbit bumped to 5.2.9
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.24

## [6.0.23](https://github.com/dao-xyz/peerbit/compare/server-v6.0.22...server-v6.0.23) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1
    - @peerbit/program bumped to 6.0.19
    - peerbit bumped to 5.2.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.23

## [6.0.22](https://github.com/dao-xyz/peerbit/compare/server-v6.0.21...server-v6.0.22) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
    - @peerbit/program bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.2.0
    - peerbit bumped to 5.2.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.22

## [6.0.21](https://github.com/dao-xyz/peerbit/compare/server-v6.0.20...server-v6.0.21) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.6
    - peerbit bumped to 5.2.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.21

## [6.0.20](https://github.com/dao-xyz/peerbit/compare/server-v6.0.19...server-v6.0.20) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.0.11
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/program bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.5
    - peerbit bumped to 5.2.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.20

## [6.0.19](https://github.com/dao-xyz/peerbit/compare/server-v6.0.18...server-v6.0.19) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.4
    - @peerbit/program bumped to 6.0.15
    - @peerbit/pubsub bumped to 5.1.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.19

## [6.0.18](https://github.com/dao-xyz/peerbit/compare/server-v6.0.17...server-v6.0.18) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.3
    - @peerbit/program bumped to 6.0.14
    - @peerbit/pubsub bumped to 5.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.18

## [6.0.17](https://github.com/dao-xyz/peerbit/compare/server-v6.0.16...server-v6.0.17) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.2
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/program bumped to 6.0.13
    - @peerbit/pubsub bumped to 5.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.17

## [6.0.16](https://github.com/dao-xyz/peerbit/compare/server-v6.0.15...server-v6.0.16) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.1
    - @peerbit/blocks bumped to 4.0.9
    - @peerbit/program bumped to 6.0.12
    - @peerbit/pubsub bumped to 5.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.16

## [6.0.15](https://github.com/dao-xyz/peerbit/compare/server-v6.0.14...server-v6.0.15) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.0
    - @peerbit/program bumped to 6.0.11
    - @peerbit/pubsub bumped to 5.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.15

## [6.0.14](https://github.com/dao-xyz/peerbit/compare/server-v6.0.13...server-v6.0.14) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.2
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/program bumped to 6.0.10
    - @peerbit/pubsub bumped to 5.0.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.14

## [6.0.13](https://github.com/dao-xyz/peerbit/compare/server-v6.0.12...server-v6.0.13) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.1
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/program bumped to 6.0.9
    - @peerbit/pubsub bumped to 5.0.7
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.13

## [6.0.12](https://github.com/dao-xyz/peerbit/compare/server-v6.0.11...server-v6.0.12) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.12

## [6.0.11](https://github.com/dao-xyz/peerbit/compare/server-v6.0.10...server-v6.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.11
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/program bumped to 6.0.8
    - @peerbit/pubsub bumped to 5.0.6
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.11

## [6.0.10](https://github.com/dao-xyz/peerbit/compare/server-v6.0.9...server-v6.0.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.10
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/program bumped to 6.0.7
    - @peerbit/pubsub bumped to 5.0.5
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.10

## [6.0.9](https://github.com/dao-xyz/peerbit/compare/server-v6.0.8...server-v6.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.9
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/program bumped to 6.0.6
    - @peerbit/pubsub bumped to 5.0.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.9

## [6.0.8](https://github.com/dao-xyz/peerbit/compare/server-v6.0.7...server-v6.0.8) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.8
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.8

## [6.0.7](https://github.com/dao-xyz/peerbit/compare/server-v6.0.6...server-v6.0.7) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.7
    - @peerbit/program bumped to 6.0.5
    - @peerbit/pubsub bumped to 5.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.7

## [6.0.6](https://github.com/dao-xyz/peerbit/compare/server-v6.0.5...server-v6.0.6) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.6
    - @peerbit/blocks bumped to 4.0.3
    - @peerbit/program bumped to 6.0.4
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.6

## [6.0.5](https://github.com/dao-xyz/peerbit/compare/server-v6.0.4...server-v6.0.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.5
    - @peerbit/blocks bumped to 4.0.2
    - @peerbit/program bumped to 6.0.3
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.5

## [6.0.4](https://github.com/dao-xyz/peerbit/compare/server-v6.0.3...server-v6.0.4) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.4
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/program bumped to 6.0.2
    - @peerbit/pubsub bumped to 5.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.4

## [6.0.3](https://github.com/dao-xyz/peerbit/compare/server-v6.0.2...server-v6.0.3) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.3
    - @peerbit/program bumped to 6.0.1
    - @peerbit/pubsub bumped to 5.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.3

## [6.0.2](https://github.com/dao-xyz/peerbit/compare/server-v6.0.1...server-v6.0.2) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.2
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.2

## [6.0.1](https://github.com/dao-xyz/peerbit/compare/server-v6.0.0...server-v6.0.1) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.1
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.1

## [6.0.0](https://github.com/dao-xyz/peerbit/compare/server-v5.10.14...server-v6.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.0
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/program bumped to 6.0.0
    - @peerbit/pubsub bumped to 5.0.0
    - @peerbit/time bumped to 3.0.0
  - devDependencies
    - @peerbit/test-utils bumped to 3.0.0

## [5.10.14](https://github.com/dao-xyz/peerbit/compare/server-v5.10.13...server-v5.10.14) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.19
    - @peerbit/program bumped to 5.6.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.19

## [5.10.13](https://github.com/dao-xyz/peerbit/compare/server-v5.10.12...server-v5.10.13) (2026-01-24)

### Bug Fixes

- **server:** handle unhandled promise rejections and uncaught exceptions ([7ec5e7a](https://github.com/dao-xyz/peerbit/commit/7ec5e7ae424397802cd86d5a8899c29bbd5b5c78))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.18
    - @peerbit/blocks bumped to 3.1.8
    - @peerbit/program bumped to 5.6.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.18

## [5.10.12](https://github.com/dao-xyz/peerbit/compare/server-v5.10.11...server-v5.10.12) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.17
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.17

## [5.10.11](https://github.com/dao-xyz/peerbit/compare/server-v5.10.10...server-v5.10.11) (2026-01-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.16
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/program bumped to 5.6.1
    - @peerbit/pubsub bumped to 4.1.4
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.16

## [5.10.10](https://github.com/dao-xyz/peerbit/compare/server-v5.10.9...server-v5.10.10) (2026-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.15
    - @peerbit/program bumped to 5.6.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.15

## [5.10.9](https://github.com/dao-xyz/peerbit/compare/server-v5.10.8...server-v5.10.9) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.14
    - @peerbit/blocks bumped to 3.1.6
    - @peerbit/program bumped to 5.5.2
    - @peerbit/pubsub bumped to 4.1.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.14

## [5.10.8](https://github.com/dao-xyz/peerbit/compare/server-v5.10.7...server-v5.10.8) (2026-01-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.13
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.13

## [5.10.7](https://github.com/dao-xyz/peerbit/compare/server-v5.10.6...server-v5.10.7) (2025-12-30)

### Bug Fixes

- force libsodium 0.7.15 tmp ([663c997](https://github.com/dao-xyz/peerbit/commit/663c997100237cebcfc28bd782cd4057ab22e8d6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.12
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/crypto bumped to 2.4.1
    - @peerbit/program bumped to 5.5.1
    - @peerbit/pubsub bumped to 4.1.2
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.12

## [5.10.6](https://github.com/dao-xyz/peerbit/compare/server-v5.10.5...server-v5.10.6) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.11
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.11

## [5.10.5](https://github.com/dao-xyz/peerbit/compare/server-v5.10.4...server-v5.10.5) (2025-12-26)

### Bug Fixes

- improve self-update restarting behavoiur when existing program are re-opened ([325a063](https://github.com/dao-xyz/peerbit/commit/325a063192b0b1bb0620816cac7326a4101fab3c))

## [5.10.4](https://github.com/dao-xyz/peerbit/compare/server-v5.10.3...server-v5.10.4) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.10
    - @peerbit/program bumped to 5.5.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.10

## [5.10.3](https://github.com/dao-xyz/peerbit/compare/server-v5.10.2...server-v5.10.3) (2025-12-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.9
    - @peerbit/blocks bumped to 3.1.4
    - @peerbit/program bumped to 5.4.5
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.9

## [5.10.2](https://github.com/dao-xyz/peerbit/compare/server-v5.10.1...server-v5.10.2) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.8
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.8

## [5.10.1](https://github.com/dao-xyz/peerbit/compare/server-v5.10.0...server-v5.10.1) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.7
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.7

## [5.10.0](https://github.com/dao-xyz/peerbit/compare/server-v5.9.6...server-v5.10.0) (2025-12-18)

### Features

- add hetzner ([3efd4af](https://github.com/dao-xyz/peerbit/commit/3efd4af1a1b4a1b17ca582bd88b8ea052895b42c))

## [5.9.6](https://github.com/dao-xyz/peerbit/compare/server-v5.9.5...server-v5.9.6) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.6
    - @peerbit/program bumped to 5.4.4
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.6

## [5.9.5](https://github.com/dao-xyz/peerbit/compare/server-v5.9.4...server-v5.9.5) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.5
    - @peerbit/blocks bumped to 3.1.3
    - @peerbit/program bumped to 5.4.3
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.5

## [5.9.4](https://github.com/dao-xyz/peerbit/compare/server-v5.9.3...server-v5.9.4) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.4
    - @peerbit/blocks bumped to 3.1.2
    - @peerbit/program bumped to 5.4.2
    - @peerbit/pubsub bumped to 4.1.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.4

## [5.9.3](https://github.com/dao-xyz/peerbit/compare/server-v5.9.2...server-v5.9.3) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.3
    - @peerbit/blocks bumped to 3.1.1
    - @peerbit/program bumped to 5.4.1
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.3

## [5.9.2](https://github.com/dao-xyz/peerbit/compare/server-v5.9.1...server-v5.9.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.2
    - @peerbit/program bumped to 5.4.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.2

## [5.9.1](https://github.com/dao-xyz/peerbit/compare/server-v5.9.0...server-v5.9.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.1
    - @peerbit/program bumped to 1.1.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.1

## [5.9.0](https://github.com/dao-xyz/peerbit/compare/server-v5.8.16...server-v5.9.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/crypto bumped to 2.4.0
    - @peerbit/program bumped to 1.0.0
    - @peerbit/pubsub bumped to 4.1.0
    - @peerbit/time bumped to 2.3.0
  - devDependencies
    - @peerbit/test-utils bumped to 2.3.0

## [5.8.16](https://github.com/dao-xyz/peerbit/compare/server-v5.8.15...server-v5.8.16) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.3.10
    - @peerbit/program bumped to 5.3.6
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.11

## [5.8.15](https://github.com/dao-xyz/peerbit/compare/server-v5.8.14...server-v5.8.15) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.3.9
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/crypto bumped to 2.3.13
    - @peerbit/program bumped to 5.3.5
    - @peerbit/pubsub bumped to 4.0.18
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.10

## [5.8.14](https://github.com/dao-xyz/peerbit/compare/server-v5.8.13...server-v5.8.14) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))
- migrate to libp2p v3 ([9a8bbf9](https://github.com/dao-xyz/peerbit/commit/9a8bbf9d494064908194e8ee17643089c8273a80))
- pnpm package manager ([a6e95de](https://github.com/dao-xyz/peerbit/commit/a6e95de9a4fb418acd73f68639bec66fe6747856))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.3.8
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/crypto bumped to 2.3.12
    - @peerbit/program bumped to 5.3.4
    - @peerbit/pubsub bumped to 4.0.17
  - devDependencies
    - @peerbit/test-utils bumped to 2.2.9

## [5.8.13](https://github.com/dao-xyz/peerbit/compare/server-v5.8.12...server-v5.8.13) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.6 to 4.3.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.7 to 2.2.8

## [5.8.12](https://github.com/dao-xyz/peerbit/compare/server-v5.8.11...server-v5.8.12) (2025-09-25)

### Bug Fixes

- bump axios ([40eedc0](https://github.com/dao-xyz/peerbit/commit/40eedc0f5c9784a05a95bf2ca1ef1997961eed2e))

## [5.8.11](https://github.com/dao-xyz/peerbit/compare/server-v5.8.10...server-v5.8.11) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.5 to 4.3.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.6 to 2.2.7

## [5.8.10](https://github.com/dao-xyz/peerbit/compare/server-v5.8.9...server-v5.8.10) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.4 to 4.3.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.5 to 2.2.6

## [5.8.9](https://github.com/dao-xyz/peerbit/compare/server-v5.8.8...server-v5.8.9) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.3 to 4.3.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.4 to 2.2.5

## [5.8.8](https://github.com/dao-xyz/peerbit/compare/server-v5.8.7...server-v5.8.8) (2025-09-24)

### Bug Fixes

- tmp disable webrtc direct ([d25431a](https://github.com/dao-xyz/peerbit/commit/d25431a71d35fa55c51b00194248d329f3edaa70))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.2 to 4.3.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.3 to 2.2.4

## [5.8.7](https://github.com/dao-xyz/peerbit/compare/server-v5.8.6...server-v5.8.7) (2025-09-19)

### Bug Fixes

- disable reconnections by default ([4a6b62b](https://github.com/dao-xyz/peerbit/commit/4a6b62b92d72713ff37db390f3c78afd28ecdff3))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.1 to 4.3.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.2 to 2.2.3

## [5.8.6](https://github.com/dao-xyz/peerbit/compare/server-v5.8.5...server-v5.8.6) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.0 to 4.3.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.0 to 2.2.2

## [5.8.5](https://github.com/dao-xyz/peerbit/compare/server-v5.8.4...server-v5.8.5) (2025-09-18)

### Bug Fixes

- clean up formatting and add stats command to CLI ([2f6fc7f](https://github.com/dao-xyz/peerbit/commit/2f6fc7f1e88b88b0f4bf754a500e186344a6b6b5))

## [5.8.4](https://github.com/dao-xyz/peerbit/compare/server-v5.8.3...server-v5.8.4) (2025-09-18)

### Bug Fixes

- requeire email on remote domain spawn and always trust self ([9b0640c](https://github.com/dao-xyz/peerbit/commit/9b0640c670eaff598667db71a5f5a7eb0a4dd6fa))

## [5.8.3](https://github.com/dao-xyz/peerbit/compare/server-v5.8.2...server-v5.8.3) (2025-09-18)

### Bug Fixes

- revert email change ([c30b40f](https://github.com/dao-xyz/peerbit/commit/c30b40fede167e75cf600ca5aa0a088a9c1e71b7))

## [5.8.2](https://github.com/dao-xyz/peerbit/compare/server-v5.8.1...server-v5.8.2) (2025-09-18)

### Bug Fixes

- rm unused imports ([f9823a0](https://github.com/dao-xyz/peerbit/commit/f9823a05fb0a071ee439d9feb605d5a3796eee54))
- test teardown ([44aa57d](https://github.com/dao-xyz/peerbit/commit/44aa57d8c7ad34c386b9c72ce8308081006d25f0))
- type casting ([8f8f903](https://github.com/dao-xyz/peerbit/commit/8f8f903514ca196389f6087df1ea8e4a242ba691))

## [5.8.1](https://github.com/dao-xyz/peerbit/compare/server-v5.8.0...server-v5.8.1) (2025-09-18)

### Bug Fixes

- remove dev dep ([633b9ba](https://github.com/dao-xyz/peerbit/commit/633b9bad18c991e50e078bc9213fe1d3ab89ae3e))

## [5.8.0](https://github.com/dao-xyz/peerbit/compare/server-v5.7.0...server-v5.8.0) (2025-09-18)

### Features

- add stats endpoint to retrieve connection and dial queue information ([5d4e53c](https://github.com/dao-xyz/peerbit/commit/5d4e53c2f4ed68975b260a1792112522b4e26f70))
- support to launch server with specific version ([4135175](https://github.com/dao-xyz/peerbit/commit/4135175b68b9096a9dcbcbe63c005a32728d1afa))

### Bug Fixes

- remove stream block from nginx config and update announce/listen addresses for libp2p ([58d3d09](https://github.com/dao-xyz/peerbit/commit/58d3d094c41618537995c24d11cfc72dd8a6f49e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.2.0 to 4.3.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.2.0 to 2.2.1
    - peerbit bumped from ^4.2.0 to ^4.3.0

## [5.7.0](https://github.com/dao-xyz/peerbit/compare/server-v5.6.4...server-v5.7.0) (2025-09-16)

### Features

- add webrtc direct support ([ec49bca](https://github.com/dao-xyz/peerbit/commit/ec49bca97650b46c6ab412544c7c1af44b4914c5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.49 to 4.2.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.60 to 2.2.0

## [5.6.4](https://github.com/dao-xyz/peerbit/compare/server-v5.6.3...server-v5.6.4) (2025-09-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.48 to 4.1.49
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.59 to 2.1.60

## [5.6.3](https://github.com/dao-xyz/peerbit/compare/server-v5.6.2...server-v5.6.3) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.47 to 4.1.48
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.58 to 2.1.59

## [5.6.2](https://github.com/dao-xyz/peerbit/compare/server-v5.6.1...server-v5.6.2) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.46 to 4.1.47
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.57 to 2.1.58

## [5.6.1](https://github.com/dao-xyz/peerbit/compare/server-v5.6.0...server-v5.6.1) (2025-09-09)

### Bug Fixes

- add describe instanceid timeout ([45d41e8](https://github.com/dao-xyz/peerbit/commit/45d41e85202c6c7611ca342faa9f6a4512c01f6c))

## [5.6.0](https://github.com/dao-xyz/peerbit/compare/server-v5.5.0...server-v5.6.0) (2025-09-05)

### Features

- add self update command ([aeb9685](https://github.com/dao-xyz/peerbit/commit/aeb96855704c7f72a73ee14bae1c12608f222607))

## [5.5.0](https://github.com/dao-xyz/peerbit/compare/server-v5.4.16...server-v5.5.0) (2025-09-04)

### Features

- add uninstall command ([6611d7c](https://github.com/dao-xyz/peerbit/commit/6611d7cafc5d01fa8932c98709cfaa85bda34cdd))

### Bug Fixes

- improved isNode check ([ae77b95](https://github.com/dao-xyz/peerbit/commit/ae77b95daae97df250cc88a592cd802a94ef9b45))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.45 to 4.1.46
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.56 to 2.1.57

## [5.4.16](https://github.com/dao-xyz/peerbit/compare/server-v5.4.15...server-v5.4.16) (2025-09-02)

### Bug Fixes

- restart command ([d333491](https://github.com/dao-xyz/peerbit/commit/d3334916b11982dcdea5c6c2b269511ff0a34744))

## [5.4.15](https://github.com/dao-xyz/peerbit/compare/server-v5.4.14...server-v5.4.15) (2025-09-02)

### Bug Fixes

- handle certificate renewal ([a4bcfcf](https://github.com/dao-xyz/peerbit/commit/a4bcfcffba0c2fd6215fe42f87b738f186d898cc))

## [5.4.14](https://github.com/dao-xyz/peerbit/compare/server-v5.4.13...server-v5.4.14) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.44 to 4.1.45
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.55 to 2.1.56

## [5.4.13](https://github.com/dao-xyz/peerbit/compare/server-v5.4.12...server-v5.4.13) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.43 to 4.1.44
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.54 to 2.1.55

## [5.4.12](https://github.com/dao-xyz/peerbit/compare/server-v5.4.11...server-v5.4.12) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.42 to 4.1.43
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.53 to 2.1.54

## [5.4.11](https://github.com/dao-xyz/peerbit/compare/server-v5.4.10...server-v5.4.11) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.41 to 4.1.42
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.52 to 2.1.53

## [5.4.10](https://github.com/dao-xyz/peerbit/compare/server-v5.4.9...server-v5.4.10) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.40 to 4.1.41
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.51 to 2.1.52

## [5.4.9](https://github.com/dao-xyz/peerbit/compare/server-v5.4.8...server-v5.4.9) (2025-07-12)

### Bug Fixes

- bump nodejs to 22 ([e15a883](https://github.com/dao-xyz/peerbit/commit/e15a883ed903ed9a6c184ca36f1bf3a2bdf79329))

## [5.4.8](https://github.com/dao-xyz/peerbit/compare/server-v5.4.7...server-v5.4.8) (2025-06-18)

### Dependencies

- The following workspace dependencies were updated
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.50 to 2.1.51

## [5.4.7](https://github.com/dao-xyz/peerbit/compare/server-v5.4.6...server-v5.4.7) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.39 to 4.1.40
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.49 to 2.1.50

## [5.4.6](https://github.com/dao-xyz/peerbit/compare/server-v5.4.5...server-v5.4.6) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.38 to 4.1.39
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.48 to 2.1.49

## [5.4.5](https://github.com/dao-xyz/peerbit/compare/server-v5.4.4...server-v5.4.5) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.37 to 4.1.38
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.47 to 2.1.48

## [5.4.4](https://github.com/dao-xyz/peerbit/compare/server-v5.4.3...server-v5.4.4) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.36 to 4.1.37
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.46 to 2.1.47

## [5.4.3](https://github.com/dao-xyz/peerbit/compare/server-v5.4.2...server-v5.4.3) (2025-05-28)

### Bug Fixes

- close-all and drop-all ([c66c749](https://github.com/dao-xyz/peerbit/commit/c66c749d7d9e0dcb85664eceb34b511fd4af2d44))

## [5.4.2](https://github.com/dao-xyz/peerbit/compare/server-v5.4.1...server-v5.4.2) (2025-05-25)

### Bug Fixes

- restart programs with original args ([b3a3de9](https://github.com/dao-xyz/peerbit/commit/b3a3de9805547d38a890ec550b0ee24a0cec25bc))

## [5.4.1](https://github.com/dao-xyz/peerbit/compare/server-v5.4.0...server-v5.4.1) (2025-04-30)

### Bug Fixes

- handle NODE_PATH on restart ([17866d1](https://github.com/dao-xyz/peerbit/commit/17866d10f04fbff2eac2ed453c891d13ef0477d0))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.35 to 4.1.36
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.45 to 2.1.46

## [5.4.0](https://github.com/dao-xyz/peerbit/compare/server-v5.3.2...server-v5.4.0) (2025-04-30)

### Features

- add versions endpoint ([951a98f](https://github.com/dao-xyz/peerbit/commit/951a98fa1e38503d9c1da2506ef2aacac5eef96a))

### Bug Fixes

- set max listener limit to 1e5 ([d423a3f](https://github.com/dao-xyz/peerbit/commit/d423a3f2a24b302fd5eb2f138e6e6b0d12edb130))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.34 to 4.1.35
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.44 to 2.1.45

## [5.3.2](https://github.com/dao-xyz/peerbit/compare/server-v5.3.1...server-v5.3.2) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.33 to 4.1.34
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.43 to 2.1.44

## [5.3.1](https://github.com/dao-xyz/peerbit/compare/server-v5.3.0...server-v5.3.1) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.32 to 4.1.33
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.42 to 2.1.43

## [5.3.0](https://github.com/dao-xyz/peerbit/compare/server-v5.2.3...server-v5.3.0) (2025-04-22)

### Features

- close and drop all ([99d24e0](https://github.com/dao-xyz/peerbit/commit/99d24e080dad220b90cd7f2e0ed89bdba59a84cd))

## [5.2.3](https://github.com/dao-xyz/peerbit/compare/server-v5.2.2...server-v5.2.3) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.31 to 4.1.32
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.41 to 2.1.42

## [5.2.2](https://github.com/dao-xyz/peerbit/compare/server-v5.2.1...server-v5.2.2) (2025-04-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.30 to 4.1.31
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.40 to 2.1.41

## [5.2.1](https://github.com/dao-xyz/peerbit/compare/server-v5.2.0...server-v5.2.1) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.29 to 4.1.30
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.39 to 2.1.40

## [5.2.0](https://github.com/dao-xyz/peerbit/compare/server-v5.1.16...server-v5.2.0) (2025-04-08)

### Features

- get logs ([ed011b4](https://github.com/dao-xyz/peerbit/commit/ed011b48d948b84f20e510eddd8bc8bf65e3f0a8))

## [5.1.16](https://github.com/dao-xyz/peerbit/compare/server-v5.1.15...server-v5.1.16) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.28 to 4.1.29
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.38 to 2.1.39

## [5.1.15](https://github.com/dao-xyz/peerbit/compare/server-v5.1.14...server-v5.1.15) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.27 to 4.1.28
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.37 to 2.1.38

## [5.1.14](https://github.com/dao-xyz/peerbit/compare/server-v5.1.13...server-v5.1.14) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.26 to 4.1.27
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.36 to 2.1.37

## [5.1.13](https://github.com/dao-xyz/peerbit/compare/server-v5.1.12...server-v5.1.13) (2025-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.25 to 4.1.26
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.35 to 2.1.36

## [5.1.12](https://github.com/dao-xyz/peerbit/compare/server-v5.1.11...server-v5.1.12) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.24 to 4.1.25
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.34 to 2.1.35

## [5.1.11](https://github.com/dao-xyz/peerbit/compare/server-v5.1.10...server-v5.1.11) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.23 to 4.1.24
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.33 to 2.1.34

## [5.1.10](https://github.com/dao-xyz/peerbit/compare/server-v5.1.9...server-v5.1.10) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.22 to 4.1.23
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.32 to 2.1.33

## [5.1.9](https://github.com/dao-xyz/peerbit/compare/server-v5.1.8...server-v5.1.9) (2025-03-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.21 to 4.1.22
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.31 to 2.1.32

## [5.1.8](https://github.com/dao-xyz/peerbit/compare/server-v5.1.7...server-v5.1.8) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.20 to 4.1.21
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.30 to 2.1.31

## [5.1.7](https://github.com/dao-xyz/peerbit/compare/server-v5.1.6...server-v5.1.7) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.19 to 4.1.20
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.29 to 2.1.30

## [5.1.6](https://github.com/dao-xyz/peerbit/compare/server-v5.1.5...server-v5.1.6) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.18 to 4.1.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.28 to 2.1.29

## [5.1.5](https://github.com/dao-xyz/peerbit/compare/server-v5.1.4...server-v5.1.5) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.17 to 4.1.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.27 to 2.1.28

## [5.1.4](https://github.com/dao-xyz/peerbit/compare/server-v5.1.3...server-v5.1.4) (2025-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.16 to 4.1.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.26 to 2.1.27

## [5.1.3](https://github.com/dao-xyz/peerbit/compare/server-v5.1.2...server-v5.1.3) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.15 to 4.1.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.25 to 2.1.26

## [5.1.2](https://github.com/dao-xyz/peerbit/compare/server-v5.1.1...server-v5.1.2) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.14 to 4.1.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.24 to 2.1.25

## [5.1.1](https://github.com/dao-xyz/peerbit/compare/server-v5.1.0...server-v5.1.1) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.13 to 4.1.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.23 to 2.1.24

## [5.1.0](https://github.com/dao-xyz/peerbit/compare/server-v5.0.70...server-v5.1.0) (2025-02-23)

### Features

- allow passing args on opening program ([c709e20](https://github.com/dao-xyz/peerbit/commit/c709e20a6c1198a6c10ec0d632b41e9fdfb351d1))

## [5.0.70](https://github.com/dao-xyz/peerbit/compare/server-v5.0.69...server-v5.0.70) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.12 to 4.1.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.22 to 2.1.23

## [5.0.69](https://github.com/dao-xyz/peerbit/compare/server-v5.0.68...server-v5.0.69) (2025-02-21)

### Bug Fixes

- increate negotiation timeout by defualt ([8cae2b9](https://github.com/dao-xyz/peerbit/commit/8cae2b9f34a2b4aefab9bb7e4ca3191c03bfa7f6))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.11 to 4.1.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.21 to 2.1.22

## [5.0.68](https://github.com/dao-xyz/peerbit/compare/server-v5.0.67...server-v5.0.68) (2025-02-20)

### Bug Fixes

- disable abortConnectionOnPingFailure by default ([58dee0c](https://github.com/dao-xyz/peerbit/commit/58dee0c62ad08a6c22d243551a0c8d41365c4cbf))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.10 to 4.1.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.20 to 2.1.21

## [5.0.67](https://github.com/dao-xyz/peerbit/compare/server-v5.0.66...server-v5.0.67) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.9 to 4.1.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.19 to 2.1.20

## [5.0.66](https://github.com/dao-xyz/peerbit/compare/server-v5.0.65...server-v5.0.66) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.8 to 4.1.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.18 to 2.1.19

## [5.0.65](https://github.com/dao-xyz/peerbit/compare/server-v5.0.64...server-v5.0.65) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.7 to 4.1.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.17 to 2.1.18

## [5.0.64](https://github.com/dao-xyz/peerbit/compare/server-v5.0.63...server-v5.0.64) (2025-02-06)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.6 to 4.1.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.16 to 2.1.17

## [5.0.63](https://github.com/dao-xyz/peerbit/compare/server-v5.0.62...server-v5.0.63) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.5 to 4.1.6
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.15 to 2.1.16

## [5.0.62](https://github.com/dao-xyz/peerbit/compare/server-v5.0.61...server-v5.0.62) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.4 to 4.1.5
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.14 to 2.1.15

## [5.0.61](https://github.com/dao-xyz/peerbit/compare/server-v5.0.60...server-v5.0.61) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.3 to 4.1.4
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.13 to 2.1.14

## [5.0.60](https://github.com/dao-xyz/peerbit/compare/server-v5.0.59...server-v5.0.60) (2025-01-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.2 to 4.1.3
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.12 to 2.1.13

## [5.0.59](https://github.com/dao-xyz/peerbit/compare/server-v5.0.58...server-v5.0.59) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.1 to 4.1.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.11 to 2.1.12

## [5.0.58](https://github.com/dao-xyz/peerbit/compare/server-v5.0.57...server-v5.0.58) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.0 to 4.1.1
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.10 to 2.1.11

## [5.0.57](https://github.com/dao-xyz/peerbit/compare/server-v5.0.56...server-v5.0.57) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.27 to 4.1.0
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.9 to 2.1.10

## [5.0.56](https://github.com/dao-xyz/peerbit/compare/server-v5.0.55...server-v5.0.56) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.26 to 4.0.27
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.8 to 2.1.9

## [5.0.55](https://github.com/dao-xyz/peerbit/compare/server-v5.0.54...server-v5.0.55) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.25 to 4.0.26
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.7 to 2.1.8

## [5.0.54](https://github.com/dao-xyz/peerbit/compare/server-v5.0.53...server-v5.0.54) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.24 to 4.0.25
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.6 to 2.1.7

## [5.0.53](https://github.com/dao-xyz/peerbit/compare/server-v5.0.52...server-v5.0.53) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.23 to 4.0.24
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.5 to 2.1.6

## [5.0.52](https://github.com/dao-xyz/peerbit/compare/server-v5.0.51...server-v5.0.52) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.22 to 4.0.23
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.4 to 2.1.5

## [5.0.51](https://github.com/dao-xyz/peerbit/compare/server-v5.0.50...server-v5.0.51) (2024-10-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.21 to 4.0.22
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.3 to 2.1.4

## [5.0.50](https://github.com/dao-xyz/peerbit/compare/server-v5.0.49...server-v5.0.50) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.20 to 4.0.21
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.2 to 2.1.3

## [5.0.49](https://github.com/dao-xyz/peerbit/compare/server-v5.0.48...server-v5.0.49) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.19 to 4.0.20
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.1 to 2.1.2

## [5.0.48](https://github.com/dao-xyz/peerbit/compare/server-v5.0.47...server-v5.0.48) (2024-10-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.18 to 4.0.19
  - devDependencies
    - @peerbit/test-utils bumped from 2.1.0 to 2.1.1

## [5.0.47](https://github.com/dao-xyz/peerbit/compare/server-v5.0.46...server-v5.0.47) (2024-10-11)

### Bug Fixes

- update libp2p ([d24f5e1](https://github.com/dao-xyz/peerbit/commit/d24f5e17adcd0ba5e8230ca02bcd86f3960c7bc6))
- update libp2p ([946a904](https://github.com/dao-xyz/peerbit/commit/946a904ea6cade2bf3de47f014a3fb96ed99e727))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.17 to 4.0.18
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.43 to 2.1.0

## [5.0.46](https://github.com/dao-xyz/peerbit/compare/server-v5.0.45...server-v5.0.46) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.16 to 4.0.17
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.42 to 2.0.43

## [5.0.45](https://github.com/dao-xyz/peerbit/compare/server-v5.0.44...server-v5.0.45) (2024-09-06)

### Bug Fixes

- use Node 20 instead of 19 ([4ec760d](https://github.com/dao-xyz/peerbit/commit/4ec760dcffb590e261f7677471f7a263e637104a))

## [5.0.44](https://github.com/dao-xyz/peerbit/compare/server-v5.0.43...server-v5.0.44) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.15 to 4.0.16
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.41 to 2.0.42

## [5.0.43](https://github.com/dao-xyz/peerbit/compare/server-v5.0.42...server-v5.0.43) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.14 to 4.0.15
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.40 to 2.0.41

## [5.0.42](https://github.com/dao-xyz/peerbit/compare/server-v5.0.41...server-v5.0.42) (2024-08-12)

### Bug Fixes

- name certbot process correctly ([167097c](https://github.com/dao-xyz/peerbit/commit/167097c9c5c144b2c01934e337554c0c873db15c))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.13 to 4.0.14
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.39 to 2.0.40

## [5.0.41](https://github.com/dao-xyz/peerbit/compare/server-v5.0.40...server-v5.0.41) (2024-08-12)

### Bug Fixes

- copy nginx template to src on postbuild ([325235b](https://github.com/dao-xyz/peerbit/commit/325235b506a830f1382c3b497fd6f51da5fc6f2d))

## [5.0.40](https://github.com/dao-xyz/peerbit/compare/server-v5.0.39...server-v5.0.40) (2024-08-12)

### Bug Fixes

- install make on start ([8c33ab6](https://github.com/dao-xyz/peerbit/commit/8c33ab6e175f336d5cbc2f787b25fce5cc647287))

## [5.0.39](https://github.com/dao-xyz/peerbit/compare/server-v5.0.38...server-v5.0.39) (2024-08-11)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.12 to 4.0.13
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.38 to 2.0.39

## [5.0.38](https://github.com/dao-xyz/peerbit/compare/server-v5.0.37...server-v5.0.38) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.11 to 4.0.12
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.37 to 2.0.38

## [5.0.37](https://github.com/dao-xyz/peerbit/compare/server-v5.0.36...server-v5.0.37) (2024-07-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.10 to 4.0.11
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.36 to 2.0.37

## [5.0.36](https://github.com/dao-xyz/peerbit/compare/server-v5.0.35...server-v5.0.36) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.9 to 4.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.35 to 2.0.36

## [5.0.35](https://github.com/dao-xyz/peerbit/compare/server-v5.0.34...server-v5.0.35) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.8 to 4.0.9
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.34 to 2.0.35

## [5.0.34](https://github.com/dao-xyz/peerbit/compare/server-v5.0.33...server-v5.0.34) (2024-07-20)

### Bug Fixes

- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- update ui copy path ([1a2928c](https://github.com/dao-xyz/peerbit/commit/1a2928c68accb0f969a3d3760bde50a1707de573))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.7 to 4.0.8
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.33 to 2.0.34

## [5.0.33](https://github.com/dao-xyz/peerbit/compare/server-v5.0.32...server-v5.0.33) (2024-02-26)

### Bug Fixes

- catch uncaughtException ([03d1825](https://github.com/dao-xyz/peerbit/commit/03d18254e3a165987dbb486cfb795a7b8a290f8d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.6 to 4.0.7
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.32 to 2.0.33

## [5.0.28](https://github.com/dao-xyz/peerbit/compare/server-v5.0.27...server-v5.0.28) (2024-02-02)

### Bug Fixes

- add shutown codes to message ([0fea0b8](https://github.com/dao-xyz/peerbit/commit/0fea0b81ccfd1374473d6c0ebc8e2d59a662aad7))
- don't redirect on acme challange ([e22d953](https://github.com/dao-xyz/peerbit/commit/e22d953de3866beec85120bdd9d5d4d48848051e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.1 to 4.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.27 to 2.0.28

## [5.0.21](https://github.com/dao-xyz/peerbit/compare/server-v5.0.20...server-v5.0.21) (2024-01-26)

### Bug Fixes

- update libp2p ([52b8b0f](https://github.com/dao-xyz/peerbit/commit/52b8b0f8a7468848e80fdcc990ccc5bc71932480))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.20 to 3.0.21
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.20 to 2.0.21

## [5.0.2](https://github.com/dao-xyz/peerbit/compare/server-v5.0.1...server-v5.0.2) (2024-01-01)

### Bug Fixes

- re-enable bootstrap tests ([96ca266](https://github.com/dao-xyz/peerbit/commit/96ca266ea0443b71ef18afa88192a42cc737b9ff))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.1 to 3.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 2.0.1 to 2.0.2

## [5.0.0](https://github.com/dao-xyz/peerbit/compare/server-v4.1.4...server-v5.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- disable restart test ([8a3c79b](https://github.com/dao-xyz/peerbit/commit/8a3c79bc619371f1cd3db9ce07a588920b087ce4))
- update libp2p dep ([f69c01a](https://github.com/dao-xyz/peerbit/commit/f69c01aeae10c6712eed0154fc3094c0af0108c2))
- update libp2p dependencies ([743db18](https://github.com/dao-xyz/peerbit/commit/743db18839de3e09904b50384aa389a4b660fe06))
- update linter ([b0e2e14](https://github.com/dao-xyz/peerbit/commit/b0e2e140cfbd0fb278e00bc1127219be6242c735))
- update tests to work with the RemoteBlocks abstraction ([fba99b6](https://github.com/dao-xyz/peerbit/commit/fba99b61b87953367785ffdc4b228e0a0bd4e3f9))
- use build js to run cli app ([59bd5f5](https://github.com/dao-xyz/peerbit/commit/59bd5f51592e3af17e7cf3dbe77a3c9f74ba9bba))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.15 to 3.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.33 to 2.0.0

## [4.1.2](https://github.com/dao-xyz/peerbit/compare/server-v4.1.1...server-v4.1.2) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.12 to 2.0.13
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.30 to 1.0.31

## [4.1.1](https://github.com/dao-xyz/peerbit/compare/server-v4.1.0...server-v4.1.1) (2023-09-15)

### Bug Fixes

- available programs message on package install ([a06d334](https://github.com/dao-xyz/peerbit/commit/a06d3340d3e608437caca7a858ef2b922bdd1423))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.11 to 2.0.12
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.29 to 1.0.30

## [4.1.0](https://github.com/dao-xyz/peerbit/compare/server-v4.0.14...server-v4.1.0) (2023-09-13)

### Features

- add command for listing all variants ([de787a4](https://github.com/dao-xyz/peerbit/commit/de787a4e5eb1113da6e37a3bf09a1e04190376bd))

## [4.0.14](https://github.com/dao-xyz/peerbit/compare/server-v4.0.13...server-v4.0.14) (2023-09-13)

### Bug Fixes

- save after removing remote node ([302e4ee](https://github.com/dao-xyz/peerbit/commit/302e4eef5c009119894cc72c79b12d9b7b67babf))

## [4.0.12](https://github.com/dao-xyz/peerbit/compare/server-v4.0.11...server-v4.0.12) (2023-09-12)

### Bug Fixes

- flaky test ([452cc8c](https://github.com/dao-xyz/peerbit/commit/452cc8c9b0f9209a9653a843a0137d39433fbe08))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.9 to 2.0.10
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.27 to 1.0.28

## [4.0.5](https://github.com/dao-xyz/peerbit/compare/server-v4.0.4...server-v4.0.5) (2023-09-02)

### Bug Fixes

- create config dir if not exist when getting keypair ([15a3289](https://github.com/dao-xyz/peerbit/commit/15a3289c038bc521f5a2f2919d43a537cb386a93))
- improve test output ([e291e25](https://github.com/dao-xyz/peerbit/commit/e291e256d87829e9b630504c83c6bcdcb8f5a62e))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.2 to 2.0.3
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.20 to 1.0.21

## [4.0.4](https://github.com/dao-xyz/peerbit/compare/server-v4.0.3...server-v4.0.4) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.1 to 2.0.2
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.19 to 1.0.20

## [4.0.3](https://github.com/dao-xyz/peerbit/compare/server-v4.0.2...server-v4.0.3) (2023-08-24)

### Bug Fixes

- fm waiting for missing closed param ([e3e4150](https://github.com/dao-xyz/peerbit/commit/e3e4150a63e33312cfb93e1d85965408625fb40b))
- re-enable bootstrap tests ([f711b5e](https://github.com/dao-xyz/peerbit/commit/f711b5e55f87bd0168faa95fe20f57206cdad4fc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.0 to 2.0.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.18 to 1.0.19

## [4.0.2](https://github.com/dao-xyz/peerbit/compare/server-v4.0.1...server-v4.0.2) (2023-08-18)

### Bug Fixes

- spawn with count ([2daa2ac](https://github.com/dao-xyz/peerbit/commit/2daa2ac79ea544fa62466856f07b85d927d66189))

## [4.0.1](https://github.com/dao-xyz/peerbit/compare/server-v4.0.0...server-v4.0.1) (2023-08-18)

### Bug Fixes

- improve spawn logs ([74667cf](https://github.com/dao-xyz/peerbit/commit/74667cfc262c4ef080f8dd1c63e7061b62b484e9))
- use ubuntu 20 lts ([c155178](https://github.com/dao-xyz/peerbit/commit/c1551783af7b603093b8665dc8715515c82f7e29))

## [4.0.0](https://github.com/dao-xyz/peerbit/compare/server-v3.0.0...server-v4.0.0) (2023-08-18)

### ⚠ BREAKING CHANGES

- update @dao-xyz/noise with corrected shared key computation

### Features

- support for spawning nodes from the cli ([a132437](https://github.com/dao-xyz/peerbit/commit/a1324379784edab3ddd47dacded81dc6621925c8))

### Bug Fixes

- update @dao-xyz/noise with corrected shared key computation ([cbb303f](https://github.com/dao-xyz/peerbit/commit/cbb303fcbed7a090592919ca4c9bdd74247a8049))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.3.1 to 2.0.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.17 to 1.0.18

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/server-v2.0.0...server-v3.0.0) (2023-08-14)

### ⚠ BREAKING CHANGES

- access control using identities

### Features

- access control using identities ([1d0c733](https://github.com/dao-xyz/peerbit/commit/1d0c733edf22034d958e1ff098db7a365f77d113))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.3.0 to 1.3.1
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.16 to 1.0.17

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/server-v1.1.1...server-v2.0.0) (2023-08-11)

### ⚠ BREAKING CHANGES

- support for remote session

### Features

- support for remote session ([1902e47](https://github.com/dao-xyz/peerbit/commit/1902e47070edf1ab0820444d3f0335d58470b3b7))

### Bug Fixes

- disable lib install test ([cbcfa34](https://github.com/dao-xyz/peerbit/commit/cbcfa344dd016f1392ab982f81b644cf335db939))
- relay blocks by default ([0ac0023](https://github.com/dao-xyz/peerbit/commit/0ac0023ee367851e5afe35a0bfd886a0a55424c9))
- rename config dir resolver ([8bd6d76](https://github.com/dao-xyz/peerbit/commit/8bd6d76cfa2fb930a03ce1e09109f05a5cde9480))
- update announce address ([21092b3](https://github.com/dao-xyz/peerbit/commit/21092b347f7ab38a9294dc7ffe20ca655300e019))
- write permission on package install ([5faf35f](https://github.com/dao-xyz/peerbit/commit/5faf35f02c1ef4d96e54b57f119b10e8eb39c1c6))

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/server-v1.1.0...server-v1.1.1) (2023-08-06)

### Bug Fixes

- typo ([d619216](https://github.com/dao-xyz/peerbit/commit/d6192163bb37026ea19aa48118a024fc426111bd))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.2.0 to 1.3.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.15 to 1.0.16

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/server-v1.0.20...server-v1.1.0) (2023-07-28)

### Features

- cli support program management ([67cc32c](https://github.com/dao-xyz/peerbit/commit/67cc32cb20883da226342d059a6ad49184b84ba2))
- support program management ([81e865f](https://github.com/dao-xyz/peerbit/commit/81e865fb99689121a31d8b97644014f72f47936d))

### Bug Fixes

- description typo ([b6ae376](https://github.com/dao-xyz/peerbit/commit/b6ae37618624baa7bcfc671f8d39b0a86a9091ac))
- improve error msg ([3b3cd43](https://github.com/dao-xyz/peerbit/commit/3b3cd43e892490eebc864c14cdfc78ed7428282a))
- update node required version ([3cba886](https://github.com/dao-xyz/peerbit/commit/3cba886e3556c74084eb12ead44b2c3dbd59cfd8))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.7 to 1.2.0
  - devDependencies
    - @peerbit/test-utils bumped from 1.0.14 to 1.0.15

## [1.0.20](https://github.com/dao-xyz/peerbit/compare/server-v1.0.19...server-v1.0.20) (2023-07-24)

### Bug Fixes

- correctly handle custom domain names on startup ([1f1b890](https://github.com/dao-xyz/peerbit/commit/1f1b890a5f91511f99c0c77897cde95c16152f45))

## [1.0.16](https://github.com/dao-xyz/peerbit/compare/server-v1.0.15...server-v1.0.16) (2023-07-04)

### Bug Fixes

- announce dns4 when domain is available ([87ac8f3](https://github.com/dao-xyz/peerbit/commit/87ac8f36be6988a510cc65da9203a7559188e256))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.5 to 1.1.6
  - devDependencies
    - @peerbit/string bumped from 1.0.14 to 1.0.15
    - @peerbit/test-utils bumped from 1.0.12 to 1.0.13

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/server-v1.0.1...server-v1.0.2) (2023-06-28)

### Bug Fixes

- publish test-lib ([0b04391](https://github.com/dao-xyz/peerbit/commit/0b0439145bf5c35df8c3d45176dafc2617eeafa5))

## 1.0.0 (2023-06-28)

### ⚠ BREAKING CHANGES

- client abstraction

### Features

- client abstraction ([6a1226d](https://github.com/dao-xyz/peerbit/commit/6a1226d4f8fc6deb167bff86cf7bdd6227c01a6b))

### Bug Fixes

- remove uneccessary interface module ([1a24f62](https://github.com/dao-xyz/peerbit/commit/1a24f62f77fe6777628512fbb719bd78ad9080af))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.5 to 1.0.0
  - devDependencies
    - @peerbit/string bumped from 1.0.4 to 1.0.0
    - @peerbit/test-utils bumped from 1.0.4 to 1.0.0

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.5...peerbit-node-v1.0.6) (2023-06-16)

### Bug Fixes

- relay messages by default ([4c6319f](https://github.com/dao-xyz/peerbit/commit/4c6319fa8faa7a97a7599f720a67723eded16857))
- remove reduntant config file ([86dabe1](https://github.com/dao-xyz/peerbit/commit/86dabe116c86862b2fb84b60b49dfa9c115c28b4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @dao-xyz/peerbit bumped from 1.0.4 to 1.0.5

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.5...peerbit-node-v1.0.6) (2023-06-16)

### Bug Fixes

- relay messages by default ([4c6319f](https://github.com/dao-xyz/peerbit/commit/4c6319fa8faa7a97a7599f720a67723eded16857))
- remove reduntant config file ([86dabe1](https://github.com/dao-xyz/peerbit/commit/86dabe116c86862b2fb84b60b49dfa9c115c28b4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @dao-xyz/peerbit bumped from 1.0.4 to 1.0.5

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.4...peerbit-node-v1.0.5) (2023-06-15)

### Bug Fixes

- bump dependencies ([8a8fd44](https://github.com/dao-xyz/peerbit/commit/8a8fd440149a966337382db77afe1071141e5c74))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.3 to 1.0.4
    - peerbit-libp2p bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/string bumped from 1.0.3 to 1.0.4
    - @peerbit/test-utils bumped from 1.0.3 to 1.0.4

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.3-alpha...peerbit-node-v1.0.4) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.2 to 1.0.3
    - peerbit-libp2p bumped from 1.0.2 to 1.0.3
  - devDependencies
    - @peerbit/string bumped from 1.0.2 to 1.0.3
    - @peerbit/test-utils bumped from 1.0.2 to 1.0.3

## [1.0.2-alpha](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.1-alpha1...peerbit-node-v1.0.2-alpha) (2023-06-14)

### Bug Fixes

- remove redundant config file ([6b82d5b](https://github.com/dao-xyz/peerbit/commit/6b82d5b1201469c30dfb061396f11661e6f2d79e))

## [1.0.1-alpha1](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.1...peerbit-node-v1.0.1-alpha1) (2023-06-14)

### ⚠ BREAKING CHANGES

- use libp2p keychain for keyhandling
- remove disconnect fn
- simplify role names
- simplified identity handling

### Features

- remove disconnect fn ([58e0cea](https://github.com/dao-xyz/peerbit/commit/58e0cea6df27c1d14a7edeb9b05050b1036e1db4))
- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))
- use libp2p keychain for keyhandling ([08804a4](https://github.com/dao-xyz/peerbit/commit/08804a4d19db413a01284b7a8a6a8c8fd20e284f))

### Bug Fixes

- simplify role names ([f2bfd65](https://github.com/dao-xyz/peerbit/commit/f2bfd65422d0d7066cbc34693bfeafecb508004d))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 0.9.1 to 1.0.0-alpha1
    - peerbit-libp2p bumped from 0.5.3 to 1.0.0-alpha1
  - devDependencies
    - @peerbit/string bumped from 0.9.1 to 1.0.0-alpha1
    - @peerbit/test-utils bumped from 0.4.3 to 1.0.0-alpha1

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/peerbit-node-v1.0.0...peerbit-node-v1.0.1) (2023-06-08)

### Bug Fixes

- test commit ([212579e](https://github.com/dao-xyz/peerbit/commit/212579e891ca13b4cea651c0030a9fc369d00f49))

## 1.0.0 (2023-06-08)

### Bug Fixes

- test-commit ([cec2c3c](https://github.com/dao-xyz/peerbit/commit/cec2c3c9401235d33e70ac7a329f15bdc00a2437))

## peerbit-node [0.9.2](https://github.com/dao-xyz/peerbit/compare/peerbit-node@0.9.1...peerbit-node@0.9.2) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))
- bump version ([6d7ee70](https://github.com/dao-xyz/peerbit/commit/6d7ee705e5735f79cf4aa8eb9c87df1a591e1000))

### Dependencies

- **peerbit:** upgraded to 0.9.1
- **peerbit-libp2p:** upgraded to 0.5.3
- **@peerbit/string:** upgraded to 0.9.1
- **@peerbit/test-utils:** upgraded to 0.4.3
