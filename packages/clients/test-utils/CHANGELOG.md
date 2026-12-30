# Changelog

## 3.1.56

### Patch Changes

- Updated dependencies [[`e09bd37`](https://github.com/dao-xyz/peerbit/commit/e09bd3752307919dfff2c5d415f0b7854974174d), [`7ed1171`](https://github.com/dao-xyz/peerbit/commit/7ed11715f92f7bcb14b73f54c0becaae7522eeed), [`a1ef410`](https://github.com/dao-xyz/peerbit/commit/a1ef41059d9912e4aecf2a1f8a62493e40eda00f), [`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d), [`3c9310a`](https://github.com/dao-xyz/peerbit/commit/3c9310ab219fed9bda0f19988f23ff13ec2a90d2), [`7ec1afd`](https://github.com/dao-xyz/peerbit/commit/7ec1afd603f90f7cff9eefa0ef307dcf6d4a3d58), [`be81710`](https://github.com/dao-xyz/peerbit/commit/be81710f66e8fd21d661514505971c10c41ba915), [`7f1a22a`](https://github.com/dao-xyz/peerbit/commit/7f1a22a45cb7240211983423c950b7ba9c153555), [`d4b12d0`](https://github.com/dao-xyz/peerbit/commit/d4b12d0cd045973063236360f645de9d03599b8f), [`7e5463d`](https://github.com/dao-xyz/peerbit/commit/7e5463d4377a218b40de69a869e7000c15563d0f)]:
  - @peerbit/indexer-interface@4.0.0
  - @peerbit/blocks@4.3.9
  - @peerbit/any-store@2.2.22
  - @peerbit/program@6.0.74
  - @peerbit/pubsub@5.4.18
  - @peerbit/stream@5.2.8
  - peerbit@5.4.17
  - @peerbit/keychain@1.2.22

## 3.1.55

### Patch Changes

- Updated dependencies [[`fae8e42`](https://github.com/dao-xyz/peerbit/commit/fae8e42746780b6ab14a1d1d8424d3d6e0cfa239)]:
  - @peerbit/any-store@2.2.21
  - peerbit@5.4.16
  - @peerbit/blocks@4.3.8
  - @peerbit/keychain@1.2.21
  - @peerbit/program@6.0.73

## 3.1.54

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.15

## 3.1.53

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b), [`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b)]:
  - @peerbit/blocks@4.3.7
  - peerbit@5.4.14
  - @peerbit/pubsub@5.4.17
  - @peerbit/program@6.0.72

## 3.1.52

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.71
  - @peerbit/blocks@4.3.6
  - @peerbit/pubsub@5.4.16
  - @peerbit/any-store@2.2.20
  - @peerbit/stream@5.2.7
  - peerbit@5.4.13
  - @peerbit/libp2p-test-utils@3.0.13
  - @peerbit/keychain@1.2.20

## 3.1.51

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`43a5270`](https://github.com/dao-xyz/peerbit/commit/43a527047565362deb1d8068daea453ed97bc76a), [`95ce258`](https://github.com/dao-xyz/peerbit/commit/95ce2581ea5a9c0916ece9bc74b11431047d6111), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c), [`25da012`](https://github.com/dao-xyz/peerbit/commit/25da01258de25f6337a2ac439e3136f279074084), [`20cfea8`](https://github.com/dao-xyz/peerbit/commit/20cfea88d537fd0eda05b0182e74ec6f3c5df315), [`09a4016`](https://github.com/dao-xyz/peerbit/commit/09a401691cdcbf7955324ba96d377571c512f16d), [`9b28a3e`](https://github.com/dao-xyz/peerbit/commit/9b28a3e3ef99851a7d6f48fa939614b9766b0d27), [`abd53f2`](https://github.com/dao-xyz/peerbit/commit/abd53f2f09ae4cf4fe7fea57760edd17fff13ad7)]:
  - @peerbit/program@6.0.70
  - @peerbit/pubsub@5.4.15
  - @peerbit/libp2p-test-utils@3.0.13
  - @peerbit/blocks@4.3.5
  - @peerbit/crypto@3.1.8
  - @peerbit/keychain@1.2.19
  - @peerbit/stream@5.2.6
  - peerbit@5.4.12
  - @peerbit/indexer-interface@3.1.2
  - @peerbit/any-store@2.2.19

## 3.1.50

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`54a8940`](https://github.com/dao-xyz/peerbit/commit/54a89403a08450e13b9ea1ccac27daaf16854f6a), [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75), [`f7388ce`](https://github.com/dao-xyz/peerbit/commit/f7388ce21c2daf85cff9cd99cd657a09e258d70f), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221), [`d666bc6`](https://github.com/dao-xyz/peerbit/commit/d666bc6de100c49333323d5a7981a77affcc4d32), [`04d6450`](https://github.com/dao-xyz/peerbit/commit/04d6450c01ecaef4c23c5a299d7e4feb6d2eaf58), [`137a6a9`](https://github.com/dao-xyz/peerbit/commit/137a6a93dd2aea71729548eeb5a2e6def6b8d221)]:
  - @peerbit/pubsub@5.4.14
  - @peerbit/blocks@4.3.4
  - @peerbit/crypto@3.1.7
  - @peerbit/keychain@1.2.18
  - @peerbit/libp2p-test-utils@3.0.12
  - @peerbit/program@6.0.69
  - @peerbit/stream@5.2.5
  - peerbit@5.4.11
  - @peerbit/indexer-interface@3.1.1
  - @peerbit/any-store@2.2.18

## 3.1.49

### Patch Changes

- Updated dependencies [[`8d7eac9`](https://github.com/dao-xyz/peerbit/commit/8d7eac9e5dd7e1ebcb51b80bf7d7d97b9fb03359)]:
  - @peerbit/pubsub@5.4.13
  - peerbit@5.4.10
  - @peerbit/program@6.0.68

## 3.1.48

### Patch Changes

- Updated dependencies [[`0005cda`](https://github.com/dao-xyz/peerbit/commit/0005cda2dd65c22657e9c9587a0061f2829e033e)]:
  - @peerbit/pubsub@5.4.12
  - peerbit@5.4.9
  - @peerbit/program@6.0.67

## 3.1.47

### Patch Changes

- Updated dependencies [[`3ba8a8b`](https://github.com/dao-xyz/peerbit/commit/3ba8a8b8eb259839a6f20ecab7a05a0abac3fd39)]:
  - @peerbit/pubsub@5.4.11
  - peerbit@5.4.8
  - @peerbit/program@6.0.66

## 3.1.46

### Patch Changes

- Updated dependencies [[`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`9e23a57`](https://github.com/dao-xyz/peerbit/commit/9e23a570147e7efaafba19d998c05a6a101dd1be), [`574f362`](https://github.com/dao-xyz/peerbit/commit/574f36259593262dc1cee759714e9d1aa31b16d0), [`d9d3296`](https://github.com/dao-xyz/peerbit/commit/d9d3296a7941abd88596373140b158a3fa7f5ce2), [`8948801`](https://github.com/dao-xyz/peerbit/commit/8948801be8fbb90240f8da100e45f1d7d11656f6)]:
  - @peerbit/libp2p-test-utils@3.0.11
  - @peerbit/stream@5.2.4
  - @peerbit/pubsub@5.4.10
  - @peerbit/program@6.0.65
  - @peerbit/blocks@4.3.3
  - peerbit@5.4.7

## 3.1.45

### Patch Changes

- [#1463](https://github.com/dao-xyz/peerbit/pull/1463) [`20d873a`](https://github.com/dao-xyz/peerbit/commit/20d873a0e439438fda4b39f2c2b8d20b9de08f49) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Replace the terminal table renderer with cli-table3 so server remote listings and memory reports no longer bring in tty-table's unused CSV parser dependency chain. Preserve table fields, multiline values and ANSI-colored content without changing networking or authorization behavior.

  Wrap long values to the terminal width without truncating ANSI-colored content, using wrap-ansi. Exclude compiled server tests from published tarballs while retaining the source tests.

- Updated dependencies [[`25d0f58`](https://github.com/dao-xyz/peerbit/commit/25d0f58588e47a55f62032c2b0faa8d2c2ed7fb4)]:
  - @peerbit/pubsub@5.4.9
  - peerbit@5.4.6
  - @peerbit/program@6.0.64

## 3.1.44

### Patch Changes

- Updated dependencies [[`f18f0e1`](https://github.com/dao-xyz/peerbit/commit/f18f0e16b6d303c52957716f864e5ab3ea602ce0)]:
  - @peerbit/indexer-interface@3.1.0
  - peerbit@5.4.5
  - @peerbit/program@6.0.63

## 3.1.43

### Patch Changes

- Updated dependencies [[`3f7767c`](https://github.com/dao-xyz/peerbit/commit/3f7767c1465ad6524359b3e76fb4bbcdb6426e77)]:
  - @peerbit/pubsub@5.4.8
  - peerbit@5.4.4
  - @peerbit/program@6.0.62

## 3.1.42

### Patch Changes

- Updated dependencies [[`d610ab1`](https://github.com/dao-xyz/peerbit/commit/d610ab1ff7f1ce3cde1c6a3e5ae5cf9b2662662a)]:
  - @peerbit/pubsub@5.4.7
  - @peerbit/stream@5.2.3
  - peerbit@5.4.3
  - @peerbit/program@6.0.61
  - @peerbit/blocks@4.3.2

## 3.1.41

### Patch Changes

- Updated dependencies [[`204ca67`](https://github.com/dao-xyz/peerbit/commit/204ca6757185d55616da5c907e96b66054c77a3b), [`284f5c0`](https://github.com/dao-xyz/peerbit/commit/284f5c026574983dea2f7a041b96b9f14fd45251)]:
  - @peerbit/stream@5.2.2
  - @peerbit/pubsub@5.4.6
  - @peerbit/program@6.0.60
  - @peerbit/blocks@4.3.1
  - peerbit@5.4.2

## 3.1.40

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.1

## 3.1.39

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - @peerbit/blocks@4.3.0
  - peerbit@5.4.0
  - @peerbit/program@6.0.59

## 3.1.38

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015), [`0e4aee8`](https://github.com/dao-xyz/peerbit/commit/0e4aee893e19858ec7814efeb845797fb587ac8b)]:
  - @peerbit/blocks@4.2.16
  - peerbit@5.3.38
  - @peerbit/pubsub@5.4.5
  - @peerbit/program@6.0.58

## 3.1.37

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.37

## 3.1.36

### Patch Changes

- Updated dependencies [[`f6c2658`](https://github.com/dao-xyz/peerbit/commit/f6c265880c4b4af1686eb10988bdb031fbaed3d0)]:
  - @peerbit/any-store@2.2.17
  - @peerbit/program@6.0.57
  - @peerbit/blocks@4.2.15
  - @peerbit/pubsub@5.4.4
  - peerbit@5.3.36
  - @peerbit/keychain@1.2.17

## 3.1.35

### Patch Changes

- Updated dependencies [[`f19a1c0`](https://github.com/dao-xyz/peerbit/commit/f19a1c0cbf612eaa85d908e2220516cdc4316fb0)]:
  - @peerbit/any-store@2.2.16
  - @peerbit/indexer-interface@3.0.13
  - @peerbit/blocks@4.2.14
  - @peerbit/pubsub@5.4.3
  - @peerbit/program@6.0.56
  - peerbit@5.3.35
  - @peerbit/keychain@1.2.16

## 3.1.34

### Patch Changes

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - @peerbit/blocks@4.2.13
  - peerbit@5.3.34
  - @peerbit/program@6.0.55

## 3.1.33

### Patch Changes

- Updated dependencies [[`e3df1cc`](https://github.com/dao-xyz/peerbit/commit/e3df1ccbb708da56e90e954965d13719b2614bfc)]:
  - @peerbit/indexer-interface@3.0.12
  - peerbit@5.3.33
  - @peerbit/program@6.0.54

## 3.1.32

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.32

## 3.1.31

### Patch Changes

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - @peerbit/blocks@4.2.12
  - peerbit@5.3.31
  - @peerbit/program@6.0.53

## 3.1.30

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.30

## 3.1.29

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.29

## 3.1.28

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.28

## 3.1.27

### Patch Changes

- Updated dependencies [[`81ca42b`](https://github.com/dao-xyz/peerbit/commit/81ca42b707c34114979f7d87c42045ea0af00d1c)]:
  - @peerbit/indexer-interface@3.0.11
  - peerbit@5.3.27
  - @peerbit/program@6.0.52

## 3.1.26

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.26

## 3.1.25

### Patch Changes

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51
  - peerbit@5.3.25

## 3.1.24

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
  - @peerbit/keychain@1.2.15
  - @peerbit/libp2p-test-utils@3.0.10
  - @peerbit/program@6.0.50
  - @peerbit/pubsub@5.4.2
  - peerbit@5.3.24
  - @peerbit/stream@5.2.1
  - @peerbit/any-store@2.2.15
  - @peerbit/indexer-interface@3.0.10

## 3.1.23

### Patch Changes

- Updated dependencies [[`2ab28af`](https://github.com/dao-xyz/peerbit/commit/2ab28afac007b6e337e1c69aa1ed7647b71e0210)]:
  - @peerbit/pubsub@5.4.1
  - peerbit@5.3.23
  - @peerbit/program@6.0.49

## 3.1.22

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.22

## 3.1.21

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.21

## 3.1.20

### Patch Changes

- [#1165](https://github.com/dao-xyz/peerbit/pull/1165) [`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Stop shipping compiled benchmark suites in npm tarballs, and slim @peerbit/indexer-sqlite3 by 65% (drop an unreferenced bundle, unused sqlite main-thread loaders and worker1 helpers, and the broken ./sqlite.org export whose target was never published).

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b), [`9782bb7`](https://github.com/dao-xyz/peerbit/commit/9782bb7f6f0b628f11d35fcedd0c8be257e2e57b)]:
  - peerbit@5.3.20
  - @peerbit/blocks@4.2.10
  - @peerbit/pubsub@5.4.0
  - @peerbit/stream@5.2.0
  - @peerbit/crypto@3.1.5
  - @peerbit/program@6.0.48
  - @peerbit/libp2p-test-utils@3.0.9
  - @peerbit/any-store@2.2.14
  - @peerbit/indexer-interface@3.0.9
  - @peerbit/keychain@1.2.14

## 3.1.19

### Patch Changes

- Updated dependencies [[`2a59f05`](https://github.com/dao-xyz/peerbit/commit/2a59f05cfd40b4f9b05d7ef200b256597877cb91)]:
  - @peerbit/stream@5.1.6
  - peerbit@5.3.19
  - @peerbit/blocks@4.2.9
  - @peerbit/pubsub@5.3.12
  - @peerbit/program@6.0.47

## 3.1.18

### Patch Changes

- Updated dependencies [[`45e1ed5`](https://github.com/dao-xyz/peerbit/commit/45e1ed513c6dc8326adbc3c9c8ef361e7be3b413)]:
  - @peerbit/pubsub@5.3.11
  - peerbit@5.3.18
  - @peerbit/program@6.0.46

## 3.1.17

### Patch Changes

- Updated dependencies [[`0e46598`](https://github.com/dao-xyz/peerbit/commit/0e465989c80d2d0af412d4a551ea1a1e00f77aa4), [`80c033f`](https://github.com/dao-xyz/peerbit/commit/80c033f8740236e9183474d4f5daf717ba03627c)]:
  - @peerbit/pubsub@5.3.10
  - peerbit@5.3.17
  - @peerbit/program@6.0.45

## 3.1.16

### Patch Changes

- Updated dependencies [[`3de7810`](https://github.com/dao-xyz/peerbit/commit/3de7810ed925ca8f279fd07385b30696901978d9)]:
  - @peerbit/pubsub@5.3.9
  - peerbit@5.3.16
  - @peerbit/program@6.0.44

## 3.1.15

### Patch Changes

- Updated dependencies [[`3e892d0`](https://github.com/dao-xyz/peerbit/commit/3e892d0f99254bc64fef3228bcb89aba8fcb70d3)]:
  - @peerbit/pubsub@5.3.8
  - peerbit@5.3.15
  - @peerbit/program@6.0.43

## 3.1.14

### Patch Changes

- Updated dependencies [[`aeb860f`](https://github.com/dao-xyz/peerbit/commit/aeb860f0e168c9b7a3cacbbc48d95f4a494b2560)]:
  - @peerbit/stream@5.1.5
  - @peerbit/pubsub@5.3.7
  - peerbit@5.3.14
  - @peerbit/program@6.0.42
  - @peerbit/blocks@4.2.8

## 3.1.13

### Patch Changes

- Updated dependencies [[`c65f981`](https://github.com/dao-xyz/peerbit/commit/c65f981e574a717dc6bd066553d3e537a76b5973)]:
  - @peerbit/pubsub@5.3.6
  - peerbit@5.3.13
  - @peerbit/program@6.0.41

## 3.1.12

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.12

## 3.1.11

### Patch Changes

- Updated dependencies [[`d39179d`](https://github.com/dao-xyz/peerbit/commit/d39179d938ef55bbed7c9ca319d72c2a41583a30)]:
  - @peerbit/any-store@2.2.13
  - peerbit@5.3.11
  - @peerbit/blocks@4.2.7
  - @peerbit/keychain@1.2.13
  - @peerbit/program@6.0.40
  - @peerbit/pubsub@5.3.5

## 3.1.10

### Patch Changes

- Updated dependencies [[`55e9c94`](https://github.com/dao-xyz/peerbit/commit/55e9c9444467343dd74a25fc2fb330f69bc05651), [`b385da5`](https://github.com/dao-xyz/peerbit/commit/b385da50f88b0cb17b77faf684ee869200dac3fd), [`ae5d2e5`](https://github.com/dao-xyz/peerbit/commit/ae5d2e5b01832676c34c79f84eda4447db570cc2), [`088acea`](https://github.com/dao-xyz/peerbit/commit/088aceafc31ab11ad75a3c97052c31394445ac93), [`8fce4d2`](https://github.com/dao-xyz/peerbit/commit/8fce4d2c4e188590ebde4cc3c88c1005715c6e0f), [`562b6d7`](https://github.com/dao-xyz/peerbit/commit/562b6d7519854249e3a69d139cbc421cc134e356), [`c3d5ed8`](https://github.com/dao-xyz/peerbit/commit/c3d5ed8b3b7bf291c95d515e196e6e0a429d9253), [`d7c1e95`](https://github.com/dao-xyz/peerbit/commit/d7c1e950da83763fa5d10f248182d54e5cd07551), [`82c3e80`](https://github.com/dao-xyz/peerbit/commit/82c3e802b713426f51a1884c370a582fa1b6eba1), [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4)]:
  - @peerbit/blocks@4.2.6
  - @peerbit/stream@5.1.4
  - @peerbit/pubsub@5.3.4
  - peerbit@5.3.10
  - @peerbit/program@6.0.39

## 3.1.9

### Patch Changes

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - peerbit@5.3.9
  - @peerbit/stream@5.1.3
  - @peerbit/blocks@4.2.5
  - @peerbit/pubsub@5.3.3
  - @peerbit/program@6.0.38

## 3.1.8

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - peerbit@5.3.8
  - @peerbit/program@6.0.37
  - @peerbit/blocks@4.2.4
  - @peerbit/libp2p-test-utils@3.0.8
  - @peerbit/pubsub@5.3.2
  - @peerbit/stream@5.1.2
  - @peerbit/any-store@2.2.12
  - @peerbit/indexer-interface@3.0.8
  - @peerbit/keychain@1.2.12

## 3.1.7

### Patch Changes

- Updated dependencies [[`019cc7a`](https://github.com/dao-xyz/peerbit/commit/019cc7a270e51c4aaf83ac23bcad7e169f78e0b6), [`643b045`](https://github.com/dao-xyz/peerbit/commit/643b045775bc166066a89ff2029e71e5c1263711), [`40b30f3`](https://github.com/dao-xyz/peerbit/commit/40b30f3df7fef918c0e091e31d8be044314d5444), [`c57de9d`](https://github.com/dao-xyz/peerbit/commit/c57de9d4fbf5045f7a3ccbf9855ef34d6485a71a), [`7f0805a`](https://github.com/dao-xyz/peerbit/commit/7f0805a523ddaa3bea7f0a11d4abb47e391997e9), [`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`74dd442`](https://github.com/dao-xyz/peerbit/commit/74dd4424a9634446b2823ffea382d2fde6c3d82c), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - peerbit@5.3.7
  - @peerbit/pubsub@5.3.1
  - @peerbit/stream@5.1.1
  - @peerbit/program@6.0.36
  - @peerbit/blocks@4.2.3
  - @peerbit/indexer-interface@3.0.7
  - @peerbit/any-store@2.2.11
  - @peerbit/crypto@3.1.3
  - @peerbit/keychain@1.2.11
  - @peerbit/libp2p-test-utils@3.0.7

## 3.1.6

### Patch Changes

- Updated dependencies [[`822fa60`](https://github.com/dao-xyz/peerbit/commit/822fa6013a7cf6d54fba6977c3a376076b1499c5), [`4f7c098`](https://github.com/dao-xyz/peerbit/commit/4f7c0989c161ea0f85ad07f9b7be5f4cebd647a8)]:
  - @peerbit/blocks@4.2.2
  - @peerbit/indexer-interface@3.0.6
  - peerbit@5.3.6
  - @peerbit/program@6.0.35

## 3.1.5

### Patch Changes

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4)]:
  - @peerbit/program@6.0.34
  - peerbit@5.3.5

## 3.1.4

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.4

## 3.1.3

### Patch Changes

- Updated dependencies [[`1cf8edc`](https://github.com/dao-xyz/peerbit/commit/1cf8edc6ebaa0e79e04c038e7bccae440ae79af7)]:
  - @peerbit/blocks@4.2.1
  - peerbit@5.3.3
  - @peerbit/program@6.0.33

## 3.1.2

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.2
  - @peerbit/blocks@4.2.0

## 3.1.1

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.1

## 3.1.0

### Minor Changes

- Native performance stack: Rust/WASM-backed log append and sync kernel.

  Adds an optional native execution path that offloads hot log, sync, and
  document code paths to Rust/WASM backends while keeping the existing
  JavaScript implementations as the default. The change is fully additive —
  no wire-format, storage-format, or existing public API changes — so nodes
  running the JS path and nodes running the native path remain interoperable.

  New packages:
  - `@peerbit/native-backbone` — shared native (Rust/WASM) runtime backbone
    used by the log/shared-log/document native paths.
  - `@peerbit/shared-log-rust` — Rust-backed shared-log sync/replication kernel.
  - `@peerbit/document-rust` — Rust-backed document indexing/transform helpers.
  - `@peerbit/any-store-rust` — Rust-backed `any-store` batch storage backend.

  Additive public API on existing packages:
  - `@peerbit/log-rust` — large additive native-entry API surface (batch
    Ed25519 verification, EntryV0 encode/prepare helpers, `NativeLogBlockStore`,
    raw-CID batch helpers, native head/join entry types).
  - `@peerbit/log` — new exported entry types (`CanAppend`, `PreparedAppendFacts`,
    `PreparedNativeLogEntry`, `ShallowOrFullEntry`) and optional native
    prepare/append options plus batched block hooks (`putMany`/`rmMany`).
  - `@peerbit/shared-log` — new optional native-backbone options (deferred/
    batched signature verification, native prepare hooks) on the existing
    public option types.
  - `@peerbit/document` — new `policy` and `transform` public exports.
  - `peerbit` — new `./rust` subpath export wiring the native client path;
    optional native package dependencies.
  - `@peerbit/blocks-interface` — new optional batch methods on the `Blocks`
    interface (`putMany`, `putKnown`, `putKnownMany`, `hasMany`, `getMany`).
  - `@peerbit/blocks` — `DirectBlock` now implements the batch block methods
    (`putMany`, `putKnown`, `putKnownMany`, `getMany`).
  - `@peerbit/cache` — new `addMany` batch-insert method on `Cache`.
  - `@peerbit/test-utils` — new optional `storage` factory options on the
    test session for pluggable block/keychain/indexer stores.

  Internal changes:
  - `@peerbit/crypto` — `DecryptedThing.getValue` now memoizes the deserialized
    value and treats `undefined` correctly.
  - `@peerbit/indexer-rust` — internal storage/planner refactor (no public API
    change).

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
  - peerbit@5.3.0
  - @peerbit/blocks@4.2.0
  - @peerbit/crypto@3.1.2
  - @peerbit/pubsub@5.3.0
  - @peerbit/stream@5.1.0
  - @peerbit/program@6.0.32
  - @peerbit/libp2p-test-utils@3.0.6
  - @peerbit/any-store@2.2.10
  - @peerbit/indexer-interface@3.0.5
  - @peerbit/keychain@1.2.10

### Dependencies

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4
    - peerbit-libp2p bumped from 1.0.3 to 1.0.4
  - devDependencies
    - @peerbit/time bumped from 0.0.24 to 1.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.0 to 1.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.1 to 1.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.2 to 1.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.4 to 1.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.0.5 to 1.1.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.0 to 1.1.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.1 to 1.1.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.2 to 1.1.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.3 to 1.1.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.4 to 1.1.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.1.7 to 1.2.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.2.0 to 1.3.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 1.3.0 to 1.3.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3
    - peerbit bumped from 1.3.1 to 2.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.5
    - peerbit bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.5 to 1.0.6
    - peerbit bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.6 to 2.0.7

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.7 to 2.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.6 to 1.0.7
    - peerbit bumped from 2.0.8 to 2.0.9
  - devDependencies
    - @peerbit/time bumped from 1.0.3 to 1.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.9 to 2.0.10

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.10 to 2.0.11

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.11 to 2.0.12

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.13 to 2.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 2.0.14 to 2.0.15

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.0 to 3.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.1 to 3.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.2 to 3.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.3 to 3.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.4 to 3.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.5 to 3.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.0 to 2.0.1
    - peerbit bumped from 3.0.6 to 3.0.7
  - devDependencies
    - @peerbit/time bumped from 2.0.0 to 2.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.7 to 3.0.8

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.8 to 3.0.9

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.1 to 2.0.2
    - peerbit bumped from 3.0.9 to 3.0.10
  - devDependencies
    - @peerbit/time bumped from 2.0.1 to 2.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.2 to 2.0.3
    - peerbit bumped from 3.0.10 to 3.0.11
  - devDependencies
    - @peerbit/time bumped from 2.0.2 to 2.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.3 to 2.0.4
    - peerbit bumped from 3.0.11 to 3.0.12
  - devDependencies
    - @peerbit/time bumped from 2.0.3 to 2.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.4 to 2.0.5
    - peerbit bumped from 3.0.12 to 3.0.13
  - devDependencies
    - @peerbit/time bumped from 2.0.4 to 2.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.13 to 3.0.14

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.5 to 2.0.6
    - peerbit bumped from 3.0.14 to 3.0.15
  - devDependencies
    - @peerbit/time bumped from 2.0.5 to 2.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.0.6 to 2.1.0
    - peerbit bumped from 3.0.15 to 3.0.16

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.16 to 3.0.17

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.17 to 3.0.18

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.18 to 3.0.19

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.19 to 3.0.20

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.0 to 2.1.1
    - peerbit bumped from 3.0.20 to 3.0.21

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.21 to 3.0.22

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.23 to 3.0.24

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.24 to 3.0.25

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 3.0.25 to 4.0.0

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.0 to 4.0.1

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.1 to 4.0.2

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.2 to 4.0.3

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.3 to 4.0.4

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.4 to 4.0.5

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.2 to 2.1.3
    - peerbit bumped from 4.0.5 to 4.0.6

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.6 to 4.0.7

## [3.0.35](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.34...test-utils-v3.0.35) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.31
    - peerbit bumped to 5.2.20

## [3.0.34](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.33...test-utils-v3.0.34) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.9
    - @peerbit/indexer-interface bumped to 3.0.4
    - @peerbit/program bumped to 6.0.30
    - @peerbit/pubsub bumped to 5.2.11
    - @peerbit/stream bumped to 5.0.17
    - peerbit bumped to 5.2.19

## [3.0.33](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.32...test-utils-v3.0.33) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.8
    - @peerbit/program bumped to 6.0.29
    - @peerbit/pubsub bumped to 5.2.10
    - @peerbit/stream bumped to 5.0.16
    - peerbit bumped to 5.2.18

## [3.0.32](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.31...test-utils-v3.0.32) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.7
    - @peerbit/program bumped to 6.0.28
    - @peerbit/pubsub bumped to 5.2.9
    - @peerbit/stream bumped to 5.0.15
    - peerbit bumped to 5.2.17

## [3.0.31](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.30...test-utils-v3.0.31) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.6
    - @peerbit/program bumped to 6.0.27
    - @peerbit/pubsub bumped to 5.2.8
    - @peerbit/stream bumped to 5.0.14
    - peerbit bumped to 5.2.16

## [3.0.30](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.29...test-utils-v3.0.30) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.5
    - @peerbit/program bumped to 6.0.26
    - @peerbit/pubsub bumped to 5.2.7
    - @peerbit/stream bumped to 5.0.13
    - peerbit bumped to 5.2.15

## [3.0.29](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.28...test-utils-v3.0.29) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.4
    - @peerbit/program bumped to 6.0.25
    - @peerbit/pubsub bumped to 5.2.6
    - @peerbit/stream bumped to 5.0.12
    - peerbit bumped to 5.2.14

## [3.0.28](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.27...test-utils-v3.0.28) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.24
    - @peerbit/pubsub bumped to 5.2.5
    - peerbit bumped to 5.2.13

## [3.0.27](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.26...test-utils-v3.0.27) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.23
    - @peerbit/pubsub bumped to 5.2.4
    - peerbit bumped to 5.2.12

## [3.0.26](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.25...test-utils-v3.0.26) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.3
    - @peerbit/program bumped to 6.0.22
    - @peerbit/pubsub bumped to 5.2.3
    - @peerbit/stream bumped to 5.0.11
    - peerbit bumped to 5.2.11

## [3.0.25](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.24...test-utils-v3.0.25) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.21
    - @peerbit/pubsub bumped to 5.2.2
    - peerbit bumped to 5.2.10

## [3.0.24](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.23...test-utils-v3.0.24) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.2
    - @peerbit/libp2p-test-utils bumped to 3.0.5
    - @peerbit/program bumped to 6.0.20
    - @peerbit/pubsub bumped to 5.2.1
    - @peerbit/stream bumped to 5.0.10
    - peerbit bumped to 5.2.9

## [3.0.23](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.22...test-utils-v3.0.23) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.1
    - @peerbit/program bumped to 6.0.19
    - peerbit bumped to 5.2.8

## [3.0.22](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.21...test-utils-v3.0.22) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/blocks bumped to 4.1.0
    - @peerbit/program bumped to 6.0.18
    - @peerbit/pubsub bumped to 5.2.0
    - peerbit bumped to 5.2.7

## [3.0.21](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.20...test-utils-v3.0.21) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.17
    - @peerbit/pubsub bumped to 5.1.6
    - peerbit bumped to 5.2.6

## [3.0.20](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.19...test-utils-v3.0.20) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.9
    - @peerbit/blocks bumped to 4.0.11
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/indexer-interface bumped to 3.0.3
    - @peerbit/keychain bumped to 1.2.9
    - @peerbit/libp2p-test-utils bumped to 3.0.4
    - @peerbit/program bumped to 6.0.16
    - @peerbit/pubsub bumped to 5.1.5
    - @peerbit/stream bumped to 5.0.9
    - peerbit bumped to 5.2.5

## [3.0.19](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.18...test-utils-v3.0.19) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.4
    - @peerbit/program bumped to 6.0.15
    - @peerbit/pubsub bumped to 5.1.4

## [3.0.18](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.17...test-utils-v3.0.18) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.3
    - @peerbit/program bumped to 6.0.14
    - @peerbit/pubsub bumped to 5.1.3

## [3.0.17](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.16...test-utils-v3.0.17) (2026-03-27)

### Bug Fixes

- **pubsub:** resolve shard roots through dialed peers ([3131c0a](https://github.com/dao-xyz/peerbit/commit/3131c0ac0e98ee8366a9bcea2ba4f1b435697ad2))

### Refactors

- remove typed service any-casts ([ece47a1](https://github.com/dao-xyz/peerbit/commit/ece47a1d7bce849e034b95a7714d193e1eaff5f4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.8
    - @peerbit/libp2p-test-utils bumped to 3.0.3
    - peerbit bumped to 5.2.2
    - @peerbit/blocks bumped to 4.0.10
    - @peerbit/keychain bumped to 1.2.8
    - @peerbit/program bumped to 6.0.13
    - @peerbit/pubsub bumped to 5.1.2
    - @peerbit/stream bumped to 5.0.8

## [3.0.16](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.15...test-utils-v3.0.16) (2026-03-22)

### Bug Fixes

- **program:** emit joins for snapshot-discovered peers ([0c0603d](https://github.com/dao-xyz/peerbit/commit/0c0603d4f0eb9877e32c5de37b43f52ddf259aaf))
- **test-utils:** remove stale stream wait calls ([7accb14](https://github.com/dao-xyz/peerbit/commit/7accb14ef24fde1cadd537d3234f3332cf1474d5))
- **test-utils:** wait for neighbor streams by peer hash ([298052a](https://github.com/dao-xyz/peerbit/commit/298052a07f794ed49363748a882542098cc19cb4))

### Refactors

- **test-utils:** minimize neighbor wait cleanup ([6ec42f5](https://github.com/dao-xyz/peerbit/commit/6ec42f5ae1ba3a3c7815a0ff9cbd58171a92ad6c))
- **test-utils:** type neighbor readiness waits ([7a04384](https://github.com/dao-xyz/peerbit/commit/7a043842cbb10caeed4c52dd5c4e1850da82c2ff))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.1
    - @peerbit/blocks bumped to 4.0.9
    - @peerbit/program bumped to 6.0.12
    - @peerbit/pubsub bumped to 5.1.1
    - @peerbit/stream bumped to 5.0.7

## [3.0.15](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.14...test-utils-v3.0.15) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.0
    - @peerbit/program bumped to 6.0.11
    - @peerbit/pubsub bumped to 5.1.0

## [3.0.14](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.13...test-utils-v3.0.14) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.2
    - @peerbit/blocks bumped to 4.0.8
    - @peerbit/program bumped to 6.0.10
    - @peerbit/pubsub bumped to 5.0.8
    - @peerbit/stream bumped to 5.0.6

## [3.0.13](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.12...test-utils-v3.0.13) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.7
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/indexer-interface bumped to 3.0.2
    - @peerbit/libp2p-test-utils bumped to 3.0.2
    - peerbit bumped to 5.1.1
    - @peerbit/blocks bumped to 4.0.7
    - @peerbit/keychain bumped to 1.2.7
    - @peerbit/program bumped to 6.0.9
    - @peerbit/pubsub bumped to 5.0.7
    - @peerbit/stream bumped to 5.0.5

## [3.0.12](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.11...test-utils-v3.0.12) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.0

## [3.0.11](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.10...test-utils-v3.0.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.11
    - @peerbit/blocks bumped to 4.0.6
    - @peerbit/program bumped to 6.0.8
    - @peerbit/pubsub bumped to 5.0.6
    - @peerbit/stream bumped to 5.0.4

## [3.0.10](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.9...test-utils-v3.0.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.6
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/indexer-interface bumped to 3.0.1
    - @peerbit/libp2p-test-utils bumped to 3.0.1
    - peerbit bumped to 5.0.10
    - @peerbit/blocks bumped to 4.0.5
    - @peerbit/keychain bumped to 1.2.6
    - @peerbit/program bumped to 6.0.7
    - @peerbit/pubsub bumped to 5.0.5
    - @peerbit/stream bumped to 5.0.3

## [3.0.9](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.8...test-utils-v3.0.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.9
    - @peerbit/blocks bumped to 4.0.4
    - @peerbit/program bumped to 6.0.6
    - @peerbit/pubsub bumped to 5.0.4
    - @peerbit/stream bumped to 5.0.2

## [3.0.8](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.7...test-utils-v3.0.8) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.8

## [3.0.7](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.6...test-utils-v3.0.7) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.7
    - @peerbit/program bumped to 6.0.5
    - @peerbit/pubsub bumped to 5.0.3

## [3.0.6](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.5...test-utils-v3.0.6) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.6
    - @peerbit/blocks bumped to 4.0.3
    - @peerbit/program bumped to 6.0.4

## [3.0.5](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.4...test-utils-v3.0.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.5
    - @peerbit/blocks bumped to 4.0.2
    - @peerbit/program bumped to 6.0.3

## [3.0.4](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.3...test-utils-v3.0.4) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.4
    - @peerbit/blocks bumped to 4.0.1
    - @peerbit/program bumped to 6.0.2
    - @peerbit/pubsub bumped to 5.0.2
    - @peerbit/stream bumped to 5.0.1

## [3.0.3](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.2...test-utils-v3.0.3) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.3
    - @peerbit/program bumped to 6.0.1
    - @peerbit/pubsub bumped to 5.0.1

## [3.0.2](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.1...test-utils-v3.0.2) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.2

## [3.0.1](https://github.com/dao-xyz/peerbit/compare/test-utils-v3.0.0...test-utils-v3.0.1) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.1

## [3.0.0](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.19...test-utils-v3.0.0) (2026-03-04)

### ⚠ BREAKING CHANGES

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582))

### Features

- fanout tree protocol + large-network sims + interactive sandbox ([#582](https://github.com/dao-xyz/peerbit/issues/582)) ([3f16953](https://github.com/dao-xyz/peerbit/commit/3f16953f1048e6f6dda7229fb30de6d3e7e0476b))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/any-store bumped to 2.2.5
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/indexer-interface bumped to 3.0.0
    - @peerbit/libp2p-test-utils bumped to 3.0.0
    - peerbit bumped to 5.0.0
    - @peerbit/blocks bumped to 4.0.0
    - @peerbit/keychain bumped to 1.2.5
    - @peerbit/program bumped to 6.0.0
    - @peerbit/pubsub bumped to 5.0.0
    - @peerbit/stream bumped to 5.0.0
  - devDependencies
    - @peerbit/time bumped to 3.0.0

## [2.3.19](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.18...test-utils-v2.3.19) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.19
    - @peerbit/program bumped to 5.6.3

## [2.3.18](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.17...test-utils-v2.3.18) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.18
    - @peerbit/blocks bumped to 3.1.8
    - @peerbit/program bumped to 5.6.2

## [2.3.17](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.16...test-utils-v2.3.17) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.17

## [2.3.16](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.15...test-utils-v2.3.16) (2026-01-22)

### Bug Fixes

- **test-utils:** reconnect peers after restart ([f992df6](https://github.com/dao-xyz/peerbit/commit/f992df64197fd8533fc4ed87ef1f626c4b8ca0bc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.16
    - @peerbit/blocks bumped to 3.1.7
    - @peerbit/program bumped to 5.6.1
    - @peerbit/pubsub bumped to 4.1.4
    - @peerbit/stream bumped to 4.6.0

## [2.3.15](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.14...test-utils-v2.3.15) (2026-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.15
    - @peerbit/program bumped to 5.6.0

## [2.3.14](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.13...test-utils-v2.3.14) (2026-01-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.14
    - @peerbit/blocks bumped to 3.1.6
    - @peerbit/program bumped to 5.5.2
    - @peerbit/pubsub bumped to 4.1.3
    - @peerbit/stream bumped to 4.5.3

## [2.3.13](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.12...test-utils-v2.3.13) (2026-01-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.13

## [2.3.12](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.11...test-utils-v2.3.12) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.12
    - @peerbit/blocks bumped to 3.1.5
    - @peerbit/keychain bumped to 1.2.4
    - @peerbit/program bumped to 5.5.1
    - @peerbit/pubsub bumped to 4.1.2
    - @peerbit/stream bumped to 4.5.2

## [2.3.11](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.10...test-utils-v2.3.11) (2025-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.11

## [2.3.10](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.9...test-utils-v2.3.10) (2025-12-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.10
    - @peerbit/program bumped to 5.5.0

## [2.3.9](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.8...test-utils-v2.3.9) (2025-12-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.9
    - @peerbit/blocks bumped to 3.1.4
    - @peerbit/keychain bumped to 1.2.3
    - @peerbit/program bumped to 5.4.5

## [2.3.8](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.7...test-utils-v2.3.8) (2025-12-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.8

## [2.3.7](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.6...test-utils-v2.3.7) (2025-12-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.7

## [2.3.6](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.5...test-utils-v2.3.6) (2025-12-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.6
    - @peerbit/program bumped to 5.4.4

## [2.3.5](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.4...test-utils-v2.3.5) (2025-12-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.5
    - @peerbit/blocks bumped to 3.1.3
    - @peerbit/keychain bumped to 1.2.2
    - @peerbit/program bumped to 5.4.3

## [2.3.4](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.3...test-utils-v2.3.4) (2025-12-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.4
    - @peerbit/blocks bumped to 3.1.2
    - @peerbit/program bumped to 5.4.2
    - @peerbit/pubsub bumped to 4.1.1
    - @peerbit/stream bumped to 4.5.1

## [2.3.3](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.2...test-utils-v2.3.3) (2025-11-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.3
    - @peerbit/blocks bumped to 3.1.1
    - @peerbit/keychain bumped to 1.2.1
    - @peerbit/program bumped to 5.4.1

## [2.3.2](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.1...test-utils-v2.3.2) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.2
    - @peerbit/program bumped to 5.4.0

## [2.3.1](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.3.0...test-utils-v2.3.1) (2025-11-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.1
    - @peerbit/program bumped to 1.1.0

## [2.3.0](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.11...test-utils-v2.3.0) (2025-11-25)

### Features

- add react tests ([42b3923](https://github.com/dao-xyz/peerbit/commit/42b3923c4ff551a691ab2e2c1e605a84ec55d059))
- migrate to borsh 6 and Typescript Stage 3 decorators ([86caba4](https://github.com/dao-xyz/peerbit/commit/86caba4f2128d3b1e2d274bea1b537722b5ec1c7))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped to 2.2.0
    - peerbit bumped to 4.4.0
    - @peerbit/blocks bumped to 3.1.0
    - @peerbit/keychain bumped to 1.2.0
    - @peerbit/program bumped to 1.0.0
    - @peerbit/pubsub bumped to 4.1.0
    - @peerbit/stream bumped to 4.5.0
  - devDependencies
    - @peerbit/time bumped to 2.3.0

## [2.2.11](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.10...test-utils-v2.2.11) (2025-10-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.3.10
    - @peerbit/program bumped to 5.3.6

## [2.2.10](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.9...test-utils-v2.2.10) (2025-10-03)

### Bug Fixes

- restore deps versions ([5d6b35a](https://github.com/dao-xyz/peerbit/commit/5d6b35a01a08f87bd17ad63eacb70b4b8a44b1db))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.3.9
    - @peerbit/blocks bumped to 3.0.15
    - @peerbit/keychain bumped to 1.1.2
    - @peerbit/program bumped to 5.3.5
    - @peerbit/pubsub bumped to 4.0.18
    - @peerbit/stream bumped to 4.4.7

## [2.2.9](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.8...test-utils-v2.2.9) (2025-10-03)

### Bug Fixes

- add missing deps ([38c7cb2](https://github.com/dao-xyz/peerbit/commit/38c7cb28183835a49ffe648d55e25a3951534143))
- add missing deps ([cf45de8](https://github.com/dao-xyz/peerbit/commit/cf45de831c5e0d3d1d97441a9e952537cd708f58))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped to 2.1.21
    - peerbit bumped to 4.3.8
    - @peerbit/blocks bumped to 3.0.14
    - @peerbit/keychain bumped to 1.1.1
    - @peerbit/program bumped to 5.3.4
    - @peerbit/pubsub bumped to 4.0.17
    - @peerbit/stream bumped to 4.4.6

## [2.2.8](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.7...test-utils-v2.2.8) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.6 to 4.3.7

## [2.2.7](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.6...test-utils-v2.2.7) (2025-09-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.5 to 4.3.6

## [2.2.6](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.5...test-utils-v2.2.6) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.4 to 4.3.5

## [2.2.5](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.4...test-utils-v2.2.5) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.3 to 4.3.4

## [2.2.4](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.3...test-utils-v2.2.4) (2025-09-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.2 to 4.3.3

## [2.2.3](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.2...test-utils-v2.2.3) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.1 to 4.3.2

## [2.2.2](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.1...test-utils-v2.2.2) (2025-09-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.3.0 to 4.3.1

## [2.2.1](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.2.0...test-utils-v2.2.1) (2025-09-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.2.0 to 4.3.0

## [2.2.0](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.60...test-utils-v2.2.0) (2025-09-16)

### Features

- make keychain libp2p compatible ([00aecf1](https://github.com/dao-xyz/peerbit/commit/00aecf1be807368b11800948cbc92ca03f8eb5c4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.49 to 4.2.0

## [2.1.60](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.59...test-utils-v2.1.60) (2025-09-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.48 to 4.1.49

## [2.1.59](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.58...test-utils-v2.1.59) (2025-09-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.47 to 4.1.48

## [2.1.58](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.57...test-utils-v2.1.58) (2025-09-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.19 to 2.1.20
    - peerbit bumped from 4.1.46 to 4.1.47

## [2.1.57](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.56...test-utils-v2.1.57) (2025-09-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.45 to 4.1.46

## [2.1.56](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.55...test-utils-v2.1.56) (2025-08-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.44 to 4.1.45

## [2.1.55](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.54...test-utils-v2.1.55) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.43 to 4.1.44

## [2.1.54](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.53...test-utils-v2.1.54) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.42 to 4.1.43

## [2.1.53](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.52...test-utils-v2.1.53) (2025-08-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.41 to 4.1.42

## [2.1.52](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.51...test-utils-v2.1.52) (2025-08-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.18 to 2.1.19
    - peerbit bumped from 4.1.40 to 4.1.41
  - devDependencies
    - @peerbit/time bumped from 2.1.0 to 2.2.0

## [2.1.51](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.50...test-utils-v2.1.51) (2025-06-18)

### Bug Fixes

- add directory to test session block store ([4a4e38d](https://github.com/dao-xyz/peerbit/commit/4a4e38d7f4dac8f89db0d5827c2e85fdd298a02f))

## [2.1.50](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.49...test-utils-v2.1.50) (2025-06-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.39 to 4.1.40

## [2.1.49](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.48...test-utils-v2.1.49) (2025-06-17)

### Bug Fixes

- correctly stop libp2p when closing the client when libp2p client was provided externally ([0d629e5](https://github.com/dao-xyz/peerbit/commit/0d629e534621b8d47ed9a2b808392f631ddbed10))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.17 to 2.1.18
    - peerbit bumped from 4.1.38 to 4.1.39

## [2.1.48](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.47...test-utils-v2.1.48) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.16 to 2.1.17
    - peerbit bumped from 4.1.37 to 4.1.38

## [2.1.47](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.46...test-utils-v2.1.47) (2025-06-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.36 to 4.1.37

## [2.1.46](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.45...test-utils-v2.1.46) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.35 to 4.1.36

## [2.1.45](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.44...test-utils-v2.1.45) (2025-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.34 to 4.1.35

## [2.1.44](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.43...test-utils-v2.1.44) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.33 to 4.1.34

## [2.1.43](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.42...test-utils-v2.1.43) (2025-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.32 to 4.1.33

## [2.1.42](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.41...test-utils-v2.1.42) (2025-04-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.31 to 4.1.32

## [2.1.41](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.40...test-utils-v2.1.41) (2025-04-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.30 to 4.1.31

## [2.1.40](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.39...test-utils-v2.1.40) (2025-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.15 to 2.1.16
    - peerbit bumped from 4.1.29 to 4.1.30

## [2.1.39](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.38...test-utils-v2.1.39) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.28 to 4.1.29

## [2.1.38](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.37...test-utils-v2.1.38) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.27 to 4.1.28

## [2.1.37](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.36...test-utils-v2.1.37) (2025-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.14 to 2.1.15
    - peerbit bumped from 4.1.26 to 4.1.27
  - devDependencies
    - @peerbit/time bumped from 2.0.8 to 2.1.0

## [2.1.36](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.35...test-utils-v2.1.36) (2025-03-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.25 to 4.1.26

## [2.1.35](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.34...test-utils-v2.1.35) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.24 to 4.1.25

## [2.1.34](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.33...test-utils-v2.1.34) (2025-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.23 to 4.1.24

## [2.1.33](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.32...test-utils-v2.1.33) (2025-03-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.22 to 4.1.23

## [2.1.32](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.31...test-utils-v2.1.32) (2025-03-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.21 to 4.1.22

## [2.1.31](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.30...test-utils-v2.1.31) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.20 to 4.1.21

## [2.1.30](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.29...test-utils-v2.1.30) (2025-03-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.13 to 2.1.14
    - peerbit bumped from 4.1.19 to 4.1.20

## [2.1.29](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.28...test-utils-v2.1.29) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.18 to 4.1.19

## [2.1.28](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.27...test-utils-v2.1.28) (2025-03-10)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.17 to 4.1.18

## [2.1.27](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.26...test-utils-v2.1.27) (2025-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.16 to 4.1.17

## [2.1.26](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.25...test-utils-v2.1.26) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.15 to 4.1.16

## [2.1.25](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.24...test-utils-v2.1.25) (2025-02-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.14 to 4.1.15

## [2.1.24](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.23...test-utils-v2.1.24) (2025-02-25)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.13 to 4.1.14

## [2.1.23](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.22...test-utils-v2.1.23) (2025-02-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.12 to 4.1.13

## [2.1.22](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.21...test-utils-v2.1.22) (2025-02-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.12 to 2.1.13
    - peerbit bumped from 4.1.11 to 4.1.12

## [2.1.21](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.20...test-utils-v2.1.21) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.10 to 4.1.11

## [2.1.20](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.19...test-utils-v2.1.20) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.11 to 2.1.12
    - peerbit bumped from 4.1.9 to 4.1.10
  - devDependencies
    - @peerbit/time bumped from 2.0.7 to 2.0.8

## [2.1.19](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.18...test-utils-v2.1.19) (2025-02-20)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.10 to 2.1.11
    - peerbit bumped from 4.1.8 to 4.1.9

## [2.1.18](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.17...test-utils-v2.1.18) (2025-02-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.7 to 4.1.8

## [2.1.17](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.16...test-utils-v2.1.17) (2025-02-06)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.6 to 4.1.7

## [2.1.16](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.15...test-utils-v2.1.16) (2025-01-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.5 to 4.1.6

## [2.1.15](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.14...test-utils-v2.1.15) (2025-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.4 to 4.1.5

## [2.1.14](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.13...test-utils-v2.1.14) (2025-01-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.3 to 4.1.4

## [2.1.13](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.12...test-utils-v2.1.13) (2025-01-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.2 to 4.1.3

## [2.1.12](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.11...test-utils-v2.1.12) (2024-12-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.1 to 4.1.2

## [2.1.11](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.10...test-utils-v2.1.11) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.1.0 to 4.1.1

## [2.1.10](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.9...test-utils-v2.1.10) (2024-12-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.9 to 2.1.10
    - peerbit bumped from 4.0.27 to 4.1.0

## [2.1.9](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.8...test-utils-v2.1.9) (2024-11-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.26 to 4.0.27

## [2.1.8](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.7...test-utils-v2.1.8) (2024-11-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.25 to 4.0.26

## [2.1.7](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.6...test-utils-v2.1.7) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.8 to 2.1.9
    - peerbit bumped from 4.0.24 to 4.0.25

## [2.1.6](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.5...test-utils-v2.1.6) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.23 to 4.0.24

## [2.1.5](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.4...test-utils-v2.1.5) (2024-10-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.7 to 2.1.8
    - peerbit bumped from 4.0.22 to 4.0.23

## [2.1.4](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.3...test-utils-v2.1.4) (2024-10-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.21 to 4.0.22

## [2.1.3](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.2...test-utils-v2.1.3) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.20 to 4.0.21

## [2.1.2](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.1...test-utils-v2.1.2) (2024-10-19)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.19 to 4.0.20

## [2.1.1](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.1.0...test-utils-v2.1.1) (2024-10-13)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.6 to 2.1.7
    - peerbit bumped from 4.0.18 to 4.0.19

## [2.1.0](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.43...test-utils-v2.1.0) (2024-10-11)

### Features

- logging utils ([f111db5](https://github.com/dao-xyz/peerbit/commit/f111db548820d47338c4a39d5750dded7117dc2a))

### Bug Fixes

- disable connectionMonitor ([60f4d9c](https://github.com/dao-xyz/peerbit/commit/60f4d9c19184cf17d8d5c5ad014164d5534d1f81))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.5 to 2.1.6
    - peerbit bumped from 4.0.17 to 4.0.18

## [2.0.43](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.42...test-utils-v2.0.43) (2024-09-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.16 to 4.0.17

## [2.0.42](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.41...test-utils-v2.0.42) (2024-09-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.4 to 2.1.5
    - peerbit bumped from 4.0.15 to 4.0.16

## [2.0.41](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.40...test-utils-v2.0.41) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.14 to 4.0.15

## [2.0.40](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.39...test-utils-v2.0.40) (2024-08-12)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.13 to 4.0.14

## [2.0.39](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.38...test-utils-v2.0.39) (2024-08-11)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.12 to 4.0.13

## [2.0.38](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.37...test-utils-v2.0.38) (2024-07-31)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.11 to 4.0.12

## [2.0.37](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.36...test-utils-v2.0.37) (2024-07-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.10 to 4.0.11

## [2.0.36](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.35...test-utils-v2.0.36) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.9 to 4.0.10

## [2.0.35](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.34...test-utils-v2.0.35) (2024-07-21)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped from 4.0.8 to 4.0.9

## [2.0.34](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.33...test-utils-v2.0.34) (2024-07-20)

### Bug Fixes

- add test to check that indexer exist ([8031edf](https://github.com/dao-xyz/peerbit/commit/8031edf03d9ed8a4e2b9c4f11473520e3e8a2264))
- fmt ([bdee4f4](https://github.com/dao-xyz/peerbit/commit/bdee4f4943fcabd21c53a4f37dba17d04cea2577))
- peerbit eslint rules ([5056694](https://github.com/dao-xyz/peerbit/commit/5056694f90ad03c0c5ba1e47c6ac57387d85aba9))
- update types for libp2p ([962d267](https://github.com/dao-xyz/peerbit/commit/962d2679f2dff59cee1f5cc97d0a2f7ea0b6014f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.3 to 2.1.4
    - peerbit bumped from 4.0.7 to 4.0.8
  - devDependencies
    - @peerbit/time bumped from 2.0.6 to 2.0.7

## [2.0.23](https://github.com/dao-xyz/peerbit/compare/test-utils-v2.0.22...test-utils-v2.0.23) (2024-01-27)

### Bug Fixes

- use yamux only ([dfd1652](https://github.com/dao-xyz/peerbit/commit/dfd16520fdd02fa21334cad3b6a5c0e5b33d2040))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 2.1.1 to 2.1.2
    - peerbit bumped from 3.0.22 to 3.0.23

## [2.0.0](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.33...test-utils-v2.0.0) (2023-12-31)

### ⚠ BREAKING CHANGES

- modularize keychain
- lazy stream routing protocol
- File storage abstraction

### Features

- File storage abstraction ([65e0024](https://github.com/dao-xyz/peerbit/commit/65e0024216812498a00ac7922fcf30e25a357d86))
- lazy stream routing protocol ([d12eb28](https://github.com/dao-xyz/peerbit/commit/d12eb2843b46c33fcbda5c97422cb263ab9f79a0))
- modularize keychain ([c10f10e](https://github.com/dao-xyz/peerbit/commit/c10f10e0beb58e38fa95d465962f43ab1aee75ef))

### Bug Fixes

- improve assertion ([498537a](https://github.com/dao-xyz/peerbit/commit/498537a173b1efc04ec30f0eaf1994f2b7ae4931))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.8 to 2.0.0
    - peerbit bumped from 2.0.15 to 3.0.0
  - devDependencies
    - @peerbit/time bumped from 1.0.4 to 2.0.0

## [1.0.31](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.30...test-utils-v1.0.31) (2023-09-21)

### Bug Fixes

- cleanup test code ([9fa9266](https://github.com/dao-xyz/peerbit/commit/9fa9266eb423083b5e81b7a492ef3c6ca990366f))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.7 to 1.0.8
    - peerbit bumped from 2.0.12 to 2.0.13

## [1.0.20](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.19...test-utils-v1.0.20) (2023-09-02)

### Bug Fixes

- trailing comma formatting ([80a679c](https://github.com/dao-xyz/peerbit/commit/80a679c0dc0e7c8ac01538cb11458299fdb334d5))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.3 to 1.0.4
    - peerbit bumped from 2.0.1 to 2.0.2
  - devDependencies
    - @peerbit/time bumped from 1.0.2 to 1.0.3

## [1.0.14](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.13...test-utils-v1.0.14) (2023-07-18)

### Bug Fixes

- update for async getSubscribers ([d7312a8](https://github.com/dao-xyz/peerbit/commit/d7312a8db294bb23d00fa4a0755ff9235541aef1))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.1 to 1.0.2
    - peerbit bumped from 1.1.6 to 1.1.7
  - devDependencies
    - @peerbit/time bumped from 1.0.1 to 1.0.2

## [1.0.13](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.12...test-utils-v1.0.13) (2023-07-04)

### Bug Fixes

- rm postbuild script ([b627bf0](https://github.com/dao-xyz/peerbit/commit/b627bf0dcdb99d24ac8c9055586e72ea2d174fcc))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.0 to 1.0.1
    - peerbit bumped from 1.1.5 to 1.1.6
  - devDependencies
    - @peerbit/time bumped from 1.0.0 to 1.0.1

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/test-utils-v1.0.1...test-utils-v1.0.2) (2023-06-28)

### Bug Fixes

- publish public ([3da8918](https://github.com/dao-xyz/peerbit/commit/3da8918a851e5188dcb0dfb1a67e02389ab1927d))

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
    - @peerbit/libp2p-test-utils bumped from 1.0.4 to 1.0.0
    - peerbit bumped from 1.0.5 to 1.0.0

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/test-utils-v1.0.1-alpha1...@peerbit/test-utils-v1.0.3) (2023-06-14)

### Bug Fixes

- update invalid versions from prerelease release-please ([e2f6411](https://github.com/dao-xyz/peerbit/commit/e2f6411d46edf6d36723ca1ea81d1e55a09d3cd4))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 1.0.2 to 1.0.3
    - peerbit-libp2p bumped from 1.0.2 to 1.0.3

## 1.0.0-alpha1 (2023-06-14)

### ⚠ BREAKING CHANGES

- simplified identity handling

### Features

- simplified identity handling ([1ae2416](https://github.com/dao-xyz/peerbit/commit/1ae24168a5c8629b8f9d1c57eceed6abd4a15020))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/libp2p-test-utils bumped from 0.5.3 to 1.0.0-alpha1
    - peerbit-libp2p bumped from 0.5.3 to 1.0.0-alpha1

## @peerbit/test-utils [0.4.3](https://github.com/dao-xyz/peerbit/compare/@peerbit/test-utils@0.4.2...@peerbit/test-utils@0.4.3) (2023-06-07)

### Bug Fixes

- add release cfg ([de76654](https://github.com/dao-xyz/peerbit/commit/de766548f8106804d319e8b51e9607f2a3f60726))

### Dependencies

- **@peerbit/libp2p-test-utils:** upgraded to 0.5.3
- **peerbit-libp2p:** upgraded to 0.5.3
- **@peerbit/time:** upgraded to 0.0.24
