# Changelog

## 1.1.77

### Patch Changes

- Updated dependencies [[`20692dc`](https://github.com/dao-xyz/peerbit/commit/20692dc377f568ffee72154c0ca30ea44703628d)]:
  - @peerbit/program@6.0.74

## 1.1.76

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.73

## 1.1.75

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.72

## 1.1.74

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/canonical-transport@1.0.1
  - @peerbit/program@6.0.71

## 1.1.73

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`3795390`](https://github.com/dao-xyz/peerbit/commit/3795390ddf072d4ee23921942f8e5f0b9b0458e4), [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c)]:
  - @peerbit/program@6.0.70
  - @peerbit/crypto@3.1.8

## 1.1.72

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7
  - @peerbit/program@6.0.69

## 1.1.71

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.68

## 1.1.70

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.67

## 1.1.69

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.66

## 1.1.68

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.65

## 1.1.67

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.64

## 1.1.66

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.63

## 1.1.65

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.62

## 1.1.64

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.61

## 1.1.63

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.60

## 1.1.62

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.59

## 1.1.61

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.58

## 1.1.60

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.57

## 1.1.59

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.56

## 1.1.58

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.55

## 1.1.57

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.54

## 1.1.56

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.53

## 1.1.55

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.52

## 1.1.54

### Patch Changes

- Updated dependencies [[`02766f9`](https://github.com/dao-xyz/peerbit/commit/02766f9b8125fdd1856c2667c707e2571fa15a79)]:
  - @peerbit/program@6.0.51

## 1.1.53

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
  - @peerbit/program@6.0.50

## 1.1.52

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.49

## 1.1.51

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - @peerbit/crypto@3.1.5
  - @peerbit/program@6.0.48

## 1.1.50

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.47

## 1.1.49

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.46

## 1.1.48

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.45

## 1.1.47

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.44

## 1.1.46

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.43

## 1.1.45

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.42

## 1.1.44

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.41

## 1.1.43

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.40

## 1.1.42

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.39

## 1.1.41

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.38

## 1.1.40

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - @peerbit/program@6.0.37

## 1.1.39

### Patch Changes

- Updated dependencies [[`d2fc762`](https://github.com/dao-xyz/peerbit/commit/d2fc7626cb80ad0f5999e54099023f1e6e5c9c36), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - @peerbit/program@6.0.36
  - @peerbit/crypto@3.1.3

## 1.1.38

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.35

## 1.1.37

### Patch Changes

- Updated dependencies [[`17bcf7f`](https://github.com/dao-xyz/peerbit/commit/17bcf7f8d85a07347768a281ff64ebc2a38332f4)]:
  - @peerbit/program@6.0.34

## 1.1.36

### Patch Changes

- Updated dependencies []:
  - @peerbit/program@6.0.33

## 1.1.35

### Patch Changes

- Updated dependencies []:
  - @peerbit/crypto@3.1.2
  - @peerbit/program@6.0.32

## [1.1.34](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.33...canonical-client-v1.1.34) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.31

## [1.1.33](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.32...canonical-client-v1.1.33) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.30

## [1.1.32](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.31...canonical-client-v1.1.32) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.29

## [1.1.31](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.30...canonical-client-v1.1.31) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.28

## [1.1.30](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.29...canonical-client-v1.1.30) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.27

## [1.1.29](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.28...canonical-client-v1.1.29) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.26

## [1.1.28](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.27...canonical-client-v1.1.28) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.25

## [1.1.27](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.26...canonical-client-v1.1.27) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.24

## [1.1.26](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.25...canonical-client-v1.1.26) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.23

## [1.1.25](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.24...canonical-client-v1.1.25) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.22

## [1.1.24](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.23...canonical-client-v1.1.24) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.21

## [1.1.23](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.22...canonical-client-v1.1.23) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.20

## [1.1.22](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.21...canonical-client-v1.1.22) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.19

## [1.1.21](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.20...canonical-client-v1.1.21) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.18

## [1.1.20](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.19...canonical-client-v1.1.20) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.17

## [1.1.19](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.18...canonical-client-v1.1.19) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - @peerbit/program bumped to 6.0.16

## [1.1.18](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.17...canonical-client-v1.1.18) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.15

## [1.1.17](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.16...canonical-client-v1.1.17) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.14

## [1.1.16](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.15...canonical-client-v1.1.16) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.13

## [1.1.15](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.14...canonical-client-v1.1.15) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.12

## [1.1.14](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.13...canonical-client-v1.1.14) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.11

## [1.1.13](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.12...canonical-client-v1.1.13) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.10

## [1.1.12](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.11...canonical-client-v1.1.12) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - @peerbit/program bumped to 6.0.9

## [1.1.11](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.10...canonical-client-v1.1.11) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.8

## [1.1.10](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.9...canonical-client-v1.1.10) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - @peerbit/program bumped to 6.0.7

## [1.1.9](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.8...canonical-client-v1.1.9) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.6

## [1.1.8](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.7...canonical-client-v1.1.8) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.5

## [1.1.7](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.6...canonical-client-v1.1.7) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.4

## [1.1.6](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.5...canonical-client-v1.1.6) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.3

## [1.1.5](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.4...canonical-client-v1.1.5) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.2

## [1.1.4](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.3...canonical-client-v1.1.4) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 6.0.1

## [1.1.3](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.2...canonical-client-v1.1.3) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - @peerbit/program bumped to 6.0.0

## [1.1.2](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.1...canonical-client-v1.1.2) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.6.3

## [1.1.1](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.1.0...canonical-client-v1.1.1) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.6.2

## [1.1.0](https://github.com/dao-xyz/peerbit/compare/canonical-client-v1.0.0...canonical-client-v1.1.0) (2026-01-22)

### Features

- canonical open DX improvements ([90d77b6](https://github.com/dao-xyz/peerbit/commit/90d77b6d9efc1cc502b5ac0948ecabf62692f46f))
- canonical open DX improvements ([75e08ab](https://github.com/dao-xyz/peerbit/commit/75e08abd47e77041e483340317285612363426fe))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/program bumped to 5.6.1

## 1.0.0 (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/canonical-transport bumped to 1.0.0
    - @peerbit/program bumped to 5.6.0
