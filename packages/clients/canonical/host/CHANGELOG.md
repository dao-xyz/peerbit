# Changelog

## 1.0.97

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.17

## 1.0.96

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.16

## 1.0.95

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.15

## 1.0.94

### Patch Changes

- Updated dependencies [[`5911557`](https://github.com/dao-xyz/peerbit/commit/5911557a9aead1dcc1506e7f156b51752e23254b)]:
  - peerbit@5.4.14

## 1.0.93

### Patch Changes

- Updated dependencies [[`e2971c1`](https://github.com/dao-xyz/peerbit/commit/e2971c1020333c179ccbde1c2fc3d8fc90306c87)]:
  - @peerbit/canonical-transport@1.0.1
  - peerbit@5.4.13

## 1.0.92

### Patch Changes

- [#1528](https://github.com/dao-xyz/peerbit/pull/1528) [`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort to include buffered-stream close/reset and listener cleanup fixes. Preserve Peerbit's transport configuration, custom Yamux profile and standard Yamux fallback; WebRTC Direct is not enabled by this update.

- Updated dependencies [[`82fae14`](https://github.com/dao-xyz/peerbit/commit/82fae14b6718aaa1581234a042f765bea9594d0c)]:
  - @peerbit/crypto@3.1.8
  - peerbit@5.4.12

## 1.0.91

### Patch Changes

- [#1514](https://github.com/dao-xyz/peerbit/pull/1514) [`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75) Thanks [@peerbit-org](https://github.com/peerbit-org)! - Update the coordinated libp2p dependency cohort and use the maintained Noise and Yamux package names. Preserve Peerbit's transport configuration, custom Yamux protocol and window sizes, and standard Yamux fallback. Refresh browser fixture dependencies so transport imports do not rely on workspace hoisting.

- Updated dependencies [[`cfd2201`](https://github.com/dao-xyz/peerbit/commit/cfd2201fa66386480caec589465bca8af6033d75)]:
  - @peerbit/crypto@3.1.7
  - peerbit@5.4.11

## 1.0.90

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.10

## 1.0.89

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.9

## 1.0.88

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.8

## 1.0.87

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.7

## 1.0.86

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.6

## 1.0.85

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.5

## 1.0.84

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.4

## 1.0.83

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.3

## 1.0.82

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.2

## 1.0.81

### Patch Changes

- Updated dependencies []:
  - peerbit@5.4.1

## 1.0.80

### Patch Changes

- Updated dependencies [[`3ce2173`](https://github.com/dao-xyz/peerbit/commit/3ce2173486bb687aab22be6591aff4b33e21d49e)]:
  - peerbit@5.4.0

## 1.0.79

### Patch Changes

- Updated dependencies [[`23fc76a`](https://github.com/dao-xyz/peerbit/commit/23fc76a489297ed8fc258e22b957cff215067015)]:
  - peerbit@5.3.38

## 1.0.78

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.37

## 1.0.77

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.36

## 1.0.76

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.35

## 1.0.75

### Patch Changes

- Updated dependencies [[`b220071`](https://github.com/dao-xyz/peerbit/commit/b220071038aa79ae96f98ac976b4d1047f7ff62e)]:
  - peerbit@5.3.34

## 1.0.74

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.33

## 1.0.73

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.32

## 1.0.72

### Patch Changes

- Updated dependencies [[`bedff76`](https://github.com/dao-xyz/peerbit/commit/bedff76f5d9943c07bc3a02a8d7a42841439b98a)]:
  - peerbit@5.3.31

## 1.0.71

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.30

## 1.0.70

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.29

## 1.0.69

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.28

## 1.0.68

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.27

## 1.0.67

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.26

## 1.0.66

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.25

## 1.0.65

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
  - peerbit@5.3.24

## 1.0.64

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.23

## 1.0.63

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.22

## 1.0.62

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.21

## 1.0.61

### Patch Changes

- Updated dependencies [[`fca4485`](https://github.com/dao-xyz/peerbit/commit/fca4485aeb16b9a4640048bff88175f75fe9f37b)]:
  - peerbit@5.3.20
  - @peerbit/crypto@3.1.5

## 1.0.60

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.19

## 1.0.59

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.18

## 1.0.58

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.17

## 1.0.57

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.16

## 1.0.56

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.15

## 1.0.55

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.14

## 1.0.54

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.13

## 1.0.53

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.12

## 1.0.52

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.11

## 1.0.51

### Patch Changes

- Updated dependencies [[`82c3e80`](https://github.com/dao-xyz/peerbit/commit/82c3e802b713426f51a1884c370a582fa1b6eba1), [`bd89d0d`](https://github.com/dao-xyz/peerbit/commit/bd89d0dd083941faafb2bd4e347cb34ccb69c5f4)]:
  - peerbit@5.3.10

## 1.0.50

### Patch Changes

- Updated dependencies [[`ec50806`](https://github.com/dao-xyz/peerbit/commit/ec5080632ca5f352b47dd02d3e08a6f699e4a583)]:
  - peerbit@5.3.9

## 1.0.49

### Patch Changes

- Updated dependencies [[`a5e15b4`](https://github.com/dao-xyz/peerbit/commit/a5e15b421f39824a87322f4b88a51df120b8700b)]:
  - @peerbit/crypto@3.1.4
  - peerbit@5.3.8

## 1.0.48

### Patch Changes

- Updated dependencies [[`019cc7a`](https://github.com/dao-xyz/peerbit/commit/019cc7a270e51c4aaf83ac23bcad7e169f78e0b6), [`c57de9d`](https://github.com/dao-xyz/peerbit/commit/c57de9d4fbf5045f7a3ccbf9855ef34d6485a71a), [`b0442bb`](https://github.com/dao-xyz/peerbit/commit/b0442bb95d4807acca64bd68c2223ecf8edc4f33), [`0f5210b`](https://github.com/dao-xyz/peerbit/commit/0f5210b0d547d81273c14c83e64ceb20f9818197)]:
  - peerbit@5.3.7
  - @peerbit/crypto@3.1.3

## 1.0.47

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.6

## 1.0.46

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.5

## 1.0.45

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.4

## 1.0.44

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.3

## 1.0.43

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.2

## 1.0.42

### Patch Changes

- Updated dependencies []:
  - peerbit@5.3.1

## 1.0.41

### Patch Changes

- Updated dependencies [[`8f5bac1`](https://github.com/dao-xyz/peerbit/commit/8f5bac19d936ec5a9a0d0b926d8d9ddab2a41270)]:
  - peerbit@5.3.0
  - @peerbit/crypto@3.1.2

## [1.0.40](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.39...canonical-host-v1.0.40) (2026-05-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.20
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.34

## [1.0.39](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.38...canonical-host-v1.0.39) (2026-05-26)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.19
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.33

## [1.0.38](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.37...canonical-host-v1.0.38) (2026-05-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.18
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.32

## [1.0.37](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.36...canonical-host-v1.0.37) (2026-05-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.17
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.31

## [1.0.36](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.35...canonical-host-v1.0.36) (2026-05-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.16
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.30

## [1.0.35](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.34...canonical-host-v1.0.35) (2026-05-02)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.15
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.29

## [1.0.34](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.33...canonical-host-v1.0.34) (2026-05-01)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.14
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.28

## [1.0.33](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.32...canonical-host-v1.0.33) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.13
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.27

## [1.0.32](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.31...canonical-host-v1.0.32) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.12
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.26

## [1.0.31](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.30...canonical-host-v1.0.31) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.11
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.25

## [1.0.30](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.29...canonical-host-v1.0.30) (2026-04-30)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.10
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.24

## [1.0.29](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.28...canonical-host-v1.0.29) (2026-04-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.9
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.23

## [1.0.28](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.27...canonical-host-v1.0.28) (2026-04-28)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.8
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.22

## [1.0.27](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.26...canonical-host-v1.0.27) (2026-04-14)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.7
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.21

## [1.0.26](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.25...canonical-host-v1.0.26) (2026-04-03)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.6
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.20

## [1.0.25](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.24...canonical-host-v1.0.25) (2026-03-30)

### Bug Fixes

- **packages:** normalize npm metadata for released modules ([#702](https://github.com/dao-xyz/peerbit/issues/702)) ([bc77b1d](https://github.com/dao-xyz/peerbit/commit/bc77b1d196f86d3783050903e85bef720d703cf2))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.1
    - peerbit bumped to 5.2.5
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.19

## [1.0.24](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.23...canonical-host-v1.0.24) (2026-03-29)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.4
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.18

## [1.0.23](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.22...canonical-host-v1.0.23) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.3
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.17

## [1.0.22](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.21...canonical-host-v1.0.22) (2026-03-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.2
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.16

## [1.0.21](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.20...canonical-host-v1.0.21) (2026-03-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.1
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.15

## [1.0.20](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.19...canonical-host-v1.0.20) (2026-03-18)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.2.0
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.14

## [1.0.19](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.18...canonical-host-v1.0.19) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.2
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.13

## [1.0.18](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.17...canonical-host-v1.0.18) (2026-03-17)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.1.0
    - peerbit bumped to 5.1.1
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.12

## [1.0.17](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.16...canonical-host-v1.0.17) (2026-03-16)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.1.0

## [1.0.16](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.15...canonical-host-v1.0.16) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.11
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.11

## [1.0.15](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.14...canonical-host-v1.0.15) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.1
    - peerbit bumped to 5.0.10
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.10

## [1.0.14](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.13...canonical-host-v1.0.14) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.9
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.9

## [1.0.13](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.12...canonical-host-v1.0.13) (2026-03-15)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.8

## [1.0.12](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.11...canonical-host-v1.0.12) (2026-03-09)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.7
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.8

## [1.0.11](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.10...canonical-host-v1.0.11) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.6
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.7

## [1.0.10](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.9...canonical-host-v1.0.10) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.5
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.6

## [1.0.9](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.8...canonical-host-v1.0.9) (2026-03-08)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.4
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.5

## [1.0.8](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.7...canonical-host-v1.0.8) (2026-03-07)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.3
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.4

## [1.0.7](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.6...canonical-host-v1.0.7) (2026-03-05)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.2

## [1.0.6](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.5...canonical-host-v1.0.6) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 5.0.1

## [1.0.5](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.4...canonical-host-v1.0.5) (2026-03-04)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/crypto bumped to 3.0.0
    - peerbit bumped to 5.0.0
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.3

## [1.0.4](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.3...canonical-host-v1.0.4) (2026-01-27)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.19
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.2

## [1.0.3](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.2...canonical-host-v1.0.3) (2026-01-24)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.18
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.1

## [1.0.2](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.1...canonical-host-v1.0.2) (2026-01-23)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.17

## [1.0.1](https://github.com/dao-xyz/peerbit/compare/canonical-host-v1.0.0...canonical-host-v1.0.1) (2026-01-22)

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - peerbit bumped to 4.4.16
  - devDependencies
    - @peerbit/canonical-client bumped to 1.1.0

## 1.0.0 (2026-01-17)

### Features

- **canonical:** add proxy packages and e2e suites ([ad5b802](https://github.com/dao-xyz/peerbit/commit/ad5b802fd57546cc1757852d449e7616e32ff097))

### Dependencies

- The following workspace dependencies were updated
  - dependencies
    - @peerbit/canonical-transport bumped to 1.0.0
    - peerbit bumped to 4.4.15
  - devDependencies
    - @peerbit/canonical-client bumped to 1.0.0
