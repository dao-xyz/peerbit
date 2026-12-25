---
"@peerbit/shared-log": major
---

Adaptive replicators settle on fair ranges. The PID controller pulled every device towards the same width, also when some could not take it because of their limits, and it estimated how much all ranges cover from 25 points. The ranges of many devices never stopped changing, and entries kept moving with them. Each device now aims for an equal share of what devices with narrower ranges leave, so that the others take over what does not fit on a limited one, and the widths of all ranges are read exactly.

`SharedLog.calculateTotalParticipation()` is always exact and no longer takes options.
