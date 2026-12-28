---
"@peerbit/shared-log": patch
---

An entry now reaches every peer that leads it, also when the peer that wrote it does not keep it and does not know all leaders. A leader that gets an entry from a peer that does not lead it offers it to the next leader, and to the one after that if the next one lacked it.
