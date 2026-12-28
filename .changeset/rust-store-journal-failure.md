---
"@peerbit/any-store-rust": patch
---

Keep the first journal or checkpoint failure until reopen even when a promise rejects without a reason. Queued mutations and close now report the original failure.
