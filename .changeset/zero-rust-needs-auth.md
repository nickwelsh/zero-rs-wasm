---
'zero-rust': patch
---

Reject new mutations in `NeedsAuth` without changing the local view. Cached reads and previously pending mutations are unaffected.
