---
'zero-rust': minor
---

Enable `web-transport` to use the Rust client in a browser window on `wasm32-unknown-unknown`. `BrowserScheduler` and `BrowserSocketFactory` sync the in-memory replica with zero-cache. Reloading the page discards rows and pending mutations.
