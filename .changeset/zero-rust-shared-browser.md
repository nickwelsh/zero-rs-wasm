---
'zero-rust': minor
---

Share a persistent browser client across tabs with `shared::open_shared_client` or `openSharedClient`. Register the app's Rust queries and mutators once in a `SharedReplica`; the client manages the worker, restores subscriptions and keeps one IndexedDB writer and sync connection.
