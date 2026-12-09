---
'zero-rust': minor
---

Enable `indexeddb` and await `Zero::open_indexed_db` to restore a browser replica and its pending edits after a reload. `flush_storage().await` waits for local commit. A second tab opening the same replica gets an error until the first releases it.
