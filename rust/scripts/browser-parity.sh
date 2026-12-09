#!/usr/bin/env bash
# Requires the disposable zero-conformance E2E server. See its README.
set -euo pipefail
cd "$(dirname "$0")/.."
if (( $# == 0 )); then set -- chromium firefox webkit; fi

echo '== Retained JS zero-client suite (Chromium) =='
failed=0
(cd ../packages/zero-client && VITEST_BROWSER=chromium ../../node_modules/.bin/vitest run --maxWorkers=1) || failed=1
echo '== Fresh JS traces (mock socket, memory store) =='
(cd ../packages/zero-conformance && UPDATE_VECTORS=0 ../../node_modules/.bin/vitest run src/client src/protocol/messages.test.ts) || failed=1
echo '== Native Rust replay (memory and SQLite; not a browser run) =='
for filter in client harden-queries; do
  cargo run --locked -p zero-conformance -- "$filter" || failed=1
done

cargo build --release --locked --target wasm32-unknown-unknown -p zero-codegen-tests --example indexeddb_reload
wasm-bindgen --target web --out-dir target/indexeddb-web target/wasm32-unknown-unknown/release/examples/indexeddb_reload.wasm
for browser in "$@"; do
  echo "== Browser differential: $browser (JS vs WASM, live zero-cache) =="
  VITEST_BROWSER=$browser node --test --test-reporter=spec codegen-tests/tests/browser/parity/run.mjs || failed=1
done
exit "$failed"
