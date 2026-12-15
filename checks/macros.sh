#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

artifact=$(mktemp)
trap 'rm -f "$artifact"' EXIT
host=$(rustc -vV | sed -n 's/^host: //p')

cargo build -p aktor --features tokio,embassy_cross_core,wasm_browser_workers \
    --target "$host" --message-format=json-render-diagnostics > "$artifact"

cargo run --quiet --locked --manifest-path extras/checks/Cargo.toml \
    --bin attributes -- "$artifact"
