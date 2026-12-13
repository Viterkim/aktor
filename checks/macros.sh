#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# rustc hits an incremental ICE on these builds, a full build every time is the cheap fix.
export CARGO_INCREMENTAL=0

artifact=$(mktemp)
trap 'rm -f "$artifact"' EXIT
host=$(rustc ${1:+"+$1"} -vV | sed -n 's/^host: //p')

cargo ${1:+"+$1"} build -p aktor --features tokio,embassy_cross_core,wasm_browser_workers \
    --target "$host" --message-format=json-render-diagnostics > "$artifact"

cargo run --quiet --locked --manifest-path extras/checks/Cargo.toml \
    --bin attributes -- "$artifact" "${1:-}"
