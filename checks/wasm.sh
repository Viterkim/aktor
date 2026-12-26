#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

cargo test --manifest-path integrations/Cargo.toml -p aktor-wasm-proof
cargo clippy --manifest-path integrations/Cargo.toml -p aktor-wasm-proof --all-targets -- -D warnings

cargo build --manifest-path integrations/Cargo.toml -p aktor-wasm-proof \
    --target wasm32-unknown-unknown --release --no-default-features --features clock-32k

wasm_module=${CARGO_TARGET_DIR:-integrations/target}/wasm32-unknown-unknown/release/aktor_wasm_proof.wasm

cargo run --quiet --locked --manifest-path extras/checks/Cargo.toml \
    --bin wasm -- "$wasm_module"
