#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

cargo test --manifest-path integrations/Cargo.toml -p aktor-wasm-proof
cargo test --manifest-path integrations/Cargo.toml -p aktor-wasm-proof --release
cargo clippy --manifest-path integrations/Cargo.toml -p aktor-wasm-proof --all-targets -- -D warnings

for clock in clock-1m clock-32k; do
    cargo build --manifest-path integrations/Cargo.toml -p aktor-wasm-proof \
        --target wasm32-unknown-unknown --release --no-default-features --features "$clock"

    wasm_module=${CARGO_TARGET_DIR:-integrations/target}/wasm32-unknown-unknown/release/aktor_wasm_proof.wasm

    cargo run --quiet --locked --manifest-path extras/checks/Cargo.toml \
        --bin wasm -- "$wasm_module"
done
