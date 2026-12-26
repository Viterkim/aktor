#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

export RUSTUP_TOOLCHAIN=1.95.0

# This version hits an incremental ICE on these builds.
export CARGO_INCREMENTAL=0

cargo check --workspace --all-features --all-targets
cargo check -p aktor --no-default-features --features tokio --all-targets

for features in macros,local macros,std_thread remote; do
    cargo check -p aktor --no-default-features --features "$features" --lib
done

for features in local macros,transport; do
    cargo check -p aktor --no-default-features --features "$features" --lib --target wasm32-unknown-unknown
done

cargo check --manifest-path integrations/Cargo.toml --all-targets
cargo check --manifest-path integrations/Cargo.toml -p renamed --target wasm32-unknown-unknown

for feature in page worker; do
    cargo check --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
        --target wasm32-unknown-unknown --no-default-features --features "$feature"
done

cargo check -p aktor --target thumbv6m-none-eabi
cargo check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --target thumbv6m-none-eabi
