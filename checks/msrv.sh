#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# Only checks that everything still compiles on the oldest Rust we support, the tests run on the newest.
export RUSTUP_TOOLCHAIN=1.95.0

# This version hits an incremental ICE on these builds.
export CARGO_INCREMENTAL=0

cargo check --workspace --all-features --all-targets
cargo check -p aktor --no-default-features --features tokio --all-targets

for features in "" macros,local macros,embassy_cross_core macros,std_thread macros,bevy transport remote; do
    cargo check -p aktor --no-default-features --features "$features" --lib
done

for features in local macros,transport macros,bevy macros,browser_local tokio,wasm_browser_workers \
    macros,wasm_browser_workers macros,wasm_browser_worker_server; do
    cargo check -p aktor --no-default-features --features "$features" --lib --target wasm32-unknown-unknown
done

cargo check --manifest-path integrations/Cargo.toml --all-targets
cargo check --manifest-path integrations/Cargo.toml -p renamed --target wasm32-unknown-unknown

for feature in page worker; do
    cargo check --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
        --target wasm32-unknown-unknown --no-default-features --features "$feature"
done

for target in thumbv6m-none-eabi thumbv7em-none-eabihf; do
    cargo check -p aktor --target "$target"
    cargo check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --target "$target"
done
