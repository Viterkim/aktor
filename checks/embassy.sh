#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# rustc hits an incremental ICE on these builds, a full build every time is the cheap fix.
export CARGO_INCREMENTAL=0

cargo +1.95.0 test --manifest-path integrations/Cargo.toml -p aktor-embassy-proof
cargo test --manifest-path integrations/Cargo.toml -p aktor-embassy-proof
cargo clippy --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --all-targets -- -D warnings

export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-Dwarnings"
for target in thumbv6m-none-eabi thumbv7em-none-eabihf; do
    cargo +1.95.0 check -p aktor --target "$target"
    cargo check -p aktor --target "$target"
    cargo +1.95.0 check -p aktor --no-default-features --features macros,local --target "$target"
    cargo +1.95.0 check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --target "$target"
    cargo check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --target "$target"
done
