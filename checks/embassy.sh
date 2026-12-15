#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

cargo test --manifest-path integrations/Cargo.toml -p aktor-embassy-proof
cargo clippy --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --all-targets -- -D warnings

export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-Dwarnings"
for target in thumbv6m-none-eabi thumbv7em-none-eabihf; do
    cargo check -p aktor --target "$target"
    cargo check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof --target "$target"
done
