#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# rustc hits an incremental ICE on these builds, a full build every time is the cheap fix.
export CARGO_INCREMENTAL=0

cargo +1.95.0 test --manifest-path integrations/Cargo.toml
cargo test --manifest-path integrations/Cargo.toml

for backend in standard bevy; do
    feature=bevy
    if [[ $backend == standard ]]; then
        feature=std_thread
    fi
    cargo +1.95.0 run --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" --bin "$backend"
    cargo run --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" --bin "$backend"

    tree=$(cargo tree --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" -e normal,build,features)
    if rg -q 'tokio feature "(rt|rt-multi-thread|time|net)"' <<< "$tree"; then
        printf '%s\n' "$tree"
        exit 1
    fi
done

for manifest in extras/checks/Cargo.toml extras/Cargo.toml; do
    cargo fmt --manifest-path "$manifest" --check
    cargo clippy --manifest-path "$manifest" --all-targets -- -D warnings
done

cargo clippy --manifest-path extras/Cargo.toml --features count --bin native -- -D warnings
cargo fmt --manifest-path extras/workers/Cargo.toml --check

for feature in page worker; do
    cargo clippy --manifest-path extras/workers/Cargo.toml --target wasm32-unknown-unknown \
        --no-default-features --features "$feature" -- -D warnings
done

RUSTC_BOOTSTRAP=1 RUSTFLAGS='-C target-feature=+atomics,+bulk-memory,+mutable-globals' \
    cargo clippy -Zbuild-std=std,panic_abort --manifest-path extras/workers/Cargo.toml \
    --target wasm32-unknown-unknown --no-default-features --features shared -- -D warnings
