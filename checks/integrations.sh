#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

cargo test --manifest-path integrations/Cargo.toml
cargo clippy --manifest-path integrations/Cargo.toml --workspace --all-targets -- -D warnings

integrations_target=${CARGO_TARGET_DIR:-integrations/target}/debug
cargo build --manifest-path integrations/Cargo.toml -p aktor-remote-proof --bin server
rg -aFq 'cutting the GNSS power' "$integrations_target/server"
cargo build --manifest-path integrations/Cargo.toml -p aktor-remote-proof --no-default-features --bin client
cargo clippy --manifest-path integrations/Cargo.toml -p aktor-remote-proof --no-default-features --lib --bin client -- -D warnings
if rg -aFq 'cutting the GNSS power' "$integrations_target/client"; then
    echo "The remote client linked the body of a server function" >&2
    exit 1
fi

for build in 'standard std_thread' 'bevy bevy'; do
    read -r backend feature <<< "$build"
    cargo run --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" --bin "$backend"

    tree=$(cargo tree --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" -e normal,build -f '{p} {f}')
    rg -q ' tokio v' <<< "$tree"
    if rg -q ' tokio v\S+ (\S+,)?(rt|rt-multi-thread|time|net)(,|\s|$)' <<< "$tree"; then
        printf '%s\n' "$tree"
        exit 1
    fi
done

for feature in std_thread tokio; do
    cargo run --manifest-path integrations/Cargo.toml -p aktor-native-proof \
        --no-default-features --features "$feature" --bin squares
done

for manifest in extras/checks/Cargo.toml extras/Cargo.toml; do
    cargo clippy --manifest-path "$manifest" --all-targets -- -D warnings
done

cargo clippy --manifest-path extras/Cargo.toml --features count --bin native -- -D warnings

for feature in page worker; do
    cargo clippy --manifest-path extras/workers/Cargo.toml --target wasm32-unknown-unknown \
        --no-default-features --features "$feature" -- -D warnings
done
