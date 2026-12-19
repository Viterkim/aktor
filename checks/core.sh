#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# Found on disk, so a new workspace gets formatted without anybody adding it here.
workspaces=$(find . -name Cargo.toml -not -path '*/target/*' -not -path './.git/*' -exec grep -l '^\[workspace\]' {} +)
[[ -n $workspaces ]]
for manifest in $workspaces; do
    cargo fmt --manifest-path "$manifest" --all --check
done

bash checks/macros.sh

cargo test --workspace --all-features --all-targets
cargo test -p aktor-data
cargo test -p aktor --no-default-features
cargo test -p aktor --no-default-features --features local,std --lib
cargo test -p aktor --no-default-features --features std,embassy_cross_core --lib
cargo test -p aktor --no-default-features --features tokio --all-targets

cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo clippy -p aktor-data --lib -- -D warnings
cargo clippy -p aktor-data --lib --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --lib --no-default-features -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features local -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features local,std -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features embassy_cross_core -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features std_thread -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features bevy -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features browser_local -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features wasm_browser_workers -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features transport -- -D warnings
cargo clippy -p aktor --lib --no-default-features --features remote -- -D warnings
cargo clippy -p aktor --no-default-features --features tokio --all-targets -- -D warnings

RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
RUSTDOCFLAGS="-D warnings" cargo doc -p aktor --no-default-features --no-deps
