#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

workspaces=$(find . -name Cargo.toml -not -path '*/target/*' -not -path './.git/*' -exec grep -l '^\[workspace\]' {} +)
[[ -n $workspaces ]]
for manifest in $workspaces; do
    cargo fmt --manifest-path "$manifest" --all --check
done

bash checks/macros.sh

cargo test --workspace --all-features --all-targets
cargo test -p aktor --features tokio
cargo test -p aktor --no-default-features --test slot

prints() {
    local printed
    printed=$(cargo run -p aktor --features tokio,transport --example "$1")
    if [[ $printed != $2 ]]; then
        printf '%s printed\n%s\ninstead of\n%s\n' "$1" "$printed" "$2" >&2
        exit 1
    fi
}

prints tiny 'notes: 1'
prints guide '*sqlite *'
prints presets 'Katten'
prints sqlite 'Bingo lives with BingoManden'
prints tokio_connection ''
prints lobby '*Everything was saved'

cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo clippy -p aktor --lib --no-default-features -- -D warnings
for features in local local,std embassy_cross_core std,embassy_cross_core std_thread bevy web_workers transport remote; do
    cargo clippy -p aktor --lib --no-default-features --features "$features" -- -D warnings
done

cargo clippy -p aktor-remote --no-default-features -- -D warnings
cargo clippy -p aktor --no-default-features --features tokio --all-targets -- -D warnings

RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
