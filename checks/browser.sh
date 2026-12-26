#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

checks_target=${CARGO_TARGET_DIR:-"$PWD/extras/checks/target"}

# Without the atomics flags, that's how an editor looks at somebody's page.
for feature in transport bevy browser_local browser_threads web_workers web_worker_server; do
    cargo clippy -p aktor --no-default-features --features "macros,$feature" --target wasm32-unknown-unknown -- -D warnings
done

cargo clippy --manifest-path integrations/Cargo.toml -p renamed --target wasm32-unknown-unknown --no-default-features --features worker -- -D warnings

for feature in page worker; do
    cargo clippy --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
        --target wasm32-unknown-unknown --no-default-features --features "$feature" -- -D warnings
done

cargo build --quiet --locked --manifest-path extras/checks/Cargo.toml \
    --target-dir "$checks_target" --bin browser --bin threads

# The debug page may still be running when something else fails.
trap wait EXIT

pkg=integrations/worker/web/pkg
build_page() {
    bash integrations/worker/build.sh "$1"

    rg -aFq 'INSERT INTO preferences' "$pkg/worker/aktor_worker_proof_bg.wasm"
    if rg -aFq 'INSERT INTO preferences' "$pkg/aktor_worker_proof_bg.wasm"; then
        echo "The page linked the SQLite write body" >&2
        exit 1
    fi
    if rg -aFq 'body of a worker nobody serves' "$pkg/worker/aktor_worker_proof_bg.wasm"; then
        echo "The worker linked a body it doesn't serve" >&2
        exit 1
    fi
}

PANIC=unwind build_page debug

# The debug page runs from its own copy, so the release one can build next to it.
debug_root=${CARGO_TARGET_DIR:-"$PWD/integrations/target"}/debug-page
web="$debug_root/integrations/worker/web"
mkdir -p "$web"
cp -R integrations/worker/web/. "$web/"

"$checks_target/debug/browser" "$debug_root" &
debug_page=$!

build_page release
"$checks_target/debug/browser" "$PWD"
wait "$debug_page"

# The threads proof is empty natively, so it only meets clippy with the flags build.sh uses.
RUSTC_BOOTSTRAP=1 RUSTFLAGS="-C panic=unwind -Zllvm-target-feature=+atomics" \
    cargo clippy -Zbuild-std=std,panic_unwind --manifest-path integrations/Cargo.toml \
    -p aktor-thread-proof --target wasm32-unknown-unknown \
    --target-dir "${CARGO_TARGET_DIR:-integrations/target}/shared" -- -D warnings

for build in 'unwind debug' 'abort release'; do
    read -r panic profile <<< "$build"
    PANIC=$panic bash integrations/threads/build.sh "$profile"
    "$checks_target/debug/threads" "$PWD"
done
