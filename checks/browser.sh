#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

checks_target=${CARGO_TARGET_DIR:-"$PWD/extras/checks/target"}

cargo test --locked --manifest-path extras/checks/Cargo.toml --lib --test harness

cargo clippy -p aktor --no-default-features --features macros,transport --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --no-default-features --features macros,bevy --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --no-default-features --features macros,browser_local --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --no-default-features --features macros,browser_local,std_thread,bevy --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --no-default-features --features macros,wasm_browser_workers --target wasm32-unknown-unknown -- -D warnings
cargo clippy -p aktor --no-default-features --features macros,wasm_browser_worker_server --target wasm32-unknown-unknown -- -D warnings
cargo clippy --manifest-path integrations/Cargo.toml -p renamed --target wasm32-unknown-unknown --features worker -- -D warnings

for feature in page worker; do
    cargo clippy --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
        --target wasm32-unknown-unknown --no-default-features --features "$feature" -- -D warnings
done

cargo build --quiet --locked --manifest-path extras/checks/Cargo.toml \
    --target-dir "$checks_target" --bin browser --bin threads

role_output=$(mktemp)
# The debug page may still be running when something else fails.
trap 'wait; rm -f "$role_output"' EXIT

pkg=integrations/worker/web/pkg
build_page() {
    bash integrations/worker/build.sh "$1"

    rg -aFq 'INSERT INTO preferences' "$pkg/worker/aktor_worker_proof_bg.wasm"
    if rg -aFq 'INSERT INTO preferences' "$pkg/aktor_worker_proof_bg.wasm"; then
        echo "The page linked the SQLite write body" >&2
        exit 1
    fi
}

build_page debug

counter_dir=${CARGO_TARGET_DIR:-"$PWD/integrations/target"}/counter
RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }--cfg aktor_serve=\"Counter\"" \
    cargo build --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
    --target wasm32-unknown-unknown --no-default-features --features worker --target-dir "$counter_dir"

# The debug page runs from its own copy, so the release one can build next to it.
debug_root="$counter_dir/browser"
web="$debug_root/integrations/worker/web"
mkdir -p "$web"
cp -R integrations/worker/web/. "$web/"
wasm-bindgen "$counter_dir/wasm32-unknown-unknown/debug/aktor_worker_proof.wasm" \
    --target web --out-dir "$web/pkg/counter"

sed 's|\./pkg/worker/|./pkg/counter/|g' integrations/worker/web/setup_worker.js > "$web/setup_worker.js"

if rg -aFq 'INSERT INTO preferences' "$web/pkg/counter/aktor_worker_proof_bg.wasm"; then
    echo "The Counter worker linked the SQLite write body" >&2
    exit 1
fi

"$checks_target/debug/browser" "$debug_root" &
debug_page=$!

build_page release
"$checks_target/debug/browser" "$PWD"
wait "$debug_page"

if cargo check --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
    --target wasm32-unknown-unknown --features wrong-role > "$role_output" 2>&1; then
    cat "$role_output"
    exit 1
fi
rg -q 'Session.*Database|Database.*Session' "$role_output"

# The threads proof is empty natively, so it only meets clippy with the flags build.sh uses.
RUSTC_BOOTSTRAP=1 RUSTFLAGS='-C target-feature=+atomics,+bulk-memory,+mutable-globals' \
    cargo clippy -Zbuild-std=std,panic_abort --manifest-path integrations/Cargo.toml \
    -p aktor-thread-proof --target wasm32-unknown-unknown \
    --target-dir "${CARGO_TARGET_DIR:-integrations/target}/shared" -- -D warnings

for profile in debug release; do
    bash integrations/threads/build.sh "$profile"
    "$checks_target/debug/threads" "$PWD"
done

if bash integrations/threads/build.sh release --features non-send > "$role_output" 2>&1; then
    cat "$role_output"
    exit 1
fi
rg -Fq "An actor on another thread needs Send + 'static arguments and results." "$role_output"
