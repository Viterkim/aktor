#!/usr/bin/env bash
set -euo pipefail
worker_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

profile=${1:-debug}
# With unwind the worker still runs `end` after a panic
panic=${PANIC:-abort}
target_dir=${CARGO_TARGET_DIR:-"$worker_dir/../target"}
build_flags=()
case "$profile" in
    debug) ;;
    release) build_flags+=(--release) ;;
    *) printf 'Unknown worker build profile: %s\n' "$profile" >&2; exit 1 ;;
esac

build_module() {
    local feature=$1 output=$2
    local target="$target_dir/$feature"
    local std=()

    if [[ $panic == unwind && $feature == worker ]]; then
        target="$target_dir/worker-unwind"
        std=(-Zbuild-std=std,panic_unwind)
        export RUSTC_BOOTSTRAP=1 RUSTFLAGS='-C panic=unwind'
    fi

    cargo build "${std[@]}" --manifest-path "$worker_dir/Cargo.toml" -p aktor-worker-proof --target wasm32-unknown-unknown \
        --no-default-features --features "$feature" --target-dir "$target" "${build_flags[@]}"

    wasm-bindgen "$target/wasm32-unknown-unknown/$profile/aktor_worker_proof.wasm" \
        --target web --out-dir "$output"
}

build_module page "$worker_dir/web/pkg"
build_module worker "$worker_dir/web/pkg/worker"
