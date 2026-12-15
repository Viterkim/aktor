#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)

# Same folders every time, so only our own crates have to compile again.
target_dir=${CARGO_TARGET_DIR:-"$PWD/target/packaged"}
package_dir="${TMPDIR:-/tmp}/aktor-package"
trap 'rm -rf -- "$package_dir"' EXIT

cargo package --workspace --no-verify --all-features --target-dir "$target_dir" "$@"

rm -rf -- "$package_dir"
mkdir -p "$package_dir/aktor" "$package_dir/aktor-macros" "$package_dir/aktor-remote" "$package_dir/.cargo"
for package in aktor aktor-macros aktor-remote; do
    # Files in a .crate all have the same old date, without -m cargo wouldn't see that they changed.
    tar -xzmf "$target_dir/package/$package-$version.crate" \
        --strip-components=1 -C "$package_dir/$package"
done
test -f "$package_dir/aktor/src/dispatch/call.rs"
test -f "$package_dir/aktor/src/data/decode.rs"
test -f "$package_dir/aktor-macros/src/data/generate.rs"
tar --exclude=target --exclude=pkg -cf - integrations \
    | tar -xmf - -C "$package_dir"
cp rust-toolchain.toml "$package_dir/"
cat > "$package_dir/.cargo/config.toml" <<EOF
[patch.crates-io]
aktor-macros = { path = "$package_dir/aktor-macros" }
aktor = { path = "$package_dir/aktor" }
EOF

cd -- "$package_dir"
export CARGO_TARGET_DIR="$target_dir"

# The tests already ran, this is about files or features that only the published crates miss.
cargo check --manifest-path aktor/Cargo.toml --features tokio --all-targets
cargo check --manifest-path aktor-remote/Cargo.toml --all-features --all-targets
cargo check --manifest-path aktor/Cargo.toml --no-default-features \
    --features macros,wasm_browser_workers --target wasm32-unknown-unknown
cargo check --manifest-path integrations/Cargo.toml --all-targets
cargo check --manifest-path integrations/Cargo.toml -p aktor-worker-proof \
    --target wasm32-unknown-unknown
for target in thumbv6m-none-eabi thumbv7em-none-eabihf; do
    cargo check --manifest-path integrations/Cargo.toml -p aktor-embassy-proof \
        --target "$target"
done
