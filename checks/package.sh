#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml)

# Same folders every time, so only our own crates have to compile again.
target_dir=${CARGO_TARGET_DIR:-"$PWD/target/packaged"}
# Outside the repo, or cargo finds our workspace. /tmp is RAM on some machines.
package_dir="${XDG_CACHE_HOME:-$HOME/.cache}/aktor-package"
trap 'rm -rf -- "$package_dir"' EXIT

cargo package --workspace --no-verify --all-features --target-dir "$target_dir" "$@"

rm -rf -- "$package_dir"
mkdir -p "$package_dir/.cargo"
for package in aktor-macros aktor-data aktor aktor-remote; do
    mkdir -p "$package_dir/$package"

    # Files in a .crate all have the same old date, without -m cargo wouldn't see that they changed.
    tar -xzmf "$target_dir/package/$package-$version.crate" \
        --strip-components=1 -C "$package_dir/$package"
done
test -f "$package_dir/aktor/src/dispatch/call.rs"
test -f "$package_dir/aktor-data/src/decode.rs"
test -f "$package_dir/aktor-macros/src/data/generate.rs"
tar --exclude=target --exclude=pkg -cf - integrations \
    | tar -xmf - -C "$package_dir"
cp rust-toolchain.toml "$package_dir/"
cat > "$package_dir/.cargo/config.toml" <<EOF
[patch.crates-io]
aktor-macros = { path = "$package_dir/aktor-macros" }
EOF

cd -- "$package_dir"
export CARGO_TARGET_DIR="$target_dir"

# The tests already ran, this is about files or features that only the published crates miss.
cargo check --manifest-path aktor-data/Cargo.toml --all-features --all-targets

cat >> .cargo/config.toml <<EOF
aktor-data = { path = "$package_dir/aktor-data" }
aktor = { path = "$package_dir/aktor" }
EOF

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
