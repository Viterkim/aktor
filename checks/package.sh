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
for package in aktor-alarm aktor-macros aktor aktor-remote; do
    mkdir -p "$package_dir/$package"

    # Files in a .crate all have the same old date, without -m cargo wouldn't see that they changed.
    tar -xzmf "$target_dir/package/$package-$version.crate" \
        --strip-components=1 -C "$package_dir/$package"
done
cp rust-toolchain.toml "$package_dir/"
cat > "$package_dir/.cargo/config.toml" <<EOF
[patch.crates-io]
aktor-alarm = { path = "$package_dir/aktor-alarm" }
aktor-macros = { path = "$package_dir/aktor-macros" }
aktor = { path = "$package_dir/aktor" }
EOF

cd -- "$package_dir"
export CARGO_TARGET_DIR="$target_dir"

cargo check --manifest-path aktor/Cargo.toml --features tokio,arrayvec,uuid,jiff,zeroize --all-targets
cargo check --manifest-path aktor-remote/Cargo.toml --all-features --all-targets
cargo check --manifest-path aktor/Cargo.toml --no-default-features \
    --features macros,web_workers --target wasm32-unknown-unknown
