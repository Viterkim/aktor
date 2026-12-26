#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if [[ $# != 1 || ! $1 =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
    printf 'Usage: %s 0.0.1\n' "$0" >&2
    exit 1
fi

version=$1
sed -i -E \
    -e "s/^version = \"[^\"]+\"$/version = \"$version\"/" \
    -e "s/^((aktor-alarm|aktor-macros) = \{ version = \"=)[^\"]+/\1$version/" \
    Cargo.toml
sed -i -E "s/^(aktor = \{ version = \"=)[^\"]+/\1$version/" aktor-remote/Cargo.toml

shopt -s globstar nullglob
for doc in README.md aktor-macros/README.md aktor-remote/README.md aktor/docs/**/*.md; do
    sed -i -E "s/^((aktor|aktor-macros|aktor-remote) = (\{ version = )?\")[^\"]+/\1$version/" "$doc"
done

for manifest in Cargo.toml integrations/Cargo.toml extras/Cargo.toml; do
    cargo update --offline --manifest-path "$manifest" -p aktor -p aktor-alarm -p aktor-macros -p aktor-remote
done
cargo update --offline --manifest-path extras/workers/Cargo.toml -p aktor -p aktor-alarm -p aktor-macros

printf 'aktor + aktor-alarm + aktor-macros + aktor-remote are now %s\n' "$version"
