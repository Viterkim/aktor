#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if [[ -n "$(git status --porcelain)" ]]; then
    printf 'Commit first man\n' >&2
    exit 1
fi

bash scripts/check.sh
bash scripts/check.sh browser
bash scripts/check.sh embassy
bash scripts/check.sh wasm

# !Checks can update lockfiles! DONT export an older committed version by accident.
if [[ -n "$(git status --porcelain)" ]]; then
    printf 'Checks changed files. Review and commit them first man\n' >&2
    exit 1
fi

# cargo publish builds here too when you run it in this shell.
export CARGO_TARGET_DIR="$PWD/target/packaged"

release_dir="${XDG_CACHE_HOME:-$HOME/.cache}/aktor-release"
rm -rf -- "$release_dir"
mkdir -p "$release_dir"
git archive HEAD | tar -xf - -C "$release_dir"
release_url="https://github.com/Viterkim/aktor/blob/$(git rev-parse HEAD)"

# A moved or renamed file would otherwise ship as a dead link on crates.io.
repo_url="https://github.com/Viterkim/aktor/blob/main/"
missing=0
while IFS= read -r doc; do
    while IFS= read -r target; do
        case "$target" in
            "$repo_url"*) path="$release_dir/${target#"$repo_url"}" ;;
            \#* | *:*) continue ;;
            *) path="$(dirname -- "$release_dir/$doc")/$target" ;;
        esac

        path=${path%%[?#]*}
        if [[ ! -e "$path" ]]; then
            printf '%s: missing link %s\n' "$doc" "$target" >&2
            missing=1
        fi
    done < <(grep -oE '\]\([^)]+\)' "$release_dir/$doc" | sed -E 's/^\]\((.*)\)$/\1/')
done < <(cd -- "$release_dir" && find . -name '*.md' -not -path '*/target/*' -not -path '*/node_modules/*')
[[ $missing == 0 ]]

# The sibling Er checkout is only there while developing the two together.
sed -i -E '/^er(-macros)? = \{ path = /d' \
    "$release_dir/Cargo.toml" "$release_dir/integrations/Cargo.toml"

# Only the published copy gets full links.
sed -i -E \
    -e "s@\]\((\./)?aktor/@](${release_url}/aktor/@g" \
    -e "s@\]\((\./)?aktor-data/@](${release_url}/aktor-data/@g" \
    -e "s@\]\((\./)?aktor-remote/@](${release_url}/aktor-remote/@g" \
    -e "s@\]\((\./)?integrations/@](${release_url}/integrations/@g" \
    -e "s@\]\((\./)?changelog\.md\)@](${release_url}/changelog.md)@g" \
    "$release_dir/README.md"
sed -i -E \
    -e "s@\]\((\./)?\.\./examples/@](${release_url}/aktor/examples/@g" \
    -e "s@\]\(https://github.com/Viterkim/aktor/blob/main/aktor/examples/@](${release_url}/aktor/examples/@g" \
    "$release_dir/aktor/docs/examples.md"
sed -i -E \
    -e "s@\]\((\./)?\.\./README\.md@](${release_url}/README.md@g" \
    -e "s@\]\((\./)?\.\./aktor/@](${release_url}/aktor/@g" \
    "$release_dir/aktor-macros/README.md"
sed -i -E "s@\]\((\./)?\.\./integrations/@](${release_url}/integrations/@g" \
    "$release_dir/aktor-remote/README.md"

cd -- "$release_dir"
bash checks/package.sh

printf '\nDry run bingo! You are in %s\n' "$release_dir"
printf 'Bash:\n'
printf 'cargo publish -p aktor-macros && cargo publish -p aktor-data && cargo publish -p aktor --features tokio && cargo publish -p aktor-remote\n'
printf 'Nushell:\n'
printf 'cargo publish -p aktor-macros; cargo publish -p aktor-data; cargo publish -p aktor --features tokio; cargo publish -p aktor-remote\n'
printf 'exit this shell when you are done.\n\n'
exec "${SHELL:-bash}" -i
