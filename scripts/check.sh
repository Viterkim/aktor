#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

case "${1:-}" in
    browser|embassy|wasm) exec bash "checks/$1.sh" ;;
esac

bash checks/core.sh
bash checks/integrations.sh
bash checks/msrv.sh

cargo run -p aktor --features tokio --example tokio_connection
cargo run -p aktor --features tokio --example sqlite
cargo run -p aktor --features tokio --example guide
