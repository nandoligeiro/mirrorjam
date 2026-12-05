#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/check-increment.sh
command -v cargo >/dev/null || { echo 'Pinned Rust toolchain required.' >&2; exit 1; }
test -f Cargo.lock
cargo fmt --all -- --check
cargo metadata --locked --format-version 1 >/dev/null
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
