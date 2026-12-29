#!/usr/bin/env bash
# Run from any directory. The workspace selects nightly and getrandom's wasm32 backend.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
pkg=ankurah-extensions
cargo test --locked -p "$pkg" --no-default-features --test descriptions
cargo build --locked -p "$pkg" --release --features stream --target wasm32-unknown-unknown --example uppercase
export EXTENSION_GUEST="$CARGO_TARGET_DIR/wasm32-unknown-unknown/release/examples/uppercase.wasm"
cargo test --locked -p "$pkg" --release --all-features --tests -- --include-ignored --nocapture
