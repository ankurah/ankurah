#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
export SDK_GUESTS="$CARGO_TARGET_DIR/wasm32-unknown-unknown/release/examples"
cargo build --locked --release -p ankurah-extension-sdk --target wasm32-unknown-unknown --examples
cargo test --locked --release -p ankurah-extension-sdk --features runtime-tests --tests -- --include-ignored --nocapture --test-threads=1
