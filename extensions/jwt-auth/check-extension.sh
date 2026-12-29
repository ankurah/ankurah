#!/usr/bin/env bash
# Build the real cdylib and run the original integration suites through both providers.
set -euo pipefail
cd "$(dirname "$0")/../.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
pkg=ankurah-jwt-auth
cargo rustc --locked -p "$pkg" --lib --release --features extension-guest \
    --target wasm32-unknown-unknown --crate-type cdylib
export JWT_EXTENSION_WASM="$CARGO_TARGET_DIR/wasm32-unknown-unknown/release/ankurah_jwt_auth.wasm"
test -s "$JWT_EXTENSION_WASM"
if [[ "${1:-}" == demo ]]; then
    exec cargo run --locked -p "$pkg" --features extension-wasmtime --example portable_jwt
fi
cargo test --locked -p "$pkg" --features extension,test-helpers --lib
for mode in extension extension-wasmtime; do
    printf '\nRunning JWT conformance with %s\n' "$mode"
    cargo test --locked -p "$pkg" --features "$mode,extension-conformance" --test extension_conformance -- "$@" --test-threads=4
done
