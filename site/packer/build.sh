#!/bin/bash
# Builds the packer for the browser: build.sh OUT.wasm. Needs the Rust target wasm32-unknown-unknown and a clang that knows
# it, for instance the one of https://github.com/WebAssembly/wasi-sdk (CLANG=/path/to/wasi-sdk/bin).
set -e
OUT=$(realpath "$1"); cd "$(dirname "$0")"
CLANG=${CLANG:-$(dirname "$(command -v clang)")}
export CC_wasm32_unknown_unknown=$CLANG/clang AR_wasm32_unknown_unknown=$CLANG/llvm-ar
# The library brings the few headers it needs. Those of a system would be the wrong ones.
export CFLAGS_wasm32_unknown_unknown="--sysroot=/nowhere -ffreestanding"
cargo build --release --target wasm32-unknown-unknown
cp "${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/densor_packer.wasm" "$OUT"
