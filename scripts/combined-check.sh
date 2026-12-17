#!/usr/bin/env bash
# Compare the original Rust + Python publisher to this working tree without checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
baseline=$(mktemp -d)
trap 'rm -rf "$baseline"' EXIT
revision=109b985
# Use the same dependency build cache, but never replace the current executable.
git archive "$revision" Cargo.toml Cargo.lock src vendor cloud tests scripts/source_guard.py | tar -x -C "$baseline"
mv "$baseline/src/bin/ice1-v3.rs" "$baseline/src/bin/ice1-original.rs"
cp cloud/combined_check.py "$baseline/cloud/"
export CARGO_TARGET_DIR="$root/target"
cargo build --locked --offline --manifest-path "$baseline/Cargo.toml" --bin ice1-original
cargo build --locked --offline --bin ice1-v3
python="$root/cloud/.venv/bin/python"
ICE1_V3_BIN="$root/target/debug/ice1-original" "$python" "$baseline/cloud/combined_check.py" original "$@"
for mode in fixed adaptive; do
    ICE1_V3_BIN="$root/target/debug/ice1-v3" "$python" cloud/combined_check.py "$mode" "$@"
done
