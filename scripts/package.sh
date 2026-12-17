#!/bin/sh
# Use a new destination so previous releases are never overwritten.
set -eu
dest=${1:?supply an unused output directory}
mkdir "$dest"
cargo build --locked --release
install -m 0755 "${CARGO_TARGET_DIR:-target}/release/ice1" "$dest/ice1"
cargo tree --locked --edges normal,build --prefix none --no-dedupe --depth 1 > "$dest/direct.txt"
cargo tree --locked --edges normal,build --prefix none --format '{p} {l}' > "$dest/dependencies.txt"
cp Cargo.lock "$dest/"
cp vendor/iceberg-catalog-sql/LICENSE "$dest/LICENSE-iceberg-catalog-sql"
cp vendor/iceberg-catalog-sql/NOTICE "$dest/NOTICE-iceberg-catalog-sql"
(
    cd "$dest"
    ./ice1 --validate-config
    sha256sum ice1 Cargo.lock direct.txt dependencies.txt LICENSE-* NOTICE-* >SHA256SUMS
    sha256sum --check SHA256SUMS
)
