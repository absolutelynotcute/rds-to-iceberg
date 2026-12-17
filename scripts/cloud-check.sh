#!/bin/sh
set -eu
cd "$(dirname "$0")/../cloud"
archive=${1:-"${XDG_CACHE_HOME:-$HOME/.cache}/ice1/debezium-3.2.4.Final.tar.gz"}
if [ ! -f "$archive" ]; then
    mkdir -p "$(dirname "$archive")"
    tmp=$(mktemp "$archive.XXXXXX")
    trap 'rm -f "$tmp"' EXIT
    curl -fsSL --retry 3 https://repo.maven.apache.org/maven2/io/debezium/debezium-server-dist/3.2.4.Final/debezium-server-dist-3.2.4.Final.tar.gz -o "$tmp"
    echo "259c7e574ababfa2a868072c2e5647b8dec09fd7531f9902a60bb9bb1dfde370  $tmp" | sha256sum -c -
    mv "$tmp" "$archive"
fi
unset PYTHONOPTIMIZE
(cd .. && cargo build --locked --bin ice1-v3)
uv run --frozen python -c 'import duckdb; duckdb.execute("INSTALL avro; INSTALL httpfs; INSTALL iceberg")'
uv run --frozen python check.py
uv run --frozen python service_check.py
uv run --frozen python batch_check.py
uv run --frozen python backlog_check.py
uv run --frozen python types_check.py
uv run --frozen python lineage_check.py
uv run --frozen python cache_check.py
uv run --frozen python store_check.py
uv run --frozen python reclaim_check.py
uv run --frozen python range_check.py
uv run --frozen python live_check.py "$archive"
