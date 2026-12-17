#!/bin/sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
exec uv run --project "$root/cloud" --frozen python "$root/deploy/sandbox/run.py" "$@"
