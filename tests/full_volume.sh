#!/bin/sh
# Linux. Exhaust only a private 16 MiB tmpfs, never the host warehouse.
set -eu
docker run -i --rm --network none --read-only --user "$(id -u):$(id -g)" \
    --tmpfs /scratch:rw,size=16m,mode=1777 --cap-drop=ALL \
    -v "$PWD/target/debug/ice1:/ice1:ro" --entrypoint sh \
    postgres@sha256:639ab7ceb90e13123085b741fb31ef493fba25463002f6da665352e7b534b652 -eu <<'INNER'
cd /scratch
ice() { /ice1 --warehouse /scratch/w "$@"; }
ice --initialize
echo '{"op":"c","source":{"table":"orders"},"after":{"id":1}}' | ice --min-free-bytes 1
prior=$(ice verify)
pointer=$(ice tables)
free=$(df -B4096 --output=avail . | tail -1)
dd if=/dev/zero of=padding bs=4096 count=$((free - 1)) status=none
next='{"op":"c","source":{"table":"orders"},"after":{"id":2,"extra":42}}'
if error=$(echo "$next" | ice --min-free-bytes 1 2>&1); then
    echo "unexpected successful publication" >&2
    exit 1
fi
echo "$error"
echo "$error" | grep -qi 'no space left'
truncate -s 0 padding
test "$(ice verify)" = "$prior"
test "$(ice tables)" = "$pointer"
echo "$next" | ice --min-free-bytes 1
ice verify
test "$(ice tables)" != "$pointer"
echo 'PASS: ENOSPC preserved prior publication and allowed retry'
INNER
