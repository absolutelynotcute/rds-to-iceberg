#!/bin/sh
# Use a private temporary filesystem. Do not mount a real warehouse.
set -eu
docker run -i --rm --read-only --network none --cap-drop ALL \
  --security-opt no-new-privileges --tmpfs /data:rw,size=128m,uid=10001,gid=10001,mode=0700 \
  --entrypoint /bin/sh "${1:?supply an image built from Dockerfile}" -eu <<'INNER'
test "$(id -u)" = 10001
umask 077
identity=$(ice1 --warehouse /data/warehouse --key id --initialize)
writer() {
    ice1 --warehouse /data/warehouse --warehouse-id "$identity" --key id --verify-on-start
}
echo '{"op":"c","source":{"table":"orders"},"after":{"id":1,"amount":12}}' | writer
echo '{"op":"u","source":{"table":"orders"},"after":{"id":1,"amount":20}}' | writer
ice1 --warehouse /data/warehouse --warehouse-id "$identity" verify
echo 'PASS: non-root image, read-only root filesystem, restart, keyed update and verification'
INNER
