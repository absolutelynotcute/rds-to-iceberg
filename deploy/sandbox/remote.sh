#!/bin/bash
# Commands operate only on the disposable EC2 machine created for this run.
set -euo pipefail
umask 077
cd /run/ice
source ./settings
writer=ice1-cloud:local
common=(--network host --log-driver none --cap-drop ALL -e AWS_DEFAULT_REGION -e ICE1_WAREHOUSE)
driver() {
  docker run --rm "${common[@]}" -v /run/ice:/run/ice --entrypoint /opt/ice1/.venv/bin/python "$writer" /run/ice/exercise.py "$@"
}
admin() {
  docker run --rm "${common[@]}" --env-file writer "$writer" "$@"
}
start_writer() {
  docker run -d --name sink "${common[@]}" -v /run/ice:/run/ice --env-file writer --entrypoint /opt/ice1/.venv/bin/python "$writer" /run/ice/fault.py serve >/dev/null
  for n in {1..45}; do
    if docker exec sink test -f /tmp/ice1-ready; then return; fi
    sleep 1
  done
  exit 20
}
start_capture() {
  ICE1_CAPTURE_PROPERTIES=$(cat capture)
  export ICE1_CAPTURE_PROPERTIES
  docker run -d --name capture --network host --log-driver none --cap-drop ALL -e ICE1_CAPTURE_PROPERTIES ice1-capture:embedded >/dev/null
  unset ICE1_CAPTURE_PROPERTIES
}
stop_pair() {
  docker stop -t 25 capture sink >/dev/null
  docker rm capture sink >/dev/null
}
case "$1" in
  setup)
    driver "$@"
    docker run -d --name journal --log-driver none -p 127.0.0.1:55432:5432 --env-file journal -v "journal-$2:/var/lib/postgresql/data" postgres:17-bookworm >/dev/null
    for n in {1..45}; do docker exec journal pg_isready -h 127.0.0.1 -U ice >/dev/null && break; sleep 1; done
    admin initialize
    touch gate
    start_writer
    start_capture
    driver wait first
    driver during
    unlink gate
    driver wait 3
    ;;
  mixed)
    install -m 600 -o 65532 /dev/null armed
    driver mixed
    for n in {1..60}; do test -e interrupted && break; sleep 1; done
    test -e interrupted
    unlink interrupted
    test "$(docker wait sink)" = 71
    docker rm sink >/dev/null
    ;;
  recover)
    start_writer
    driver wait 4
    ;;
  offline)
    stop_pair
    docker kill journal >/dev/null
    driver offline
    docker start journal >/dev/null
    for n in {1..45}; do docker exec journal pg_isready -h 127.0.0.1 -U ice >/dev/null && break; sleep 1; done
    start_writer
    start_capture
    driver wait 5
    ;;
  ddl)
    stop_pair
    driver ddl
    admin add-column --add orders extra int
    start_writer
    start_capture
    driver after
    driver wait 6
    ;;
  backlog)
    driver edges
    docker kill capture >/dev/null
    docker rm capture >/dev/null
    driver disrupt
    start_capture
    driver backlog
    ;;
  finish)
    driver contend
    stop_pair
    docker stop journal >/dev/null
    docker rm journal >/dev/null
    echo '{"stopped":true}'
    ;;
  *) exit 64 ;;
esac
