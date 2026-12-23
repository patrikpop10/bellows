#!/usr/bin/env bash
# Docker acceptance for the native WebSocket lane (additive companion to docker-check.sh — leaves
# docker-check.sh untouched). Runs the container with --ws-port 4225 (ops endpoint NOT published —
# matches Dockerfile posture), drives WS + TCP clients from the HOST across mapped container ports,
# checks non-root + existing healthcheck, and requires exit code 0 on SIGTERM under PID 1.
# Env: IMG (default bellows:ws).
set -u
cd "$(dirname "$0")/.." || exit 1
IMG=${IMG:-bellows:ws}
NAME="bellows-ws-accept-$$"
CHOST_TCP=${WS_DOCKER_HOST_TCP:-14372}
CHOST_WS=${WS_DOCKER_HOST_WS:-14375}

cleanup() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }
trap cleanup EXIT

fail() { echo "docker-ws-check FAIL: $*" >&2; docker logs "$NAME" 2>&1 | tail -n 40; exit 1; }

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" -p "$CHOST_TCP:4222" -p "$CHOST_WS:4225" \
  "$IMG" serve --port 4222 --ws-port 4225 >/dev/null || fail "docker run failed"

healthy=0
st=""
for _ in $(seq 1 40); do
  st=$(docker inspect --format '{{.State.Health.Status}}' "$NAME" 2>/dev/null || true)
  [[ "$st" == "healthy" ]] && { healthy=1; break; }
  sleep 0.5
done
[[ "$healthy" == 1 ]] || fail "container never became healthy (got '${st:-none}')"
echo "  PASS container healthy (image HEALTHCHECK unchanged: bell ping on TCP 4222)"

user=$(docker exec "$NAME" id -un)
[[ "$user" == "bell" ]] || fail "container user is '$user' (expected bell)"
echo "  PASS runs as non-root user '$user'"

BELL_WS_PORT="$CHOST_WS" BELL_TCP_PORT="$CHOST_TCP" \
  node scripts/ws-check.mjs || fail "ws-check.mjs across container boundary failed"

docker stop -t 10 "$NAME" >/dev/null || fail "docker stop failed"
rc=$(docker inspect --format '{{.State.ExitCode}}' "$NAME")
[[ "$rc" == "0" ]] || fail "container exit code $rc on SIGTERM (expected 0 graceful drain)"
echo "  PASS SIGTERM -> drain -> container exit 0 under PID 1 with WS lane enabled"
echo "docker-ws-check: PASS"
exit 0
