#!/usr/bin/env bash
# Docker acceptance for the NATS bridge + BWP lane: run the image, drive it from OUTSIDE the container
# with both protocols, and require a clean SIGTERM exit. Kept separate from docker-compose so it can
# run in CI without compose support.
set -u
cd "$(dirname "$0")/.." || exit 1
IMG=${IMG:-bellows:probe}
CP=14800; CN=14802          # host-mapped client / nats ports
NAME=bellows-accept
fail=0

ok()  { echo "  ok   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

echo "== image facts =="
docker image inspect "$IMG" --format 'size={{.Size}} arch={{.Architecture}} os={{.Os}} user={{.Config.User}} entry={{.Config.Entrypoint}}' | sed 's/^/  /'
docker run --rm "$IMG" --version | sed 's/^/  version: /'

docker rm -f $NAME >/dev/null 2>&1
echo "== start single node (client 4222, nats 4224) =="
docker run -d --name $NAME -p $CP:4222 -p $CN:4224 \
    -e BELLOWS_ID=one-node "$IMG" serve --nats-port 4224 >/dev/null || { bad "docker run failed"; exit 1; }

for i in $(seq 30); do
  docker inspect --format '{{.State.Health.Status}}' $NAME 2>/dev/null | grep -q healthy && break
  sleep 1
done
health=$(docker inspect --format '{{.State.Health.Status}}' $NAME 2>/dev/null)
[ "$health" = healthy ] && ok "container health: healthy (image HEALTHCHECK runs bell ping)" || bad "health=$health"
running=$(docker inspect --format '{{.State.Running}}' $NAME)
[ "$running" = true ] && ok "still running after startup" || bad "not running"
user=$(docker exec $NAME id -un 2>/dev/null)
[ "$user" = bell ] && ok "runs as non-root user '$user'" || bad "container user is '$user' (expected bell)"

echo "== BWP lane from the host =="
TMPDIR=/tmp/opencode/hostcli dotnet tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll ping --url 127.0.0.1:$CP >/dev/null 2>&1 \
  && ok "bell ping across the container boundary" || bad "bell ping failed"

echo "== NATS lane from the host (python, raw sockets) =="
if ! timeout 90 python3 - "$CN" <<'PY'
import socket, sys, json, time
port = int(sys.argv[1])
s = socket.create_connection(("127.0.0.1", port), timeout=8)
info = s.recv(4096)
assert info.startswith(b"INFO {"), info[:40]
j = json.loads(info[5:].strip())
assert j["server_id"] == "one-node", j["server_id"]
assert j["headers"] is False
s.sendall(b'CONNECT {"verbose":true,"lang":"python"}\r\n')
buf = b""
deadline = time.time() + 8
while time.time() < deadline:
    buf += s.recv(4096)
    if b"+OK" in buf: break
assert b"+OK" in buf, buf[:40]
s.sendall(b"SUB docker.nats 1\r\n")
time.sleep(0.7)
# "container" is 9 bytes: declaring 8 makes the server see a payload-length mismatch and reject the
# stream (which is correct behavior, and the first run of this script blamed the broker for it).
s.sendall(b"PUB docker.nats 9\r\ncontainer\r\n")
buf = b""
deadline = time.time() + 8
while time.time() < deadline:
    buf += s.recv(4096)
    if b"MSG docker.nats 1 9" in buf and b"container" in buf: break
assert b"MSG docker.nats 1 9\r\ncontainer\r\n" in buf, buf[:80]
print("  ok   INFO/CONNECT/SUB/PUB/MSG round trip through the container")
PY
then bad "python nats check failed"; fi

echo "== BWP -> NATS interop (both through the container) =="
python3 - "$CN" "$CP" <<'PY'
import socket, subprocess, sys, time, os
nport, bport = int(sys.argv[1]), int(sys.argv[2])
s = socket.create_connection(("127.0.0.1", nport), timeout=8)
s.recv(4096)
s.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.3)
s.sendall(b"SUB across.proto 7\r\n"); time.sleep(0.6)
env = dict(os.environ, TMPDIR="/tmp/opencode/hostcli")
subprocess.run(["dotnet", "tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll", "pub",
                "across.proto", "from-bwp-into-nats", "--url", f"127.0.0.1:{bport}"],
               env=env, capture_output=True, cwd=".", timeout=60)
s.settimeout(8)
buf = b""
while True:
    d = s.recv(4096)
    if not d: break
    buf += d
    if b"MSG across.proto" in buf: break
assert b"from-bwp-into-nats" in buf, buf[:80]
print("  ok   BWP publish delivered to a NATS subscriber in the container")
PY
[ $? -eq 0 ] || bad "interop failed"

echo "== graceful stop (SIGTERM -> drain -> rc 0) =="
docker stop -t 8 $NAME >/dev/null
rc=$(docker inspect --format '{{.State.ExitCode}}' $NAME)
[ "$rc" = 0 ] && ok "container exited 0 on SIGTERM (drain path intact under PID 1)" || bad "exit code $rc"
docker rm $NAME >/dev/null 2>&1

echo "docker acceptance: fail=$fail"
exit $fail
