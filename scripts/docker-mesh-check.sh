#!/usr/bin/env bash
# Docker mesh acceptance: three containers, full route mesh, and BOTH protocol directions crossing
# nodes. This is the end-to-end proof that the bridge, the mesh and the container story compose —
# none of the individual suites (which are single-process, single-host) assert it.
#
#   docker build -t bellows:local . && bash scripts/docker-mesh-check.sh
set -u
cd "$(dirname "$0")/.." || exit 1
CLI="dotnet tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll"
HOSTTMP=/tmp/opencode/docker-mesh-cli
fail=0
ok() { echo "  ok   $*"; }
bad() { echo "  FAIL $*"; fail=1; }
export TMPDIR=$HOSTTMP; mkdir -p $HOSTTMP

echo "== bring up the mesh =="
docker compose up -d >/dev/null 2>&1 || { bad "compose up failed"; exit 1; }
for i in $(seq 40); do
  h=$(docker compose ps --format '{{.Health}}' 2>/dev/null | grep -c healthy)
  [[ $h == 3 ]] && break
  sleep 1
done
[[ $h == 3 ]] && ok "all three nodes report healthy (bell ping inside the container)" || bad "healthy count=$h"

echo "== every node answers INFO on its bridge port =="
# Probed from the HOST against the published port: the container ships dash, and /dev/tcp is a bashism,
# so an in-container "is it listening" probe fails for the wrong reason. What matters operationally is
# that the mapped port completes a NATS handshake.
for pair in n1:14224 n2:14324 n3:14424; do
  n=${pair%%:*}; p=${pair##*:}
  got=$(timeout 8 python3 -c "
import socket,sys,json
try:
    s=socket.create_connection(('127.0.0.1',$p),timeout=5); d=s.recv(4096); s.close()
    print(json.loads(d[5:].strip())['server_id'])
except Exception as e: print('ERR',e)
" 2>/dev/null)
  [[ $got == $n ]] && ok "$n bridge answers INFO (server_id=$got)" || bad "$n bridge port $p returned: $got"
done

echo "== direction 1: BWP publish on n1 -> NATS subscriber on n2 (crosses a route hop) =="
python3 - <<'PY'
import socket, subprocess, time, sys, os, json
n2 = socket.create_connection(("127.0.0.1", 14324), timeout=8); n2.settimeout(10)
json.loads(n2.recv(4096)[5:].strip())
n2.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.4)
n2.sendall(b"SUB mesh.docker 1\r\n"); time.sleep(0.8)
env = dict(os.environ, TMPDIR="/tmp/opencode/docker-mesh-cli")
subprocess.run(["dotnet", "tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll", "pub",
                "mesh.docker", "n1-to-n2", "--url", "127.0.0.1:14222"],
               env=env, capture_output=True, timeout=60)
buf = b""; t0 = time.time()
while time.time() - t0 < 10:
    try: d = n2.recv(4096)
    except socket.timeout: break
    if not d: break
    buf += d
    if b"MSG mesh.docker" in buf: break
print("n2 received:", buf.replace(b"\r\n", b" | ")[:80])
sys.exit(0 if b"n1-to-n2" in buf else 1)
PY
[ $? -eq 0 ] && ok "BWP -> mesh -> NATS delivered" || bad "BWP -> mesh -> NATS failed"

echo "== direction 2: NATS publish on n3 -> BWP subscriber on n1 =="
# Bounded: an unsubscribed `bell sub --count 1` waits forever by design, so an unbounded `wait` here
# would hang the whole check on the first real failure instead of reporting it.
timeout 45 $CLI sub mesh.reverse --url 127.0.0.1:14222 --count 1 > /tmp/opencode/rev.log 2>&1 &
subpid=$!
sleep 3
python3 - <<'PY'
import socket, time
n3 = socket.create_connection(("127.0.0.1", 14424), timeout=8); n3.settimeout(6)
n3.recv(4096)
n3.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.4)
body = b"n3-to-n1"
# Length computed, never counted by hand: a wrong #bytes is a framing error the server MUST reject,
# and two earlier failures in this file were exactly that — my arithmetic, not the broker's.
n3.sendall(("PUB mesh.reverse %d\r\n" % len(body)).encode() + body + b"\r\n"); time.sleep(0.5)
n3.close()
PY
for _ in $(seq 40); do grep -q "n3-to-n1" /tmp/opencode/rev.log && break; sleep 0.25; done
kill $subpid 2>/dev/null; wait $subpid 2>/dev/null
grep -q "n3-to-n1" /tmp/opencode/rev.log \
  && ok "NATS -> mesh -> BWP delivered ($(tr -d '\r\n' </tmp/opencode/rev.log | tail -c 22))" \
  || bad "NATS -> mesh -> BWP failed: [$(cat /tmp/opencode/rev.log)]"

echo "== NATS -> NATS across two containers =="
python3 - <<'PY'
import socket, time, sys
sub = socket.create_connection(("127.0.0.1", 14324), timeout=8); sub.settimeout(10)
sub.recv(4096); sub.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.3)
sub.sendall(b"SUB mesh.n2n 4\r\n"); time.sleep(0.8)
pub = socket.create_connection(("127.0.0.1", 14424), timeout=8); pub.settimeout(6)
pub.recv(4096); pub.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.3)
pbody = b"n3-to-n2"
pub.sendall(("PUB mesh.n2n %d\r\n" % len(pbody)).encode() + pbody + b"\r\n"); time.sleep(0.5)
buf = b""; t0 = time.time()
while time.time() - t0 < 8:
    try: d = sub.recv(4096)
    except socket.timeout: break
    if not d: break
    buf += d
    if b"MSG mesh.n2n" in buf: break
print("n2 got:", buf.replace(b"\r\n", b" | ")[:70])
sys.exit(0 if b"n3-to-n2" in buf else 1)
PY
[ $? -eq 0 ] && ok "NATS -> mesh -> NATS delivered" || bad "NATS -> mesh -> NATS failed"

echo "== rolling restart of n3 (highest id, owns no link) keeps the mesh serving =="
docker restart -t 8 bellows-mesh-n3-1 >/dev/null
sleep 6
python3 - <<'PY'
import socket, time, sys
n2 = socket.create_connection(("127.0.0.1", 14324), timeout=8); n2.settimeout(20)
n2.recv(4096); n2.sendall(b'CONNECT {"verbose":false}\r\n'); time.sleep(0.5)
n2.sendall(b"SUB mesh.after 5\r\n")
import subprocess, os
env = dict(os.environ, TMPDIR="/tmp/opencode/docker-mesh-cli")
ok = False
for _ in range(10):
    subprocess.run(["dotnet", "tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll", "pub",
                    "mesh.after", "after-restart", "--url", "127.0.0.1:14222"],
                   env=env, capture_output=True, timeout=60)
    buf = b""; t0 = time.time()
    while time.time() - t0 < 2:
        try: d = n2.recv(4096)
        except socket.timeout: break
        if not d: break
        buf += d
        if b"after-restart" in buf: ok = True; break
    if ok: break
print("post-restart delivery:", "ok" if ok else "missing")
sys.exit(0 if ok else 1)
PY
[ $? -eq 0 ] && ok "traffic flows again after n3 restarted (mesh healed on its own)" || bad "mesh did not heal after a node restart"

echo "== clean teardown =="
docker compose down -t 8 >/dev/null 2>&1 && ok "compose down clean" || bad "compose down failed"
echo "docker mesh check: fail=$fail"
exit $fail
