#!/usr/bin/env bash
# Third-party conformance check for the NATS bridge: drive a REAL nats.io client (natscli, built on
# nats.go) against Bellows and assert what people actually depend on.
#
#   bash scripts/natscli-check.sh [path-to-nats-binary]
#
# Why this exists alongside BridgeTests.cs: those tests speak the protocol with raw sockets, which
# proves our bytes are well-formed but not that a real client library is HAPPY with them. Reply muxing,
# inbox wildcards, queue groups and CONNECT field names are exactly where "technically valid" and
# "works with nats.go" part ways.
#
# If natscli is absent the script SKIPS with a reason (exit 0) rather than failing a build on a
# download — raw-socket coverage is already in CI.
set -u
cd "$(dirname "$0")/.." || exit 1
NATS="${1:-}"
CLI="dotnet tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll"
TMP=/tmp/opencode/natscli-check
CP=14970; OP=14971; NP=14972
rm -rf "$TMP"; mkdir -p "$TMP"; export TMPDIR="$TMP"
fail=0
ok()  { echo "  ok   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

if [ -z "$NATS" ]; then
  for c in nats /usr/local/bin/nats "$HOME/.local/bin/nats"; do
    command -v "$c" >/dev/null 2>&1 && { NATS="$c"; break; }
  done
fi
if [ -z "$NATS" ] || [ ! -x "$NATS" ]; then
  echo "natscli not found (get it from https://github.com/nats-io/natscli/releases, or pass a path)."
  echo "skipping — raw-socket conformance lives in tests/Bellows.Tests/Runtime/BridgeTests.cs"
  exit 0
fi
echo "using: $("$NATS" --version 2>&1 | head -1)"

# Server detached with setsid: a child of a tool shell dies with that shell, which once made every
# natscli call report "no servers available for connection".
setsid nohup $CLI serve --port $CP --ops-port $OP --nats-port $NP --id natscli-host >"$TMP/serve.log" 2>&1 </dev/null &
SRV=$!
for _ in $(seq 40); do ss -ltn "sport = :$NP" 2>/dev/null | grep -q LISTEN && break; sleep 0.5; done
ss -ltn "sport = :$NP" 2>/dev/null | grep -q LISTEN || { bad "bridge port never listened"; exit 1; }
head -1 "$TMP/serve.log" | sed 's/^/  /'

# Start a detached process and record its pid + log. Cleanup is BY RESOLVED PID: `pkill -f 'nats sub'`
# matches this script's own command line and has killed shells mid-run (DESIGN §24 environment rules).
PIDS=""
start() { local log=$1; shift; setsid nohup "$@" >"$log" 2>&1 </dev/null & PIDS="$PIDS $!"; }
stop_all() { for p in $PIDS; do kill -0 "$p" 2>/dev/null && kill -TERM "$p" 2>/dev/null; done; }
trap stop_all EXIT

echo "== 1. natscli subscriber receives BWP publishes (wildcard + interop, inbound) =="
start "$TMP/wild.log" "$NATS" sub "check.*" --server 127.0.0.1:$NP --count 2
sleep 3
$CLI pub check.a "hello-nats" --url 127.0.0.1:$CP >/dev/null 2>&1
$CLI pub check.b --url 127.0.0.1:$CP >/dev/null 2>&1
sleep 2
a=$(grep -c "hello-nats" "$TMP/wild.log")
[ "$a" = 1 ] && ok "wildcard subscription matched a BWP publish" || bad "subscriber saw: $(tr '\n' ' ' <"$TMP/wild.log")"

echo "== 2. natscli publish reaches a BWP subscriber (interop, outbound) =="
start "$TMP/bwp.log" $CLI sub natscli.out --url 127.0.0.1:$CP --count 1
sleep 2
"$NATS" pub natscli.out "from-natscli" --server 127.0.0.1:$NP >/dev/null 2>&1
sleep 2
grep -q "from-natscli" "$TMP/bwp.log" && ok "natscli publish delivered to a BWP subscriber" \
  || bad "BWP subscriber saw: $(tr '\n' ' ' <"$TMP/bwp.log")"

echo "== 3. a BWP request is answered by a natscli responder (reply-to through the bridge) =="
start "$TMP/reply1.log" "$NATS" reply natscli.echo 'NATS-ANSWERED' --server 127.0.0.1:$NP
sleep 3
out=$(timeout 30 $CLI req natscli.echo ping --url 127.0.0.1:$CP 2>&1 | tail -1)
grep -q "NATS-ANSWERED" <<<"$out" && ok "BWP request served by natscli ($out)" || bad "no reply: $out"

echo "== 4. natscli request/reply round trip (nats.go inbox muxing) =="
start "$TMP/reply2.log" "$NATS" reply natscli.rt 'ROUND-TRIP-OK' --server 127.0.0.1:$NP
sleep 3
got=$(timeout 25 "$NATS" request natscli.rt go --server 127.0.0.1:$NP 2>&1 | grep -c "ROUND-TRIP-OK")
[ "$got" = 1 ] && ok "natscli request/reply works end to end" || bad "request got no reply"

echo "== 5. queue group members split publishes exactly once each =="
start "$TMP/qa.log" "$NATS" sub check.q --queue workers --server 127.0.0.1:$NP --count 2
start "$TMP/qb.log" "$NATS" sub check.q --queue workers --server 127.0.0.1:$NP --count 2
sleep 3
for i in 1 2 3 4; do "$NATS" pub check.q "job-$i" --server 127.0.0.1:$NP >/dev/null 2>&1; done
sleep 3
ca=$(grep -c "job-" "$TMP/qa.log"); cb=$(grep -c "job-" "$TMP/qb.log")
total=$((ca + cb))
if [ "$total" = 4 ] && [ "$ca" -gt 0 ] && [ "$cb" -gt 0 ]; then
  ok "queue split across two natscli members: A=$ca B=$cb (4 published, no dupes)"
else
  bad "queue balance wrong: A=$ca B=$cb of 4"
fi

echo "== 6. /varz exposes the bridge =="
vz=$(curl -s --max-time 3 "http://127.0.0.1:$OP/varz")
grep -q "\"nats_port\":$NP" <<<"$vz" && ok "/varz nats_port=$NP" || bad "/varz missing nats_port"
grep -q '"nats_clients":' <<<"$vz" && ok "/varz reports nats_clients" || bad "/varz missing nats_clients"

echo "== 7. graceful drain with NATS clients attached =="
kill -TERM $SRV 2>/dev/null; wait $SRV 2>/dev/null; rc=$?
[ "$rc" = 0 ] && ok "server drained rc=0 with natscli clients connected" || bad "drain rc=$rc"

echo "natscli conformance: fail=$fail"
exit $fail
