#!/usr/bin/env bash
#!/usr/bin/env bash
# M9 mesh verification: three REAL `bell serve` processes forming a full route mesh, judged from /varz
# exactly as an operator would — not through test internals. Isolated TMPDIR per node because `bell
# serve` takes a machine-wide lock by design (OPS: one server per machine).
set -u
cd "$(dirname "$0")/.." || exit 1
DLL=tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll
RUN=/tmp/opencode/mesh; rm -rf "$RUN"; mkdir -p "$RUN"
TOK="mesh-$(date +%s)"
fail=0

# node: client port P, route port P+1, ops port P+100  (spaced by 10 so derived route ports cannot
# land on another node's client port — the --route-port default is port+1, worth remembering)
nodes=(n1:14500 n2:14510 n3:14520)

for spec in "${nodes[@]}"; do
  n=${spec%%:*}; p=${spec##*:}
  peers=""
  for other in "${nodes[@]}"; do
    op=${other##*:}; on=${other%%:*}
    [[ $on == "$n" ]] && continue
    peers="$peers${peers:+,}127.0.0.1:$((op + 1))"
  done
  mkdir -p "$RUN/$n"
  TMPDIR="$RUN/$n" dotnet "$DLL" serve --port "$p" --route-port "$((p + 1))" \
      --routes "$peers" --route-token "$TOK" --id "$n" --ops-port "$((p + 100))" \
      >"$RUN/$n.log" 2>&1 &
  echo "started $n client=$p route=$((p + 1)) ops=$((p + 100)) peers=$peers pid=$!"
done
sleep 2

up_of() { curl -s --max-time 2 "http://127.0.0.1:$((${1##*:} + 100))/varz" | grep -o '"routes_up":[0-9]*' | cut -d: -f2; }
for _ in $(seq 25); do
  a=$(up_of n1:14500); b=$(up_of n2:14510); c=$(up_of n3:14520)
  [[ "${a:-0}" == 2 && "${b:-0}" == 2 && "${c:-0}" == 2 ]] && break
  sleep 1
done
echo "routes_up: n1=${a:-?} n2=${b:-?} n3=${c:-?}  (gate: 2 per node = one link to each peer, no duplicates)"
[[ "${a:-0}" == 2 && "${b:-0}" == 2 && "${c:-0}" == 2 ]] || fail=1

echo "n1 route_table: $(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -oE '"route_table":\[[^]]*\]\]?' | head -c 400)"
echo "client lane on a mesh node:"
TMPDIR="$RUN/n1" dotnet "$DLL" ping --url 127.0.0.1:14500 || { echo "ping n1 failed"; fail=1; }
# P3 gate, from real processes: a subscriber on n2 must see publishes made to n1. The sub is started
# on n2's OWN client port (interest originates there), the publish goes to n1.
TMPDIR="$RUN/n1" dotnet "$DLL" sub mesh.hello --url 127.0.0.1:14510 --count 2 >"$RUN/sub-n2.log" 2>&1 &
subpid=$!
# Gate on n1 LEARNING the remote interest (its subscription count includes mesh rows), not on a sleep:
# publishing before that is a legal at-most-once drop and would make this a race test, not a flow test.
for _ in $(seq 40); do
  s0=$(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -o '"subscriptions":[0-9]*' | cut -d: -f2)
  [[ "${s0:-0}" -ge 1 ]] && break
  sleep 0.25
done
echo "n1 sees the remote interest (subscriptions=${s0:-?})"
TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.hello "cross-node-1" --url 127.0.0.1:14500 >/dev/null || fail=1
sleep 1
TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.hello "cross-node-2" --url 127.0.0.1:14500 >/dev/null || fail=1
for _ in $(seq 30); do grep -q "cross-node-2" "$RUN/sub-n2.log" && break; sleep 0.3; done
kill "$subpid" 2>/dev/null
echo "subscriber on n2 received:"; sed 's/^/  /' "$RUN/sub-n2.log"
n=$(grep -c "^\[mesh.hello\]" "$RUN/sub-n2.log")
if [[ $n == 2 ]]; then echo "cross-node delivery: 2/2 exactly ✓"; else echo "cross-node delivery BROKEN: got $n of 2"; fail=1; fi

echo "--- SIGKILL one node mid-traffic (P4 gate: survivor exact-once locally, link noticed, mesh heals) ---
# kill -9 cannot be simulated in-process, so this is the honest version of §7's "kill -9 one node
# mid-traffic": no CLOSE frame, no FIN — the peer simply vanishes with traffic in flight.
kpid=$(ss -ltnp "sport = :14510" 2>/dev/null | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)
[[ -n "${kpid:-}" ]] || { echo "no pid for n2"; fail=1; }
# A LOCAL subscriber on the survivor: whatever the mesh loses, local legs must still be exactly once.
# It exits BY ITSELF at --count (wrapped in `timeout` as a cap) — killing it mid-run races its stdout
# flush and manufactures a phantom loss, which is exactly what an earlier version of this check did.
TMPDIR="$RUN/n1" timeout 60 dotnet "$DLL" sub mesh.kill9 --url 127.0.0.1:14500 --count 200 >"$RUN/keep-n1.log" 2>&1 &
keep=$!
# Gate on the server SEEING the subscription, not on a sleep: n1 has no other subs at this point, so
# subscriptions>=1 means the SUB frame landed. Publishing before that is a legal at-most-once drop
# (§3 doctrine: "PUBs legally beat the tail start") — measuring it would blame the broker for the
# harness, which is precisely the 199/200 an earlier version reported.
for _ in $(seq 40); do
  s=$(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -o '"subscriptions":[0-9]*' | cut -d: -f2)
  [[ "${s:-0}" -ge 1 ]] && break
  sleep 0.25
done
echo "subscriber registered on n1 (subscriptions=${s:-?}) before publishing"
# Count publishes that ACTUALLY succeeded: each `bell pub` is a fresh process, and a connect failure is
# a publisher-side rc≠0, not a broker loss. Comparing received against "200 attempted" would blame the
# broker for the harness (the first run reported 199/200 for exactly this reason).
okfile="$RUN/pub-ok"; : >"$okfile"
( for i in $(seq 1 200); do
    if TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.kill9 "k" --url 127.0.0.1:14500 >/dev/null 2>&1; then echo x >>"$okfile"; fi
    sleep 0.02
  done ) &
publoop=$!
sleep 1
kill -9 "$kpid" 2>/dev/null
wait $publoop 2>/dev/null
# Broker-side truth at measure time: if the server counted the publish AND delivered it, a missing line
# in the client's file is a client/IO artifact, not a broker loss.
V=$(curl -s --max-time 2 http://127.0.0.1:14600/varz)
svr_pub=$(grep -oE '"publishes":[0-9]+' <<<"$V" | cut -d: -f2)
svr_del=$(grep -oE '"delivered":[0-9]+' <<<"$V" | cut -d: -f2)
svr_slow=$(grep -oE '"slow_consumer_closes":[0-9]+' <<<"$V" | cut -d: -f2)
wait "$keep" 2>/dev/null                       # natural exit == all 200 received and flushed
published=$(wc -l <"$okfile" | tr -d ' ')
surv=$(grep -c "^\[mesh.kill9\]" "$RUN/keep-n1.log")
echo "n1 /varz at measure time: publishes=$svr_pub delivered=$svr_del slow_closes=$svr_slow"
echo "survivor's local subscriber received: $surv of $published published (gate: equal — no loss, no dupes)"
[[ $surv == "$published" && $published -ge 150 ]] || fail=1
TMPDIR="$RUN/n1" dotnet "$DLL" ping --url 127.0.0.1:14500 >/dev/null || { echo "survivor stopped serving"; fail=1; }
up_after=$(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -o '"routes_up":[0-9]*' | cut -d: -f2)
echo "n1 routes_up after kill -9: ${up_after:-?} (gate: 1 — the dead link must be noticed, not held open)"
[[ "${up_after:-9}" == 1 ]] || fail=1

mkdir -p "$RUN/n2"
TMPDIR="$RUN/n2" dotnet "$DLL" serve --port 14510 --route-port 14511 \
    --routes "127.0.0.1:14501,127.0.0.1:14521" --route-token "$TOK" --id n2 --ops-port 14610 \
    >"$RUN/n2-restart.log" 2>&1 &
for _ in $(seq 30); do
  [[ "$(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -o '"routes_up":[0-9]*' | cut -d: -f2)" == 2 ]] && break
  sleep 1
done
healed=$(curl -s --max-time 2 http://127.0.0.1:14600/varz | grep -o '"routes_up":[0-9]*' | cut -d: -f2)
echo "mesh after restart: routes_up=${healed:-?} (gate: 2 again — healed)"
[[ "${healed:-0}" == 2 ]] || fail=1
TMPDIR="$RUN/n1" dotnet "$DLL" sub mesh.healed --url 127.0.0.1:14510 --count 1 >"$RUN/healed.log" 2>&1 &
hp=$!
sleep 2
TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.healed "after-heal" --url 127.0.0.1:14500 >/dev/null
for _ in $(seq 20); do grep -q after-heal "$RUN/healed.log" && break; sleep 0.25; done
echo "post-heal cross-node delivery: $(grep -c after-heal "$RUN/healed.log") (gate: 1)"
grep -q after-heal "$RUN/healed.log" || fail=1
kill "$hp" 2>/dev/null

for spec in "${nodes[@]}"; do
  n=${spec%%:*}; p=${spec##*:}
  pid=$(ss -ltnp "sport = :$p" 2>/dev/null | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)
  if [[ -n "${pid:-}" ]]; then
    kill -TERM "$pid" 2>/dev/null
    # These ARE our children (started with & above), so `wait` yields the real drain exit code —
    # "SIGTERM → rc 0" is the repo-wide shutdown gate (M5/OPS), not merely "the process disappeared".
    wait "$pid" 2>/dev/null; rc=$?
    echo "$n (pid $pid) drain rc=$rc"
    [[ $rc == 0 ]] || fail=1
  else
    echo "$n: no listener pid"; fail=1
  fi
done
sleep 1
echo "--- serve logs (last lines) ---"; for spec in "${nodes[@]}"; do echo " ${spec%%:*}: $(tail -1 "$RUN/${spec%%:*}.log")"; done
echo "mesh check: fail=$fail"
exit $fail
