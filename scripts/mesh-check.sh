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
sleep 1
TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.hello "cross-node-1" --url 127.0.0.1:14500 >/dev/null || fail=1
sleep 1
TMPDIR="$RUN/n1" dotnet "$DLL" pub mesh.hello "cross-node-2" --url 127.0.0.1:14500 >/dev/null || fail=1
for _ in $(seq 30); do grep -q "cross-node-2" "$RUN/sub-n2.log" && break; sleep 0.3; done
kill "$subpid" 2>/dev/null
echo "subscriber on n2 received:"; sed 's/^/  /' "$RUN/sub-n2.log"
n=$(grep -c "^\[mesh.hello\]" "$RUN/sub-n2.log")
if [[ $n == 2 ]]; then echo "cross-node delivery: 2/2 exactly ✓"; else echo "cross-node delivery BROKEN: got $n of 2"; fail=1; fi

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
