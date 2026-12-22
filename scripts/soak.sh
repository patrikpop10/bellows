#!/usr/bin/env bash
# M6 gate: the 12-hour soak, repo-resident (v1 lived in /tmp and its evidence died in a reboot —
# never again). Exercises the published AOT binary end-to-end: embedded steady flow + churn
# subscriptions + /varz telemetry every 60 s + SIGTERM drain whose exit code IS the gate.
#
#   scripts/soak.sh [hours]        # detached; artifacts under soak-artifacts/ (gitignored)
#   tail -f soak-artifacts/soak-*.csv
#
# Machine-lock note: `bell serve --f` elsewhere will steal the lock; this script's self-heal
# re-takes it seconds later. Intentional coexistence: run other brokers in isolated TMPDIRs.
#
# Liveness is judged by PID + /proc state, never `pgrep -f`: this script's own command line
# contains the strings it would search for, so pattern probes match the wrapper and report a
# phantom-alive subscriber (the handover's §5 self-match incident, and one 12-h run's flow sub
# died at startup with nobody noticing — delivered=0 for 77 min of a run that looked healthy).
set -u
cd "$(dirname "$0")/.." || exit 1
HOURS="${1:-12}"
BIN=./tools/Bellows.Cli/bin/Release/net11.0/linux-x64/publish/Bellows.Cli
OUT=soak-artifacts
STAMP=$(date +%Y%m%d-%H%M)
CSV=$OUT/soak-$STAMP.csv
ERR=$OUT/soak-$STAMP.serve.log
META=$OUT/soak-$STAMP.meta
PORT=14240; OPS=14241

[ -x "$BIN" ] || { echo "missing AOT artifact: $BIN (dotnet publish tools/Bellows.Cli -c Release -r linux-x64 -p:Version=0.1.4)"; exit 1; }
mkdir -p "$OUT"
# SOAK_SECONDS overrides HOURS*3600 — the escape hatch that makes this harness testable in a minute
# instead of twelve hours (readiness gate, watchdog and drain-rc path all need to be exercised).
END=$(( $(date +%s) + ${SOAK_SECONDS:-$(( HOURS * 3600 ))} ))

setsid bash -c '
cd '"$PWD"'
BIN='"$BIN"'; CSV='"$CSV"'; ERR='"$ERR"'; META='"$META"'; PORT='"$PORT"'; OPS='"$OPS"'; END='"$END"'
SUBLOG=$ERR.sub.log

# R/S/D = running, sleeping, blocked in a syscall. Z (zombie, awaiting reap) and a missing /proc
# entry both mean dead — which is exactly what a naive `kill -0` would call alive.
alive() { local s; s=$(cut -d" " -f3 "/proc/$1/stat" 2>/dev/null); case $s in R|S|D) return 0;; *) return 1;; esac; }
varz() { curl -s --max-time 5 http://127.0.0.1:$OPS/varz; }
start_sub() { "$BIN" sub soak.flow --url 127.0.0.1:$PORT --count 100000000 >> "$SUBLOG" 2>&1 & echo $!; }

"$BIN" serve --port $PORT --ops-port $OPS --id soak > "$ERR" 2>&1 &
SPID=$!
echo "started pid=$SPID until=$(date -d @$END "+%F %H:%M") bin=$("$BIN" --version)" > "$META"

# Readiness BEFORE the flow subscriber: the previous run raced the listener and lost the sub, so no
# steady-flow traffic was ever recorded. /varz answering is the proof to publish against.
for _ in $(seq 60); do varz >/dev/null 2>&1 && break; sleep 0.5; done
sleep 1
SUBPID=$(start_sub | tail -1)
RESTARTS=0; SUBRESTARTS=0

echo "t_epoch,restarts,rss_bytes,pool_out,live_blocks,active,subs,publishes,delivered,slow,perr,auth_to,p50_us,p99_us,ops_reqs,sub_restarts" > "$CSV"
while (( $(date +%s) < END )); do
  for r in {1..60}; do
    timeout 3 "$BIN" pub soak.flow "p$(date +%s%N)" --url 127.0.0.1:$PORT >/dev/null 2>&1
    timeout 2 "$BIN" sub "soak.churn.$(( RANDOM % 64 ))" --url 127.0.0.1:$PORT --count 1 >/dev/null 2>&1 &
    sleep 0.4
  done
  sleep 3
  # Watchdog: a dead flow subscriber freezes `delivered`, and delivered==publishes IS the
  # conservation gate — a blind soak would then certify the wrong thing. Self-heal and count it.
  if ! alive "$SUBPID"; then
    SUBRESTARTS=$((SUBRESTARTS+1))
    echo "flow sub restart $SUBRESTARTS at $(date -Is) (pid $SUBPID dead)" >> "$META"
    SUBPID=$(start_sub | tail -1)
  fi
  V=$(varz)
  if [[ -z $V ]]; then
    if ! alive "$SPID"; then
      RESTARTS=$((RESTARTS+1))
      echo "$(date +%s),RESTART_$RESTARTS,,,,,,,,,,," >> "$CSV"
      echo "server restart $RESTARTS at $(date -Is) (see $ERR.$RESTARTS for prior log)" >> "$META"
      mv "$ERR" "$ERR.$RESTARTS" 2>/dev/null
      "$BIN" serve --port $PORT --ops-port $OPS --id soak > "$ERR" 2>&1 &
      SPID=$!
      for _ in $(seq 60); do varz >/dev/null 2>&1 && break; sleep 0.5; done
      SUBPID=$(start_sub | tail -1)
    fi
    continue
  fi
  g() { echo "$V" | grep -oE "\"$1\":[^,}]*" | head -1 | cut -d: -f2; }
  echo "$(date +%s),$RESTARTS,$(g rss_bytes),$(g pool_outstanding),$(g native_live_blocks),$(g active_connections),$(g subscriptions),$(g publishes),$(g delivered),$(g slow_consumer_closes),$(g protocol_error_closes),$(g auth_timeouts),$(echo "$V" | grep -oE "\"p50_us\":[^,}]*" | cut -d: -f2),$(echo "$V" | grep -oE "\"p99_us\":[^,}]*" | cut -d: -f2),$(g ops_requests),$SUBRESTARTS" >> "$CSV"
done

kill $SUBPID 2>/dev/null
kill -TERM $SPID
wait $SPID; DRAIN_RC=$?
{
  echo "drain exit code: $DRAIN_RC (gate: 0)"
  echo "total server restarts: $RESTARTS"
  echo "total flow-sub restarts: $SUBRESTARTS"
  echo "rows: $(wc -l < "$CSV")"
  echo "DONE $(date -Is)"
} >> "$META"
exit $DRAIN_RC
' >/dev/null 2>&1 &
echo "soak detached: pid $! — csv $CSV meta $META (completes in ${HOURS}h)"
