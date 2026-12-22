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
END=$(( $(date +%s) + HOURS * 3600 ))

setsid bash -c '
cd '"$PWD"'
BIN='"$BIN"'; CSV='"$CSV"'; ERR='"$ERR"'; META='"$META"'; PORT='"$PORT"'; OPS='"$OPS"'; END='"$END"'

"$BIN" serve --port $PORT --ops-port $OPS --id soak > "$ERR" 2>&1 &
SPID=$!
echo "started pid=$SPID until=$(date -d @$END "+%F %H:%M") bin=$("$BIN" --version)" > "$META"

"$BIN" sub soak.flow --url 127.0.0.1:$PORT --count 100000000 >/dev/null 2>&1 &
SUBPID=$!
RESTARTS=0

echo "t_epoch,restarts,rss_bytes,pool_out,live_blocks,active,subs,publishes,delivered,slow,perr,auth_to,p50_us,p99_us,ops_reqs" > "$CSV"
while (( $(date +%s) < END )); do
  for r in {1..60}; do
    timeout 3 "$BIN" pub soak.flow "p$(date +%s%N)" --url 127.0.0.1:$PORT >/dev/null 2>&1
    timeout 2 "$BIN" sub "soak.churn.$(( RANDOM % 64 ))" --url 127.0.0.1:$PORT --count 1 >/dev/null 2>&1 &
    sleep 0.4
  done
  sleep 3
  V=$(curl -s --max-time 5 http://127.0.0.1:$OPS/varz)
  if [[ -z $V ]]; then
    if ! pgrep -f "serve --port ${PORT}$" >/dev/null; then
      RESTARTS=$((RESTARTS+1))
      echo "$(date +%s),RESTART_$RESTARTS,,,,,,,," >> "$CSV"
      echo "restart $RESTARTS at $(date -Is) (see $ERR.$RESTARTS for prior log)" >> "$META"
      mv "$ERR" "$ERR.$RESTARTS" 2>/dev/null
      "$BIN" serve --port $PORT --ops-port $OPS --id soak > "$ERR" 2>&1 &
      SPID=$!
      "$BIN" sub soak.flow --url 127.0.0.1:$PORT --count 100000000 >/dev/null 2>&1 &
      SUBPID=$!
      sleep 2
    fi
    continue
  fi
  g() { echo "$V" | grep -oE "\"$1\":[^,}]*" | head -1 | cut -d: -f2; }
  echo "$(date +%s),$RESTARTS,$(g rss_bytes),$(g pool_outstanding),$(g native_live_blocks),$(g active_connections),$(g subscriptions),$(g publishes),$(g delivered),$(g slow_consumer_closes),$(g protocol_error_closes),$(g auth_timeouts),$(echo "$V" | grep -oE "\"p50_us\":[^,}]*" | cut -d: -f2),$(echo "$V" | grep -oE "\"p99_us\":[^,}]*" | cut -d: -f2),$(g ops_requests)" >> "$CSV"
done

kill $SUBPID 2>/dev/null
kill -TERM $SPID
wait $SPID; DRAIN_RC=$?
{
  echo "drain exit code: $DRAIN_RC (gate: 0)"
  echo "total restarts: $RESTARTS"
  echo "rows: $(wc -l < "$CSV")"
  echo "DONE $(date -Is)"
} >> "$META"
exit $DRAIN_RC
' >/dev/null 2>&1 &
echo "soak detached: pid $! — csv $CSV meta $META (completes in ${HOURS}h)"
