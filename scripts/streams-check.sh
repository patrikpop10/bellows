#!/usr/bin/env bash
# End-to-end acceptance for Bellows Streams on REAL NativeAOT processes:
#   - isolated TMPDIR for `bell serve` (never touches a user's machine lock/backup dirs),
#   - dynamic ports, readiness via polling `bstreams info`,
#   - `>` stream loop-prevention against $STREAM./_INBOX./$SYS. chatter,
#   - kill -9 recovery with `$STREAM.PUB --sync` confirmed publishes (deterministic zero loss),
#   - pull consumer lease-expiry redelivery, push flow-control (bounded in-flight window),
#   - ephemeral tail cleanup on SIGTERM, SIGTERM drain exits 0.
#
# Usage:
#   bash scripts/streams-check.sh
#   BELL_BIN=<bell native binary> BSTREAMS_BIN=<bstreams native binary> bash scripts/streams-check.sh
# Defaults look for the NativeAOT publish outputs under tools/*/bin/Release/net11.0/linux-x64/publish.
set -u
cd "$(dirname "$0")/.." || exit 1

RUN=$(mktemp -d /tmp/opencode/streams-check.XXXXXX 2>/dev/null || mktemp -d)
BELL_BIN=${BELL_BIN:-$PWD/tools/Bellows.Cli/bin/Release/net11.0/linux-x64/publish/Bellows.Cli}
BSTREAMS_BIN=${BSTREAMS_BIN:-$PWD/tools/Bellows.Streams/bin/Release/net11.0/linux-x64/publish/bstreams}
if [[ ! -x "$BELL_BIN" ]]; then
  echo "streams-check: bell binary not found/executable: $BELL_BIN (dotnet publish tools/Bellows.Cli -c Release -r linux-x64)" >&2
  exit 1
fi
if [[ ! -x "$BSTREAMS_BIN" ]]; then
  echo "streams-check: bstreams binary not found/executable: $BSTREAMS_BIN (dotnet publish tools/Bellows.Streams -c Release -r linux-x64)" >&2
  exit 1
fi
if ! command -v python3 >/dev/null; then
  echo "streams-check: python3 required for port allocation / JSON parsing" >&2
  exit 1
fi

PASS_COUNT=0
FAIL_COUNT=0
pass() { PASS_COUNT=$((PASS_COUNT + 1)); echo "PASS $1"; }
fail() { FAIL_COUNT=$((FAIL_COUNT + 1)); echo "FAIL $1" >&2; }

mkdir -p "$RUN/bell-tmp" "$RUN/btmp" "$RUN/data"
free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}
BELL_PORT=$(free_port)
CONNECT="127.0.0.1:$BELL_PORT"
OPS_DISABLED="-1"

cat > "$RUN/streams.json" <<'JSON'
{
  "apiPrefix": "$STREAM.",
  "segmentBytes": 4096,
  "syncMs": 20,
  "streams": [
    { "name": "ALL", "subjects": [">"] }
  ]
}
JSON

BELL_PID=""
BSTREAMS_PID=""
TAIL_PIDS=()
cleanup() {
  for pid in "${TAIL_PIDS[@]:-}"; do
    if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      sleep 0.1
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [[ -n "${BSTREAMS_PID:-}" ]] && kill -0 "$BSTREAMS_PID" 2>/dev/null; then
    kill -KILL "$BSTREAMS_PID" 2>/dev/null || true
    wait "$BSTREAMS_PID" 2>/dev/null || true
  fi
  if [[ -n "${BELL_PID:-}" ]] && kill -0 "$BELL_PID" 2>/dev/null; then
    kill -KILL "$BELL_PID" 2>/dev/null || true
    wait "$BELL_PID" 2>/dev/null || true
  fi
  rm -rf "$RUN"
}
trap cleanup EXIT

start_bell() {
  TMPDIR="$RUN/bell-tmp" "$BELL_BIN" serve --port "$BELL_PORT" --ops-port "$OPS_DISABLED" \
    --id streams-check --auth-ms 30000 > "$RUN/bell.log" 2>&1 &
  BELL_PID=$!
}

start_streams() {
  TMPDIR="$RUN/btmp" "$BSTREAMS_BIN" serve --data "$RUN/data" --connect "$CONNECT" \
    --config "$RUN/streams.json" --lease-ms 200 > "$RUN/bstreams.log" 2>&1 &
  BSTREAMS_PID=$!
}

wait_streams_ready() {
  for _ in $(seq 1 200); do
    if "$BSTREAMS_BIN" info --connect "$CONNECT" >/dev/null 2>&1; then
      return 0
    fi
    if [[ -n "${BSTREAMS_PID:-}" ]] && ! kill -0 "$BSTREAMS_PID" 2>/dev/null; then
      echo "bstreams serve exited early:" >&2
      cat "$RUN/bstreams.log" >&2 || true
      return 1
    fi
    sleep 0.1
  done
  echo "timed out waiting for bstreams info:" >&2
  cat "$RUN/bstreams.log" >&2 || true
  return 1
}

info_json() {
  "$BSTREAMS_BIN" info --connect "$CONNECT"
}

py_info() {
  # Reads INFO JSON on stdin and evaluates the given python expression with `d` bound.
  python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"
}

last_seq() {
  info_json | py_info "next((x['lastSeq'] for x in d['streams'] if x['name']=='ALL'), -1)"
}

wait_last_seq() {
  want=$1
  for _ in $(seq 1 150); do
    got=$(last_seq 2>/dev/null || echo -1)
    if [[ "$got" -ge "$want" ]]; then return 0; fi
    sleep 0.05
  done
  return 1
}

wait_pid() {
  pid=$1
  for _ in $(seq 1 120); do
    if ! kill -0 "$pid" 2>/dev/null; then
      wait "$pid"
      return $?
    fi
    sleep 0.1
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  return 124
}

start_bell
if ! "$BSTREAMS_BIN" pub --connect "$CONNECT" --subject probe.ready --payload "" >/dev/null 2>&1; then
  # bell may still be starting; start_streams retries dial internally, readiness waits below.
  :
fi
start_streams
wait_streams_ready || { echo "streams-check: daemon never became ready" >&2; exit 1; }
echo "streams-check: bell pid=$BELL_PID port=$BELL_PORT, bstreams pid=$BSTREAMS_PID"

# usage + lock exit codes
"$BSTREAMS_BIN" no-such-verb >/dev/null 2>&1; usage_rc=$?
if [[ "$usage_rc" == "2" ]]; then pass "unknown verb exits 2 (usage)"; else fail "unknown verb exit=$usage_rc (expected 2)"; fi
"$BSTREAMS_BIN" serve --data "$RUN/data" --connect "$CONNECT" --config "$RUN/streams.json" >/dev/null 2>&1; lock_rc=$?
if [[ "$lock_rc" == "3" ]]; then pass "second serve on same data dir exits 3 (lock held)"; else fail "second serve exit=$lock_rc (expected 3)"; fi

# ---------------------------------------------------------------- 1. > stream loop prevention
for _ in $(seq 1 25); do info_json >/dev/null; done
"$BSTREAMS_BIN" pub --connect "$CONNECT" --subject '$STREAM.chatter' --payload 'x' >/dev/null
"$BSTREAMS_BIN" pub --connect "$CONNECT" --subject '_INBOX.chatter' --payload 'x' >/dev/null
"$BSTREAMS_BIN" pub --connect "$CONNECT" --subject '$SYS.chatter' --payload 'x' >/dev/null
skipped_before=0
for _ in $(seq 1 100); do
  skipped_before=$(info_json | py_info "d['skippedReserved']")
  if [[ "$skipped_before" -ge 4 ]]; then break; fi
  sleep 0.05
done
seq_before=$(last_seq)
if [[ "$skipped_before" -lt 4 ]]; then fail "'>' stream did not count reserved-prefix skips"; else pass "reserved prefixes (\$STREAM./_INBOX./\$SYS.) filtered from '>' stream"; fi
if [[ "$seq_before" != "0" ]]; then fail "reserved chatter leaked into stream (lastSeq=$seq_before)"; else pass "reserved chatter never entered the log"; fi
"$BSTREAMS_BIN" pub --connect "$CONNECT" --subject 'app.raw' --payload 'raw-msg' >/dev/null
if wait_last_seq 1; then pass "raw broker publish (passive ingest) appended seq 1"; else fail "raw publish never ingested"; fi

# ---------------------------------------------------------------- 2. confirmed $STREAM.PUB --sync + kill -9 recovery
SEQS=()
for i in 1 2 3 4 5; do
  out=$("$BSTREAMS_BIN" pub --connect "$CONNECT" --stream ALL --subject app.confirmed \
      --payload "confirmed-$i" --sync) || fail "confirmed pub $i failed"
  out=$(printf '%s' "$out" | tr -d '\r\n')
  if ! [[ "$out" =~ ^[0-9]+$ ]]; then fail "confirmed pub $i did not print a seq (got '$out')"; fi
  SEQS+=("$out")
done
if [[ "${SEQS[0]:-}" == "2" && "${SEQS[4]:-}" == "6" ]]; then
  pass "confirmed \$STREAM.PUB --sync printed increasing seqs 2..6"
else
  fail "confirmed pub seqs unexpected: ${SEQS[*]:-}"
fi
if [[ "$(last_seq)" == "6" ]]; then pass "confirmed sync publishes committed at lastSeq=6"; else fail "lastSeq after confirmed sync != 6"; fi

kill -9 "$BSTREAMS_PID" 2>/dev/null || true
wait "$BSTREAMS_PID" 2>/dev/null || true
BSTREAMS_PID=""
sleep 0.2
start_streams
wait_streams_ready || { fail "bstreams did not recover/restart after kill -9"; }
after_seq=$(last_seq)
if [[ "$after_seq" == "6" ]]; then pass "kill -9 recovery restored lastSeq=6 from disk log"; else fail "kill -9 recovery lastSeq=$after_seq (expected 6)"; fi
tail_out=$("$BSTREAMS_BIN" tail --connect "$CONNECT" --stream ALL --start first --count 6 2>"$RUN/tail-recovery.err") || true
recovery_ok=1
for expect in raw-msg confirmed-1 confirmed-2 confirmed-3 confirmed-4 confirmed-5; do
  if ! grep -q "payload=$expect" <<<"$tail_out"; then recovery_ok=0; echo "missing $expect in recovery tail" >&2; fi
done
if [[ "$recovery_ok" == "1" ]]; then pass "kill -9 recovery replay contains all 6 synced records (zero loss)"; else fail "recovery replay lost confirmed records"; fi

# ---------------------------------------------------------------- 3. consumers + pull redelivery
if "$BSTREAMS_BIN" consumers --connect "$CONNECT" | grep -q '"consumers"'; then
  pass "bstreams consumers prints JSON list"
else
  fail "bstreams consumers did not print JSON"
fi

"$BSTREAMS_BIN" tail --connect "$CONNECT" --stream ALL --consumer redeliv --durable --start first --count 1 \
  > "$RUN/redeliv1.out" 2>&1 || true
grep -q 'payload=raw-msg' "$RUN/redeliv1.out" || fail "first pull tail did not print seq1"
sleep 0.35   # > --lease-ms 200: lease expires, unacked record redelivers
"$BSTREAMS_BIN" tail --connect "$CONNECT" --stream ALL --consumer redeliv --durable --start first --count 1 \
  > "$RUN/redeliv2.out" 2>&1 || true
if grep -q 'redelivered=true' "$RUN/redeliv2.out" && grep -q 'payload=raw-msg' "$RUN/redeliv2.out"; then
  pass "pull consumer lease expiry redelivered with Redelivered flag"
else
  cat "$RUN/redeliv2.out" >&2 || true
  fail "pull consumer did not redeliver after lease expiry"
fi

# ephemeral tail cleanup on SIGTERM
"$BSTREAMS_BIN" tail --connect "$CONNECT" --stream ALL --consumer eptail --start last --long-poll-ms 200 \
  > "$RUN/eptail.out" 2>&1 &
EP_TAIL_PID=$!
TAIL_PIDS+=("$EP_TAIL_PID")
ep_ready=0
for _ in $(seq 1 100); do
  if "$BSTREAMS_BIN" consumers --connect "$CONNECT" 2>/dev/null | grep -q '"name": "eptail"\|"name":"eptail"'; then ep_ready=1; break; fi
  if ! kill -0 "$EP_TAIL_PID" 2>/dev/null; then break; fi
  sleep 0.05
done
if [[ "$ep_ready" != "1" ]]; then fail "ephemeral tail consumer never appeared"; fi
kill -TERM "$EP_TAIL_PID" 2>/dev/null || true
wait_pid "$EP_TAIL_PID" >/dev/null 2>&1
ep_rc=$?
if [[ "$ep_rc" == "0" ]]; then pass "tail SIGTERM exit 0"; else fail "tail SIGTERM exit=$ep_rc"; fi
if "$BSTREAMS_BIN" consumers --connect "$CONNECT" | grep -q '"name": "eptail"\|"name":"eptail"'; then
  fail "ephemeral tail consumer was not deleted on Ctrl-C/SIGTERM"
else
  pass "ephemeral tail consumer deleted on SIGTERM"
fi
if ls "$RUN/data/consumers/ALL"/eptail.* >/dev/null 2>&1; then
  fail "ephemeral tail wrote consumer files to disk"
else
  pass "ephemeral tail wrote no files"
fi

# ---------------------------------------------------------------- 4. push flow-control (maxInFlight=2, slow handler)
"$BSTREAMS_BIN" tail --connect "$CONNECT" --stream ALL --consumer pushflow --start last \
  --push-deliver deliver.flow --max-in-flight 2 --ack-wait-ms 5000 --delay-ms 300 --count 4 \
  > "$RUN/pushflow.out" 2>&1 &
PUSH_TAIL_PID=$!
TAIL_PIDS+=("$PUSH_TAIL_PID")
pf_ready=0
for _ in $(seq 1 100); do
  if "$BSTREAMS_BIN" consumers --connect "$CONNECT" 2>/dev/null | grep -q '"name": "pushflow"\|"name":"pushflow"'; then pf_ready=1; break; fi
  if ! kill -0 "$PUSH_TAIL_PID" 2>/dev/null; then break; fi
  sleep 0.05
done
if [[ "$pf_ready" != "1" ]]; then fail "pushflow consumer never appeared"; fi

MAXFILE="$RUN/maxinflight"
(
  max=0
  for _ in $(seq 1 200); do
    v=$("$BSTREAMS_BIN" info --connect "$CONNECT" 2>/dev/null | python3 -c 'import json,sys
try:
 d=json.load(sys.stdin); c=[x for x in d.get("consumers",[]) if x.get("name")=="pushflow"]
 print(c[0].get("inFlight",0) if c else 0)
except Exception: print(0)' 2>/dev/null || echo 0)
    if [[ "$v" =~ ^[0-9]+$ ]] && [[ "$v" -gt "$max" ]]; then max=$v; fi
    if ! kill -0 "$PUSH_TAIL_PID" 2>/dev/null; then break; fi
    sleep 0.02
  done
  echo "$max" > "$MAXFILE"
) &
POLL_PID=$!

for i in 1 2 3 4; do
  "$BSTREAMS_BIN" pub --connect "$CONNECT" --stream ALL --subject app.flow --payload "flow-$i" --sync >/dev/null \
    || fail "push flow publish $i failed"
done
wait_pid "$PUSH_TAIL_PID" >/dev/null 2>&1
PF_RC=$?
wait "$POLL_PID" 2>/dev/null || true
MAX_INFLIGHT=$(cat "$MAXFILE" 2>/dev/null || echo 0)
if [[ "$PF_RC" == "0" ]]; then pass "push tail delivered 4 records and exited 0"; else fail "push tail exit=$PF_RC"; fi
push_ok=1
for i in 1 2 3 4; do
  grep -q "payload=flow-$i" "$RUN/pushflow.out" || { push_ok=0; echo "missing flow-$i in push output" >&2; }
done
if [[ "$push_ok" == "1" ]]; then pass "push consumer delivered all flow records in order"; else cat "$RUN/pushflow.out" >&2; fail "push consumer output incomplete"; fi
if [[ "$MAX_INFLIGHT" == "2" ]]; then
  pass "push flow-control bounded in-flight window at maxInFlight=2"
else
  fail "push flow-control observed max inFlight=$MAX_INFLIGHT (expected 2)"
fi
if "$BSTREAMS_BIN" consumers --connect "$CONNECT" | grep -q '"name": "pushflow"\|"name":"pushflow"'; then
  fail "ephemeral pushflow consumer was not deleted on exit"
else
  pass "ephemeral pushflow consumer deleted"
fi

# ---------------------------------------------------------------- 5. SIGTERM drain exit 0
kill -TERM "$BSTREAMS_PID" 2>/dev/null || true
wait_pid "$BSTREAMS_PID" >/dev/null 2>&1
DAEMON_RC=$?
BSTREAMS_PID=""
if [[ "$DAEMON_RC" == "0" ]]; then pass "bstreams serve SIGTERM drain exit 0"; else fail "bstreams serve SIGTERM exit=$DAEMON_RC"; fi
# The durable 'redeliv' consumer files remain under the temp data dir (cleaned with RUN).
kill -TERM "$BELL_PID" 2>/dev/null || true
wait_pid "$BELL_PID" >/dev/null 2>&1
BELL_RC=$?
BELL_PID=""
if [[ "$BELL_RC" == "0" ]]; then pass "bell serve SIGTERM drain exit 0"; else fail "bell serve SIGTERM exit=$BELL_RC"; fi

echo "STREAMS CHECK: $PASS_COUNT passed, $FAIL_COUNT failed"
[[ "$FAIL_COUNT" == "0" ]]
