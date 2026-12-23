#!/usr/bin/env bash
# Acceptance for the native WebSocket lane on a REAL bell serve process:
#   - starts bell on isolated ports with an isolated TMPDIR (never touches a user bell's serve lock),
#   - checks startup banner and /varz ws_port/ws_clients exposure,
#   - runs scripts/ws-check.mjs from the host against both WS and TCP lanes,
#   - verifies SIGTERM -> graceful drain -> exit code 0.
#
# Usage: bash scripts/ws-check.sh
#   BELL_BIN=/path/to/Bellows.Cli   # optional: use NativeAOT binary directly instead of JIT dotnet dll
set -u
cd "$(dirname "$0")/.." || exit 1

RUN=$(mktemp -d /tmp/opencode/ws-check.XXXXXX 2>/dev/null || mktemp -d)
TCP_PORT=${WS_CHECK_TCP_PORT:-14272}
WS_PORT=${WS_CHECK_WS_PORT:-14275}
OPS_PORT=${WS_CHECK_OPS_PORT:-14278}
TOK="ws-tok-$(date +%s)"
LOG="$RUN/bell.log"
mkdir -p "$RUN/tmp"

PID=""
cleanup() {
  if [[ -n "${PID:-}" ]] && kill -0 "$PID" 2>/dev/null; then
    kill -TERM "$PID" 2>/dev/null
    sleep 1
    kill -KILL "$PID" 2>/dev/null
    wait "$PID" 2>/dev/null
  fi
  rm -rf "$RUN"
}
trap cleanup EXIT

start_bell() {
  if [[ -n "${BELL_BIN:-}" ]]; then
    TMPDIR="$RUN/tmp" "$BELL_BIN" serve --port "$TCP_PORT" --ws-port "$WS_PORT" --ops-port "$OPS_PORT" --token "$TOK" >"$LOG" 2>&1 &
  else
    DLL=tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll
    TMPDIR="$RUN/tmp" dotnet "$DLL" serve --port "$TCP_PORT" --ws-port "$WS_PORT" --ops-port "$OPS_PORT" --token "$TOK" >"$LOG" 2>&1 &
  fi
  PID=$!
}

start_bell

ready=0
for _ in $(seq 1 100); do
  if curl -fsS --max-time 1 "http://127.0.0.1:$OPS_PORT/varz" >/dev/null 2>&1; then ready=1; break; fi
  if ! kill -0 "$PID" 2>/dev/null; then break; fi
  sleep 0.1
done
if [[ "$ready" != 1 ]]; then
  echo "bell failed to become ready:"
  cat "$LOG"
  exit 1
fi

echo "banner: $(head -n 1 "$LOG")"
grep -q "ws :$WS_PORT" "$LOG" || { echo "FAIL: startup banner missing ws :$WS_PORT"; cat "$LOG"; exit 1; }
grep -q "\"ws_port\":$WS_PORT" <(curl -fsS "http://127.0.0.1:$OPS_PORT/varz") || { echo "FAIL: /varz ws_port missing/wrong"; exit 1; }

base_subs=$(curl -fsS "http://127.0.0.1:$OPS_PORT/varz" | grep -o '"subscriptions":[0-9]*' | cut -d: -f2)
base_perr=$(curl -fsS "http://127.0.0.1:$OPS_PORT/varz" | grep -o '"protocol_error_closes":[0-9]*' | cut -d: -f2)

BELL_WS_PORT=$WS_PORT BELL_TCP_PORT=$TCP_PORT BELL_OPS_PORT=$OPS_PORT BELL_TOKEN=$TOK \
  node scripts/ws-check.mjs || { cat "$LOG"; exit 1; }

# Allow server to finish tearing down sessions after client close, then assert /varz health invariants.
for _ in $(seq 1 50); do
  V=$(curl -fsS "http://127.0.0.1:$OPS_PORT/varz")
  ws_c=$(echo "$V" | grep -o '"ws_clients":[0-9]*' | cut -d: -f2)
  subs_c=$(echo "$V" | grep -o '"subscriptions":[0-9]*' | cut -d: -f2)
  [[ "$ws_c" == 0 && "$subs_c" == "$base_subs" ]] && break
  sleep 0.1
done
[[ "$ws_c" == 0 ]] || { echo "FAIL: /varz ws_clients=$ws_c after clean close"; exit 1; }
[[ "$subs_c" == "$base_subs" ]] || { echo "FAIL: subscriptions=$subs_c != baseline $base_subs"; exit 1; }
end_perr=$(echo "$V" | grep -o '"protocol_error_closes":[0-9]*' | cut -d: -f2)
[[ "$end_perr" == "$base_perr" ]] || { echo "FAIL: protocol_error_closes moved $base_perr -> $end_perr"; exit 1; }
pool_out=$(echo "$V" | grep -o '"pool_outstanding":[0-9]*' | cut -d: -f2)
[[ "$pool_out" == 0 ]] || { echo "FAIL: pool_outstanding=$pool_out != 0"; exit 1; }
echo "  PASS /varz invariants: ws_clients=0, subscriptions back to $base_subs, pool_outstanding=0, protocol_error_closes=$end_perr (unchanged)"

# SIGTERM -> drain -> exit 0 (same product contract as release.yml verify-assets).
kill -TERM "$PID"
wait "$PID"
rc=$?
PID=""
echo "SIGTERM drain exit code: $rc"
if [[ "$rc" != 0 ]]; then
  echo "FAIL: bell exited $rc on SIGTERM with WS lane enabled"
  cat "$LOG"
  exit 1
fi
echo "ws-check.sh: PASS"
exit 0
