#!/usr/bin/env bash
# M8 gate harness (DESIGN §7): the AOT ISA ladder, built and RUN, rung by rung.
#
#   scripts/portability-matrix.sh [qemu-cpu-models…] [--quiet] [--native]
#     positional = CPU models to mask through (default: core2duo Nehalem Haswell)
#     --native   = host cells only, no masked ladder
#     --quiet    = suppress the per-cell console table (CSV/log still written)
#
# The claim under test is not "the build succeeds". It is that a binary compiled for baseline X
# (a) refuses to start on a machine below X via NativeAOT's startup gate — SIGABRT (rc=134) with a
# diagnostic, never SIGILL (rc=132) — and (b) runs the FULL conformance suite (AotSmoke 56 checks:
# goldens, live loopback handshake, router fan-out, pool canary, reactor) plus a live serve→ping→
# pub/sub→SIGTERM-drain round-trip on every machine at or above X. (b) on a CPU with no AVX at all
# is the whole point: that is what an old x86 box does, and qemu-x86_64's TCG gives a CPUID-accurate
# masked CPU to observe it on. TCG masks AVX-512 too (verified by raw CPUID dump, PORTABILITY.md §2),
# so a v4-POSITIVE run is not obtainable here and stays a named gap.
#
# Exit code: 0 only if every cell matched its expectation. A disagreement is a portability
# regression, not a warning.
#
# Artifacts: portability-artifacts/ (gitignored). Binaries cache under portability-artifacts/bin so
# reruns are cheap; nothing that gates a milestone lives in /tmp since the 2026-12-19 wipe.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

STAMP=$(date +%Y%m%d-%H%M)
OUT=portability-artifacts/matrix-$STAMP
BIN=portability-artifacts/bin
CSV=$OUT/cells.csv
LOG=$OUT/run.log
GATE_RC=134   # NativeAOT "missing instruction sets" = SIGABRT; 132 would mean the gate leaked

# Ports are allocated per-run and verified free. A fixed base is how the first version of this
# harness produced FAKE PASSES: a broker orphaned by an earlier run kept answering pings on the
# port while the run's own serve died on "Address already in use". Never trust a cell whose
# broker is not provably the process we started.
PIDS=()
cleanup() { local pid; for pid in "${PIDS[@]:-}"; do kill -0 "$pid" 2>/dev/null && kill -TERM "$pid" 2>/dev/null; done; }
trap cleanup EXIT INT TERM
port_free() { ! ss -ltn "sport = :$1" 2>/dev/null | grep -q LISTEN; }
next_port() { local p=$1; while ! port_free "$p"; do p=$((p+1)); done; echo "$p"; }
BASE_PORT=$(( 14000 + ($$ % 40) * 20 ))

ISAS=(default x86-64-v2 x86-64-v3 x86-64-v4)
# Minimum x86-64-vN level per (baseline, project). "default" is PER-PROJECT on purpose: the CLI
# ships ilc's own floor (v2 = SSE4.2+POPCNT, measured), while AotSmoke's csproj default is v3 by
# design (it exists to prove the widest x64 baseline executes). Expectations are therefore asserted
# per (project,baseline) pair — a single "default level" would be a silent lie.
level_of() { case "$1" in
    default) [[ $2 == *AotSmoke* ]] && echo 3 || echo 2 ;;
    x86-64-v2) echo 2 ;; x86-64-v3) echo 3 ;; x86-64-v4) echo 4 ;; esac; }
# x86-64-vN level each qemu model actually exposes, from the CPUID dump in PORTABILITY.md §2.
# Cascadelake-Server is 3 (not 4) because TCG never advertises AVX-512 — honest to the emulator.
cpu_level() { case "$1" in core2duo|Conroe) echo 1;; Nehalem|Westmere) echo 2;; Haswell|Broadwell) echo 3;;
                 Skylake-SP|Cascadelake-Server) echo 3;; *) echo "";; esac; }

CPUS=""
NATIVE_ONLY=0
for a in "$@"; do
  case "$a" in
    --quiet) QUIET=1 ;;
    --native) NATIVE_ONLY=1 ;;       # skip the masked ladder, host cells only
    *) CPUS="$CPUS $a" ;;
  esac
done
CPUS="${CPUS# }"
if (( NATIVE_ONLY )); then CPUS=""; else [[ -n $CPUS ]] || CPUS="core2duo Nehalem Haswell"; fi
QUIET=${QUIET:-0}

mkdir -p "$BIN" "$OUT"
ulimit -c 0 2>/dev/null   # gate cells SIGABRT; don't scatter cores
QEMU=$(command -v qemu-x86_64 || echo "")
ARCH=$(uname -m)
if [[ $ARCH != x86_64 ]]; then
  echo "portability-matrix: x86 ladder only — this host is $ARCH (arm64 legs live in ci.yml)" | tee "$LOG"
  exit 0
fi

say() { (( QUIET )) || printf '%s\n' "$*"; }
# A cell may only be credited as a REFUSAL if the binary said so. rc=134 alone is not enough:
# SIGABRT is also how an unhandled exception in the smoke leaves the process, and the first version
# of this harness would have happily PASSed a crashing binary as "correctly refused". Two message
# forms exist (.NET lists the unmet chain, or names nothing) — accept both, reject silence.
gate_refused() { grep -qE "missing one or more of the (required|following) instruction sets" <<<"$1"; }
why() { grep -m1 -E 'checks passed|FAIL:|Unhandled exception|missing one or more|Fatal error|Stack overflow|Out of memory|libgcc_s|must be installed|error while loading shared libraries' <<<"$1"; }
# A failing cell must be diagnosable AFTER the fact. Without this, a CI cell that aborts with an
# unrecognized message records rc=134 and an empty detail column, and there is nothing to read —
# the same lesson as naming WaitUntil's gates (DESIGN §24): a gate that cannot say WHY it failed
# asserts less than it appears to.
dump() { # target, rc, output  -> $OUT/cells/<slug>.log, kept by the artifact upload
  local slug=${1//[^A-Za-z0-9._-]/_}
  mkdir -p "$OUT/cells"
  { echo "== cell $1 | rc=$2 | $(date -Is)"; echo "== output:"; printf '%s\n' "$3"; } >"$OUT/cells/$slug.log" 2>/dev/null
}
record() { # kind,target,expect,rc,verdict,detail
  # The gate message is a comma-separated list of instruction sets — keep it greppable as ONE csv
  # field by demoting its commas to ';'.
  local d=${6//,/;}
  echo "$1,$2,$3,$4,$5,$d" >> "$CSV"
  printf "  %-7s %-26s expect=%-6s rc=%-4s %-5s %s\n" "$1" "$2" "$3" "$4" "$5" "$d"
}
run_iso() { # isolated TMPDIR: the machine lock must never touch a developer's running broker
  ( export TMPDIR="$OUT/tmp"; mkdir -p "$OUT/tmp"; "$@" )
}

echo "portability matrix $STAMP — isas: ${ISAS[*]} — masked cpus: $CPUS — qemu: ${QEMU:-MISSING}" | tee "$LOG"
echo "kind,target,expect,rc,verdict,detail" > "$CSV"
fail=0; cells=0
check() { # $1=expected verdict $2=actual
  cells=$((cells+1)); [[ $2 == PASS ]] || fail=1
}

# ---- 1. build the ladder (sequential: one obj/ per RID, MSBuild would race) --------------------
say "building AOT ladder…"
for isa in "${ISAS[@]}"; do
  arg=(); [[ $isa != default ]] && arg=(-p:IlcInstructionSet="$isa")
  for proj in tools/Bellows.Cli tests/Bellows.AotSmoke; do
    name=$(basename "$proj"); d=$BIN/$name-$isa
    if [[ -x $d/$name ]]; then say "  cached $name/$isa"; continue; fi
    dotnet publish "$proj" -c Release -r linux-x64 "${arg[@]}" -o "$d" >>"$LOG" 2>&1 \
      || { echo "FATAL: publish $name/$isa failed (see $LOG)" | tee -a "$LOG" >&2; exit 2; }
  done
done

# ---- 2. live functional cell: serve + ping + pub/sub + SIGTERM drain rc -------------------------
cli_functional() { # $1=bin $2=port-candidate [$3=runner prefix] ; echoes "ping flow drain ours"
  # NB: one assignment per `local` — bash expands every word of the command BEFORE the builtin
  # runs, so `local port=$2 sub=…$port…` reads an unset $port under set -u.
  local bin=$1
  local runner=${3:-}
  local port
  port=$(next_port "$2")
  local sub=$OUT/sub-$port.txt
  local spid ok=0 flow=0 p=0 d=1 ours=1
  mkdir -p "$OUT/tmp"
  # The pid we signal must be the broker itself: a `( … ) &` wrapper takes SIGTERM as the SHELL
  # (rc 143), leaves the serve running as an orphan, and the drain gate measures nothing. Setting
  # TMPDIR on the command line keeps it a single exec'd process (and isolates the machine lock).
  TMPDIR="$OUT/tmp" $runner "$bin" serve --port "$port" --ops-port -1 --id "mx$port" >>"$LOG" 2>&1 &
  spid=$!
  PIDS+=($spid)
  for _ in $(seq 60); do
    # Our broker died on startup (refused bind, bad flag) → the port may answer from a stranger.
    # Stop and report it instead of crediting that cell.
    if ! kill -0 $spid 2>/dev/null; then ours=0; break; fi
    if run_iso $runner "$bin" ping --url "127.0.0.1:$port" >/dev/null 2>&1; then ok=1; break; fi
    sleep 0.5
  done
  (( ok )) && p=1
  if (( ok )); then
    run_iso $runner "$bin" sub "mx.$port" --url "127.0.0.1:$port" --count 1 >"$sub" 2>&1 &
    local subpid=$!
    sleep 1
    run_iso $runner "$bin" pub "mx.$port" "cell-$port" --url "127.0.0.1:$port" >/dev/null 2>&1
    wait "$subpid" 2>/dev/null
    grep -q "cell-$port" "$sub" 2>/dev/null && flow=1
  fi
  kill -TERM $spid 2>/dev/null
  wait $spid 2>/dev/null; d=$?
  # A cell must never leave a broker behind: the machine lock would make the NEXT cell refuse to
  # start and report a failure it didn't earn. Only fires if the drain above went wrong.
  kill -9 $spid 2>/dev/null
  echo "$p $flow $d $ours"
}

# ---- 3. native host row ------------------------------------------------------------------------
NAT=$(awk '/^flags|^Flags/{ if ($0 ~ /avx512f/) {print 4; exit} else if ($0 ~ /avx2/) {print 3; exit}
             else if ($0 ~ /sse4_2/ && $0 ~ /popcnt/) {print 2; exit} else {print 1; exit} }' /proc/cpuinfo)
NAT=${NAT:-2}
echo "  native host: x86-64-v$NAT" | tee -a "$LOG"
for isa in "${ISAS[@]}"; do
  tag=${isa#x86-64-}; tag=${tag/default/base}
  cli_lvl=$(level_of "$isa" Bellows.Cli); smoke_lvl=$(level_of "$isa" Bellows.AotSmoke)
  for name in Bellows.Cli Bellows.AotSmoke; do
    lvl=$([[ $name == *AotSmoke* ]] && echo "$smoke_lvl" || echo "$cli_lvl")
    bin=$BIN/$name-$isa/$name
    out=$(run_iso "$bin" --version 2>&1); rc=$?
    if (( lvl <= NAT )); then
      v=$([[ $rc -eq 0 ]] && echo PASS || echo FAIL); check x "$v"
      record "gate" "native/$name:$tag" run $rc "$v" "${out:0:40}"
    else
      v=$([[ $rc -eq $GATE_RC ]] && gate_refused "$out" && echo PASS || echo FAIL); check x "$v"
      record "gate" "native/$name:$tag" abort $rc "$v" "gate text present (rc=132 SIGILL would be a leak)"
    fi
  done
  if (( cli_lvl <= NAT )); then
    myport=$BASE_PORT; BASE_PORT=$((BASE_PORT+1))
    read -r p f d o <<<"$(cli_functional "$BIN/Bellows.Cli-$isa/Bellows.Cli" $myport)"
    v=$([[ $p == 1 && $f == 1 && $d == 0 && $o == 1 ]] && echo PASS || echo FAIL); check x "$v"
    record "live" "native/Bellows.Cli:$tag" run "-" "$v" "ping=$p flow=$f drain=$d ours=$o"
  fi
  if (( smoke_lvl <= NAT )); then
    out=$("$BIN/Bellows.AotSmoke-$isa/Bellows.AotSmoke" 2>&1); rc=$?
    v=$([[ $rc -eq 0 ]] && echo PASS || echo FAIL); check x "$v"
    [[ $v == PASS ]] || dump "native_AotSmoke_$tag" $rc "$out"
    record "smoke" "native/Bellows.AotSmoke:$tag" run $rc "$v" "$(why "$out")"
  fi
done

# ---- 4. masked-CPU rows (qemu) -----------------------------------------------------------------
if [[ -z $QEMU ]]; then
  echo "  qemu-x86_64 MISSING — masked cells UNTESTED (named gap)" | tee -a "$LOG"
else
  for cpu in $CPUS; do
    cl=$(cpu_level "$cpu")
    if [[ -z $cl ]]; then echo "  unknown cpu model: $cpu" | tee -a "$LOG"; continue; fi
    runner="$QEMU -cpu $cpu,-hle,-rtm"   # TCG warns about hle/rtm; silence for clean evidence
    echo "  masked cpu: $cpu = x86-64-v$cl" | tee -a "$LOG"
    for isa in "${ISAS[@]}"; do
      tag=${isa#x86-64-}; tag=${tag/default/base}
      smoke_lvl=$(level_of "$isa" Bellows.AotSmoke); cli_lvl=$(level_of "$isa" Bellows.Cli)
      smoke=$BIN/Bellows.AotSmoke-$isa/Bellows.AotSmoke
      cli=$BIN/Bellows.Cli-$isa/Bellows.Cli
      out=$(timeout 900 $runner "$smoke" 2>&1); rc=$?
      if (( smoke_lvl <= cl )); then
        v=$([[ $rc -eq 0 ]] && echo PASS || echo FAIL); check x "$v"
        [[ $v == PASS ]] || dump "${cpu}_AotSmoke_${tag}" $rc "$out"
        record "smoke" "$cpu/AotSmoke:$tag" run $rc "$v" "$(why "$out")"
      else
        v=$([[ $rc -eq $GATE_RC ]] && gate_refused "$out" && echo PASS || echo FAIL); check x "$v"
        record "smoke" "$cpu/AotSmoke:$tag" abort $rc "$v" "$(why "$out")"
      fi
      out=$(timeout 300 $runner "$cli" --version 2>&1); rc=$?
      if (( cli_lvl <= cl )); then
        v=$([[ $rc -eq 0 ]] && echo PASS || echo FAIL); check x "$v"
        record "gate" "$cpu/Bellows.Cli:$tag" run $rc "$v" "${out:0:40}"
        myport=$BASE_PORT; BASE_PORT=$((BASE_PORT+1))
        read -r p f d o <<<"$(cli_functional "$cli" $myport "$runner")"
        v=$([[ $p == 1 && $f == 1 && $d == 0 && $o == 1 ]] && echo PASS || echo FAIL); check x "$v"
        [[ $v == PASS ]] || dump "${cpu}_Cli_${tag}_live" "-" "$(tail -40 "$LOG" 2>/dev/null)"
        record "live" "$cpu/Bellows.Cli:$tag" run "-" "$v" "ping=$p flow=$f drain=$d ours=$o"
      else
        v=$([[ $rc -eq $GATE_RC ]] && gate_refused "$out" && echo PASS || echo FAIL); check x "$v"
        record "gate" "$cpu/Bellows.Cli:$tag" abort $rc "$v" "$(why "$out")"
      fi
    done
  done
fi

# ---- 5. artifact facts ------------------------------------------------------------------------
GLIBC=$(readelf -V "$BIN/Bellows.Cli-default/Bellows.Cli" 2>/dev/null | grep -oE 'GLIBC_[0-9.]+' | sort -uV | tail -1)
SIZE=$(du -h "$BIN/Bellows.Cli-default/Bellows.Cli" 2>/dev/null | cut -f1)
echo "  shipped binary: needs ${GLIBC:-unknown}, size ${SIZE:-?}, build-host libc $(ldd --version | head -1 | grep -oE '[0-9.]+$')" | tee -a "$LOG"

echo | tee -a "$LOG"
echo "== $cells cells, failures: $fail — csv $CSV" | tee -a "$LOG"
exit $fail
