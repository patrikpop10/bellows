# M8 Handover — Portability Matrix (NEXT UP) — written at context exhaustion 2026-12-18 ~17:10

> Repo: `/home/patrikpop/Documents/git/projects/bellows` → **private** GitHub
> (`patrikpop10/bellows`), main = everything below, tag `v0.1.0` = 2ae3b4c (contains all fixes;
> release assets verified on CI). Toolkit: `/home/patrikpop/Documents/git/projects/anvil` (master,
> tag `v0.1.3`, published to nuget.org via Trusted Publishing). Bellows pins AnvilSharp.Toolkit
> **0.1.3** (the BinWriter/BinReader GC-relocation fix — do NOT regress below it).
> Contracts: `docs/DESIGN.md` (decisions B1–B16, outcomes §16–§23, roadmap §7), protocol spec
> `docs/PROTOCOL.md` (BWP v0.1 frozen vectors §12), `docs/MEMORY-MODEL.md` (R1–R5 rules),
> `docs/BENCHMARKS.md` (§1–§9), `docs/OPS.md`, `docs/USAGE.md`.

---

## 1. Milestone board

| Milestone | State | Where it closed |
|---|---|---|
| M0–M3 | ✅ committed earlier | `5d1a103` |
| M4 freeze+bake-off, B16 ADR (BCL default, epoll opt-in) | ✅ | `b43b3d5`, §20 |
| M5 ops/drain/reconnect | ✅ | `637f2a3`/`b9c7aa7`, §21 |
| M6 hardening — 10 k churn ✅, 80 M fuzz ✅, wire ✅, memory-model ✅, interop ✅ | ✅ (12-h soak in flight — §4) | `40eddb9`+`741504e`, §22 |
| M7 releases — v0.1.0 LIVE, 3 platforms, CI verifies its own assets | ✅ | tag v0.1.0, §23 |
| **M8 portability matrix** | ⏳ **START HERE** (§7 row has the gates) | — |
| M9 clustering (route mesh, heartbeat = M5 reconnect state machine lifted) | planned, §15 change note has the shape | — |

## 2. The two deep-skill findings that must survive context loss

1. **`struct epoll_event` is a PER-ARCH kernel ABI** — x86-64: 12 B packed (`data@4`);
   arm64/generic: 16 B natural (`data@8`). One assumed `Pack=4` = `epoll_ctl` stores fd 0 on
   arm64: events fire, resolve to no conn, reactor "deaf", rc=0 everywhere (looks healthy).
   Handled by `Native.EpollAbi { Stride, DataOffset }` + raw `void*` slots (worker buffer
   `MaxEvents * Stride`, accept-loop slot hoisted for CA2014). Rule R5 in MEMORY-MODEL:
   syscall-boundary structs get per-arch proof, NEVER one packing. Reference harness: raw-byte
   probe pattern (rebuildable in 20 lines — socket/bind/listen/epoll chain with
   `RuntimeInformation.ProcessArchitecture` stride selection; passes x64+arm64 under qemu).
2. **Anvil 0.1.3 BinWriter/BinReader**: `byte* _base` captured in ctor `fixed` scope outlived the
   pin → compaction relocates the array → writes land in stale copy (all-zeros encoded frames,
   intermittent, x86-only-luck hiding it). Now Span-backed fields + `At(offset)` ref accessor.
   Symptom was "golden bytes test fails on a masked ISA leg" — deterministically-impossible
   failures ARE memory bugs; suspect aliasing before CI ghosts.

## 3. Test doctrine (every CI flake of this session reduced to one of these)

- **Converge, don't snapshot**: asserts on eventual state (pool `Outstanding`, `Delivered` counter,
  client receipt counts, LiveSubscriptions) must WaitUntil with a deadline; sleep-then-assert only
  for NEGATIVE claims ("nothing MORE arrives"), and even then the settle window must exceed the
  largest legitimate backlog (10 k-conn kernel backlog = seconds; `Bellows.Stress churn` shows the
  convergence-loop pattern).
- **Registration gates by COUNT, not match-probe**: `HasMatchingSubscriptions(subj)` goes true on
  the FIRST matching sub — queue groups/wildcard twins (`jobs.>` members, `metrics.*` +
  `metrics.cpu`) need `LiveSubscriptions >= N` with a drain-to-baseline between rounds.
- **Bench pacing meters PER-RING** (`min` per-subscriber lag, window < server `MaxPendingMsgs`) —
  aggregate windows manufacture legitimate B10 closes whose dead tail wedges conservation
  (§20 freeze layer 4 — the single most expensive lesson).
- Advisory counters (B15) are eventually-consistent by contract; the wire beat the `Delivered`
  increment in a reactor test once — fix the test, not the semantic.
- Suite: **133 tests** (`dotnet test tests/Bellows.Tests -c Release`), serial by design
  (global `NativeBlock.LiveBlocks` canary), ~6 s; must pass ×3 before any milestone commit.

## 4. Live right now / on disk

- **12-h soak** (M6 formal gate): detached script `/tmp/opencode/soak12.sh` (setsid — survives
  session restarts; verify `pgrep -f 'soak12[.]sh'`), bcl serve on **14240/ops 14241**, CSV
  `/tmp/opencode/soak12.csv` (`t_epoch,rss_bytes,pool_out,live_blocks,active,subs,publishes,
  delivered,slow,perr,p50_us,p99_us,ops_reqs`), meta `/tmp/opencode/soak12.meta` gets
  `server exit after TERM: $?` at the end (ETA **2026-12-19 ~03:15**). Trends to 2.5 h: RSS
  57→98 MB (warmup then slow creep — see caveat), `pool_out=0` every line, slow/perr 0.
  **CAVEAT**: this instance's flow subscriber DIED at startup (race) and the running script has
  NO flow-sub watchdog (patch attempt got eaten by the pkill-self-match incident) — so it is a
  CHURN-ONLY + polling soak, `delivered=0`. RSS creep is unexplained-with-flow-traffic; on
  completion either (a) accept for churn+ops only, re-run 12 h with fixed script for the formal
  M6 line, or (b) treat the creep as a real finding and investigate (managed churn + workstation
  GC vs native: CSV has pool_out=0 + live_blocks ~2–3k stable, so prime suspect is .NET heap
  lag, not native — RSS via /varz `rss_bytes` now tracks it directly).
  Script fixes to apply for re-runs: start the flow sub INSIDE a `until pgrep -f 'sub soak12.flow'`
  readiness loop AFTER `sleep 2` post-serve; add the per-poll watchdog branch; replace the bare
  `wait` with `sleep 3` (already fixed).
- Uncommitted at handover time: the §23/§7/README doc updates (commit as "docs: M7 close — §23..."
  — already staged in the working tree; if gone, regenerate from §23 in DESIGN).
- `/tmp/opencode/probe9` — the per-arch epoll ABI reference probe (JIT-runnable in the arm64
  container; keep or rebuild per §2). `/tmp/opencode` was WIPED once by a harness restart —
  treat everything there as ephemeral; scripts worth keeping: soak12.sh, matrix.sh pattern
  (bake-off runner, results already in BENCHMARKS), freeze_hunt pattern (taskset + /proc thread
  sampling — `wchan`/`state`/tick-deltas were the tools that beat gdb-less debugging).
- Background shells from this session are DEAD. Re-attach to reality with `gh run list`,
  `pgrep -f`, `tail /tmp/opencode/soak12.csv`.

## 5. Environment rules of the machine (learned ×3 the hard way)

- **`pkill -f PATTERN` / `pgrep -f PATTERN` self-match YOUR OWN shell** when PATTERN appears in
  the command line (killed three tool-commands this session, incl. one that lost the soak
  watchdog patch mid-command). Always: bracket trick (`soak12[.]sh`), `pkill -x <exact-comm>`
  (but `-x` hits ALL processes with that name — it ate the first 12-h soak's server), or
  resolve PIDs via a variable in a SEPARATE command before killing.
- `grep -c` exits 1 on zero matches — never `&&`-chain on it; use `;` and check explicitly.
- Long-lived background: `setsid nohup … &` from a tool command SURVIVES harness restarts
  (verified: the soak); plain background tool shells die with the harness.
- gdb attach + strace: blocked (yama). Working toolkit: `/proc/PID/task/*/wchan|stat`, trace
  builds via `-p:DefineConstants=BELL_TRACE_*`, `BELL_TRACE_WRITER` (arm-OUT rc/err prints),
  `/proc` RSS sampling, taskset core-limiting to reproduce CI starvation locally.
- Docker 29 + qemu: `docker run --platform linux-arm64` works after ONE-TIME
  `docker run --privileged --rm tonistiigi/binfmt --install arm64` (may need re-registering after
  daemon restarts). arm64 SDK image: `mcr.microsoft.com/dotnet/nightly/sdk:11.0-aot` (has ilc;
  `apt-get install -y clang` inside for AOT). Full bellows suite JIT-on-arm64 ≈ 2–4 min build +
  12 s tests; AOT publish in-container ≈ 10 min (worked, 56/56).
- CI: two workflows — `ci.yml` (build-test ×2 OS, isa-matrix ×6 masked legs via
  `DOTNET_EnableAvx512*=0 / EnableAvx2=0 / EnableAvx=0`, aot-smoke ×3 RID, jit-aot-interop,
  stress) and `release.yml` (tag `v*` → build ×3 → publish → verify-assets ×3 incl. SIGTERM
  drain-exit-0). Release needs `gh release delete v0.1.0 --yes --cleanup-tag` BEFORE re-cutting
  the same tag. `--auth-ms`/`BELLOWS_AUTH_MS` (default 1000) exists because CI-runner warm-up
  blows production auth deadlines — CI legs pass 30000.
- nuget publishing = OIDC Trusted Publishing (no API keys; anvil repo var NUGET_USER).
  Bumps flow: fix in anvil → tag vX.Y.Z → CI publishes → bellows `Directory.Packages.props` bump
  (deliberate commit, B1).

## 6. Next: M8 — portability matrix (gates already in DESIGN §7)

Scope as planned: x86-64 baselines `--instruction-set x86-64-v2/v3/v4` builds of the CLI +
AotSmoke (AotSmoke currently forces v3 via IlcArg — RID-conditional for arm64, extend to a
matrix property), masked-fallback CI legs (runtime DOTNET_Enable* + Anvil SimdInfo mask if it
exists — anvil CI has the pattern), linux-arm64 real-runner legs (already proven), win-x64
(already proven), plus `docs/PORTABILITY.md`: per-cell CPU flags, glibc floor, results, and
NAMED untested cells (honesty rule §1 "print numbers even where they lose" applied to coverage).
Local loop: the arm64 container recipe in §5 is the workhorse; an x86-64-baseline build
(no v3 IlcArg) on this AVX2 machine + `DOTNET_EnableAvx2=0` runs ≈ poor-man's old-x86 — pair it
with a real VM/box check when available (old-x86 remains a named gap until then).
Cross-compile note: `dotnet publish -r linux-arm64` from x64 host needs the arm64 ilc toolpack +
cross-clang — NOT set up; the container builds natively instead (don't rabbit-hole).

## 7. Then: M9 — clustering (§15 change note is the contract)

Shape: `--routes host:port,…` static mesh; route = CAP_ROUTE BWP session with NO client state
machine (IConnTransport treats it as a conn type — §11 hooks were built for this); RSUB/RUNSUB
announcement frames as OPTIONAL-flag additive kinds (§10 versioning — HELLO caps bit, like
Caps.Mpub precedent); per-route interest tables; loop filter = the reserved 16-byte
`MessageRef.origin` slot; **heartbeat: interval PING/PONG + pingMax misses → tear → backoff
redial → FULL re-announce = `BellowsClient.ReconnectLoopAsync`/`ReplaySubsLocked` lifted to
server↔server (deliberate same-shape reuse — the user asked for the heartbeat pattern
explicitly)**; queue members mesh-wide; `/varz` route table + heartbeat age; gates: 3-node
conservation, <100 ms announce convergence, kill -9 node (loss ≤ in-flight window, no dupes),
100× route flap → zero LiveBlocks drift, χ² balance. Watch for: Router COW rebuild cost per
announce storm (§13 risk 1), epoch settle-delay heuristic (§8 open item), reactor-vs-BCL
parity again (parameterize tests ×2 engines as usual).

## 8. Product facts worth not re-deriving

- Engines: BCL default, `--engine epoll --workers N --pin` opt-in (B16). Best cell 3.85 M/s
  exact (oop 256 B 16×16, window 3000, w8+pin); ingest ceiling ~2.8 M msg/s; BCL hot path
  22 B/delivery (BCL async machinery), reactor **0.45 B/delivery**; gnatsd 9.4 M aggregate
  (unpaced, unchecked, 256 B 16×16) = 2.4× gap there, 1.2× at 1 KiB (§8 claims amended in
  §20 — stay honest, print both).
- `bell bench` flags: `--window` (per-ring credit, default 1024, MUST be < MaxPendingMsgs),
  `--sub-conns 0` ingest, `--subject` per-run unique, `--embedded` for co-hosted introspection
  (ticker + ReactorDump + perConn diagnostics + fail-fast stall reports built in).
- Server: `DrainAsync` (SIGTERM path, exit 0 verified), `/varz` (+`rss_bytes`,
  +`gc_allocated_bytes` — the 0 B/msg gate is measurable FROM the server), `FixedHistogram`
  µs-bucket p50/p99, `ControlFrameDrops` counter, `--auth-ms`.
- Client: `AutoReconnect` (backoff, `OnReconnected`, post-WELCOME replay incl. queue tuples),
  publishes-while-down THROW (explicit at-most-once), `PublishBatched`/`Flush`,
  `SubscribeRaw`/`OnRawDelivery` zero-alloc lane, pump now faults LOUD (M6).
- Pool/ring invariants: header-before-payload (single rule), striping+steal free lists,
  `ReserveContiguous(...).Length` sizing, snapshot-Clear-restage defrag, mini-epoch gate =
  FOREIGN-ONLY on the reactor (`Die()` is owner-thread and must never wait on its own count).
- Release: `bell --version` → `bell 0.1.0+<sha7> (rid, aot|jit)`; publish flags
  `-p:Version=${TAG#v} -p:SourceRevisionId=$(git rev-parse --short HEAD)`.

## 9. Housekeeping for whoever resumes

- Session title rename + commit style: milestone commits read
  `M#: headline — dash findings`; doc-verification commits separate; every commit carries its
  gate evidence (suite×N, soak/AOT/stress lines). Findings fold into DESIGN outcome sections
  (§24 will be M8) — THIS file gets deleted when M8 closes, its §5 rules merged into §22/§24.
- Uncommitted at writing time: `docs/DESIGN.md` (§23 + §7 flips + M6 row wording), `README.md`
  (M7 status) — commit as the M7 close BEFORE starting M8; verify `git status` first.
- All three CI fleets green as of this handover (runs 50335240796 release, 50336572537 ci);
  if a future leg flakes: §3 doctrine + §5 tools, in that order.
