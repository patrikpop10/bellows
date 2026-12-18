# M4 Handover — Backpressure + I/O Bake-off (IN PROGRESS, paused at freeze investigation)

> Repo: `/home/patrikpop/Documents/git/projects/bellows`. Design contract: `docs/DESIGN.md`
> (B1–B15, outcome notes §16–§19). Protocol: `docs/PROTOCOL.md` (BWP v0.1, normative).
> Everything below §"current state" is COMMITTED (`5d1a103` M3, `6fb2475` M4 checkpoint);
> the post-checkpoint freeze fixes are UNCOMMITTED working-tree changes — read §"before anything".

## 0. Environment gotchas (learned the hard way, twice)

- **Never chain next steps through `grep -c`** — zero matches exits 1 and silently skips the rest
  (`build | grep -c error; && next-step` = next-step never ran, then stale binaries produced
  phantom bugs all session). Use `; ` separators and check `Build succeeded` explicitly.
- **`pkill -f Bellows.Cli` matches the running shell's own command line** — kills the session's
  next steps. Use `pkill -x Bellows.Cli`.
- zsh: `$var` inside `for`/functions doesn't word-split — use `${=var}` or explicit args.
- Background `nohup … &` servers in this harness DIE after the tool-command returns (sandbox
  process-group reap). Foreground `timeout N cli serve …` stays up fine. Consequence:
  **out-of-process A/B cells are unreliable here** — prefer `bench --embedded` (one process,
  ticker + `ReactorDump`/`bcl-conn` introspection built in) or the probe harness (§"resume").
- Machine: 24 cores, `strace -p` blocked (yama), gdb attaches but no managed symbols — effective
  tools are: state dumps, `MALLOC_CHECK_=3`, `#if BELL_TRACE_*` builds, and process isolation.

## 1. Current state — verified this session

- ✅ M0–M3 committed; M3 stability re-confirmed (9 clean full-suite runs of 117/117, plus 4+5
  loop confirmations).
- ✅ M4 checkpoint `6fb2475`: epoll reactor engine, padded ServerStats, striped+stealing MsgBufPool,
  `IDeliveryTarget` seam, `ServerEngine` config, client `PublishBatched/Flush` + `SubscribeRaw/
  OnRawDelivery` zero-alloc lane, bench `--engine/--workers/--pin/--subject/--pub-conns/--sub-conns
  0(ingest)`, `HasMatchingSubscriptions` probe, heartbeat/dump introspection.
- ✅ Test suite green (117/117) as of the last full run after the notify/policy fixes.
- 📊 Bake-off numbers (loopback, 256 B, exact conservation where noted):
  | config | BCL | EPOLL |
  |---|---|---|
  | ingest-only ceiling (8-16 conns, no subs) | — | ~1.5 M msg/s absorbed |
  | 400k×8s, 8p (embedded) | 2.10 M/s ✅ exact | — |
  | 500k×8s, 8p (remote-ish/embedded) | 2.20 M/s ✅ exact | 2.84 M/s ✅ exact (w16, 8s/8p out-of-proc) |
  | 16s/16p | ~2–3 M/s (see freeze) | **4.03 M/s exact** (pre-client-batching), ~3.1–4 M/s range |
  - Reactor ≈ +30–40% over BCL at parity; single-bench-process client overhead is now the co-limit.
- 🛑 **OPEN BUG (the resume point): a delivery freeze at ~65k deliveries in the STANDALONE PROBE
  (`/tmp/opencode/probe4`, in-process server, 16 subs × 1 pub thread)** — reproduced on BOTH
  engines, so it is in the SHARED layers (client pumps / Router / pool handoff), not epoll-specific.
  Also present in `bench --embedded` 8s/8p BCL (delivered froze at 578k == publishes×subs;
  `out=0`, subs=8, no closes/errors — server idle-stalled, every frame it sent was received).

## 2. The freeze — facts established (do not re-derive these)

1. Probe: `delivered == received` at all times, frozen at **65,536 = 4,096 × 16 subs** (ring cap ×
   subs). Publisher thread alive, blocked in sync `Socket.Send` (server stopped reading its socket
   ⇒ publisher throttled) — no, actually publishers throttled because delivered stopped growing ⇒
   circular; the ROOT is: **writers stopped draining rings that still hold ~4,096 items each**.
2. Frozen-connection dump fields at freeze: BCL (`pending=1.188 MB`, i.e. ring full-ish) and
   reactor (`outq=0 wantsOut=0 notified=1 held=0 pending≈1.18 MB depth≈4.1–4.4k`) — **work queued,
   consumer idle, wake claimed**. `slow=0 perr=0` ⇒ no policy fired; no EAGAIN (`wantsOut=0`,
   arm-trace count = 0) ⇒ sockets were NOT backpressured when writers stopped.
3. Both engines ⇒ suspect the shared wake protocol or the shared producer code path, NOT epoll.
4. Ruled out this session (with evidence): `_notified` plain-write clobber (fixed to Exchange —
   still froze), Notify-stack overflow spin (made non-blocking w/ overflow-scan — still froze),
   foreign-thread flush corruption (policy-close redesigned to intent-fields — small config passes,
   65k config still froze), harness TP starvation (probe has dedicated pub thread + SetMinThreads
   equivalent environment, still froze), pool double-release (canaries never fired; header offset
   bug WAS found+fixed — see §4), client handler cost (raw zero-alloc lane — still froze), bench
   pacing self-deadlock (fixed to sentCount-based — probe has no pacing at all, still froze).

## 3. Top hypothesis for whoever resumes (untested)

**A systematic LOST WAKE in the B11 park protocol shared by both engines**, triggered exactly when
the ring first reaches capacity-ish depth. Both conn types park via:
`_wake = tcs; recheck-dequeue; await; _wake = null;` and producers do `enqueue; Volatile.Read(_wake)?.TrySetResult()`.
The suspicious sequence: writer drains a BATCH (512 frames / one writev), loops WITHOUT parking,
producers keep filling; at some iteration the writer's `DequeueDelivery` returns false while an
enqueue is mid-flight (Vyukov claim-CAS done, item-store/seq-publish NOT yet visible), writer sets
`_wake`, rechecks — the not-yet-published item is invisible → writer parks; the producer (which
published seq AFTER its `_wake` read... no — producer reads _wake AFTER publishing)... **verify the
producer's read of `_wake` happens after the ring's release-publish, and that the writer's recheck
happens after `_wake` store — one of these two orderings is the bug; add explicit `Thread.MemoryBar
rier`-equivalent (`Volatile.Read/Write` on a shared counter) or a bounded re-poll before parking
(20 spin-dequeues) as a test patch**. Also inspect: reactor `notified=1` at freeze ⇒ the last
producer took the notify path ⇒ `Notify` pushed fd ⇒ eventfd write happened ⇒ owner never popped.
**Check `DrainNotify`'s break condition `popped > NotifyCapacity`** — with NotifyCapacity=16384 and
unconditional QueueControl notifies this CAN'T trip… but verify the overflow-scan flag path actually
runs flushes (it was just added; the still-freezing probe binary at session end DID include it —
unconfirmed).

Concrete resume steps:
1. `dotnet build Bellows.slnx -c Release` (verify `Build succeeded`, don't grep-chain!).
2. Reproduce in ~25 s: `cd /tmp/opencode/probe4 && timeout 60 dotnet run` → freezes at t=2s with
   `delivered=received=65536` (BCL). `--epoll` same. Passes at 100 msgs×2 subs (probe4-era test).
3. Shrink to minimal repro: subs=2 — find whether freeze needs ≥N conns (suspect ring-full first
   occurrence vs steady state). Try `MaxPendingMsgs=64` — freeze should arrive at 64×subs.
4. Apply test patch: in BOTH `Conn` and `ReactorConn`, replace park with `for (int spin=0; spin<50;
   spin++) { if (DequeueDelivery(out p)) { send; goto continue_outer; } Thread.SpinWait(200); }`
   before `await WhenAny`. If the spin-park makes the freeze vanish → CONFIRMED lost wake → design
   the real fix (probably: producers `Volatile.Write` a `seqNo` after enqueue; parker compares
   seqNo across the `_wake` store/recheck — classic ticket-based wake), then remove the spin.
5. If the spin does NOT fix it: dump `MpMcRing` head/tail at freeze — anvil ring `TryDequeue`
   may be mis-reporting empty under a specific state (it's the one library component in the chain
   not yet instrumented; add `internal long DbgHead/DbgTail`).

## 4. Findings bank — fold into DESIGN.md §20 when M4 lands

1. **`EpollEvent` must be `Pack=4`** (12 B, data@4). Default packing shifted `Data` to offset 8;
   every fd decode became garbage; event loop silently ignored everything.
2. **`stackalloc IOVec[65]` + fill loop bounded 256 = 3 KB stack clobber.** This one bug
   impersonated: heap corruption, SIGSEGVs in malloc, random worker deaths, notify loss, and
   uniform freezes. Lesson banked: stackalloc size and fill bound must be ONE constant.
3. **MsgBuf header drift**: striping patch moved Acquire's header writes into the payload region;
   `Release` then decremented the PREVIOUS block's live refcounts → double-frees → glibc abort.
   The header-before-payload invariant now has a comment at all three sites.
4. **Stable-C# async rules** (C#15 compiler, no LangVersion=preview): no `nint/nuint`/pointer
   expressions in async bodies, and NO AWAIT ANYWHERE IN AN `unsafe`-ANNOTATED CLASS. Pattern:
   `long` handles across awaits; pointer work in SYNC methods/classes (`Native`, `MsgBuf`,
   `Reactor*` are all sync-only; BCL `Conn` has NO unsafe annotation on the class).
5. **Reactor threads never block** — every blocking fallback (SendInlineBlocking, Notify spin-push)
   became a systemic freeze vector; replaced by intent-flags (`_pendingCloseReason`, `_policyDead`)
   executed by the OWNER inside the flush loop, and non-blocking notify with overflow-scan.
6. **Bench harness is a test system too**: shared-index pre-fetch pacing self-deadlock; Task.Run
   publishers starving in-process pumps (dedicated threads + SetMinThreads); `--subject` required
   for parallel bench processes (shared subject = cross-counted deliveries ≠ conservation bug).
7. BCL-vs-epoll deltas measured so far (+30-40% epoll) come mainly from: no per-conn async state
   machines, writev gather (no `_wbuf` staging copy), accept-owning workers (SO_REUSEPORT) —
   consistent with B5's theory; final numbers pending the freeze fix.

## 5. Remaining M4 checklist (from checkpoint plan, minus what's done)

1. [ ] Fix §3 freeze; get probe + `bench --embedded` 16×16 to complete with conservation exact.
2. [ ] Full A/B matrix (embedded is fine — one process, 24 cores; note it in the table): BCL,
   epoll{w4,w8,w16}, epoll+pin × {4s/4p, 8s/8p, 16s/16p} × sizes {64B,256B,1KiB}; ingest-only rows;
   p50/p99; slow-consumer activation row.
3. [ ] gnatsd yardstick (download nats-server from GitHub releases; if blocked, say so in ADR).
4. [ ] ADR: reactor default vs BCL default vs dual-engine; update `ServerConfig.Engine` default +
   docs/§7 line + §20 outcome notes (use §4 bank).
5. [ ] Reactor test coverage in the suite: engine-parameterized integration facts (handshake,
   fan-out, tail, slow-close, leak canary) — Linux-only skip attribute for the reactor cases.
6. [ ] `ServerStats`/`Conn` DEBUG members: `WriterLaps`/`Tick` heartbeats + DebugState/DumpStates —
   KEEP (ops value) but drop the unconditional `Console.Error.WriteLine` debug prints in
   `ReactorWorker.RunCore` (`Run loop exited`, `epoll_wait failed`, `EVENT FAULT`) and the
   `#if`-less ticker prints in Program.cs ticker if noisy; convert leftover `getsockname` DllImport
   → LibraryImport for consistency.
7. [ ] AotSmoke: add epoll section (or document why not); README status; commit `M4: ...`.
8. [ ] Pre-commit gate: full suite ×3, AOT publish + run (expect 52/52 or higher), bench report
   in `docs/BENCHMARKS.md` (new file; mirror anvil's format — exact commands + full tables).

## 6. Assets on disk

- `/tmp/opencode/probe4/` — THE reproduction harness (in-process server, remote mode, tickers;
  `--epoll` flag). This is now the fastest feedback loop — keep using it.
- `/tmp/opencode/ringrepro/` — ByteRing usage-pattern repro (green; regression reference for §18).
- `docs/M4-HANDOVER.md` was this file's earlier revision (superseded by this one — delete on resume).
- Bench: `bench --embedded --engine bcl|epoll --workers N [--pin] --msgs --size --sub-conns
  --pub-conns [--subject X] [--sub-conns 0 = ingest-only]`.
