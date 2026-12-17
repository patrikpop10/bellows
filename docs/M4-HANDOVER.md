# M4 Handover — Backpressure + I/O Bake-off (IN PROGRESS)

> Written at the point context ran out. Repo: `/home/patrikpop/Documents/git/projects/bellows`
> (standalone, consumes `AnvilSharp.Toolkit` 0.1.2 from NuGet). Anvil repo itself is untouched.
> Design contract: `docs/DESIGN.md` (decisions B1–B15, outcome notes §16–§19). Protocol spec:
> `docs/PROTOCOL.md` (BWP v0.1, normative).

---

## 1. Where things stand

| Milestone | State | Commit |
|---|---|---|
| M0 scaffold + NATS-text parser (reference) | ✅ | `f530596` |
| Protocol pivot → BWP (own binary wire, NATS-comparable semantics) | ✅ | `7b49273` |
| M1 BWP spec + codec + client SDK + goldens | ✅ | `4c73dd0` |
| M2 ring-backed server, MsgBuf pool, bell CLI | ✅ | `dceb7a9` |
| M3 COW router (interning, trie, queue groups) | ✅ committed; stability re-verified (4 runs + 5 runs, 117/117 every time) | `5d1a103` |
| **M4 backpressure + BCL-vs-epoll bake-off** | 🚧 **ALL WORK IS UNCOMMITTED — see §2** | — |

M4 gate (DESIGN §7): ADR recorded with benchmark table; **≥5 M msg/s aggregate** on the winning
engine; `gnatsd` measured as external yardstick (same box). Slow-consumer policy items largely DONE
(landed with M3's fix; `RingSaturation_ClosesSlowConsumer_NeverSilentDrop` test locks it).

## 2. Uncommitted M4 work (git status: modified + new files — DO NOT LOSE)

New files:
- `src/Bellows/Transport/Native.cs` — libc LibraryImports: socket/bind/listen/accept4/recv/send/writev/read/close/setsockopt/epoll_create1/epoll_ctl/epoll_wait/eventfd/pthread_setaffinity. **`EpollEvent` MUST be `Pack=4` (12 bytes; data@4)** — default packing broke every fd decode (bug log §5.1).
- `src/Bellows/Transport/ReactorServer.cs` — engine host: N workers each with own **SO_REUSEPORT** listener (kernel load-balances accepts); `ProbeFreePort` for Port=0; `TryPin` (pthread_setaffinity, `ServerConfig.PinWorkers`, default off); `DumpStates` introspection.
- `src/Bellows/Transport/ReactorWorker.cs` — per-worker thread: epoll(LT for conns, ET for eventfd), eventfd wake, `LockFreeStack<int>` notify stack (deduped by conn `_notified` flag), auth-deadline sweep, per-event fault isolation. **Contains leftover unconditional Console.Error debug prints (`Run loop exited`, `epoll_wait failed`, `EVENT FAULT`, `FATAL`) — strip or guard before commit.**
- `src/Bellows/Transport/ReactorConn.cs` — the sync session: recv straight into ByteRing, same protocol semantics as BCL `Conn` (Start/Reg/Sub/Unsub/Pub/Ping/Close), control frames queued as MsgBufs through the SAME delivery ring, `FlushDeliveries` = refill(512) → writev(stackalloc IOVec[257], ≤256/frame batch) → ConsumeWritten with held/partial state; `_notified` exchange protocol; mini-epoch `RetireDelivery`; `_shutdownAfterFlush` close ordering. **Debug bits to review before commit: `DebugState()`/`ReactorDump()` (keep — useful), `_deliveryDepth` counter (keep), `#if BELL_TRACE_*` blocks (fine, gated), `_pubTrace`.**

Modified:
- `src/Bellows/Runtime/Server.cs` — `ServerEngine { BclAsync, EpollReactor }`, `ServerConfig.Engine/WorkerCount/PinWorkers`; StartAsync dispatches; StopAsync joins reactor; `HasMatchingSubscriptions(string)` public probe (used by tests+bench: there is NO SUB ack on the wire — consumers must wait for registration visibility); `LiveSubscriptions`; `ReactorDump()`.
- `src/Bellows/Runtime/ServerStats.cs` — NEW FILE: counters now **padded one cache line each** (false-sharing fix; old inline class removed from Server.cs).
- `src/Bellows/Runtime/MsgBuf.cs` — free lists **striped 8/class** with thread-local stripe + **steal pass** before CarveChunk; long-handle surface.
- `src/Bellows/Runtime/Conn.cs` — `IDeliveryTarget` interface (IsClosed/EnqueueRemote/RetireDelivery) so router fan-out works across engines; ring-full = slow-consumer close (restored); writer burst coalescing (256 frames / 256 KiB `_wbuf`).
- `src/Bellows/Routing/Router.cs` — `IDeliveryTarget` targets; retire list keyed on it; `DisposeRetired`/`Dispose` (disposes live snapshot map).
- `src/Bellows.Client/BellowsClient.cs` — **`Publish` (immediate, default — unchanged semantics) vs `PublishBatched` + `Flush()`** (64 KiB pending buffer, control frames auto-flush pending first = ordering); **`SubscribeRaw`/`OnRawDelivery`** zero-alloc delivery lane (no BellowsMessage/payload copies; used by bench); idempotent DisposeAsync.
- `tools/Bellows.Cli/Program.cs` — bench flags: `--engine bcl|epoll`, `--workers N`, `--pin`, `--subject S`, `--pub-conns N`, `--sub-conns N` (0 = ingest-only mode), `--msgs`, `--size`; publishers on DEDICATED threads (never Task.Run — pool starvation, see §5.6); credit pacing `sentCount`-based (was index-based = self-deadlock, §5.5); stall diagnostics print `ReactorDump()`; `serve` accepts the same engine flags; `ThreadPool.SetMinThreads(128,128)` in bench.
- `tests/Bellows.Tests/AssemblyInfo.cs` — `[assembly: CollectionBehavior(DisableTestParallelization = true)]` (shared global `NativeBlock.LiveBlocks` canary).
- `docs/DESIGN.md` — M3 row marked ✅ (final numbers 1.46M in header; update when M4 lands), §19 exists; **§20 (M4 notes/ADR) NOT YET WRITTEN**.
- `README.md` — M3 status.

## 3. Measured numbers SO FAR (256 B, loopback, i9-class 24-core box)

| Setup | Engine | Deliveries/s | Notes |
|---|---|---|---|
| ingest-only 16 pub conns, no subs | epoll | ~1.5 M msg/s absorbed | PUB path parse+route no-op ceiling |
| 8p×8s, separate bench proc | **BCL** | 2.15 M/s exact | after stats padding + striping |
| 8p×8s, separate bench proc | **epoll w16** | **2.84 M/s exact** | +32% over BCL |
| 16p×16s, single bench proc | epoll w16 | **4.03 M/s exact** | BEFORE client batching |
| embedded 16p×16s | epoll w8 | 🛑 freezes ~650–900k deliveries (ACTIVE BUG, §4) |

## 4. THE OPEN BUG (resume here first)

Embedded 16×16 epoll runs FREEZE: ticker shows constant `recv/delivered`, server dump shows all
conns `outq=0 notified=? wantsOut=0` with one or two conns holding `depth=4171, notified=1,
pending≈1.2 MB` — i.e. **items sit in a delivery ring whose wake is claimed but never serviced**.
Client pumps in the SAME process as the server. Progress so far:

1. ~~`arm OUT`/`WRITABLE` traces: zero EAGAIN events~~ — not socket-buffer related.
2. ~~`_notified` clear changed to `Interlocked.Exchange(0)`~~ (plain Volatile.Write(0) could
   clobber concurrent claims) — **did not fix**.
3. Bench harness fixes applied but the LAST VERIFICATION RUN WAS INCONCLUSIVE (250 s timeout,
   no report line): `ThreadPool.SetMinThreads(128,128)`, pacing → `Thread.Sleep(0)` backoff,
   publishers on dedicated threads, pacing against `sentCount` not pre-fetched indices.

**Reproduce:** `dotnet run -c Release --project tools/Bellows.Cli -- bench --embedded --engine epoll --workers 8 --msgs 500000 --size 256 --sub-conns 16 --pub-conns 16` (watch `[t Ns]` lines + the fd dumps; compare against `--engine bcl` which completes).

**Ranked hypotheses to test next:**
- (a) **Harness co-hosting still** (24-core box, 8 worker threads + 31 dedicated pub/spin threads + pumps): run the SAME config **out-of-process** (`bell serve --engine epoll --workers 16 &` then `bell bench --url ...`). If clean at 5 M+ → reactor is FINE, the "bug" is the harness; document and move on. ← **DO THIS FIRST.**
- (b) Lost notify: add (guarded) trace inside `Notify()`/`DrainNotify()` for the frozen fd — is the push happening? is the pop happening? eventfd write EINTR?
- (c) MpMcRing claim-vs-publish window: a producer CAS-claimed a slot then got descheduled before publishing the item; consumer sees empty; when producer later publishes, nobody wakes (the exchange already cleared). Fix path = flush-retry timer or re-arming check in `OnReadable` of the SAME conn (producers inline on owner thread: verify the inline `FlushDeliveries()` inside `WakeOwner` truly runs AFTER the publish-store — it does per code; but check the `Die()`/`_shutdownAfterFlush` interplay).
- (d) Reentrancy hazard worth ruling out: `QueueClose → QueueControl → FlushDeliveries` runs inside `EnqueueRemote`'s gate-held section on the owner thread while outer flush state exists on `_outq` — audit call chains for double `ConsumeWritten` passes over `_outq[0]`.

Once the freeze is resolved or exonerated: rerun matrix → §3 table final → §6 ADR → §7 cleanup → commit.

## 5. Findings bank (hard-won; fold the relevant ones into DESIGN.md §20 at commit time)

1. **`epoll_event` must be Pack=4** (12 B, data@4). Default 16 B layout → garbage fd decoding → silent nothing.
2. **`stackalloc IOVec[65]` with `cnt < 256` loop bound** = 3 KB stack clobber → the "heap corruption"/SIGABRT/random-stall menagerie ALL WEEK. The fill bound and the stackalloc size must share ONE constant. (This single bug masqueraded as: pool corruption, notify loss, malloc crashes.)
3. **MsgBuf header offset drift**: `Acquire` wrote the header at `block+16` (payload!) while every consumer reads `handle-16..` → `Release` decremented the PREVIOUS block's live refcount → double-frees. Keep header-before-payload as the single invariant; the striping patch introduced the drift — re-read diffs when touching both.
4. **Reactor threads must never block**: blocking `SendInlineBlocking` fallback for control frames froze ALL conns on the worker (uniform-freeze signature). Control frames: enqueue via the ring, drain inline retry, drop-and-`_shutdownAfterFlush` as last resort.
5. **Bench pacing deadlock**: 16 publishers pre-fetching from a SHARED index then waiting on `received ≥ i*subs` → all wait on each other past the window. Pace against actual `sentCount`, after publish.
6. **Thread-pool starvation**: `Task.Run` publishers + `SpinWait` pacing starve the async pumps that must move `received` (also: the earlier BCL-era `DisableTestParallelization` lesson — shared global canaries need deterministic execution).
7. LibraryImport/`DisableRuntimeMarshalling`: use LibraryImport (not DllImport) for struct-pointer P/Invokes (getsockname in the spike is DllImport — convert while you're there).
8. BCL-side regression discipline: every reactor change re-run the FULL suite (117) — the BCL engine + router + pool are production path; the reactor is a spike until the ADR says otherwise.
9. `dotnet build X | grep -c error` returns exit 1 on 0 errors — **do not `&&`-chain next steps on it** (caused several stale-binary false results this session; prefer `; ` separators + explicit checks).
10. `pkill -f Bellows.Cli` matches your own shell command line — use `pkill -x Bellows.Cli`.
11. This box: 24 cores, strace-attach blocked (yama), gdb has no managed symbols — the effective tools were: state dumps (`ReactorDump`/`DebugState`), `MALLOC_CHECK_=3`, #if-gated traces, and process isolation.

## 6. Remaining M4 checklist (in order)

1. [ ] Resolve/exonerate the §4 freeze (hypothesis (a) FIRST — out-of-process run).
2. [ ] Full bake-off matrix, out-of-process clients, 1–2 runs per cell: {BCL, epoll w4/w8/w16, epoll w8+pin} × {4s/4p, 8s/8p, 16s/16s} × sizes {64B, 256B, 1KiB}; include ingest-only, latency percentiles, and a slow-consumer activation check.
3. [ ] gnatsd yardstick: download `nats-server` (nats-io/nats-server releases, linux-amd64) + `natscli` if possible → `nats bench -m ... --size 256` on this box; if download blocked → record honestly in the ADR as "not measured here".
4. [ ] **ADR decision (DESIGN §20)**: does `EpollReactor` become default? (Current data: +32% at equal scale, 4.03M single-process ceiling; must clear ≥5M aggregate gate for the claim, else keep BCL default, reactor = opt-in with measured delta.)
5. [ ] Reactor test coverage: parameterize `ServerTests` over both engines (Linux-only skip attribute for reactor), incl. auth-timeout, slow-consumer, leak canary.
6. [ ] AotSmoke: add an epoll-engine section if reactor survives.
7. [ ] Cleanup: strip unconditional debug prints (keep `#if`-guarded), fix any stale comments, `docs/BENCHMARKS.md` NEW (mirror anvil's format: exact commands + full tables).
8. [ ] Mark §7 M4 row ✅ + write §20 outcome notes (use §5 findings), README status bump.
9. [ ] Commit M4 (one commit; message mirrors the M3 style: what shipped + numbers + findings).
10. [ ] Re-run full suite ×3 + AOT publish/run as pre-commit gates.

## 7. Standing facts for whoever continues

- **Machine-learning rules the codebase enforces** (stable C#, no LangVersion=preview):
  no `nint`/`nuint`/pointer expressions inside async methods, no `await` in `unsafe`-annotated
  classes → async traffic uses `long` handles; pointer math lives in SYNC `unsafe` helpers
  (`MsgBuf`, `Native`, staging). See DESIGN §18.
- Ring discipline: read sizes from `ReserveContiguous(...).Length` (contiguous), never total Free;
  defrag = snapshot-to-scratch + `Clear()` + restage (in-place moves REORDER wrapped data).
- Threading model (BCL): conn = reader task + writer task (claim-wake B11); router = COW snapshot
  `Volatile` root, writer lock only on SUB/UNSUB/conn-close (O(subs) rebuilds, ceiling ~10⁴, §13.1
  risk). Reclamation = settle-delay sweeper + gate counters (mini-epochs).
- Delivery = router encodes COMPLETE DELIVER frames (inline subject/reply refs — §5 echo rules)
  on the PUBLISHER thread; writer tasks never touch router state.
- Wire test discipline: PROTOCOL.md §12 frozen vectors + `tools/Bellows.GenGoldens` regenerate;
  encoder-drift tests fail loudly if layout changes.
- Useful commands:
  - `dotnet test tests/Bellows.Tests -c Release` (117 tests, ~4 s serial by design)
  - `dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke` → 52/52
  - bench: see §4 reproduce line; `--sub-conns 0` = ingest-only; `--subject X` for parallel benches (NEVER share a subject across bench processes — conservation math breaks)
  - kill leftovers: `pkill -x Bellows.Cli` (exact match ONLY)
- Stray state: /tmp/opencode has probe projects (ringrepro — KEEP it, it's the ring-semantics repro
  harness; mmprobe*/probe3 = language-rule probes) and bench logs. No daemons should survive the
  session; verify `pgrep -x Bellows.Cli` is empty when idle.
