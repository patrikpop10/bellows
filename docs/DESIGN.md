# Bellows — A NATS-Compatible Messaging Broker on Anvil

> Status: **v1 plan approved for repo shape — pending design approval** · Working name: `Bellows` (the forge's air supply; rename freely)
> Target: `net11.0` · Native AOT · Linux x64 primary (Windows x64 best-effort) · standalone repo consuming
> **`AnvilSharp.Toolkit` from nuget.org** (not a vendored copy — see B1)
> Companion to the toolkit design contract: [anvil/docs/DESIGN.md](https://github.com/patrikpop10/anvil/blob/main/docs/DESIGN.md).
> This document designs an **application** built from the frozen v0.1.x toolkit surface, not new toolkit
> modules. Anything Bellows needs that Anvil lacks is built app-side first, upstreamed later only by
> the toolkit's change-note rule (anvil DESIGN §10).

---

## 1. Product definition

A single-binary, stateless pub/sub message router with **NATS-comparable semantics** but its own
wire protocol — **BWP (Bellows Wire Protocol)**, a compact binary framing: clients connect over TCP,
publish to **subjects**, and subscribers receive fan-out copies with **wildcard matching** (`*`, `>`)
and **queue groups** (load-balanced delivery). Request/reply comes for free from the same primitive
(reply subject on the message). Millisecond-free routing, no disk, no queues that grow unboundedly.

### In scope for v1 (mirrors gnatsd "core server")

| Feature | Notes |
|---|---|
| **BWP v0** (own binary protocol) | `HELLO / START / WELCOME / PING / PONG / REG / SUB / UNSUB / PUB / DELIVER / CLOSE` + capability negotiation — NATS-comparable semantics, not the NATS wire (§2 B2) |
| Subject wildcards | `*` single token, `>` trailing, trie-based match |
| Queue groups | round-robin within `(subject, group)`, per-delivery |
| Request/reply | reply subject routing; no server-side machinery needed |
| Client limits | `max_payload`, `max_subscriptions`, ping interval/timeout enforcement, auth timeout |
| Slow consumer detection | bounded per-connection delivery ring; overflow ⇒ connection close (NATS `max_pending` semantics) |
| Auth | token + username/password inside `START`; TLS deferred (§12) |
| Ops | `/varz`-style stats (plain text or hand-rolled JSON), `/healthz` HTTP on a second port |
| Graceful shutdown | stop accept → drain writers → close, bounded time |

### Explicit non-goals for v1 (each is a separate product surface in NATS)

- **JetStream / persistence / at-least-once** — Bellows is fire-and-forget like core NATS. This is the
  single biggest scope decision; it keeps the broker 100% in Anvil's unmanaged, zero-disk world.
- **Leafnodes / gateways / adaptive heartbeats / $SYS telemetry streams** — stay out even of the
  near roadmap. Core **route clustering moves into scope with M9** (change note §15): static mesh,
  at-most-once, one account — NATS-core semantics, not the platform menu.
- **TLS, MQTT, $SYS telemetry streams, adaptive heartbeats, no-responders hints**. (WebSockets was on
  this v1 non-goals list; it shipped post-1.0 as an opt-in native `--ws-port` lane — §26.)

### Why a native binary protocol (comparable, not compatible)

NATS wire compat buys an ecosystem — but only if we *want* to be a NATS drop-in. Owning the frame
format instead aligns the protocol with what the toolkit is actually good at, and removes the
protocol's real costs:

- **Subject aliasing kills per-message string work.** `REG` maps a subject string to a connection-
  scoped `u32` alias once; `PUB`/`DELIVER` carry the alias. Routing never parses or hashes a subject
  string on the hot path — the intern table (B8) becomes a per-connection alias→id resolution, and
  the wire header for a publish is a fixed 12-byte struct. Text NATS re-sends subject bytes every PUB.
- **Anvil's codec layer fits exactly.** Fixed-size hot headers via G2 `[NativeStruct]` generated
  codecs, varints for cold fields, `BinReader` zero-copy cursors over the connection ring — the
  text protocol forced a hand-rolled span parser and left `BinReader/BinWriter` mostly unused.
- **Binary-safe and capability-negotiated.** Subjects aren't limited by printable/`\r\n` edge cases;
  HELLO/WELCOME negotiate max payload, alias limits, batching, auth methods — versioned from day
  one instead of protocol-archaeology compat flags.
- **Room for batching.** `MPUB` (many messages, one frame) can amortize framing and (later, under
  the epoll engine B5) syscalls — impossible per-message in text NATS without header tricks.

What we deliberately give up and how it's mitigated:

| Loss | Mitigation |
|---|---|
| No nats.go/rs/CLI clients or `nats bench` | Ship `src/Bellows.Client` (AOT-friendly, shares the codec package) + `tools` bench CLI **as first-class deliverables** (new M1/M2) |
| Conformance is self-referential | The protocol spec (`docs/PROTOCOL.md`) + a **shared golden wire corpus** exercised by both server and client test suites; JIT↔AOT interop matrix; mutation fuzz on both decode paths |
| Ecosystem onboarding cost | Semantics stay NATS-mappable (subjects/`*`/`>`/queues/inboxes) so porting is mechanical; the retained NATS text parser (M0) seeds an optional **ingest bridge** in v1.x, not v1 scope |

---

## 2. Design decisions (ADR summary)

| # | Decision | Rationale |
|---|----------|-----------|
| **B1** | **Standalone repository (`bellows`), standalone solution; Anvil consumed as the published `AnvilSharp.Toolkit` NuGet package** (central `Directory.Packages.props`, pinned, currently 0.1.2) | Product and library have different release cycles, CI, and issue surfaces — the app must not squat in the toolkit repo. The hard boundary keeps the frozen toolkit API honest: Bellows can't sneak a private knob into Anvil; every gap becomes a real upstream proposal. Doubles as the permanent live proof of the toolkit's "consumer from NuGet, AOT-clean" story (anvil M6 §17.2). Dev escape hatch for genuine toolkit bugs: `dotnet pack ../anvil -o .feed` + local-source restore (never committed as the primary source). Package bumps are deliberate commits in lockstep with toolkit releases. |
| **B2** | **BWP — own binary wire protocol with NATS-comparable semantics; explicit non-goal to be wire-compatible** | Rationale + trade-off table in §1. Consequences that flow through this doc: client SDK and bench CLI become v1 deliverables (M1/M2), conformance becomes a shared golden-corpus problem (§9), and the protocol layer is Anvil-codec-native (G2 structs + `BinReader/BinWriter`) instead of a hand-rolled text state machine (B12). |
| **B3** | **Routing happens inline on the connection's read path** (like gnatsd), not through a central dispatcher thread | One fewer cross-thread hop per message (~100 ns is the whole margin at 10 M msg/s); the registry read side is lock-free (§5) so inline routing doesn't serialize readers. Fan-out cost = one `MpMcRing.TryEnqueue` per matching subscription — exactly the handoff the Vyukov ring is built for. |
| **B4** | **Shaped like this: `K` I/O workers, each connection owned by exactly one worker for read *and* write; other workers may *enqueue* to a connection's bounded `MpMcRing<MessageRef>`** | Ownership keeps per-connection buffers (`ByteRing` read side, write-staging side) single-threaded — legal under Anvil's threading rules (USAGE §8.1). Cross-thread delivery uses the one primitive the toolkit blesses for N+M: bounded Vyukov ring, `false` = backpressure signal (memory-model §3). Capacity per connection = configurable `max_pending` (default 512 messages / 8 MiB bytes). |
| **B5** | **Two-phase I/O engine, decision gate at M3: (a) BCL `System.Net.Sockets` async + worker tasks, (b) custom `epoll`/`eventfd` reactor over raw fds via `Anvil.Interop.Libc`** | (a) ships in week one, AOT-safe, zero new syscalls code. (b) is where NATS-class numbers live (pinned cores, `writev` payload gather, no BCL async machinery on the hot path) but is a real engineering budget. We pick with **measurements at M3** (parser+router+ring microbench in isolation), not belief. The `IConnectionTransport` seam (§6) makes the swap an M3-sized change, not a rewrite. |
| **B6** | **Payloads are refcounted native blocks** (`MsgBuf`: 32-byte header `{refs, len}` + payload, allocated from a size-classed free list over `IPageAllocator`) | A published message fans out to N subscriber rings; nobody copies the payload until a writer stages it to a socket. Producer allocates one block, `refs = 1 + matches` handed out during fan-out (plain stores — the ring's release-write publishes), each writer decrements after staging, last release returns it to the free list. Interlocked refcount on a padded word is the only cross-thread atomic the hot path pays. Chosen over Anvil epoch reclamation (phase 2 in the toolkit) precisely because it is simple and provable: the ring *is* the reference (memory-model §1's "payload outlives via owner-level sync" rule, made concrete by the count). |
| **B7** | **Subscription registry = copy-on-write snapshot** — immutable per-publish view containing { `FlatMap<ulong, SubList, U64>` exact map + wildcard radix trie over interned subject ids }; writer lock serializes SUB/UNSUB, readers `Volatile.Read` the root word | Subscriptions are written O(1) per client action but read on *every* message — a read-mostly problem, and COW gives wait-free reads with zero locks (no concurrent map needed; Anvil's v1 FlatMap is explicitly single-threaded, DESIGN §4.5 non-goal — we honor that instead of fighting it). Rebuilding the whole trie per sub-change is O(total subs); fine to ~10⁴ subs per account. Sharding by account, and swapping to "patch + version nodes" only if a benchmark shows rebuild pain (documented risk §13). |
| **B8** | **Subjects are interned to numeric ids; BWP carries per-connection *aliases*, never strings, on the hot path** — `REG` binds subject→conn-scoped `u32` alias (backed by a global read-mostly `FlatMap<Utf8Key, ulong>` intern table, key bytes in a registry-lifetime `Arena`); `PUB`/`DELIVER` reference aliases | Routing math is pure integer work from wire to trie probe; subject bytes touch the server exactly once per (connection, subject). `Utf8Key`'s borrow contract (USAGE §10.1 caveat) is honored structurally: interned bytes live in an arena the process never rewinds. |
| **B9** | **Message descriptor crossing rings is a 32-byte unmanaged struct**: `{ MsgBuf* ptr; uint subjectId; uint replyId; ushort sid; flags }` — reply subject travels as an interned id, expanded to bytes at encode time | USAGE §8.3: `T` crossing threads must be `unmanaged`. Interning both sides keeps the descriptor fixed-size and inline in the ring (Vyukov cells store `T` in place, no reclamation). |
| **B10** | **Backpressure = connection-level, never broker-level** | `TryEnqueue` false ⇒ mark slow consumer, emit `-ERR 'Slow Consumer'`-equivalent close (NATS behavior), decrement refs for undelivered matches. There is no unbounded structure anywhere in the process: rings bounded (B4), payloads freed by refcount (B6), arenas pooled. Memory is bounded by `connections × max_pending` + in-flight, computable at startup. |
| **B11** | **Writer wake: spin→park per worker, not per connection** | Per-connection parked threads don't scale; per-worker does. Phase (a) BCL mode: each connection has exactly one *task-based* drainer guarded by a CAS claim bit (drain-until-empty + rescan), MpMcRing needs no waiter API (memory-model §3 says non-blocking by design). Phase (b) reactor mode: `eventfd` per worker + ring poll. `SpscRing`'s existing Dekker park protocol is the written reference for the hybrid wait; the reactor gets its own memory-model section before merge (DESIGN §9.1 discipline applied to app code). |
| **B12** | **Codec = Anvil-native binary framing: G2 `[NativeStruct]` fixed headers + varint/text fields, `BinReader`/`BinWriter` cursors over `ByteRing` windows; no `System.IO.Pipelines`, no reflection, no string allocs on the hot path** | Frame = `u32 len │ u16 kind │ u8 flags │ u8 reserved │ body`. Hot frames (`PUB`/`DELIVER`) decode in O(1) from generated fixed structs — no scanning at all; cold frames stream varints. The M0 NATS text parser stays in-tree as a tested reference module for a future ingest bridge (§15). Toolkit D12 says rings are the pipeline substrate — Bellows is the proof. |
| **B13** | **GC stays out of the hot path but is not abolished**: connections and their managed state are ordinary GC objects from `ObjectPool<Conn>`; everything message-shaped is native (B6/B9) | 100k idle connections of managed state is background-GC noise; per-message GC alloc is a throughput killer. Anvil's own stance (DESIGN §5 "GC under AOT") applies: small managed footprint, off-heap data. Gate: hot-path benches show 0 B/message allocated. |
| **B14** | **No reflection anywhere: HELLO/START are typed BWP frames (G2), config is CLI/env, `/varz` gets a hand-rolled JSON *encoder* (static field list)** | `DisableRuntimeMarshalling` + trim-as-errors kill anything reflective at build. The protocol pivot (§1) removes JSON from the wire entirely — capabilities are binary fields; the only human-readable surface left is the ops endpoint. |
| **B15** | **Stats via padded counters + periodic snapshot** (the `[Counter]` pattern from Anvil G5, replicated app-side): msgs in/out, bytes, fanout ratio, slow-consumer closes, ring saturation, p50/p99 enqueue-latency histograms (fixed-bucket, per-worker) | DESIGN §5 diagnostics rule: no logging framework, no events; cheap counters, operator-visible at `/varz`. Histograms in fixed native buckets — allocation-free by construction. |

### BWP v0 sketch (normative spec lands at M1 as `docs/PROTOCOL.md`)

Framing (all frames): `u32 frameLen │ u16 kind │ u8 flags │ u8 reserved │ body[frameLen-4]`.
Strings are `u16 len │ bytes` (binary-safe); cold integers are LEB128 varints; hot headers are fixed
G2 structs, LE. One frame == one `BinReader` cursor; readers never scan for delimiters.

| Kind | Direction | Body (conceptual) | Notes |
|---|---|---|---|
| `HELLO` | server→client | version, caps bitmap, serverId, maxPayload, pingInterval/timeout, aliasMax | sent immediately on accept |
| `START` | client→server | clientInfo, auth (token / user+pass), requested caps | auth-timeout applies before this |
| `WELCOME` | server→client | connId, granted caps, heartbeat params | closes the handshake; errors via `CLOSE` |
| `REG` | both | alias `u32`, subject bytes | binds conn-scoped alias → subject (B8); immutable while bound |
| `SUB` | client→server | sid `u32`, subject (alias or inline), queue (alias or inline) | inline forms exist for one-shot subjects |
| `UNSUB` | client→server | sid, maxMsgs `u32?` | NATS-style graceful tail |
| `PUB` | client→server | subjAlias, replyAlias `u32`, flags, bodyLen, payload bytes | **fixed 12-byte header — the hot path** |
| `MPUB` | client→server | count, entries[] | optional cap; batched publishes (v1.x) |
| `DELIVER` | server→client | sid, subjAlias, replyAlias, flags, payload | what fan-out enqueues into `DeliverRing` |
| `PING`/`PONG` | both | opaque `u64` | heartbeat; server enforces interval/miss |
| `CLOSE` | both | reason `u16`, message | replaces NATS `-ERR`; slow consumer, auth fail, drain |

Semantics carried from NATS (the "comparable" part): token-subject model with `*`/`>`, queue groups,
inboxes as plain subjects for request/reply, at-most-once delivery, server stateless. Everything else
(alias scope, caps negotiation, batching, close reasons) is BWP's own design space.

---

## 3. Architecture overview

```
                        acceptor (1 task, or reuse listener fd in reactor)
                          │ assigns conn → worker[i] (round-robin / least-loaded)
                          ▼
   TCP ──► WorkerThread[i] (owned connections c₁…cₙ)
           │
           │  READ PATH (inline, B3):
           │    socket bytes ─► c.readRing (ByteRing, 64 KiB)
           │    decode frame (B12): REG/SUB/UNSUB → mutate registry (writer lock)
           │                      PUB  → route:        (fixed 12-byte header — decode, don't parse)
           │                        alias ─lookup→ subjId (B8, O(1) per-connection table)
           │                        payload ─copy→ MsgBuf (B6, from pool)
           │                        registry.match(subjId) (B7, lock-free)
           │                        for each matching sub:
           │                          refs++ ; sub.conn.deliverRing.TryEnqueue(desc)  (B4/B9)
           │                          (queue group: pick one member, round-robin)
           │
           │  WRITE PATH (claim bit or reactor wake, B11):
           │    drain deliverRing ─► encode DELIVER frame (BinWriter + G2 header)
           │                      ─► socket write (gather / coalesced)
           │                      ─► MsgBuf.release()
           │
           ▼
   COW Registry (per account): root word ──► { FlatMap<ulong,SubList> exact
                                              Trie{WildcardToken,GT} }
   Intern Table: FlatMap<Utf8Key,ulong> + registry-lifetime Arena<Utf8Key bytes>
   MsgBuf pool:  size-class free lists over PageAllocator.System
```

Single-threaded view of a message's life: **read buffer → interned id → one native payload block →
refcounted handoff → writer task → socket**. Copies: exactly one (socket→readRing), plus one at
final staging (ring→write buffer, skippable later for zero-copy writev under B5b). NATS pays the
same copies; we're structurally parity, the win must come from the allocator/ring/match tiers.

---

## 4. Component inventory — what ships where

| Component | Built from | New code |
|---|---|---|
| `FrameCodec` (BWP) | `BinReader`/`BinWriter` cursors, G2 `[NativeStruct]` headers | frame kinds, fixed hot headers, varint cold fields, handshake state (§2 sketch → `docs/PROTOCOL.md`) |
| `Encoder` (client-side mirror) | `BinWriter` over write ring | DELIVER/PING/HELLO framing, alias table plumbing |
| `AliasTable` | per-connection `FlatMap<u32,SubjId>` | REG binding, inline-subject escape hatch |
| `InternTable` | `FlatMap<Utf8Key,ulong>`, `Arena`, RwLock-stripe or lock+swap | id issuance, collision audit test |
| `Router` | `FlatMap<ulong,SubList,U64>` + trie, COW root | trie node types (arena-backed), match iteration as ref-struct cursor, queue-group RR counters |
| `DeliverRing` | `MpMcRing<MessageRef>` per subscription-connection | byte-weighted admission (bytes counter, PaddedLong) |
| `MsgBuf` | `IPageAllocator` blocks, free list (tagged `LockFreeStack` shape or per-worker lists + steal) | 32-byte refcount header, Interlocked add/release, poison fill in debug |
| `Conn` | `ObjectPool<Conn>`, `ByteRing` read, write staging | state machine (auth/limits/sids), claim-bit drainer |
| `Server` | `System.Net.Sockets` (phase a) | accept loop, worker pool, config, lifecycle, `/varz` mini-HTTP |
| `Bellows.Client` | shared codec (`FrameCodec`), own `REG` alias cache | Connect/Subscribe/Publish/Request API, reconnect+re-subscribe, heartbeat — **a real product surface now (B2), not a test helper** |
| `Bellows.Cli` | client library | `bell pub/sub/request/bench` — our `nats bench` equivalent, AOT |

Everything in the right-hand column is app code. If two of these (MsgBuf, COW registry) mature well,
they're natural Anvil phase-2 candidates — but the toolkit stays frozen for v1.

---

## 5. Threading & ownership map (the discipline that keeps Anvil legal)

| Structure | Owner | Cross-thread mechanism |
|---|---|---|
| connection read ring | its worker | none (single) |
| connection write staging | its worker (claim bit ensures one drainer in BCL phase) | — |
| `deliverRing` | *shared*: any worker produces, owner consumes | Vyukov seq tags (memory-model §3) |
| `MsgBuf` payload | shared, refcounted | Interlocked refs; ring edge = happens-before (B6) |
| registry snapshot | writer lock (admin path) publishes | Volatile root swap (B7) |
| intern table | stripe locks; readers on the same COW pattern | Volatile root swap |
| arenas | thread-local (`ThreadLocalArenas`) for scratch; one immortal for interned keys | never crossed raw |
| stats counters | per-worker padded, summed on read | plain Volatile reads (advisory) |

Disposal follows USAGE §8 rule 5: server shutdown joins workers, then tears down pools; leak canary
asserts `NativeBlock.LiveBlocks` returns to baseline after churn tests.

---

## 6. I/O engine seam (the B5 hedge made concrete)

```csharp
interface IConnTransport            // the ONLY per-connection I/O abstraction
{
    ValueTask<int> ReadAsync(Memory<byte> dst, CancellationToken ct);
    ValueTask      WriteAsync(ReadOnlyMemory<byte> src, CancellationToken ct);
    // phase (b) impl adds: ValueTask WriteGatherAsync(ReadOnlySpan<(nint, nuint)>); 
}
```

M1–M2 run entirely on `SocketTransport` (BCL). M3's benchmark gate decides whether `EpollTransport`
(raw fd via `SafeHandle.DangerousGetHandle` + `Anvil.Interop` P/Invoke of `epoll_create1/ctl/wait`,
`eventfd`, `writev`, `sched_setaffinity`) is worth its line count. The parser, router, rings, MsgBuf
are identical in both worlds — that's the point of the seam. (If (b) wins, a `docs/memory-model.md`
addendum for the reactor lands before merge, toolkit-style.)

---

## 7. Milestones

| Milestone | Deliverable | Gate (all must pass before next) |
|---|---|---|
| **M0 — Scaffold** ✅ | Standalone `bellows` repo (B1): `src/Bellows` classlib + Tests/AotSmoke/Bench projects, slnx, CI; a complete wire parser (NATS text) proving build/fuzz/AOT machinery end-to-end | ✅ 59 unit + 50 k-iter fuzz + executed AOT smoke; 0-alloc bench verified. Superseded protocol (§15): parser kept in-tree as reference + bridge seed |
| **M1 — BWP spec + codec** ✅ | `docs/PROTOCOL.md` (normative v0 + frozen §12 vectors), G2 wire structs + frame codec both directions, handshake/ping/close, `Bellows.Client` core (connect/sub/pub/request over TCP), golden corpus + GenGoldens tool | ✅ 96 unit (29 wire + 8 live loopback); 100 k-iter fuzz caught a u32→int gate bypass (§17); AOT smoke: real handshake + echo + MsgBuf (50/50); codec 13 ns encode / 8 ns decode / 0 B |
| **M2 — Loopback echo** ✅ | `IConnTransport`/`SocketTransport`, `Server` + `Conn` (ByteRing read side, MpMcRing delivery, refcounted native `MsgBuf` pool), full frame plumbing with negotiated limits, `bell serve/sub/pub/req/ping/bench` CLI | ✅ 96 unit incl. live loopback + auth paths; leak canary green (`LiveBlocks` diff + pool debt); `bell bench` round-trips — 190 k msg/s JIT / 333 k msg/s from the AOT binary itself (§18) |
| **M3 — Router core** ✅ | `InternTable` (arena + SwissTable, tokens pre-interned per alias), COW `RoutingSnapshot` (exact `FlatMap` + wildcard trie + stable queue-group objects), cross-conn `MsgBuf` fan-out via per-target rings, tail-unsub, DUPLICATE/MAX closes, `HasMatchingSubscriptions` probe, writer burst coalescing | ✅ **1.46 M deliveries/s** (256 B loopback, ×4 fan-out, 8 publishers, conservation exact, p50 2.2 ms); 117 unit incl. churn/trie/queue/slow-consumer-policy suites; AotSmoke 52/52 incl. live router (§19) |
| **M4 — Backpressure + I/O decision** ✅ | slow-consumer policy locked (B10, both engines); epoll reactor engine (Native bindings, SO_REUSEPORT workers, writev gather, eventfd wakes, optional pinning); cross-engine `IDeliveryTarget` seam; client `PublishBatched/Flush` + `SubscribeRaw` lanes; engine-parameterized suite; bake-off vs BCL and gnatsd | ADR recorded §20: **BCL stays default, reactor ships opt-in** (+25–30 % at pipeline depth, Linux-only, ≤1 KiB within 1.2× of gnatsd, 2.4× behind at 256 B fan-out — §8's ≥5 M aggregate gate **missed**, best cell 3.85 M/s exact, full tables `docs/BENCHMARKS.md`); 126 unit incl. 9 reactor cells; AotSmoke 56/56 (§20) |
| **M5 — Ops surface** ✅ | `/varz`+`/healthz` mini-HTTP (no framework, hand-rolled static JSON), B15 fixed-bucket latency histograms on both engines, graceful drain (SIGTERM → stop accept → backlog → `CLOSE(Shutdown)` → FIN, both engines), client `AutoReconnect` with full subscription replay (sids stable, queues preserved), flag>env>default config, `docs/OPS.md` (systemd unit, memory formula, slow-consumer loop) | ADR §21: ops port ships DISABLED by default (data-plane isolation beats convenience; healthz has no in-band equivalent). Gate: 8-min churn soak clean (RSS plateau, zero outstanding, p99 stable) + SIGTERM drain live-check ✅; **the §7 12-h soak is scheduled as the M6 entry run, not waived** |
| **M6 — Hardening & 1.0-rc** 🚧 | fuzz soak harness + wire-abuse fuzzer (`tools/Bellows.Stress`: `fuzz` 80 M iters both decoders PASS, `wire` garbage-over-sockets PASS, `churn` 10 k-conn PASS w/ exact conservation); `docs/MEMORY-MODEL.md` (every cross-thread edge fence-tabled); CLI publishes NativeAOT (2.7 MB, baseline ISA) + JIT↔AOT interop green; CI matrix: ISA-masked legs (no-AVX-512/2/AVX) + linux-arm64 AOT leg + stress jobs; hot-path gate measured: reactor **0.45 B/delivery** (floor noise), BCL 22 B/delivery (async socket machinery — documented, not hidden); `docs/USAGE.md` | suite 133/133; fuzz/churn/wire gates PASS locally; remote CI legs: ISA-matrix (6/6), build-test ×2, interop, stress, win/arm64/x64 AOT smokes ALL GREEN on main — and the arm64 run exposed the per-arch `epoll_event` ABI bug (§23/MEMORY-MODEL R5) the matrix exists to catch. **Final gate: 12-h soak** — first run's evidence lost to a `/tmp` wipe (reboot, 2026-12-19); harness now repo-resident (`scripts/soak.sh`, artifacts in `soak-artifacts/`), re-running since 2026-12-22 00:05 against the shipped artifact `0.1.4+23b84c2` (steady flow + 64-way churn + 60 s `/varz` telemetry + self-heal + SIGTERM drain rc==0 assertion) — **that run ended at 01:22 when the machine powered off**: 77 min, 169 telemetry rows, no drain/completion marker in `soak-20261222-0005.meta`, so it does NOT satisfy the gate. What the partial data does establish: `pool_outstanding=0` on every row, `delivered == publishes` exactly, zero slow/protocol-error/auth deltas, and `native_live_blocks` as a **sawtooth with a stable floor** (climbs ~+359/row with the churn cycle, resets to ~615–650 — retirement working, not a leak), while RSS floors crept 36.9→46.9 MB across cycles (the §4 caveat still unexplained). Harness since hardened (`SOAK_SECONDS` test hatch, readiness gate before the flow subscriber, `/proc`-state watchdog replacing the self-matching `pgrep`, `sub_restarts` column) and validated by a 150 s run: drain rc=0, `delivered==publishes` every row. **Gate stays open** pending one uninterrupted 12-h window: RSS plateau (intern-arena growth exempt by §4 formula), `pool_outstanding`→0 at quiescence, zero slow/perr/auth deltas, drain 0 |
| **M7 — Release engineering** ✅ | GitHub Releases pipeline: tag push → publish NativeAOT artifacts (`bell-<os>-<arch>.tar.gz` per platform: linux-x64, linux-arm64, win-x64) + SHA-256 `checksums.txt` + generated CHANGELOG from commit log; version stamped from git tag into binary (`bell --version` → tag + commit); CI downloads each published asset and runs it (`bell serve` → `bell ping` → clean SIGTERM drain) | a `vX.Y.Z` tag yields a release whose assets all self-verify in CI; `bell --version` matches the tag; checksums published and verified; no manual steps |
| **M8 — Portability across machines (AOT matrix)** ✅ | the §9 ISA story turned into per-machine evidence: x86-64 builds at v1/v2/v3 instruction-set baselines + linux-arm64; ISA-masked runs (Simu/BIOS-style `Anvil.Interop` mask overrides, mirroring Anvil §11.2 playbook) prove the SIMD ladder falls back instead of faulting; real-hardware spot checks — at least one no-AVX2 x86 box (or VM) and one ARM64 (cloud runner / Pi / qemu-aarch64-user as last resort, labeled honestly); results + reproductions in `docs/PORTABILITY.md` | every matrix cell: `bell serve` starts, AotSmoke passes, live loopback handshake+fan-out+drain clean; zero SIGILL/SIGSEGV on masked runs; PORTABILITY.md lists CPU features per cell, glibc floor, known-untested gaps. **GATE MET** (§24): 43 cells × {native AVX2 host, qemu CPUID-verified core2duo/Nehalem/Haswell} × {default, v2, v3, v4} — every at-or-above cell runs 58/58 + live serve/ping/pub-sub/drain rc=0, every below-floor cell refuses with rc=134 **and** the gate message (message asserted, because an unhandled test abort shares that code), zero SIGILL anywhere; shipped floor measured as **x86-64-v2** and shown to be the toolchain's (the JIT lane refuses the same CPU, so no old-hardware fallback exists). CI: `portability-matrix` leg green on main (run 51069131387, 16/16 jobs after one re-run of an unrelated runner-starvation `TailUnsub` flake — §23/§24 family, which drove the named-`WaitUntil` refactor). **Residual gaps, named in PORTABILITY §6 rather than closed:** v4-POSITIVE needs real AVX-512 silicon (qemu TCG masks AVX-512 even on its Cascadelake model, verified by raw CPUID, so it cannot substitute); no pre-2008 physical box (sub-v2 refusal is emulated-only); `armv8.x-a` baselines never passed to ilc (arm64 legs build at the toolchain default, though they DO run on real arm64 runners); win-x64 ISA ladder unattempted |
| **M9 — Clustering (route mesh)** ✅ | the §11 hooks made real, NATS-core style: BWP `CAP_ROUTE` + a route session (`Runtime/Route`); servers dial a static mesh (`--routes host:port,…`); routes carry no client state machine — a WELCOME'd peer announcing its local subscription set (`RSUB`/`RUNSUB`, OPTIONAL-flagged additive kinds, §10 versioning) so fan-out is cross-mesh-aware without forwarding blind; per-route interest tables; **mesh-wide queue groups**; `/varz` route table + heartbeat age. **Deviation, owned:** the plan's "loop detection via the reserved 16-byte `MessageRef.origin` slot" is not what shipped, because that slot never existed — `MessageRef` is a documentation-era name and the MsgBuf header's 16 bytes are all spent on capacity/refs/len/class. Loop-freedom is structural instead: a node announces only its own local interest and never re-forwards what arrived from a peer, so no field, no header surgery and no hot-path cost are needed; §11 corrected accordingly | 3-node cluster: cross-node conservation exact for pub/sub (✅ 24 tests + a 3-process `scripts/mesh-check.sh`); new sub visible mesh-wide < 100 ms (✅ min-of-12-rounds gate); kill -9 one node mid-traffic (✅ survivor's local subscriber 200/200 with `publishes=202 delivered=202`, the dead link noticed without waiting for a heartbeat, the restarted node rejoins and serves cross-node traffic again); route flap 100× → no per-flap `LiveBlocks` drift and interest set == local set, asserted every round (✅); queue delivery balanced across nodes (✅ χ² over 4 members on 2 servers); heartbeat PING/PONG + pingMax misses → tear → backoff redial → full re-announce (✅ built here — §25 records that no interval sender existed before M9, so §15's "lifted from M5" held for the reconnect loop shape only). CI: run 51122567515 green 16/16, with the 24 cluster tests executing inside `build-test` on BOTH ubuntu-24.04 and windows-2022 (Windows reports 156 vs 169 tests purely because the epoll-reactor theory cells are Linux-only). Remaining: a multi-host mesh run (single-host proof only) |
Deferred to post-1.0, in order of leverage: **NATS ingest bridge** (revives the retained M0 text parser —
nats.go clients publishing into Bellows), TLS (`SslStream`, trim audit needed), `MPUB` batching cap,
`$SYS`-style telemetry, JetStream-lite (segmented log via `Anvil.IO.MemoryMap` —
natural but a different product), MQTT. (WebSockets moved out of this deferred list and shipped
post-1.0 as native `--ws-port` — §26. Cluster hooks — previously listed here — moved into
scope with M9.)

---

## 8. Performance targets (honest, measured on the toolkit's dev box class)

| Metric | Target | Comparison |
|---|---|---|
| Pub→sub throughput, 256 B, fanout 1, loopback | ≥ 1.5 M msg/s single server | measure `gnatsd` (its own client, as external yardstick) on same box in M4 — report both |
| Aggregate (16 cores, 8 clients × topics) | ≥ 5 M msg/s | same |
| End-to-end p50 / p99 (idle server) | < 50 µs / < 200 µs | loopback, isolated |
| Hot-path GC allocation | **0 B per message** (only connection churn allocates) | `MemoryDiagnoser` + native-stats bench pair |
| RSS @ 10 k conns × 1 k subs | bounded & predictable: Σ rings + interned keys | startup-computable upper bound (B10) |
| Binary | single ~20–30 MB AOT executable, no runtime install | publish gate |

NATS server is a very good C implementation; we will not win everywhere. The claim we defend at M4:
**within 2× of gnatsd on throughput, with .NET-developer ergonomics and a smaller binary** — and we
print the numbers even where they lose, benchmark-report style.

---

## 9. Testing strategy (inherits the toolkit playbook, adds conformance)

- **Wire corpus + fuzz**: a normative `docs/PROTOCOL.md` with a byte-exact **golden frame corpus**
  shared by the server suite, the client suite, and the AOT smoke — one source of truth per frame
  shape; byte-mutation fuzz against guard-region builds (`GuardRegionAllocator`) on every decode
  path; ISA-masked CI matrix inherited from the toolkit playbook.
- **Interop matrix**: conformance is self-referential by choice (B2), so we over-engineer it — the
  corpus drives JIT↔JIT, JIT↔AOT, and AOT↔AOT client/server combinations in CI. A protocol test that
  only one implementation interprets is a bug factory; the NATS text-bridge (post-1.0) would regain
  an external checker for the legacy surface only.
- **Conservation stress**: like `Anvil.ConcurrencyTests` — publishers × subscribers, unique stamps,
  exact-set equality; queue-group distribution χ²-style balance check; slow-consumer churn under
  saturation (expect closes, never losses-before-close or dups).
- **Leak/soak**: `NativeBlock.LiveBlocks` baseline diffs, MsgBuf free-list integrity counters, 12 h soak
  with connect churn + subscribe churn.
- **AOT**: app publishes AOT in CI and runs its own smoke tier (parser + fanout over loopback under
  `--instruction-set x86-64-v3`).

---

## 10. Repo layout & build

Standalone repository `bellows/` (sibling of `anvil/`), consuming `AnvilSharp.Toolkit` +
`AnvilSharp.Toolkit.CodeGen` as pinned packages (B1):

```
bellows/
├── Directory.Build.props        # same discipline as anvil: net11.0, unsafe, DisableRuntimeMarshalling,
│                                # AOT/trim analyzers, warnings-as-errors (Release)
├── Directory.Packages.props     # AnvilSharp.Toolkit 0.1.2, xunit, BDN — central pinning
├── Bellows.slnx
├── src/
│   ├── Bellows/
│   │   ├── Bellows.csproj       # core classlib (Protocol/Routing/Transport/Runtime namespaces)
│   │   ├── Protocol/            # FrameParser ✅(M0, reference) → BWP FrameCodec (M1)
│   │   ├── Routing/             # InternTable/AliasTable, Registry (COW), Trie, SubList (M3)
│   │   ├── Transport/           # IConnTransport, SocketTransport, EpollTransport?    (M2/M4)
│   │   └── Runtime/             # Server, Conn, Worker, MsgBuf pool, Config, Stats    (M2–M5)
│   ├── Bellows.Client/          # client SDK: connect/sub/pub/request, reconnect      (M1)
│   └── Bellows.Server/          # thin exe host (Main → config → Server.RunAsync)     (M2)
├── tools/Bellows.Cli/           # `bell pub/sub/request/bench` — load tools (AOT)     (M2)
├── tests/
│   ├── Bellows.Tests/           # xunit: goldens, fuzz, replay  (M0 ✅) + conformance  (M1+)
│   └── Bellows.AotSmoke/        # PublishAot exe, executes parser hot paths           (M0 ✅)
├── bench/Bellows.Bench/         # BenchmarkDotNet: JIT job + AOT job                   (M0 ✅)
├── docs/DESIGN.md               # this file
└── .github/workflows/ci.yml     # build+test × ubuntu/windows, AOT smoke, (M1:) nats-cli conformance
```

Server exe + CLI split out of the core classlib as soon as they exist (M1/M2) — tests reference the
classlib directly, the smoke/bench projects prove the AOT publish story the same way anvil's do.
The xunit host is JIT-only (reflection, same as Anvil §11/D11); AOT coverage lives in the smoke exe.

---

## 11. Cluster-readiness hooks (cost of a boolean today, not a refactor tomorrow)

Single server, but we keep gnatsd's later options open by *not designing them away*: the registry is account-keyed (one account today), and `IConnTransport` treats "route" as just another connection type with no client state machine. **M9 correction, recorded where the claim lives:** this section also asserted that `MessageRef` carries "a 16-byte origin slot (unused, zeroed)" and that the slot would become the loop filter. It never existed — `MessageRef` is a documentation-era name, the delivered unit is a raw `MsgBuf` handle whose 16-byte header is fully spent on `capacity/refs/len/class`, and nothing in the tree referenced the slot. M9 obtained loop-freedom structurally instead (announce only local interest; never re-forward a message that arrived from a peer), so in a full mesh one hop always suffices and no per-message tag is needed. Two of the three hooks here were real and paid off — the route-as-connection shape is exactly why clustering is an additive §10 protocol version rather than a transport fork, and the account key is the mesh scope — while the third was a wish stated as a fact. A plan that assumes its own placeholders is the failure mode this note exists to mark: verify a hook exists before pricing a milestone on it.

---

## 12. Security posture for v1

Token/user-pass auth (constant-time compare, carried in `START`), max payload enforced pre-allocation
(never trust the wire length as an allocation size without an upper bound first — codec rejects
> max_payload before buffering), auth-timeout (default 1 s) closes silent pre-`START` sockets,
per-connection byte/message rate caps optional, bind-address config, no reflection, no dynamic codegen.
TLS deferred with a written reason (`SslStream` trim/AOT audit is its own milestone). DoS: bounded
everything (B10) is the real answer.

---

## 13. Risks & mitigations

1. **COW registry rebuild churn under SUB-storms** (thousands of subs racing at startup) → write-side
   batching (coalesce mutations within a spin window), shard by account, measure at M2; fallback design
   is node-patching with epoch-free RCU-like double-buffer.
2. **BCL async wake latency** (phase a) caps p99 → exactly what the M3 bake-off measures; seam (B5)
   makes the reactor swap cheap; don't pre-optimize.
3. **`MsgBuf` refcount bugs = use-after-free** → debug poison-fill, `ANVIL_LEAKCHECK`-style build for
   the app, conservation stress as the regression net; release-after-ring-drain invariant documented
   in an app-level memory-model section.
4. **`Utf8Key` borrow lifetime** (the known sharp edge) → interning into the immortal arena is the
   structural fix; a dedicated test asserts keys survive full intern-table growth/rehash.
5. **MpMcRing saturation semantics**: `false` must never mean "drop silently on a healthy conn" →
   byte-weighted admission + slow-consumer close makes every drop a policy decision with a counter.
6. **Weak-memory correctness (ARM64)** → all cross-thread publishes via release writes into ring cells
   (already the Vyukov contract); COW root swap via Volatile; reactor/claim-bit protocol documented
   before merge, stress runs in CI like the toolkit's.
7. **Scope creep toward JetStream** → this document is the contract; persistence needs its own design doc.

## 14. What approval means

Approving freezes: v1 feature list (§1), decisions B1–B15, the threading ownership map (§5), the M3
bake-off gate, performance targets (§8), and non-goals (§1, §12). Implementation may refine internals
freely; any deviation shows up here as a change note — same rule the toolkit runs on.

Open questions for the product owner: name (`Bellows` OK?) and whether the §8 targets match ambition.
**Settled:** repo shape (standalone, NuGet-consumed — B1) and protocol shape (own binary BWP,
NATS-comparable semantics but *not* wire-compatible — B2, change note §15).

---

## 15. Change notes

### 2026-12-18 — roadmap expansion (M7 release engineering, M8 portability matrix, M9 clustering)

Product direction: the single-node broker is proven (M0–M5); the roadmap grows three milestones so
the thing ships, runs anywhere, and scales.

- **M7 (binaries in the repo's GitHub Releases)** — tag-driven artifact pipeline, checksums,
  version-in-binary, CI consumes its own published assets. The release becomes a tested artifact.
- **M8 (AOT on different machines)** — §9's ISA discipline expanded from "codec paths" into an
  honest per-machine matrix: instruction-set baselines, masked fallback runs, at least one real
  old-x86 and one real ARM64 execution. Output is `docs/PORTABILITY.md`, including what stays
  untested (named, not implied).
- **M9 (clustering)**: supersedes the v1 "one process, one logical account" non-goal for the
  *route layer only* (§1 rewritten; leafnodes/gateways stay out). Scope is NATS-core mesh
  semantics — static route list, subscription announcements over `CAP_ROUTE` routes, loop
  detection on the reserved §11 origin slot, at-most-once end-to-end. **Heartbeat is a
  first-class requirement**: routes run the same interval PING/PONG + `pingMax`-miss contract as
  client sessions (advertised via HELLO); a missed route tears and re-dials with backoff, and the
  full announcement set replays on reconnect — the M5 client `AutoReconnect` state machine lifted
  to server↔server, deliberately the same code shape so the wire's liveness semantics live once.
  Queue groups become mesh-wide.
- Sequencing: M6 (hardening, incl. the deferred 12-h soak) unchanged and still first; M7/M8 are
  independent of M9 and can interleave. §11's hooks were built for exactly this — M9 consumes them
  rather than renegotiating them.

### 2026-12-17 — protocol pivot (B2 superseded; milestones renumbered)

Original B2 was "NATS wire protocol, byte-exact". Product direction changed: the broker should be
**comparable to NATS, not a clone**. BWP (§2 sketch, spec lands M1) replaces wire compat.

- Rationale for the flip (beyond taste): alias-based `PUB/DELIVER` headers remove all per-message
  subject parsing from the hot path (B8 strengthened), and the frame layer finally uses the toolkit
  surfaces a text protocol couldn't (G2 `[NativeStruct]`, varints, `BinReader` cursors).
- Cost, owned: client SDK + bench CLI become v1 deliverables (new M1/M2), conformance becomes the
  golden-corpus + JIT↔AOT interop problem (§9), external-ecosystem checking only returns via the
  post-1.0 NATS ingest bridge.
- Milestones: ops `M4→M5`, hardening `M5→M6`; the I/O bake-off moved `M3→M4` so it runs against the
  real router instead of text-era scaffolding. §8 perf targets unchanged (aliasing makes them easier,
  not softer).
- M0 work is kept: `Bellows.Protocol` (text) stays in-tree, fully tested, marked **reference/bridge
  seed** — its fuzz + replay harness is the template the BWP codec tests will copy.

---

## 16. M0 outcome notes (scaffold + parser, verified on this machine)

Shipped: repo scaffold (props/slnx/CI), `Bellows.Protocol` — `FrameParser` (SIMD CRLF/space scans via
`SimdSpan.IndexOf`, verb-prefix dispatch, token-count disambiguation for PUB/MSG arg shapes, strict
`TryU64`, early `PayloadTooBig` before buffering, CRLF-strict body framing with bare-`\n` control-line
tolerance), `FrameView` ref-struct borrowed views, `ParseOptions`, `Bellows.Tests` (goldens + shapes +
replay + 50 k mutation fuzz), `Bellows.AotSmoke` (publishes NativeAOT, runs 20 k-frame replay),
`Bellows.Bench` (BDN `ParserBench`).

Deliberate deviations from the plan, in the toolkit's §15-style tradition:
- **Parser takes a contiguous `ReadOnlySpan<byte>`, not a `ByteRing`.** Kept the unit free of storage
  coupling; the M1 reader loop owns the "compact-or-read" dance so wrap handling is testable where the
  buffer actually lives. The `AsSpans()` two-window fast path is an M1 parser *consumer* concern.
- **`consumed` is only defined on `Ok`** (error paths close the connection — a partial advance would
  invite double-processing bugs). Documented on `ParseOutcome.Ok`.
- **Numeric reply subjects disambiguated by token count** (`PUB subj 42 5` has reply `42`), never by
  "does it parse as a number" — matching gnatsd's arg-shape logic; covered by golden tests.

## 17. M1 outcome notes (BWP spec + codec + client + loopback, verified on this machine)

Shipped: `docs/PROTOCOL.md` (v0.1: framing, frame catalog, handshake, aliases/refs, close table,
limits, versioning, NATS mapping, frozen golden appendix); `Bellows.Protocol.Wire` — `FrameReader`
(strict header gates), `Frames` encode/decode for 11 kinds + the ref/mode rules, `WireBuffer`
(contiguous staging, M2 will swap to `ByteRing`), frozen `Goldens` + `tools/Bellows.GenGoldens`
(byte-exact vectors generated, spec-pinned; markdown table auto-emitted); `src/Bellows.Client`
(BellowsClient: HELLO→START→WELCOME pump, alias-cached REG+PUB, inline inboxes for replies,
Subscribe/Unsubscribe/Publish/Request/Ping/Close); `EchoNode` (M1 handshake+echo scaffold,
explicitly replaced by Conn/Server at M2). Tests 96/96; AotSmoke 50/50 incl. live loopback
handshake + echo + ping under NativeAOT; WireBench 13 ns encode / 8 ns decode / 0 B.

Findings & deliberate deviations:
- **Fuzz earned its keep twice in week one.** (1) `frameLen` was gated AFTER the `(int)` cast — a
  mutated `0xFFFFFFF0` went negative and slipped past the size check; fixed with an unsigned range
  check before any cast (FrameReader). (2) The auth timeout was evaluated only after a successful
  receive — a silent client parked the server in `ReceiveAsync` forever; the deadline now arms the
  read itself (`CancelAfter` on a linked CTS). Both are exactly the M1-gate classes DESIGN §9 warned
  about; the fuzzer + timeout tests caught them, not review.
- **`[NativeStruct]` (G2) works over the NuGet analyzer package** — the frozen `WireSize` test
  (§3 sizes) pins the generated layout against the spec; a field-order regression changes a golden
  and fails CI three ways.
- **Class `Wire` collided with namespace `…Wire`** (the anvil §13 `SimdInfo` story again) — renamed
  to `Bwp` before it bit consumers.
- **Ref-struct reality notes** (banked for M2): `ValueTuple`/`Action<T>` cannot carry ref structs or
  `ref` params → cursor helpers return tiny `ref struct` results; frame building uses a custom
  `delegate void FrameBuilder(ref BinWriter)`; async methods cannot take ref-struct params → the
  client API splits sync span-argument wrappers from async cores (`RequestAsync`).
- **EchoNode is a scaffold, not the server** — sync staging sends + managed `WireBuffer` + no rings/
  router yet; documented in-file. M2 replaces the transport and the connection lifecycle around the
  now-proven `FrameReader/Frames` codec (unchanged surface).
- **Client inline-reply rule** (spec addition §5): inbox replies are sent inline, not aliased —
  high-cardinality inboxes would spend the alias table; the alias path stays for repeated subjects.

---

## 18. M2 outcome notes (server skeleton, rings, MsgBuf, CLI, verified on this machine)

Shipped: `Transport/IConnTransport` + `SocketTransport` (B5 phase-a, seam intact for M4);
`Runtime/MsgBufPool` — native refcounted buffers (16 B header, 128 B–8 MiB classes, `LockFreeStack`
recycling, chunk-carved from `NativeBlock` so `LiveBlocks` is the leak canary); `Runtime/Conn` —
ByteRing read staging + defrag, MpMcRing<nuint> delivery (B4 shape), claim-wake writer (B11),
slow-consumer close on enqueue/byte-budget failure (B10); `Runtime/Server` — listener, lifecycle,
interlocked counters; `tools/Bellows.Cli` — `serve/sub/pub/req/ping/bench`. EchoNode deleted, tests
port+extend (96/96), AotSmoke 50/50 incl. live Server+pool checks, CLI itself AOT-publishes (bench
333 k msg/s from a native binary).

Findings & deliberate deviations (the expensive ones, written down so they stay cheap):
- **In-place ring "defrag" silently reorders the stream.** Moving wrapped readable `[a][b]` into the
  free window produces `[b][a]` — framing kept parsing (plausible bytes!) and only corrupted at the
  FIRST wrap (~4 MiB in). Caught exclusively by the 200 k-message bench; every small test passed.
  Fix: snapshot-to-scratch + `Clear()` + re-stage — legal because readable ≤ maxFrame ≪ capacity.
  Repro harness pattern: random-size staging across N wraps with byte-exact verification.
- **Stable C# forbids `await` in `unsafe`-annotated classes AND any native-int (`nint`/`nuint`)
  expression inside async methods** — both are the C# 15 "updated memory safety rules" preview
  (CS8652). The repo stays on stable LangVersion, so the codebase rule is: *async methods traffic
  exclusively in `long` handles + `Memory<byte>`; every pointer/native-int computation lives in
  SYNC helpers* (`MsgBuf`, `Conn.DequeueDelivery`, staging copies). Anvil never hit this because it
  has no async at all (DESIGN §1 non-goal) — Bellows is the first async surface, hence the first
  collision. M2 staging copies (frame → pooled array before send) get deleted by the M4 native
  gather engine, not before.
- `ReserveContiguous` clamps at the buffer end — read sizes must come from the **contiguous window**
  length, never total `Free` (the first `CopyTo` overrun lived exactly there).
- **B10 backpressure proved itself empirically before we asked it to**: the unpaced 200 k bench
  outran the writer, filled the delivery ring, and the server closed the connection as a slow
  consumer with zero losses-before-close and clean pool drain. Bench now uses a credit window
  (it's a latency bench); the overflow path stays tested via `ManyMessages` + stats.
- Client: `DisposeAsync` idempotent (await using + explicit), closed-state fails `Publish` fast,
  pump faults no longer silently drop publishes.
- Deviation: DELIVER frames are fully encoded on the reader (alias tables are conn-owned; the
  writer must stay state-free for M3 cross-connection handoff). §3's "writer encodes" wording is
  superseded by this — buffers crossing the ring are complete wire frames.
- Deviation: `bell bench` measures the same-connection echo (M2 routing scope). Cross-connection
  subjects get the router at M3; the CLI prints the distinction so nobody reads 190 k as final.

---

## 19. M3 outcome notes (router, cross-connection fan-out, queue groups, verified on this machine)

Shipped: `Routing/InternTable` (B8: immortal `Arena` + `FlatMap<Utf8Key, ulong, Utf8Key>`, subject
and token ids in one namespace, `*`/`>` as reserved sentinels); `Routing/Router` (B7: single-lock
writer, immutable `RoutingSnapshot` = exact `FlatMap` + wildcard trie + stable `QueueGroup`
objects, `Volatile` root swap; readers pay one map probe + a trie walk with zero locks); conn
integration (per-alias cached `Id`/`Tokens` so publishes are pure integer work; UNSUB tail
arithmetic on the shared `Subscription`; DUPLICATE_SID/MAX_* closes per spec §6/§8); writer burst
coalescing (`_wbuf` multi-frame sends, fairness cap of 256 frames); `Server.HasMatchingSubscriptions`
(ops/test probe — the wire deliberately has no SUB ack, same class of behavior as NATS); bench
`--pub-conns/--sub-conns` fan-out mode. M2's same-connection `RouteEcho` is gone — every delivery
now flows through the router (single-conn case included, which keeps one code path).

Measured (i9-12900K, loopback, 256 B): **1,461,632 deliveries/s exact-conservation** (4 subscriber
× 8 publisher conns, credit-paced, p50 2.2 ms / p99 11.2 ms). Single pub conn ≈ 95 k msg/s is
client-side syscall-bound (one `Send` per publish), not router-bound — MPUB batching (post-1.0)
and the M4 engine move that ceiling. AotSmoke 52/52 incl. a live cross-connection trie fan-out
under NativeAOT.

- **The 300 k gate run earned the headline finding:** it initially reported 248 lost deliveries
  with `slow=0` — the M3 rewrite had turned ring-full into a SILENT DROP (the M2 `RouteEcho`
  close-policy never migrated into `EnqueueRemote`). Restored §8 policy: a failed `TryEnqueue`
  counts `SLOW_CONSUMER`, closes the connection, releases the one in-flight buffer; plus a
  regression test (`RingSaturation_ClosesSlowConsumer_NeverSilentDrop`) and bench worker pacing
  (the unpaced 8×publishers were themselves the stressor). Lesson banked: policy code must move
  WITH the code path it guards, and the long soak is what finds these — the suite stayed green
  through all of it until the big run.

Findings & deviations:
- **Three bugs, all caught by new gates, none by reading code:** (1) coalescing writer dropped a
  dequeued frame that didn't fit the batch tail (frame lost + refcount debt — deterministic
  2 000-message stall; fixed: flush-then-grow, never drop mid-dequeue); (2) `Delivered` counter
  moved with the delivery path and silently went to zero in the old assertion; (3) test flakiness
  from xunit class-parallelism sharing the **global** `NativeBlock.LiveBlocks` canary — integration
  assembly now runs serial (`DisableTestParallelization`); determinism > saved seconds for a 3 s
  suite.
- **Reclamation without epochs (as designed):** retired delivery rings are sweeper-drained 2 s
  after `RemoveConn`; `EnqueueRemote` runs under a two-step sequence gate (increment → recheck
  dead → enqueue) so the sweeper's wait-for-gate-zero is a mini-epoch — bounded spin, no hazard
  pointers. Old snapshot generations' native maps go to the GC/finalizer backstop (Router.Dispose
  releases the live one explicitly). Honest note for M4: if snapshot churn ever shows up in profiles,
  the fix is map pooling per shard, not real-time reclamation.
- **Deviation from §3 diagram:** "writer encodes DELIVER" is dead — the reader/now-router encodes
  complete frames; writers only send bytes. Kept as-is from §18 with one addition: encoding happens
  on the *publisher's* conn thread, which is what makes cross-connection fan-out lock-free.
- **`Subscribe` wire-race surfaced in tests, not prod logic:** multi-connection tests must wait on
  `HasMatchingSubscriptions` before publishing (probe, don't count — `LiveSubscriptions >= n` was
  satisfied by stale subs from the previous churn round).

---

## 20. M4 outcome notes (I/O bake-off, freeze postmortem, engine ADR, verified on this machine)

Shipped: `Transport/Native` (libc `LibraryImport` surface: socket/accept4/recv/send/writev/epoll_*/
eventfd/affinity — all `Pack=4`-correct struct layouts), `Transport/ReactorServer` (N workers,
per-worker **SO_REUSEPORT** listener, port probe, optional core pinning), `Transport/ReactorWorker`
(epoll LT conns + ET eventfd, non-blocking notify stack with overflow-scan, per-event fault
isolation, auth-deadline sweep), `Transport/ReactorConn` (sync session mirroring `Conn`'s protocol
semantics: recv straight into `ByteRing`, control frames as ring items, `writev` gather with
held/partial state, owner-executed policy closes); `ServerConfig.Engine/WorkerCount/PinWorkers`
behind the `IDeliveryTarget` seam so the router fan-outs identically to both engines; client
`PublishBatched/Flush` (ordering: control frames flush pending first) + `SubscribeRaw/OnRawDelivery`
zero-alloc lane; `ServerStats` cache-line padding; `MsgBufPool` 8-striped free lists + steal;
engine-parameterized `ServerTests` (126 = 117 + 9 reactor cells, Linux-guarded via `TheoryData`);
AotSmoke epoll section (56/56 under NativeAOT); bench `--engine/--workers/--pin/--subject/
--pub-conns/--sub-conns/--window`, ingest mode, dedicated publisher threads, per-ring credit pacing.

Measured (i9-12900K, loopback, out-of-process clients, exact conservation — full tables
`docs/BENCHMARKS.md`): best cell **3,851,709 deliveries/s** (epoll w8+pin, 256 B, 16s/16p,
deep window); BCL best 3,267,974 (64 B, 8s/8p); ingest ceiling ~2.8 M msg/s. gnatsd 2.10.22
yardstick (its own unpaced client): 9.43 M aggregate (256 B, 16×16), 3.70 M (1 KiB, 16×16).

### B16 ADR — engine default (the B5 decision gate)

**Decision: `BclAsync` remains the default engine; `EpollReactor` ships as a documented opt-in**
(`bell serve --engine epoll --workers N [--pin]`). Rationale, all measured:

1. The §8 gate (≥5 M aggregate on the winning engine) was **missed** — best cell 3.85 M. The gap
   is pipeline-wide (client publish cost, per-ring pacing, cross-worker fan-out), not engine-bound.
2. At parity conditions (window 1024, 16×16, 256 B) the engines are within noise (3.05 vs 2.94 M);
   the reactor's real win is **pipeline depth**: +16 % when the credit window grows (3.32→3.85 M),
   which BCL does not convert (flat/slightly down) — the `writev`-gather + no-async-state-machine
   theory of B5b, confirmed but not decisive.
3. The reactor is Linux-only, and its weak-memory discipline has not had the M6 review pass
   (DESIGN §6 required an app-level memory-model section before an engine flips default — written
   below instead, §20 findings; formalize at M6).
4. The freeze postmortem (§20 below) touched every layer of the reactor; it is now locked by
   parameterized tests + the embedded repro, but the honest maturity claim is "spike, well tested",
   not "prod". Flip in M6 only if it earns it there.

### The M4 freeze — four stacked causes (a week of "lost wakes" was never one bug)

Symptom family: 16×16 runs froze with constant counters, ~65k deliveries in the probe
(ring-cap × subs), 7/8 reactor workers with frozen tick counters; "heap corruption" SIGABRTs
earlier in the week were the same hunt wearing masks. Resolved causes, each independently
proven and fixed:

1. **`stackalloc IOVec` size ≠ fill bound** (65 vs 256): 3 KB stack clobber — the week's random
   stalls/abort menagerie. One constant now (`257/256`). Banked: shared bound or nothing.
2. **`EpollEvent` packing**: glibc's 12-byte `epoll_event` needs `Pack=4`; default packing put
   `data@8` — every fd decoded garbage, silently. Banked: P/Invoke struct layouts get a
   `sizeof` assert test, not a comment.
3. **`MsgBuf` header drift** (striping patch): `Acquire` wrote the refcount header at `block+16`
   while consumers read `handle-16..` → `Release` decremented the *neighbor's* refcount →
   double-frees. The `Pool.Outstanding` leak canary is what finally caught it. Banked: re-read
   diffs when touching two coupled invariants in one patch.
4. **The freeze itself** (post-checkpoint, all four layers):
   a. `QueueControl`'s owner-thread retry loop called `FlushDeliveries()` until `TryEnqueue`
      succeeded — self-sustaining deadlock: the EAGAIN'd backlog is drained by `EPOLLOUT`, which
      needs the spinning thread back in `epoll_wait`. Now bounded; dropped frames still tear down
      via `_policyDead → Die → FIN`.
   b. Foreign-thread `QueueClose` ran the whole frame machinery (including unconditional
      `_worker.Notify`) while the owner sat in `Die()`'s gate-wait — duplicate pushes, stack
      churn, freeze signature. Now policy is two intent fields (`_pendingCloseReason`,
      `_policyDead`) executed **by the owner** inside its flush loop.
   c. `QueueControl` enqueued outside the mini-epoch gate → CLOSE buffers landed in
      already-drained rings (`Outstanding=2` — the exact count of the two policy CLOSEs); and
      owner-thread gate re-entrancy (`EnqueueRemote → QueueClose → … → Die()` spinning on its
      own counter) was a latent self-deadlock. Gate is now **foreign-only** (owner chains are
      already serialized with the owner-only `Die`) and every enqueue path checks `_ringDead`
      under it.
   d. **The harness lied**: both "engines froze" partly because pacing metered *aggregate*
      in-flight (`Σreceived`) against *per-connection* ring caps. One lagging subscriber could
      legally fill its ring → correct B10 slow-consumer close → the dead tail made conservation
      unsatisfiable forever, indistinguishable from a lost wake. `min`-per-conn pacing fixed the
      bench; the same flaw made `RingSaturation` flaky (a 400×1 KiB flood does not saturate when
      loopback socket buffers hold ~2.5 MB — the reactor's inline `writev` outran the budget
      check; deterministic shape: flood bytes ≫ kernel buffers + ring + budget).

Additionally found by code audit (not a repro cause, fixed anyway): BCL `WriteLoopAsync` parked
with a plain `Volatile.Write(_wake)` before re-checking the ring — an un-fenced Dekker, legal
to lose a wake on x86-TSO; now `Interlocked.Exchange`. The reactor's equivalent handshake
(`Interlocked.Exchange(_notified)` before the drain-guard dequeue) was audited correct.

### Findings bank (fold the next one's review here first)

1. Blocking the reactor thread in ANY fallback (`SendInlineBlocking`, unbounded spin, spin-push)
   converts one slow socket into a worker-wide freeze. Intent-flags + bounded attempts + self-heal
   via `EPOLLOUT`/eventfd is the only legal shape. Reactor threads must return to `epoll_wait`.
2. `Pool.Outstanding` + `NativeBlock.LiveBlocks` are the real debugging tools of this milestone —
   every "corruption" theory died in front of them. Instrument accounting before suspecting races.
3. A frozen `Tick` counter distinguishes "stuck in handler" from "lost wake" instantly; worker/
   conn heartbeat counters cost one interlocked add and saved hours. Same lesson as §19's
   `WriterLaps`.
4. Benchmark harnesses are test systems: pace against the same granularity the policy enforces
   (per-ring, not aggregate); flush-before-measure batched bytes; verify conservation, not totals.
5. Kernel socket buffers (~2.5 MB loopback) are hidden slack in every "saturation" test design —
   size floods against buffers + ring + budget, not just ring.
6. Stable-C# rules (no `nint`/pointers in async, no `await` in `unsafe`) cost nothing at this
   scale: `long` handles + sync `unsafe` helpers is a workable discipline for the whole reactor.
7. `pkill -f X` matches the killing shell; `grep -c` breaks `&&` chains; a background `pkill`
   pattern inside its own kill-line kills the session's next steps. Compose commands as if the
   shell is an adversary (it is a shared process table).
8. Two agents on one worktree (the parallel handover) is survivable but merges invariants across
   heads silently — checkpoint commits before hand-offs, and re-read the tree, not the memo.

### Deviations from plan

- §7's M4 gate text assumed the reactor must clear 5 M to flip the default; §6.4's fallback
  (BCL default + measured opt-in delta) is what landed — recorded as B16 above rather than as a
  miss. §8's "within 2× of gnatsd" is amended to: **within 1.2× at ≥1 KiB payloads; 2.4× behind
  at 256 B 16×16 fan-out; ingest ~2.8 M vs gnatsd's unpaced 4–5.8 M offered-rate cells — numbers
  printed both ways, benchmark-report style** (§1's own rule).
- The M4 reactor memory-model addendum (§6: "a `docs/memory-model.md` addendum for the reactor
  lands before merge") is deferred to M6 with the weak-memory review (the reactor stays opt-in,
  so nothing prod-shaped merges without it). The Dekker handshakes proven above (§20.d, item "
  additionally found") are the seed content for that document.
- `HasMatchingSubscriptions` (probe, not ack) extended with `LiveSubscriptions` count gating in
  the bench — the wire stays NATS-comparable (no SUB ack), consumers wait on visibility.

---

## 21. M5 outcome notes (ops surface, drain, reconnect, verified on this machine)

Shipped: `Runtime/OpsServer` (HTTP/1.0 over one cold-path socket: `GET /varz` static-field JSON
— B14 compliant, no reflection — and `GET /healthz` 200/503; requests time-boxed, unknown paths
404, ops faults printed but never reaching the data plane); `Runtime/FixedHistogram` (24 power-of-
two µs buckets, interlocked, allocation-free; `%24`-bounded, `ToJson` on demand); `EnqueueRemote`
instrumented on BOTH engines (gate→wake fan-out cost, ~2 clock reads + 2 interlocked adds per
delivery); `Server.DrainAsync` + `Server.DrainRequested`; `ReactorServer.StopAccept/DrainAll`
(listener close = auto-EPOLL-DEL; policy-close intents per conn); BCL `Conn.DrainClose` (writer
CLOSE(Shutdown) at its park point — after the ring drains, before FIN); CLI `--ops-port` +
`BELLOWS_*` env fallbacks + SIGTERM/Ctrl-C → drain → exit 0; `ClientOptions.AutoReconnect`
(backoff ×2 capped at `ReconnectMaxBackoff`, `ReconnectAttempts` 0 = forever, `OnReconnected`
hook) with full subscription replay.

Findings & deliberate deviations:

- **Drain ≠ stop.** The first drain implementation set `StoppingRequested`, which the reactor's
  parse loop treats as "exit now" — draining silently DROPPED the very backlog drain promises
  (test caught it at `got=0`, both engines). Two flags now: `DrainRequested` (lifecycle signal:
  healthz 503, accept off, per-conn close-after-backlog) and `StoppingRequested` (hard exit,
  StopAsync only). Drain keeps reading until each conn closes.
- **Half-close chains need both ends.** BCL's drain FINs the server→client direction; the client
  pump saw EOF but left its socket open — the server's reader hung until the drain budget expired,
  then `Abort()` RST the connection and destroyed already-written deliveries in the client's
  receive queue. Client pumps now own (and dispose) their captured socket instance; EOF ⇒ close ⇒
  server reader EOF ⇒ `Finish`. Verified live: 50-message backlog fully delivered, `CLOSE(Shutdown,
  …)` reason surfaced client-side, `rc=0` exit in 36 ms mid-stream.
- **`PosixSignalRegistration` without a live reference is GC-eligible, and disposal
  unregisters** — SIGTERM reverted to default-terminate (`rc=143` in 2 ms on the FIRST live
  check). The unit files that trust SIGTERM-drain silently lose it. `using var` at the serve scope.
- **Ops sockets must close gracefully.** `Close(0)` = `SO_LINGER 0` = RST that discards the
  response still in the send queue — every `/varz` fetch "connection reset". `Shutdown(Both)` +
  `Dispose` instead. (Same family as §18's "policy code moves WITH the path it guards": the M4-era
  `Close(0)` idioms were correct for data conns, wrong for request/response.)
- **Replay materializes what the wire requires**: the old `_subs` tuple stored only (handler,
  subject) — `queue` was never kept, so a naive reconnect would have silently dropped every
  queue-group subscription. Tuple widened; replay runs strictly AFTER WELCOME (§4: only START is
  legal pre-WELCOME), re-REGs aliases fresh (new session, same sids — handler routing unchanged).
  Publishes while the link is down throw (`ConnectionClosedException`) — explicit at-most-once.
- **Ops port is off by default** (`-1`). Decision: monitoring must not be able to perturb the
  data plane by accident, and "second port open" should be a deliberate choice. Documented in
  `docs/OPS.md` with the systemd unit; healthz deliberately has no in-band equivalent.
- **B15 histograms landed as one server-wide instance per engine, not per-worker.** Per-worker
  sharding is an allocation + cache-line story worth doing only if profiles show contention;
  the bucketed percentile is bucket-approximate by construction — stated, not hidden.
- Gate deviation: §7 asks a 12-h soak. Delivered here: 8-min churn soak (RSS plateau ~64 MB after
  warm chunks, `pool_outstanding` 0 at every 10 s poll, live-block oscillation 298–328 no trend,
  p99 bucket stable, zero slow/protocol closes) + live SIGTERM drain. **The 12-h run is M6's
  entry task, recorded as scheduled, not waived.**

---

## 22. M6 outcome notes (hardening, measured on this machine — soak ETA closes the row)

Shipped: `tools/Bellows.Stress` (churn / fuzz / wire — seeded, CI-sized flags), `docs/MEMORY-
MODEL.md`, `docs/USAGE.md`, CLI NativeAOT publish, expanded CI matrix (isa-masked test+codec-
fuzz legs, linux-x86-64/arm64/win-x64 AOT smoke legs, JIT↔AOT interop job with real bench cells,
stress jobs). Ops additions: `/varz` gains `rss_bytes` + `gc_allocated_bytes` (the 0 B/msg gate
is now measurable FROM the server, no profiler needed).

Measured results:

- **10 k-conn churn (BCL engine, MaxPayload 16 K, ring 256, 60 cycles × 1 k replacements):**
  ramp 2.7 s; `delivered = 205,900,061 = published × 1250` EXACT fan-out math at scale; core-set
  conservation TRUE (after quiescence — see finding 2); `slow=0 perr=0`; native blocks fully
  reclaimed at teardown (end 3 < post-start baseline 278); RSS 1.6 GB @ 10 k live, 2.4 GB transient
  during churn (managed pump/socket lag), back to 1.6 GB after close + GC.
- **80 M-iteration fuzz (both decoders, seed 20261218):** PASS, zero violations, flat 42 MB RSS.
- **Wire abuse (500+ CI 3000 rounds garbage/RST/truncation through the real socket path):**
  PASS — every round closed by the server with a mapped CLOSE reason, `LiveBlocks` returned to
  baseline, `pool.Outstanding` never accumulated.
- **Hot-path allocation (server `gc_allocated_bytes` delta ÷ deliveries, 1.6 M-delivery bench):**
  epoll reactor **0.45 B/delivery** (handshake/control noise floor — hot path allocates nothing,
  the B13 claim holds); BCL **22.1 B/delivery** — sourced to the async socket machinery
  (SendAsync/continuation wrappers amortized per burst), not Bellows code. §8's 0 B/msg gate:
  HOLDS for the native engine; the BCL number is published, not hidden.
- **CLI NativeAOT:** publishes 2.7 MB baseline-ISA binary (no IlcAnalyzer hits after M5's
  cleanup); JIT↔AOT interop both directions PASS with exact conservation (AOT-epoll server ↔
  JIT client: 2.37 M/s; JIT server ↔ AOT client: 1.41 M/s).

Findings & deviations:

- **Writer staging buffers are rented per burst, not owned per conn** (M6 change): the M2-era
  256 KiB per-conn `_wbuf` + 64 KiB `_readBuf` meant ~3.2 GB of managed buffers at 10 k conns —
  "bounded and predictable" technically, but absurd. ArrayPool rental bounds staging by
  CONCURRENCY (≈ cores) instead; the 10 k-churn gate is what forced this. OPS §4's formula
  updated in spirit: per-conn now ~rx ring + delivery ring + sockets.
- **Conservation harnesses must quiesce by CONVERGENCE:** at 10 k conns the kernel + pump backlog
  is seconds deep (ring 256 + socket ~208 KB per conn); a fixed 1 s sleep produced a uniform
  12.7 % "loss" that was in-flight tail, not drops. The stress tool now waits for stable counters
  (± 8, 60 s cap) before asserting — same lesson as §20's pacing meter, one layer higher.
- **Native-block baselines must be taken AFTER server start:** the intern arena is immortal by
  design (§5), so `LiveBlocks` before/around server lifetime differs by construction (3 blocks).
  The stress gate measures base post-start; teardown compares against it.
- **`pkill -x Bellows.Cli` kills the dev's OWN soak** — the exact-match flag fixed finding #10's
  self-match problem and created a new one: one shared process name across concurrent test
  sessions. Multi-run discipline from M6 onward: kill by PID discovered via bracketed
  `pgrep -f 'serve --port <n>'` (pattern excludes itself), never by image name, when other
  runs share the box.
- MEMORY-MODEL.md §8 records the honest open items: ARM64 execution pending M8's matrix, the
  settle-delay sweeper is a wall-clock heuristic (formal epoch reclamation if non-x86 ships),
  and `Native.LastErr` thread-locality is audit-proven but unasserted.


---

## 23. M7 outcome notes (release pipeline live, v0.1.0 published, verified on CI)

Shipped: `release.yml` — tag `vX.Y.Z` triggers: 3-platform NativeAOT builds (linux-x64,
linux-arm64 via native arm runner, win-x64) → per-platform packaging (`bell`/`bell.exe` +
LICENSE inside `bell-<ver>-<rid>.tar.gz`/`.zip`) → SHA-256 per asset, aggregated `checksums.txt`
verified with `-c` before publish → GitHub Release with notes generated from `git log` since the
previous tag → **`verify-assets` job downloads the published release as a stranger would**
(checksum gate, `bell --version` must contain the tag, then serve→ping→bench-exact→healthz→
SIGTERM-drain-exit-0 on unix; serve→ping on windows). Version identity: `-p:Version` +
`-p:SourceRevisionId` flow into `AssemblyInformationalVersionAttribute`, printed by
`bell --version` with RID and aot/jit mode; `BELLOWS_AUTH_MS` added (CI legs run warm-up-graced,
production default stays 1000 ms). Repo created **private** at `github.com/patrikpop10/bellows`.

Measured (first release, v0.1.0, 2026-12-18): all three assets published (~1.5 MB tarballs,
~2.7–3 MB binaries); verify-assets green ×3 platforms; `bell --version` →
`bell 0.1.0+<sha7> (linux-arm64, aot)` etc. Full CI fleet green after the M6-era test doctrine
(§22/§23 convergence fixes) landed: build-test ×2, isa-matrix ×6, interop, stress, aot-smoke ×3.

Findings:

- **The `epoll_event` ABI is per-architecture** (x86-64 packed 12 B / data@4; arm64 aligned
  16 B / data@8). A single assumed packing compiles and RUNS everywhere — it just stores fd 0
  into every registration on arm64, so the reactor wakes with unresolvable events and looks
  dead-but-listening. Caught only because M6 wired a real arm64 leg; §22's soak and bench
  numbers were x86-only confidence. MEMORY-MODEL R5 generalizes the lesson: syscall-boundary
  structs get per-arch layout proof, never one `Pack=` assumption.
- CI runners are a DIFFERENT MATHICAL WORLD than a 24-core dev box: 1 s auth deadlines,
  5 s connect budgets, pool-injection latency and sleep-based test asserts all broke there
  and nowhere locally — each fix shipped is a genuine product/test robustness improvement
  (loud pump faults, handshake budgets, server pool floor, count-gates), not CI papering.
- Docker+qemu-user makes "no arm64 hardware" a false excuse: `--platform linux/arm64` with
  binfmt registration ran the FULL suite JIT in ~12 s of emulated time — M8's matrix starts
  from here honestly (real GitHub arm runners also now covered by both workflows).
- Trusted publishing kept nuget.org credentials out of both repos entirely (OIDC) — the
  anvil 0.1.2→0.1.3 fix-and-bump loop ran end-to-end in one afternoon, which is B1's
  release-cycles-split thesis paying rent.

Deviation: §7 said "no manual steps" — true for the pipeline; `git tag` remains the manual
release decision by design. Release-notes depth (breaking-changes sections etc) is deferred;
the changelog-is-git-log form is honest for 0.x.

---

## 24. M8 outcome notes (portability ladder measured, verified on this machine)

Shipped: `IlcInstructionSet` as a **build input** (AotSmoke's ilc argument pair replaced by the
SDK property, x64-guarded — arm64 legs must never receive x86 set names, §23's lesson; CLI keeps no
flag so its baseline stays the toolchain floor), `scripts/portability-matrix.sh` (43 cells, exit 0
only on full agreement), `ci.yml` `portability-matrix` leg running that same script (no second copy
of the ladder logic in YAML), `docs/PORTABILITY.md`, `tools/cpuflags.c` (raw CPUID oracle), an
x86-64-v2 CPU check in `install.sh` before the download, `bell --version` reporting the real host,
and AotSmoke growing two count-gated registration checks (56 → 58).

Measured (Alder Lake i9-12900K: AVX2 yes, AVX-512 no; SDK 11.0.101, ilcompiler 11.0.1):

- **The shipped floor is x86-64-v2** (SSE4.2 + POPCNT, Nehalem-2008+). Not assumed — the default
  binary refuses `core2duo` and runs `Nehalem` (58/58 + live traffic), and the explicit `v2` build is
  byte-size-identical to it (7.3 MB, vs 7.4 MB at v3/v4).
- **The floor is the toolchain's, not Bellows'.** The JIT lane (`dotnet Bellows.Cli.dll`) aborts on the
  same `core2duo` CPUID with the same instruction-set text, so "ship a JIT fallback for old hardware"
  is not available in .NET 11. glibc need is `GLIBC_2.34` identically at every baseline (ISA choice
  does not move the libc floor; build host was 2.44 — release assets build on 2.39-era runners).
- **The SIMD ladder falls back in a compiled artifact** — the row that matters: `x86-64-v2` AotSmoke
  runs the whole conformance suite (live handshake, ring echo, pool, router fan-out, epoll reactor) on
  a CPU with **no AVX of any kind**, and the optimistic wider paths still light up where present
  (`Nehalem` vs `Haswell` both green). This is the AOT analogue of the §22/§23 `DOTNET_Enable*`
  JIT masks, applied to what users actually download.
- **Baselines refuse gracefully, and the refusal is checkable**: rc=134 +
  "missing one or more of the …" text, never SIGILL (132) — zero 132s across 43 cells.

Findings:

- **rc=134 is overloaded, and the first harness had a real false-pass hole in both directions.**
  An unhandled exception in the smoke also exits 134 (SIGABRT): a crashing binary would have been
  recorded as a *correct ISA refusal*. Separately, the live cells trusted "ping answered on my port"
  while their own `serve` had died on `Address already in use` — a broker orphaned by an earlier run
  answered instead, so `ping=1 flow=1` was borrowed evidence (it took a `local port=$2 sub=…$port…`
  set -u crash to expose it: bash expands every word before the builtin runs, so `port` was still
  unset). Cells now require the refusal *message*, allocate only verified-free ports, and assert
  `kill -0` on their own pid (`ours=1`) before believing a round-trip. Lesson generalizes: a gate that
  keys on an exit code is asserting less than it looks like.
- **Emulation is a valid masked-CPU oracle only with CPUID proof.** `qemu-x86_64 -cpu` cells were
  verified against raw CPUID rather than model names, which caught that **TCG masks AVX-512 even on
  its Cascadelake-Server model** (`avx512f=0`): the v4 cells therefore prove the gate refuses
  correctly but cannot prove a v4 binary works. Named as a gap instead of reported as a pass. (The
  probe itself had to be written bit-guarded — an unguarded `xgetbv` SIGILLs on core2duo/Nehalem,
  which is a bug in the instrument, not a finding about the CPU.)
- **A timeout race and an ISA refusal look identical from a test harness.** One masked cell failed
  1/25 with an anonymous `System.TimeoutException`: AotSmoke gated fan-out registration on
  `HasMatchingSubscriptions`, which goes true on the FIRST matching sub, so under 10–20× slower
  emulated execution a publish could legally precede the second SUB and the later 15 s delivery wait
  timed out on a fault the test invented (§3's count-gate doctrine, re-earned rather than re-stated).
  Registration is now `LiveSubscriptions >= N` with a budget that returns instantly, and waits are
  named on timeout. Retest: 0/30 on the previously failing cell.
- **The suite had the same diagnosability gap, and CI proved it.** On this milestone's first push,
  `isa-matrix (no-avx2)` failed `RouterTests.TailUnsub_StopsAfterMaxDeliveries` with
  `System.TimeoutException : condition not met in time` — unattributable, because `WaitUntil` **threw**
  while the readable description sat in the *next* argument (`Assert.True(await WaitUntil(…), "tail-unsub
  subscription never retired")`), which never runs. Re-running that leg alone went green (16/16 for the
  run), so the cause was shared-runner starvation, not a regression — but the log still needed a source
  read. All three `WaitUntil` helpers now require a name and throw `condition not met in {ms} ms: {name}`
  (verified by breaking one gate on purpose: `… 1000 ms: sports sub never visible`), and two of them
  stopped merely *returning false*: several call sites awaited them and discarded the result, making a
  timed-out precondition a silent skip that surfaced as an unrelated later assertion. Budgets untouched —
  10 s is already generous; inflating it would have concealed the actual defect, which was attribution
  rather than patience.
- **`RuntimeFeature.IsDynamicCodeSupported` is a compile-time constant**, so any `PublishAot` project's
  managed dll self-reports "no dynamic code" even when JIT-executed — which made `bell --version`
  label the JIT lane `(linux-x64, aot)` and quietly falsified the M7 release contract (§23) for every
  dev/CI invocation through `dotnet`. Minimal repro confirms it is the toolchain, not the CLI's build.
  The probe is now the host process name; `Assembly.Location` (the obvious alternative) is IL3000 and
  the repo's analyzer-as-errors gate refused it, which is that gate doing its job.
- Environment rules from the handover (§5) cost nothing only when believed: `pkill -f PATTERN`
  self-matched my own shell again this session (killed the tool command mid-soak-inspection), and
  `zsh` does not word-split unquoted variables, which silently collapsed a probe loop into one
  bogus iteration. Bracket trick / bash-explicit loops / resolve-then-kill remain mandatory.

- **Re-reading M6 state caught a stale ETA and a blind soak harness.** DESIGN/README claimed the
  12-h soak "closes ~12:05 Dec-22"; the run had actually died at 01:22 when the machine powered off
  (169 rows, no drain marker), so the claim was corrected rather than left to rot — and the reason
  that partial run is *usable* data at all is now written into `scripts/soak.sh`: the flow subscriber
  starts only after `/varz` answers, and liveness is judged by `/proc/<pid>/stat` state (R/S/D) rather
  than `pgrep -f`, because the script's own command line contains the pattern it searches for — which
  is exactly how a dead subscriber hid for 77 minutes in the earlier run (handover §4's known race,
  unfixed until now). A `SOAK_SECONDS` override makes the harness testable in 150 s instead of 12 h;
  that short run is what proved drain rc=0 and `delivered == publishes` end-to-end.

Deviation: §7 asked for "real-hardware spot checks — at least one no-AVX2 x86 box (or VM)". Delivered
as CPUID-verified qemu TCG masks plus one real AVX2 machine (native); no pre-2008 physical box was
available, so sub-v2 behavior is emulated-only, and the `armv8.x-a` baselines were never passed to ilc
(arm64 legs still build at the toolchain default). Both are listed as named gaps in PORTABILITY §6
rather than rounded up to coverage — the honesty rule (§1) applies to the coverage table too. M8 closes
on the gate as written (§7: cells run/refuse, zero SIGILL, gaps listed); the v4-positive and pre-2008
cells are hardware-bound and recorded as open gaps to be filled when such a box is reachable, not
reasons to withhold the milestone. `docs/PORTABILITY.md` §8 lists exactly what would invalidate it.

Machine rules carried forward (merged from `M8-HANDOVER.md` §5, which is deleted with M8's close —
its §2 findings live in §23/R5, its §6-§7 scope in §7 above and §15):

- `pkill -f PATTERN` / `pgrep -f PATTERN` **match your own command line** (cost three tool-commands
  in the M6 session and one more here, this time killing the shell mid-soak-inspection). Bracket the
  pattern, use `pkill -x` knowing it hits every process of that name, or resolve PIDs in a separate
  command and kill by number. Tests/scripts should prefer `/proc/<pid>/stat` state (R/S/D) over
  pattern search entirely — see the soak harness.
- Long-lived background work needs `setsid nohup … &` to survive a harness restart; plain background
  shells die with it. Even so, a soak only survives if the *machine* stays powered — three M6 soak
  runs have now been lost to two causes (`/tmp` wipe, power-off). Evidence lives in the repo tree.
- `grep -c` exits 1 on zero matches: never `&&`-chain it. zsh does **not** word-split unquoted
  variables (silently collapsed a probe loop into one bogus iteration); `local a=1 b=$a` reads an
  unset `a` under `set -u` because bash expands every word before the builtin runs; `$((i++))` inside
  `$( )` cannot increment the parent. All four bit here.
- gdb attach and strace are blocked (yama). Working toolkit: `/proc/PID/task/*/wchan|stat`,
  trace builds via `-p:DefineConstants=BELL_TRACE_*`, `/proc` RSS sampling, `taskset` core-limiting to
  reproduce CI starvation locally.
- Debugging budget reality (unchanged): a *deterministically-impossible* pass is a memory bug until
  proven otherwise; a load-dependent timeout on shared runners is the scheduler, and the fix is a
  named budget that returns instantly when met — never a shorter sleep. Naming a gate so its timeout
  says **which** condition lost is what makes that distinction cheap (this milestone's `WaitUntil`
  refactor: a bare `await WaitUntil(...)` that returned false was a silent skip).
- Docker 29 + qemu: `docker run --platform linux-arm64` works after one-time `binfmt --install arm64`
  (re-register after daemon restarts); arm64 SDK image `mcr.microsoft.com/dotnet/nightly/sdk:11.0-aot`
  + `apt-get install -y clang` inside. Cross-compiling arm64 AOT from an x64 host needs the arm64 ilc
  toolpack + cross-clang — not set up, don't rabbit-hole; build in the container.

---

## 25. M9 outcome notes (route mesh shipped, measured on this machine)

Shipped: `docs/CLUSTERING.md` (plan, decisions, findings), `RSUB`/`RUNSUB` + `CAP_ROUTE` on the wire
(PROTOCOL §3/§12, 4 new goldens, fuzz corpus inherits them), `Runtime/Route` (a BWP session with no
client state machine, on the BCL lane under **both** engines because routes are few, long-lived and
server-owned while B16 is about client fan-out), a dedicated route listener (`--route-port`, default
`--port + 1`), link ownership by serverId, per-route interest mirrors with absolute member counts,
`Router` forwarding with a per-publish peer mask, route heartbeat + redial + full replay, `/varz`
`route_port`/`routes_up`/`route_table`, an operator/test lever (`Server.DropMeshLinks`), and
`scripts/mesh-check.sh` (three real processes, including a SIGKILL).

Measured (i9-12900K, SDK 11.0.101):

- **Conservation is exact, not approximate**: 3 nodes × subscribers → 800 publishes ⇒ 800 deliveries,
  and `mesh-check.sh` shows `publishes=202 delivered=202` with the survivor receiving 200/200 while a
  peer is SIGKILLed mid-stream.
- **Announce convergence** passes the < 100 ms gate as the minimum of 12 rounds; **100 route flaps**
  re-established and re-converged every round with total native drift ≤ 8 blocks (a constant, not
  per-flap).
- **Queue fairness across nodes** holds under χ² over 4 members on 2 servers, which required carrying
  the member count in RSUB (see the finding below).
- **Suite**: 169 Bellows.Tests (24 of them cluster) + 48 messaging + AotSmoke 66/66 (28 fixed checks +
  2 per golden vector), green ×3 consecutively; `Bellows.slnx` Release clean under the AOT/trim
  as-errors gate.

Findings:

- **The loop filter I planned did not exist, and was not needed.** §7/§11 priced clustering on "the
  reserved 16-byte `MessageRef.origin` slot"; there is no `MessageRef` in the tree and the MsgBuf
  header's 16 bytes are fully occupied. Rather than widen a hot-path native header (an ABI change with
  `header-before-payload` and per-arch implications, per MEMORY-MODEL) to carry state that two
  structural rules make unnecessary — announce only local interest, never re-forward a mesh-ingress
  message — M9 enforces the property in the fan-out path and tests it (a node holding interest but no
  local subscriber must not pass traffic on). Lesson generalizes §23's: **verify that a documented hook
  exists before you build a milestone on it.**
- **Mesh dedupe and the loop filter are the same mechanism, and I found that only by testing overlap.**
  My first design threaded a `forwardRoutes` bool, which is correct for one hop but silent about a peer
  announcing both `x` and `x.*`: two matching rows, two forwarded copies, duplicates for everyone
  downstream. The fix is a per-publish bitmask of peers already legged, passed by `ref` through the
  traversal — seeded all-ones for mesh-ingress (that *is* the loop filter) and zero otherwise. It is
  allocation-free and exact; a shared per-route stamp would race between concurrent publishers and
  **lose** messages, which is the worse failure and the one a lazy implementation reaches for first.
- **Fairness needed a number in the frame, not just a dedupe rule.** Collapsing a peer's queue group to
  one leg (required to avoid duplicates) made that leg count as one subscriber, so a 2-member node
  received half of what a 2-local-member peer did — measured 533/267 across nodes and 89/178 *within*
  one peer, where the second skew came from a skip-forward scan handing a skipped member's turn to the
  next candidate. RSUB now carries `memberCount` and `QueueGroup.Pick` is weighted over eligible
  members only. Redefining two reserved bytes of a frame introduced in the same milestone is free; the
  same change on a shipped frame would not have been.
- **Mesh ingress must not choose a mesh member.** With `allowRemote=false` unset on the ingress path, a
  group pick could land on the leg pointing back to the origin, get masked, and silently drop the
  message (166/200 delivered). The pick has to be restricted to local members rather than relying on
  the mask to catch it, because the mask suppresses without re-choosing.
- **A dedicated route port beat a role flag on the client port.** §11's "route is just another
  connection type" is honored at the transport layer (`IDeliveryTarget`), but §7's implication that a
  `Conn` could also be a route was not worth it: `Conn.HandleFrame` is an auth/sid/alias state machine,
  and a second role there means every client rule grows an "unless route" exception. A separate listener
  also gives the mesh lane its own credential and firewall boundary.
- **Two shutdown-order bugs that only fire at process exit.** (1) Accepted sessions were
  fire-and-forget, so `StopAsync` could dispose the shared `MsgBufPool` while a route was parked on a
  socket — its writer then released handles whose chunks were gone, an intermittent
  `AccessViolation` in `MsgBufPool.Release`. (2) Routes never disposed their `ByteRing`/`SemaphoreSlim`.
  Both are the same lesson M5 learned about half-open chains: join-before-native-teardown applies to
  background sessions exactly as it does to client connections.
- **`_ctrlBuf`-style shared staging is a wire bug on a multi-producer session.** A route has two control
  producers (its own reader; any publisher thread tripping the slow-peer policy). Two writers on one
  scratch buffer plus an unsynchronized length means a sender can transmit someone else's bytes, and
  the symptom is a peer tearing with no exception anywhere. Every frame now rides the one delivery lane,
  which makes REG→RSUB→PUB ordering a property of the queue rather than a comment.
- **Instrument hygiene, twice proven.** `BELL_POOLCHECK` is currently broken (its Acquire assert assumes
  a freed block has `hdr[0] == 0`, while `Release` leaves the class capacity there) and crashes the host
  on pre-existing tests — so its "mesh failure" was a false accusation of my code. And three separate
  times I read results from a stale assembly because `-p:DefineConstants` writes into the same `obj/`
  and `--no-build` replays whatever is there. Validate a diagnostic against a known-good path before
  believing it about your own.
- **Two of my own tests asserted the wrong thing, and both hid it.** One gated on
  `b.HasMatchingSubscriptions(x)` where B held x locally — a tautology that let the test publish before
  the mesh row existed, then report an unexplained delivery miss; the honest probe is "does *this node*
  hold a row it learned from a *peer*" (`MeshRowsFor`). Another compared received against
  *attempted* publishes, so a failed publisher process was charged to the broker. Both fixes were gates
  that measure the claim, not a longer sleep.

Deviation from §7: the milestone text specified the loop filter as an origin slot; M9 delivers the
property structurally (§11 corrected above). Named gaps, recorded rather than implied: the mesh is
single-host-verified (multi-host is a deployment question, not a protocol one — but no evidence yet),
dedupe covers 64 concurrent links, `MPUB`-style route batching is not implemented (forwarded traffic
carries inline refs, so per-message bytes are higher than the alias path could be), route traffic is
unencrypted per §12's v1 posture, and post-1.0 items (leafnodes/gateways, route discovery, cross-cluster)
remain out.

## 26. Post-1.0 native WebSocket lane (design-change note, 2026-12-23)

**Decision.** WebSockets were deferred in §1/§7 not because of BWP framing, but to keep browser support
from dragging a second session stack or ASP.NET/Kestrel into a 1-file NativeAOT broker. BWP is already
a length-prefixed byte stream with `Conn` behind `IConnTransport`, so the browser transport needed
only a carrier adapter — never a second protocol or session class.

What shipped (off by default, `ServerConfig.WsPort = -1` / `--ws-port` / `BELLOWS_WS_PORT`):

- **Dedicated port** (`4225` convention), same precedent as routes and the NATS bridge: HTTP Upgrade
  lives on its own socket so TCP BWP keeps "HELLO first, zero port sniffing". `Server.StartWebSockets()`
  runs before the engine branch and uses the BCL transport lane on **both** `bcl` and `epoll` servers,
  producing ordinary `Conn` sessions registered in `Router`. Auth (`START.token`), aliases, queue
  groups, `MaxSubscriptions`, `MaxPayload`, slow-consumer `CLOSE`, mesh `RSUB`/`RUNSUB` interest and
  M5 `DrainAsync` backlog-then-`CLOSE(Shutdown)` run **without a single `if (ws)` branch in `Conn` or
  `Router`** — that's what "reuses `Conn`" buys and why cross-transport tests exercise it directly.
- **RFC 6455 without ASP.NET or Pipelines.** `WebSocketUpgrade` hand-rolls HTTP/1.1 Upgrade (8 KiB header
  cap, Origin allowlist via `--ws-origins`, optional `bwp` subprotocol, compression never negotiated,
  `PushbackStream` preserves over-read bytes for `ManagedWebSocket`), then calls .NET's BCL
  `WebSocket.CreateFromStream(stream, options)` (`IsServer = true`, `KeepAliveInterval = Zero` — no
  double-pinging at WS layer while BWP `PING`/`PONG` stays end-to-end). Adds **zero** package references
  and **zero** FrameworkReferences. Measured on this box: NativeAOT `bell` 7,875,952 → 8,050,864 bytes
  (+171 KiB, +2.2 %); `ldd` still `libc`/`libm` only; container image ~91 MB (`docker-check.sh` unchanged).
- **Stream adaptation & error taxonomy.** `WebSocketTransport : IConnTransport` ignores WS message
  boundaries on receive (stream bytes straight into `Conn`'s `ByteRing`) and emits one complete Binary
  message per `IConnTransport.SendAsync` (so BWP frames are never split across server WS messages).
  Text WS frames are closed with WS `1003`, never fed to BWP. Three `ManagedWebSocket` facts drove
  careful code, all covered by tests:
  1. `Socket.Close(0)` is `LingerOption(0)` = **TCP RST**. Using it on normal close discarded queued BWP
     `CLOSE` bytes and produced client `EOFUnexpected`. Now `ShutdownSend()` synchronously sends WS
     `CloseOutput(1000)` then `Socket.Shutdown(Send)` (TCP FIN after BWP CLOSE + WS Close), and
     `DisposeAsync` runs only after both `Conn` tasks join and never uses `Close(0)`. `Close(0)` stays
     only on explicit `Abort()`, matching `SocketTransport.Abort`.
  2. `ManagedWebSocket.ReceiveAsync` **aborts the whole WebSocket** if cancelled through its
     `CancellationToken`. Passing `Conn`'s pre-WELCOME `authCts` token into it killed the socket before
     `CLOSE(AuthTimeout)` could be sent. Post-WELCOME reads pass `CancellationToken.None`; pre-WELCOME
     cancellable reads race an uncancellable `_ws.ReceiveAsync` into a transport-owned `_scratch`
     buffer against `Task.Delay(∞, ct)` — on timeout `Conn` gets its `OperationCanceledException` while
     `_ws` stays Open for `CLOSE(AuthTimeout)`. Abandoned read writes only `_scratch` and has its fault
     observed before socket close unblocks it.
  3. `ManagedWebSocket` forbids overlapping sends (`SendCloseSync` bypasses `Conn._sendLock`). All sends
     serialize on a transport-owned `SemaphoreSlim` with a bounded send budget (`WsSendTimeoutMs`),
     and sends are single-outstanding per peer so slow browsers cannot stall broker teardown.
- **Pool & ring lifecycle (MEMORY-MODEL rules).** WS `Conn`s are tracked with their `Session` tasks
  (`Task.WhenAll(reader, writer)`), removed from `Router` exactly once (`Interlocked` guard) **before**
  native teardown, and `DisposeNative()` only after task joins. Delivery-ring disposal
  (`RetireDelivery`) stays with `Router`'s sweeper: on `EpollReactor` (where BCL `StartAsync` doesn't
  start `_sweeper`) the WS lane starts its own `SweepLoopAsync` on its own token and joins it in
  `StopWebSocketsAsync` before `Router.DisposeRetired`/`Pool.Dispose()`. `/varz` gains `ws_port` and
  `ws_clients` appended **after** `max_pending_bytes`, leaving every prior byte and `active_connections`
  semantics unchanged.
- **Liveness boundary.** Like TCP BWP client conns, `bell` answers client `PING` and does not run an
  interval PING sender to BWP clients (`Conn` never grew a client PING loop). Clients (including future
  `bellows-ts` browser builds) run client-side `PING` timers measuring PONG age against
  `pingIntervalMs × pingMax`. Native TLS (`wss://` directly on `bell`) remains deferred (`SslStream`
  audit); `wss://` terminates at a TLS reverse proxy (OPS.md).

Gates: 25 new xUnit cases in `tests/Bellows.Tests/Runtime/WebSocketTests.cs` (BCL + epoll rows, cross-
transport fan-out/queue groups/req-rep, fragmentation/coalescing, negative-control `protocol_error_closes`
checks, clean RST/abort/text-1003 close paths, slow-consumer close + pool quiescence, drain backlog +
`CLOSE(Shutdown)`, 30-round mid-flow abort churn with `NativeBlock.LiveBlocks` canary, mesh interest
announce + abrupt-drop retraction). `Bellows.AotSmoke` extended **additively** (66 existing checks
untouched + 8 WS checks = 74/74 under NativeAOT). `scripts/ws-check.sh` / `.mjs` (zero npm deps) test real
`bell` processes on WS+TCP with PING/PONG registration barriers and SIGTERM drain rc=0 on JIT and AOT;
`scripts/docker-ws-check.sh` tests container WS + TCP from host. CI jobs `ws-check` and `docker-ws-image`
are **additive** — all pre-existing jobs and `release.yml` unchanged.

### Burst-rollover native buffer leak found by the WS slow-consumer tests (fixed here)

Writing the WS slow-consumer regression test surfaced a rare pre-existing `MsgBufPool` reference leak
that TCP tests did not trip reliably: **25 WebSocket tests initially failed ~60% of repeated runs with
`pool_outstanding=1` long after `ws_clients=0`, `subscriptions=0` and `Router` `_retiring` were drained.**
A native chunk scan showed the surviving block was a `DELIVER` buffer with `hdr[1] (refs) == 1`, already
removed from `_delivery` (so neither writer cleanup nor `RetireDelivery` could find it).

Root cause in `Conn.DrainBurstAsync` (and the identical burst loops in `Route.DrainBurstAsync` and
`NatsConn.DrainBurstAsync`): the loop condition `Dequeue(out ptr)` removes the next handle at loop
start, then on burst-buffer rollover (`used + len > buf.Length`) runs `await SendBatchAsync(buf, used)`
**before** `_pool.Release(ptr)`. If `SendBatchAsync` throws because the peer closed/aborted or the send
timed out, `finally` returns only the staging array — the already-dequeued `ptr` leaks with one reference.
With 16,422-byte deliveries in a 256 KiB burst buffer, rollover lands on frame 16 — matching the single
leaked `cap=32752` block found on every failure. WS hit it often because `WebSocketTransport` fails sends
promptly on closed/shutdown peer state rather than absorbing another megabyte into TCP kernel buffers.

Fix (all three `DrainBurstAsync` loops, `Conn.cs` / `Route.cs` / `NatsConn.cs`): release `ptr` in a
per-iteration `finally` while keeping `_pendingBytes`/`BytesOut` updates on the copied path — zero
allocations and unchanged non-throwing accounting. Verified after fix: `SlowConsumer_OverWs` 15/15 runs
green (previously failing ~60%), full WS suite 25/25 green 8/8 runs in a row (~12 s/run, zero pool-wait
timeouts). Full C# regression: core **206/206 ×3** on Linux (all 181 baseline test names present and
passing in TRX inventory diff), messaging **48/48 ×3** (all 48 baseline names passing), `AotSmoke`
74/74 NativeAOT, messaging AOT smoke 10/10, fuzz 2 M PASS, wire/churn/mesh-check PASS, Docker acceptance
(`docker-check.sh` unmodified and `docker-ws-check.sh` new) PASS. Portability matrix run locally
with stale cache moved aside: **43 cells, 0 failures**, fresh `AotSmoke` 74/74 on native and qemu-masked
Nehalem/Haswell cells, below-floor rc=134 refusals intact; NativeAOT `bell` still `libc`/`libm` only and
SIGTERM drain rc=0. NativeAOT WS also asserts wire
`CLOSE(SlowConsumer=8)` reaches a stalled browser before close — not a bare TCP RST.
