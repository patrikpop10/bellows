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

A single-binary, stateless pub/sub message router in the NATS mold: clients connect over TCP,
speak the NATS wire protocol, publish to **subjects**, and subscribers receive fan-out copies with
**wildcard matching** (`*`, `>`) and **queue groups** (load-balanced delivery). Request/reply comes
for free from the same primitive (reply subject on the message). Millisecond-free routing, no disk,
no queues that grow unboundedly.

### In scope for v1 (mirrors gnatsd "core server")

| Feature | Notes |
|---|---|
| NATS text protocol | `INFO CONNECT SUB UNSUB PUB HPUB MSG PING PONG +OK -ERR` |
| Subject wildcards | `*` single token, `>` trailing, trie-based match |
| Queue groups | round-robin within `(subject, group)`, per-delivery |
| Request/reply | reply subject routing; no server-side machinery needed |
| Client limits | `max_payload`, `max_subscriptions`, ping interval/timeout enforcement, auth timeout |
| Slow consumer detection | bounded per-connection delivery ring; overflow ⇒ connection close (NATS `max_pending` semantics) |
| Auth | token + username/password from CONNECT; TLS deferred (§12) |
| Ops | `/varz`-style stats (plain text or hand-rolled JSON), `/healthz` HTTP on a second port |
| Graceful shutdown | stop accept → drain writers → close, bounded time |

### Explicit non-goals for v1 (each is a separate product surface in NATS)

- **JetStream / persistence / at-least-once** — Bellows is fire-and-forget like core NATS. This is the
  single biggest scope decision; it keeps the broker 100% in Anvil's unmanaged, zero-disk world.
- **Clustering / routes / leafnodes / gateways** — architecture leaves hooks (§11), but a v1 server is
  one process, one logical "account".
- **TLS, MQTT, WebSockets, $SYS telemetry streams, adaptive heartbeats, no-responders hints**.

### Why wire-compatibility (decision, not default)

Implementing the *real* NATS protocol instead of a cleaner binary one buys: the entire client
ecosystem (Go/Rust/C/Java/.NET NATS clients) as our conformance suite, `nats bench` / `nats sub` /
`nats pub` CLI as free load generators and smoke tests, and instant migration path for users.
The text protocol is trivially parseable with SIMD (`IndexOf(CRLF)`, fixed-token dispatch), so the
compat cost is near zero on our hot path.

---

## 2. Design decisions (ADR summary)

| # | Decision | Rationale |
|---|----------|-----------|
| **B1** | **Standalone repository (`bellows`), standalone solution; Anvil consumed as the published `AnvilSharp.Toolkit` NuGet package** (central `Directory.Packages.props`, pinned, currently 0.1.2) | Product and library have different release cycles, CI, and issue surfaces — the app must not squat in the toolkit repo. The hard boundary keeps the frozen toolkit API honest: Bellows can't sneak a private knob into Anvil; every gap becomes a real upstream proposal. Doubles as the permanent live proof of the toolkit's "consumer from NuGet, AOT-clean" story (anvil M6 §17.2). Dev escape hatch for genuine toolkit bugs: `dotnet pack ../anvil -o .feed` + local-source restore (never committed as the primary source). Package bumps are deliberate commits in lockstep with toolkit releases. |
| **B2** | **NATS wire protocol, byte-exact** (§1) | Free conformance + benchmark ecosystem; parser is SIMD-friendly anyway (§7). |
| **B3** | **Routing happens inline on the connection's read path** (like gnatsd), not through a central dispatcher thread | One fewer cross-thread hop per message (~100 ns is the whole margin at 10 M msg/s); the registry read side is lock-free (§5) so inline routing doesn't serialize readers. Fan-out cost = one `MpMcRing.TryEnqueue` per matching subscription — exactly the handoff the Vyukov ring is built for. |
| **B4** | **Shaped like this: `K` I/O workers, each connection owned by exactly one worker for read *and* write; other workers may *enqueue* to a connection's bounded `MpMcRing<MessageRef>`** | Ownership keeps per-connection buffers (`ByteRing` read side, write-staging side) single-threaded — legal under Anvil's threading rules (USAGE §8.1). Cross-thread delivery uses the one primitive the toolkit blesses for N+M: bounded Vyukov ring, `false` = backpressure signal (memory-model §3). Capacity per connection = configurable `max_pending` (default 512 messages / 8 MiB bytes). |
| **B5** | **Two-phase I/O engine, decision gate at M3: (a) BCL `System.Net.Sockets` async + worker tasks, (b) custom `epoll`/`eventfd` reactor over raw fds via `Anvil.Interop.Libc`** | (a) ships in week one, AOT-safe, zero new syscalls code. (b) is where NATS-class numbers live (pinned cores, `writev` payload gather, no BCL async machinery on the hot path) but is a real engineering budget. We pick with **measurements at M3** (parser+router+ring microbench in isolation), not belief. The `IConnectionTransport` seam (§6) makes the swap an M3-sized change, not a rewrite. |
| **B6** | **Payloads are refcounted native blocks** (`MsgBuf`: 32-byte header `{refs, len}` + payload, allocated from a size-classed free list over `IPageAllocator`) | A published message fans out to N subscriber rings; nobody copies the payload until a writer stages it to a socket. Producer allocates one block, `refs = 1 + matches` handed out during fan-out (plain stores — the ring's release-write publishes), each writer decrements after staging, last release returns it to the free list. Interlocked refcount on a padded word is the only cross-thread atomic the hot path pays. Chosen over Anvil epoch reclamation (phase 2 in the toolkit) precisely because it is simple and provable: the ring *is* the reference (memory-model §1's "payload outlives via owner-level sync" rule, made concrete by the count). |
| **B7** | **Subscription registry = copy-on-write snapshot** — immutable per-publish view containing { `FlatMap<ulong, SubList, U64>` exact map + wildcard radix trie over interned subject ids }; writer lock serializes SUB/UNSUB, readers `Volatile.Read` the root word | Subscriptions are written O(1) per client action but read on *every* message — a read-mostly problem, and COW gives wait-free reads with zero locks (no concurrent map needed; Anvil's v1 FlatMap is explicitly single-threaded, DESIGN §4.5 non-goal — we honor that instead of fighting it). Rebuilding the whole trie per sub-change is O(total subs); fine to ~10⁴ subs per account. Sharding by account, and swapping to "patch + version nodes" only if a benchmark shows rebuild pain (documented risk §13). |
| **B8** | **Subjects are interned to `ulong` ids at SUB/PUB time** — global read-mostly `FlatMap<Utf8Key, ulong>` intern table, key bytes copied into a registry-lifetime `Arena` | Routing math becomes integer (exact map probe on the id, trie over id tokens); the parser never rehashes subject strings; `Utf8Key`'s borrow contract (USAGE §10.1 caveat) is honored structurally: interned bytes live in an arena that the process never rewinds. First-seen subjects (PUB with no subs) cost one intern probe + miss — no allocation. |
| **B9** | **Message descriptor crossing rings is a 32-byte unmanaged struct**: `{ MsgBuf* ptr; uint subjectId; uint replyId; ushort sid; flags }` — reply subject travels as an interned id, expanded to bytes at encode time | USAGE §8.3: `T` crossing threads must be `unmanaged`. Interning both sides keeps the descriptor fixed-size and inline in the ring (Vyukov cells store `T` in place, no reclamation). |
| **B10** | **Backpressure = connection-level, never broker-level** | `TryEnqueue` false ⇒ mark slow consumer, emit `-ERR 'Slow Consumer'`-equivalent close (NATS behavior), decrement refs for undelivered matches. There is no unbounded structure anywhere in the process: rings bounded (B4), payloads freed by refcount (B6), arenas pooled. Memory is bounded by `connections × max_pending` + in-flight, computable at startup. |
| **B11** | **Writer wake: spin→park per worker, not per connection** | Per-connection parked threads don't scale; per-worker does. Phase (a) BCL mode: each connection has exactly one *task-based* drainer guarded by a CAS claim bit (drain-until-empty + rescan), MpMcRing needs no waiter API (memory-model §3 says non-blocking by design). Phase (b) reactor mode: `eventfd` per worker + ring poll. `SpscRing`'s existing Dekker park protocol is the written reference for the hybrid wait; the reactor gets its own memory-model section before merge (DESIGN §9.1 discipline applied to app code). |
| **B12** | **Hand-rolled text parsing over `SimdSpan`; no `System.IO.Pipelines`, no `StreamReader`, no string allocations on the hot path** | The protocol is line-framed: `IndexOf(CRLF)` scans (SIMD), command dispatch is a length+first-4-bytes compare (PUB/SUB/MSG/HPUB share prefixes — compare the discriminator), numbers parsed by a tiny unsigned decimal kernel over `SearchValuesByte` digit sets. `BinWriter` encodes outgoing frames into the connection's write ring. Toolkit D12 says rings are the pipeline substrate — Bellows is the proof. |
| **B13** | **GC stays out of the hot path but is not abolished**: connections and their managed state are ordinary GC objects from `ObjectPool<Conn>`; everything message-shaped is native (B6/B9) | 100k idle connections of managed state is background-GC noise; per-message GC alloc is a throughput killer. Anvil's own stance (DESIGN §5 "GC under AOT") applies: small managed footprint, off-heap data. Gate: hot-path benches show 0 B/message allocated. |
| **B14** | **Config & INFO JSON without reflection**: CLI/env + a hand-rolled JSON *encoder* for INFO (field list is static), a tiny hand-rolled parser (or `System.Text.Json` source-gen) for CONNECT | `DisableRuntimeMarshalling` + trim-as-errors mean anything reflective dies at build. INFO is a template with ~20 known fields — 200 lines of `BinWriter`-style code beats a serializer dependency. |
| **B15** | **Stats via padded counters + periodic snapshot** (the `[Counter]` pattern from Anvil G5, replicated app-side): msgs in/out, bytes, fanout ratio, slow-consumer closes, ring saturation, p50/p99 enqueue-latency histograms (fixed-bucket, per-worker) | DESIGN §5 diagnostics rule: no logging framework, no events; cheap counters, operator-visible at `/varz`. Histograms in fixed native buckets — allocation-free by construction. |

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
           │    parse frames (B12): SUB/UNSB → mutate registry (writer lock)
           │                      PUB/MSG  → route:
           │                        subject ─intern→ id (B8)
           │                        payload ─copy→ MsgBuf (B6, from pool)
           │                        registry.match(id) (B7, lock-free)
           │                        for each matching sub:
           │                          refs++ ; sub.conn.deliverRing.TryEnqueue(desc)  (B4/B9)
           │                          (queue group: pick one member, round-robin)
           │
           │  WRITE PATH (claim bit or reactor wake, B11):
           │    drain deliverRing ─► encode MSG/HPUB frame (BinWriter)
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
| `FrameParser` | `SimdSpan.IndexOf/IndexOfAny`, `ByteRing` two-window views | command dispatch, number kernel, header split (HPUB/MSG+) |
| `Encoder` | `BinWriter` over write ring | MSG/PING/INFO framing, \r\n discipline |
| `InternTable` | `FlatMap<Utf8Key,ulong>`, `Arena`, RwLock-stripe or lock+swap | id issuance, collision audit test |
| `Router` | `FlatMap<ulong,SubList,U64>` + trie, COW root | trie node types (arena-backed), match iteration as ref-struct cursor, queue-group RR counters |
| `DeliverRing` | `MpMcRing<MessageRef>` per subscription-connection | byte-weighted admission (bytes counter, PaddedLong) |
| `MsgBuf` | `IPageAllocator` blocks, free list (tagged `LockFreeStack` shape or per-worker lists + steal) | 32-byte refcount header, Interlocked add/release, poison fill in debug |
| `Conn` | `ObjectPool<Conn>`, `ByteRing` read, write staging | state machine (auth/limits/sids), claim-bit drainer |
| `Server` | `System.Net.Sockets` (phase a) | accept loop, worker pool, config, lifecycle, `/varz` mini-HTTP |
| `Bellows.Cli bench/pubsub` | server's own parser/encoder | `nats bench`-alike load tool (AOT) |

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
| **M0 — Scaffold** ✅ | Standalone `bellows` repo (B1): `src/Bellows` classlib + Tests/AotSmoke/Bench projects, slnx, CI; `FrameParser` complete over all verbs incl. HPUB/HMSG header split | ✅ golden vectors + 50 k-iter mutation fuzz + 2 000-frame concatenation replay + AOT smoke executed in CI; **0 B/msg** on the parse bench. Deviation §15: parser is contiguous-span based, ring-wrap handling lands with the M1 reader loop |
| **M1 — Loopback echo** | `SocketTransport`; CONNECT/INFO/PING/PONG; one connection PUBs → its own SUB receives; `-ERR` paths; max_payload/auth-timeout | `nats sub x` ↔ `nats bench pub` work against Bellows; leak canary green; AOT smoke |
| **M2 — Router core** | InternTable, COW registry (exact + `*`/`>` trie), fan-out via DeliverRing + MsgBuf, UNSUB w/ counts, request/reply, queue groups (basic RR) | nats.go client conformance subset; fanout bench ≥1 M msg/s 256B loopback; conservation stress: N pubs = exactly N×matches receives, no dup |
| **M3 — Perf gate & I/O decision** | slow-consumer policy; B5(a) vs B5(b) bake-off (same box, `nats bench` matrix); **writev/affinity spike** if (b); config + limits polish | documented benchmark table vs `gnatsd` on identical hardware; B5 decision recorded as an ADR note here |
| **M4 — Ops surface** | `/varz`+`/healthz` mini-HTTP; stats/histograms (B15); graceful drain; log-line story; systemd unit notes | soak 12 h: RSS flat, zero LiveBlocks drift, p99 stable |
| **M5 — Hardening & 1.0-rc** | fuzz soak (parser + wire), 10 k-connection churn stress, weak-memory review of reactor section, bench report committed, README/USAGE for the app | full CI matrix (incl. `DOTNET_EnableAvx2=0` parser paths), AOT publish ≤ ~25 MB, hot path 0 B/msg |

Deferred to post-1.0, in order of leverage: TLS (`SslStream`, trim audit needed), `$SYS`, cluster
hooks (§11), JetStream-lite (segmented log via `Anvil.IO.MemoryMap` — natural but a different product),
WebSockets/MQTT.

---

## 8. Performance targets (honest, measured on the toolkit's dev box class)

| Metric | Target | Comparison |
|---|---|---|
| Pub→sub throughput, 256 B, fanout 1, loopback | ≥ 1.5 M msg/s single server | measure `gnatsd` on same box in M3 — report both |
| Aggregate (16 cores, 8 clients × topics) | ≥ 5 M msg/s | same |
| End-to-end p50 / p99 (idle server) | < 50 µs / < 200 µs | loopback, isolated |
| Hot-path GC allocation | **0 B per message** (only connection churn allocates) | `MemoryDiagnoser` + native-stats bench pair |
| RSS @ 10 k conns × 1 k subs | bounded & predictable: Σ rings + interned keys | startup-computable upper bound (B10) |
| Binary | single ~20–30 MB AOT executable, no runtime install | publish gate |

NATS server is a very good C implementation; we will not win everywhere. The claim we defend at M3:
**within 2× of gnatsd on throughput, with .NET-developer ergonomics and a smaller binary** — and we
print the numbers even where they lose, benchmark-report style.

---

## 9. Testing strategy (inherits the toolkit playbook, adds conformance)

- **Golden + fuzz parser corpus**: hand-built frame fixtures, byte-mutation fuzz against guard-region
  builds (`GuardRegionAllocator`), all widths under ISA-masking CI (D5 story applied to the parser).
- **Conformance**: nats.go client test-style scripts + `nats` CLI smoke in CI (install Go binary, pinned
  version); our own `bench/pubsub` CLI speaks the same protocol (dogfoods parser+encoder).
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
│   └── Bellows/
│       ├── Bellows.csproj       # core classlib (Protocol/Routing/Transport/Runtime namespaces)
│       ├── Protocol/            # FrameParser ✅, Encoder, InfoBuilder  (M0 ✅ / M1)
│       ├── Routing/             # InternTable, Registry (COW), Trie, SubList          (M2)
│       ├── Transport/           # IConnTransport, SocketTransport, EpollTransport?    (M1/M3)
│       └── Runtime/             # Server, Conn, Worker, MsgBuf pool, Config, Stats    (M1–M4)
├── src/Bellows.Server/          # thin exe host (Main → config → Server.RunAsync)     (M1)
├── tools/Bellows.Cli/           # pubsub/bench load tools (AOT, dogfood codec+parser)  (M2)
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

Single server, but we keep gnatsd's later options open by *not designing them away*:
`MessageRef` carries a 16-byte origin slot (unused, zeroed); the registry is already account-keyed
(one account today); `IConnTransport` treats "route" as just another connection type with no client
state machine. No loop-detection logic ships in v1 — the slot is the placeholder, documented.

---

## 12. Security posture for v1

Token/user-pass auth (constant-time compare), max payload enforced pre-allocation (never trust the
wire length as an allocation size without an upper bound first — parser rejects > max_payload),
auth-timeout (default 1 s) closes silent pre-CONNECT sockets, per-connection byte/message rate caps
optional, bind-address config, no reflection, no dynamic codegen. TLS deferred with a written reason
(`SslStream` trim/AOT audit is its own milestone). DoS: bounded everything (B10) is the real answer.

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

Open questions for the product owner: name (`Bellows` OK?), whether ≥1.5 M msg/s §8 targets match
your ambition, and whether conformance CI against the Go client ecosystem is wanted from M1 or M2.
(Repo shape is settled: standalone repository consuming the toolkit from NuGet — B1.)

---

## 15. M0 outcome notes (scaffold + parser, verified on this machine)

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

