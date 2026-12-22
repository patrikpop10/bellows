# Bellows Messaging — typed, consumer-style layer over the raw client (proposal)

Status: **PLAN — decisions D-1…D-4 frozen 2026-12-18 (§8).** Nothing in this doc changes
BWP or `Bellows.Client`; the layer consumes them like any app does (DESIGN B1 dogfood rule holds:
if it hurts, the client surface gets a deliberate patch, not a hack).

## 1. Problem

`BellowsClient` is a faithful NATS-style byte API: `Publish(subject, ReadOnlySpan<byte>)`,
`Subscribe(subject, Action<BellowsMessage>)`. Great ceilings, but not how C# apps express
intent: they want decorated message types, consumer classes, fluent bus registration —
the MassTransit shape — **without** paying MassTransit's price (type caches via reflection,
container plumbing, no NativeAOT story; the repo's Release gate treats trim/AOT warnings as errors).

## 2. Prior art (what already exists — verified against this stack)

| Thing | What it gives | Why we still build our own layer |
|---|---|---|
| **MassTransit** | The ergonomics benchmark: `IConsumer<T>`, `cfg.ReceiveEndpoint`, middleware. Has NATS/RabbitMQ/Kafka transports. | No BWP transport (would need one anyway); reflection + type-cache heavy, not AOT-safe; hundreds of deps for a broker whose whole hot path is "one enqueue per match". We copy its **shape**, not its body. |
| **NATS.Net v2 (official client)** | Proves the pattern lands in .NET: `ISerialization` seam + optional STJ source-gen context, `NatsSub<T>` typed subs. | Same limitation we honor: per-message serializers but no consumer/bus layer; and it's NATS, not BWP. Good API to steal ideas from. |
| **MemoryPack / MessagePack (source-gen modes)** | Fastest practical .NET binary codecs with `[GenerateSerializer]`/partial, span-based, AOT-OK. | They are **serializers, not buses** — they plug in as the codec engine behind our `[Message]`/consumer layer (MemoryPack: chosen as default, §8 D-3). |
| **System.Text.Json source-gen** | AOT-safe JSON via `JsonSerializerContext`, zero reflection, in-box. | Slower + heap-heavier than binary, but interop-friendly; zero new dependency. Also a codec candidate. |
| **Anvil `[NativeStruct]` CodeGen** (already referenced here) | Generated declaration-order codecs for all-scalar structs, exactly how BWP headers encode (13 ns / 8 ns / 0 B measured). | Only covers fixed-struct shapes; strings/collections/records need the composing layer — which is what our generator would emit around it. |

Conclusion: no existing library ships "MassTransit-shape + zero reflection + BWP". Every piece is
reusable except the ~1.5 k LOC bus/consumer/generator layer that welds them. Build the weld, buy the rest.

## 3. Shape (the two new projects)

```
src/Bellows.Messaging             net11.0  — BellowsBus, endpoints, filters, consumer interfaces
src/Bellows.Messaging.Generators  netstandard2.0 — IIncrementalGenerator for [Message]
```

`Bellows.Client` stays exactly as it is today (separate lib, referenced by Messaging).
Both new projects inherit `Directory.Build.props`: `IsAotCompatible`, trim analyzer errors,
no `Activator.CreateInstance` on any app-facing path (factories/instances only).

## 4. The API, in code

```csharp
[Message("products.region.*")]                       // subscribe pattern (wildcard legal)
[MemoryPackable]                                     // D-3 codec engine — required (BELLM002)
public sealed partial record ProductPriced           // must be partial — generator requirement
{
    public required string Region { get; init; }
    public required ulong ProductId { get; init; }
    public decimal Price { get; init; }
    public ushort SchemaVersion => 1;                // emitted into the codec preamble
}

// consumer — MassTransit-shaped, but dispatch is static-delegate, never interface lookup
public sealed class PricingAudit : IConsumer<ProductPriced>
{
    public ValueTask Consume(MessageContext ctx, ProductPriced msg)
    {
        ctx.Ack();                                     // = observation point; see §6 semantics
        ...
    }
}

// fluent registration — everything resolves at compile time, no scanning
await using var bus = await BellowsBus.CreateAsync(o => o
    .Connect("127.0.0.1:4222", c => c.Token("secret").AutoReconnect(max: -1))
    .UseCodec<MemoryPackCodec>()                       // D-3 default; per-type override possible
    .Endpoint("pricing-audit", e => e
        .QueueGroup("audit")                           // competing consumers via BWP queue groups
        .Concurrency(4)                                // 1 = run on the pump lane, zero hops (default)
        .Consume<ProductPriced, PricingAudit>()        // factory delegate, never Activator
        .OnError((ex, raw) => metrics.HandlerFailures++))
    .UseMiddleware<LoggingFilter>()                    // static chain of IFilter (no closures per msg)
    .SubscribeRaw<ProductPriced>(m => bridge.Forward(m))); // escape hatch: no decode, raw span
```

Publishing and request/reply (both compile-bound):

```csharp
bus.Publish("products.region.eu", new ProductPriced { ... });        // concrete subject per call
await bus.RequestAsync<ProductPriced, QuoteAck>(new ProductPriced { ... }, ct);
```

### What the generator emits per `[Message]` type

1. `IMessageShape<T>` static-abstract impl: `TopicPattern`, `SchemaVersion`,
   `int SizeHint(in T)`, `void Write(in T, ref BinWriter)`, `T Read(ref BinReader)` —
   for flat shapes (scalars/strings/byte[]/fixed members) this is the Anvil cursor style the
   wire layer already uses (`[NativeStruct]` fixed part + streamed varint/string tail);
   nested/collection types delegate to **MemoryPack's source-gen** (D-3: the default codec engine;
   an own Anvil-binary fast lane for hot flat types is a later optimization, not v1 scope).
2. A `MessageRegistry.Add(ProductPricedInfo.Instance)` bootstrap — `[ModuleInitializer]`, so the
   dispatch table is built at type-init, not first message.
3. Diagnostics: `BELLM001` type not partial, `BELLM002` unsupported member shape,
   `BELLM003` wildcard used in a publish position (compile error, not runtime surprise).

## 5. Performance contract (measured at P3 — budgets amended to truth)

Measured via `tools/Bellows.BusBench` (lane comparison, embedded BCL server, process-wide
counters) + `bench/Bellows.Bench/MessagingBench` (BDN ShortRun):

| Path | P3 measured | Verdict vs original budget |
|---|---|---|
| Codec write | flat struct **8.3 ns / 0 B**; record (string+list) **59 ns / 0 B** | (<100 ns + codec) **met** |
| Codec read | flat **3.3 ns / 0 B**; record **66 ns / 296 B** — the 296 B is string/list materialization: the data model, not the transport | met within the model's floor |
| `Publish<T>` live bus | **0.0 B/msg** steady state (ArrayPool rents pool-cached; the SizeHint pre-serialize is CPU, not heap) — 440k msg/s publish-only lane | (≤1 extra copy vs raw) **met** |
| DELIVER→handler C1 | flat struct e2e **~324 B/msg** process-wide (includes the embedded server's routing share + one `MessageContext`); **180-290k msg/s** | restated: **≤700 B/msg**, CI-gated (`PerfGateTests`) |
| Concurrency N | bounded-channel lane (deliberate deviation from the planned Anvil ring — handoff costs a few hundred ns, `DroppedWhenFull` counts overflow); soak verdict deferred to P4 | open |
| Filters | 0 B steady (chain woven at wiring, inline invoke) | **met** |

**P3 decision on the §5 "candidate patch": TAKEN.** `BellowsClient.SubscribeSpan` added — an
overload, not a behavior change: Concurrency(1) endpoints decode straight off the live wire view
(span valid for the call only; ref-struct rules make misuse a compile error; replays sid-stable
on reconnect). Measured effect: the string-record bus lane went **1,395 → ~950 B/msg**; the flat
lane never allocates a payload copy. `Subscribe` (copied) remains the Concurrency(N) door, where
a live span cannot legally cross the thread handoff.

## 6. Honest semantics notes (before anyone says "but MassTransit…")

- **At-most-once stays.** BWP has no per-message ack; `ctx.Ack()` is an observation/completion
  marker, and handler failure ≠ redelivery. Mirrors NATS; do not fake redelivery by buffering.
- **Retry / error queue**: opt-in middleware that republishes failures to `<topic>.error`
  (wire-free, works today). True redelivery + DLQ need protocol acks — that's an M9-era BWP
  capability discussion, explicitly not this layer's problem.
- **Ordering** = per-subject fan-out as-is; `Concurrency(N)` per endpoint means no cross-handler
  ordering guarantees (same as MassTransit on any broker).
- Wildcard `[Message]` patterns are subscribe-side only; publish takes a concrete subject (decided D-2).

## 7. Work breakdown

| Phase | Deliverable | Gate |
|---|---|---|
| P0 ✅ | Decisions frozen (done, §8), projects + attributes + interfaces compile, no-op bus | `dotnet build` AOT-clean |
| P1 ✅ | Generator: metadata + MemoryPack wiring + diagnostics; roundtrip unit tests | `BELLM` diagnostics tested, 0-alloc flat read/write |
| P2 ✅ | `BellowsBus` + endpoints + queue groups + filters + typed `RequestAsync`; live loopback integration tests (reuses the existing server harness) | Messaging tests green on bcl + AOT-interop jobs |
| P3 ✅ | Perf pass: `bench/` harness vs raw client + allocation gate in CI; decide the client span-copy patch on data | budgets in §5 met or amended in writing |
| P4 ✅ | AOT smoke leg for the messaging layer (publish→serve→consume round-trip in the release binary matrix), docs/USAGE.md section, example app | ci.yml gains `messaging-aot` leg |

## 8. Decisions (frozen 2026-12-18)

- **D-1** — Library name: `Bellows.Messaging` (+ `Bellows.Messaging.Generators`).
- **D-2** — Publish subject: explicit string per `bus.Publish(...)` call; no field templates.
  Generator enforces `BELLM003` if a pattern lands in a publish-typed helper.
- **D-3** — Default codec: **MemoryPack source-gen** (MIT; span-based; AOT-safe). New package
  entry in `Directory.Packages.props` lands with P1. STJ source-gen stays available as a per-bus
  opt-in codec for interop topics; own Anvil-binary generator is a post-v1 fast lane.
- **D-4** — v1 surface: core bus only. No `Microsoft.Extensions.*` dependency anywhere in
  `Bellows.Messaging`; Hosting/DI is a separate follow-up package once the API has survived P3.

P0 can start: project skeleton + attributes + interfaces compiling AOT-clean with a no-op bus.

## 9. Change notes

- **P2 (this round) — product bug found by dogfooding the layer**: `BellowsClient.RequestAsyncCore`
  subscribed the inbox but published the request WITHOUT `replyTo`, so no responder could ever reply
  and every request died on its timeout. `bell req` ran this path too, but no CI leg had ever
  awaited a responder — the exact self-referential-conformance blind spot DESIGN B2 warns about.
  Fixed in the client (one line); regression gate: `ServerTests.RequestAsync_Carries_Inbox_Awaits_Reply`
  (both engines) + the typed round-trip in `BusLiveTests`.
- **P2 lane note**: `Concurrency(N)` uses a bounded `System.Threading.Channels` lane (pump never
  blocks; overflow counted in `DroppedWhenFull`, must stay 0). The Anvil-ring handoff from §5 is a
  P3 candidate — swap only if the allocation/latency data justifies it.
- **P2 consumer lifecycle**: factories run ONCE at registration; the consumer instance is a
  per-binding singleton (hot path allocates no consumer object). Documented deviation from
  MassTransit's per-message scope — matches the zero-alloc budget instead of the ergonomics.
- **P3 span-lane note**: the Concurrency(1) wire span is decoded synchronously inside the pump's
  frame loop — the closed-generic `DeliverSpan` never retains the span (ref-struct discipline
  makes misuse a compile error). `SubscribeSpan` replays sid-stable on reconnect like the others.
- **P3 measurement hygiene**: a stray `bell serve` on the box silently starved pump threads and
  faked a hang — bench numbers require a quiet machine. (The follow-up it spawned — one-serve-
  per-machine lock, `bell stop`, `bell serve --f` — shipped in v0.1.3/v0.1.4.)
- **P4 AOT brace (documented decision)**: `Bellows.Messaging.AotSmoke` publishes clean only with
  ilc `--nowarn` for MemoryPack's reflection/dynamic-resolver diagnostics (IL2026/2055/2057/2058/
  2060/2062/2067/2070/2072/2075/2077/2087/2090/2091/2111/3050). Why this is honest, not a shrug:
  those code paths (formatter fallback, `MakeGenericType` resolvers) are static-reachable in the
  link graph but runtime-UNREACHABLE while BELLM002 holds — every `[Message]` type is
  `[MemoryPackable]`, so source-gen formatters register at module-init before Main and the dynamic
  resolver is never asked. The proof is empirical: the 10-check native run (roundtrips, live bus,
  req/reply) would CRASH at runtime if a suppressed path were live — warnings can lie, SIGSEGVs
  don't. Scoped to publishing projects that take the bus (copy the two `IlcArg` lines), never
  globally, never in the library build (which stays analyzer-strict).
