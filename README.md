# Bellows

A high-performance messaging broker in C# / **.NET 11 Native AOT**, built on the
[Anvil](https://github.com/patrikpop10/anvil) systems toolkit (`AnvilSharp.Toolkit` from nuget.org).

**NATS-comparable semantics, its own wire protocol.** Subjects with wildcards (`*`, `>`), queue
groups, request/reply via inboxes, at-most-once fan-out — delivered over **BWP**, a compact binary
protocol with per-connection subject aliasing: once a subject is `REG`'d, publishes are a 12-byte
fixed header + payload; routing never parses strings. Zero GC on the hot path, bounded memory by
construction, single native binary, no runtime install.

**Status:** M3 ✅ — the router: COW snapshot (SwissTable exact match + wildcard trie over
pre-interned tokens), queue groups, cross-connection `MsgBuf` fan-out — measured
**1.46 M deliveries/s** on 256 B loopback (p50 2.2 ms), conservation exact, all green under
NativeAOT (117 tests + 52/52 AOT smoke). Next: M4 backpressure + I/O bake-off (DESIGN.md §7).

## Quick start

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release            # 117 tests incl. live loopback integration
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke   # 52/52 incl. live sockets
```

Requires the .NET 11 SDK; NativeAOT on Linux needs clang.

## Client usage (works today, JIT or AOT)

```csharp
using Bellows.Client;
using System.Net;

await using var client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 4222));
client.Subscribe("orders.created", msg =>
    Console.WriteLine($"{msg.Subject}: {Encoding.UTF8.GetString(msg.Payload)} reply={msg.ReplyTo}"));

client.Publish("orders.created", "order-42"u8, replyTo: "_INBOX.me");
var answer = await client.RequestAsync("billing.charge", "amount=9"u8); // inbox + timeout built in
```

## What's in the box

| Path | What | Status |
|---|---|---|
| `docs/PROTOCOL.md` | BWP v0.1 — normative spec + frozen golden vectors | ✅ M1 |
| `src/Bellows/Protocol/Wire` | `FrameReader`, `Frames` codec (G2 headers), `WireBuffer`, `Goldens` | ✅ M1 (13 ns encode / 8 ns decode / 0 B) |
| `src/Bellows/Routing` | `InternTable` + COW `Router` (exact map + wildcard trie + queue groups) | ✅ M3 (1.56 M deliveries/s) |
| `src/Bellows.Client` | `BellowsClient`: handshake, alias-cached pub, sub, request, ping | ✅ M1 core |
| `src/Bellows/Transport` | `IConnTransport` seam + `SocketTransport` (epoll variant: M4 bake-off) | ✅ M2 |
| `src/Bellows/Runtime` | `Server`, `Conn` (rings + writer claim-wake), `MsgBufPool` (native refcounted buffers) | ✅ M2 |
| `src/Bellows/Protocol/FrameParser` | NATS text parser — reference/bridge seed (DESIGN §15) | archived M0 |
| `tools/Bellows.GenGoldens` | regenerates §12 wire vectors | ✅ M1 |
| `tools/Bellows.Cli` | `bell serve/sub/pub/req/ping/bench` (fan-out: `--pub-conns/--sub-conns`) | ✅ M2–M3 |
| `tests/Bellows.AotSmoke` | NativeAOT publish + run: goldens, stream replay, **live handshake + ring echo + MsgBuf pool** | ✅ 50/50 |
| `bench/` | BDN harness + WireBench | ✅ M1 |

## Roadmap (docs/DESIGN.md §7)

| Milestone | Deliverable |
|---|---|
| ~~M0~~ ✅ | Standalone repo, build/AOT/CI machinery, parser discipline |
| ~~M1~~ ✅ | BWP spec + codec + client SDK core + loopback handshake gate |
| ~~M2~~ ✅ | Server skeleton: `SocketTransport`, connection lifecycle on rings, full `REG/SUB/PUB/DELIVER` plumbing, `bell pub/sub/bench` CLI |
| ~~M3~~ ✅ | Router core: COW registry, wildcard trie, queue groups, `MsgBuf` fan-out — 1.56 M deliveries/s achieved |
| M4 | Backpressure tuning; BCL-vs-epoll I/O bake-off — ≥5 M msg/s aggregate gate |
| M5 | Ops: config, `/varz`, `/healthz`, graceful drain |
| M6 | Hardening (fuzz soak, churn, JIT↔AOT interop), 1.0-rc |

Not on the v1 roadmap: persistence/queues, clustering, TLS, NATS wire-compat (post-1.0 optional
ingest bridge reusing the retained M0 parser).
