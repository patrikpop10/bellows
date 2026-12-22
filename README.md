# Bellows

A high-performance messaging broker in C# / **.NET 11 Native AOT**, built on the
[Anvil](https://github.com/patrikpop10/anvil) systems toolkit (`AnvilSharp.Toolkit` from nuget.org).

**NATS-comparable semantics, its own wire protocol.** Subjects with wildcards (`*`, `>`), queue
groups, request/reply via inboxes, at-most-once fan-out — delivered over **BWP**, a compact binary
protocol with per-connection subject aliasing: once a subject is `REG`'d, publishes are a 12-byte
fixed header + payload; routing never parses strings. Zero GC on the hot path, bounded memory by
construction, single native binary, no runtime install.

**Status:** M7 ✅ — `v0.1.0` ships on GitHub Releases: NativeAOT binaries for linux-x64,
**linux-arm64**, win-x64 (~1.5 MB archives), SHA-256 `checksums.txt`, version stamped in-binary
(`bell --version`) — CI downloads its own published assets and runs them as the gate.
Previous: M6 hardening (10 k-conn churn ✅, 80 M-iter fuzz ✅, wire-abuse ✅, memory-model review,
ISA-masked CI matrix — 12-h soak re-running on the release artifact via `scripts/soak.sh`, closes
~12:05 Dec-22) and M5 ops surface. Suite 133/133 incl.
arm64; benchmarks in `docs/BENCHMARKS.md` (best cell 3.85 M deliveries/s exact, gnatsd measured).
Next: M8 portability matrix → M9 clustering (route mesh + heartbeat liveness) — DESIGN.md §7/§15.

## Quick start

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release            # 133 tests, both engines, live loopback
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke   # 56/56 incl. epoll engine
```

### Installing on a fresh machine (no build)

```bash
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
                              # ...or from a clone:  bash scripts/install.sh
pwsh scripts/install.ps1      # Windows x64: -> %LOCALAPPDATA%\Programs\bell + user PATH
```

After that first install, keep it current with the CLI itself: `bell update --check` (exit code
tells scripts) or `bell update` to self-replace — checksum-verified against `checksums.txt`.

The scripts use `gh` when present, otherwise plain `curl`/`Invoke-WebRequest` — the repo is
public, no token needed; `--version TAG` / `-Version` pins a release. What a fresh
machine needs to **run** the binary is nothing beyond the OS: the NativeAOT build links
only `libc`/`libm` (glibc >= 2.34 floor — checked by `install.sh`, `musl` rejected with a
pointer) and Windows 10+ ships the required UCRT in-box. No .NET runtime, no clang — those
only appear on the **build-from-source** path, which needs the .NET 11 SDK and (for AOT legs,
Linux) clang. Manual asset fetch still works: `gh release download v0.1.0 -R patrikpop10/bellows
-p 'bell-*'` (verify with `sha256sum -c checksums.txt`; run the extracted `./bell serve`).
Both scripts are CI-gated on every release tag (release.yml verify-assets runs them as a user would).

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
| `src/Bellows.Client` | `BellowsClient`: handshake, alias-cached pub, sub, request, ping, **AutoReconnect + subscription replay** | ✅ M1–M5 |
| `src/Bellows/Transport` | `IConnTransport` seam + `SocketTransport` (BCL, default) + **epoll/eventfd reactor engine** (opt-in, B16 ADR) | ✅ M2–M4 |
| `src/Bellows/Runtime` | `Server`, `Conn` (rings + writer claim-wake), `MsgBufPool` (native refcounted buffers), `OpsServer` (`/varz`/`/healthz`), `FixedHistogram` (B15) | ✅ M2–M5 |
| `src/Bellows/Protocol/FrameParser` | NATS text parser — reference/bridge seed (DESIGN §15) | archived M0 |
| `tools/Bellows.GenGoldens` | regenerates §12 wire vectors | ✅ M1 |
| `tools/Bellows.Cli` | `bell serve/sub/pub/req/ping/bench/update/stop` — the product binary (fan-out, engines, ops port, SIGTERM drain, self-update, machine lock, **NativeAOT publish**) | ✅ M2–M6, extended M8 |
| `tools/Bellows.Stress` | hardening harness: `churn` (10 k-conn), `fuzz` (both decoders, seeded), `wire` (socket abuse) | ✅ M6 |
| `examples/chat` | ~90-line console chat over the raw client — connect/publish/subscribe/rooms/liveness dogfood | ✅ M8 |
| `examples/chat-bus` | the same chat on `Bellows.Messaging` — [Message] records + consumers + fluent registration | ✅ P4 |
| `tests/Bellows.AotSmoke` | NativeAOT publish + run: goldens, stream replay, live handshake + ring echo + MsgBuf pool, **epoll engine fan-out** | ✅ 56/56 |
| `bench/` | BDN harness + WireBench | ✅ M1 |
| `docs/BENCHMARKS.md` | M4 bake-off tables (engine matrix, ingest ceilings, gnatsd yardstick, freeze postmortem map) | ✅ M4 |
| `docs/OPS.md` | deployment: config, systemd, health/metrics semantics, memory bound, drain/failover | ✅ M5 |
| `docs/USAGE.md` | client SDK + CLI guide (subscribe/publish/request/reconnect semantics) | ✅ M6 |
| `docs/MESSAGING.md` | Bellows.Messaging plan: typed bus + `[Message]` source-gen over the raw client (P0–P4 ✅, CI legs live) | ✅ M10 |
| `docs/MEMORY-MODEL.md` | app-level fence tables: every cross-thread edge, both engines (M6 review) | ✅ M6 |

## Roadmap (docs/DESIGN.md §7)

| Milestone | Deliverable |
|---|---|
| ~~M0~~ ✅ | Standalone repo, build/AOT/CI machinery, parser discipline |
| ~~M1~~ ✅ | BWP spec + codec + client SDK core + loopback handshake gate |
| ~~M2~~ ✅ | Server skeleton: `SocketTransport`, connection lifecycle on rings, full `REG/SUB/PUB/DELIVER` plumbing, `bell pub/sub/bench` CLI |
| ~~M3~~ ✅ | Router core: COW registry, wildcard trie, queue groups, `MsgBuf` fan-out — 1.56 M deliveries/s achieved |
| ~~M4~~ ✅ | Backpressure locked; BCL-vs-epoll bake-off + gnatsd yardstick — B16 ADR: BCL default, reactor opt-in (best cell 3.85 M/s exact) |
| ~~M5~~ ✅ | Ops: `/varz`+`/healthz`, latency histograms, graceful drain, client auto-reconnect, systemd docs — 12-h soak scheduled as M6 entry |
| M6 🚧 | Hardening: fuzz soak (80 M ✅), 10 k-conn churn ✅, wire abuse ✅, memory-model review ✅, JIT↔AOT interop ✅ — **12-h soak re-running since 2026-12-22 00:05 on the release artifact (0.1.4+23b84c2)** via `scripts/soak.sh` (first run's evidence died in a `/tmp` wipe; harness is now repo-resident, artifacts in `soak-artifacts/`); gate = RSS slope + drain exit 0, closes ~12:05 |
| ~~M7~~ ✅ | Releases: tag → AOT binaries ×3 platforms + checksums, CI verifies its own published assets; repo public since Dec-18; `bell --version` stamped — v0.1.0 live |
| M8 | Portability: AOT across machines — ISA baselines (x86-64 v1/v2/v3, arm64), masked-fallback proofs, `docs/PORTABILITY.md` |
| M9 | Clustering: NATS-style route mesh — `CAP_ROUTE`, subscription announcements, origin-slot loop filter, route heartbeat PING/PONG + reconnect-and-re-announce (M5 replay state machine, server-grade), mesh-wide queue groups |

Not on the roadmap: persistence/queues (JetStream-style), TLS, NATS wire-compat (post-1.0 optional
ingest bridge reusing the retained M0 parser). Clustering moved **into** scope — M9 (DESIGN §15).
