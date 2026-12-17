# Bellows

A high-performance messaging broker in C# / **.NET 11 Native AOT**, built on the
[Anvil](https://github.com/patrikpop10/anvil) systems toolkit (`AnvilSharp.Toolkit` from nuget.org).

**NATS-comparable semantics, its own wire protocol.** Subjects with wildcards (`*`, `>`), queue
groups, request/reply via inboxes, at-most-once fan-out — delivered over **BWP**, a compact binary
framing with per-connection subject aliasing (no strings on the hot path). Zero GC on the message
path, bounded memory by construction, single ~25 MB native binary, no runtime install.

**Status:** M0 ✅ — repo + AOT pipeline + reference parser (59 tests, fuzz, AOT smoke green).
M1 is the BWP spec + codec + client SDK. Design contract: [docs/DESIGN.md](docs/DESIGN.md) ·
protocol sketch: §2 (normative spec at M1) · protocol pivot note: §15.

## Quick start

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke
```

Requires the .NET 11 SDK; NativeAOT on Linux needs clang.

## What's in the box today

| Path | What |
|---|---|
| `src/Bellows/Protocol` | M0 NATS-text parser — **reference/bridge seed** (§15); becomes the shape template for the BWP `FrameCodec` |
| `tests/Bellows.Tests` | goldens, error matrix, concatenation replay, 50 k-iter mutation fuzz |
| `tests/Bellows.AotSmoke` | NativeAOT publish + execute gate (11 checks) |
| `bench/Bellows.Bench` | BenchmarkDotNet harness — ~56 M frames/s, 0 B/msg established as the bar |
| `docs/DESIGN.md` | decisions B1–B15, ownership map, milestone gates, perf targets |

## Roadmap (docs/DESIGN.md §7)

| Milestone | Deliverable |
|---|---|
| ~~M0~~ ✅ | Standalone repo, build/AOT/CI machinery, protocol parser discipline proven end-to-end |
| M1 | **BWP spec** (`docs/PROTOCOL.md`) + G2-codec frames, handshake, `Bellows.Client` SDK core |
| M2 | Loopback echo: server skeleton, `REG/SUB/PUB/DELIVER`, `bell pub/sub/bench` CLI |
| M3 | Router core: alias table, COW registry, wildcard trie, queue groups, fan-out rings — ≥1 M msg/s gate |
| M4 | Backpressure/slow consumers; BCL-vs-epoll I/O bake-off — ≥5 M msg/s aggregate gate |
| M5 | Ops: config, `/varz`, `/healthz`, graceful drain |
| M6 | Hardening (fuzz soak, churn stress, JIT↔AOT interop), 1.0-rc |

Not on the v1 roadmap: persistence/queues (JetStream-class), clustering, TLS, NATS wire-compat
(arrives post-1.0 as an optional ingest bridge reusing the retained M0 parser).
