# Bellows

A high-performance, **NATS-compatible** messaging broker in C# / **.NET 11 Native AOT**, built on the
[Anvil](https://github.com/patrikpop10/anvil) systems toolkit (`AnvilSharp.Toolkit` from nuget.org).

Pub/sub with subject wildcards (`*`, `>`), queue groups, and request/reply — zero GC on the hot path,
bounded memory by construction, single ~25 MB native binary, no runtime install.

**Status:** M0 — protocol parser shipped (goldens + fuzz + AOT smoke green). Server transport lands
in M1. Design contract: [docs/DESIGN.md](docs/DESIGN.md).

## Quick start

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke
```

Requires the .NET 11 SDK; NativeAOT on Linux needs clang.

## Parse demo

```csharp
using Bellows.Protocol;

ReadOnlySpan<byte> wire = "PUB orders.created r.inbox 5\r\nhello\r\n"u8;
if (FrameParser.TryParse(wire, ParseOptions.Default, out FrameView f, out int consumed, out _) == ParseOutcome.Ok)
{
    // borrowed views, zero allocations:
    // f.Subject == "orders.created"   f.Reply == "r.inbox"   f.Payload == "hello"
}
```

## Roadmap (from docs/DESIGN.md §7)

| Milestone | Deliverable |
|---|---|
| ~~M0~~ ✅ | Repo scaffold, NATS frame parser, golden/fuzz tests, AOT smoke |
| M1 | Loopback echo: TCP transport, CONNECT/INFO/PING/PONG, self-subscribe; `nats` CLI connects |
| M2 | Router core: subject interning, COW registry, wildcard trie, queue groups, fan-out rings |
| M3 | Backpressure + slow consumers; BCL-vs-epoll I/O bake-off, benchmark gate vs `gnatsd` |
| M4 | Ops: config, `/varz`, `/healthz`, graceful drain |
| M5 | Hardening: fuzz soak, connection churn stress, 1.0-rc |
