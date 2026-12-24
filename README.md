# Bellows

A high-performance messaging broker in C# / **.NET 11 Native AOT**, built on the
[Anvil](https://github.com/patrikpop10/anvil) systems toolkit (`AnvilSharp.Toolkit` from nuget.org).

**NATS-comparable semantics, its own wire protocol.** Subjects with wildcards (`*`, `>`), queue
groups, request/reply via inboxes, at-most-once fan-out — delivered over **BWP**, a compact binary
protocol with per-connection subject aliasing: once a subject is `REG`'d, publishes are a 12-byte
fixed header + payload; routing never parses strings. Zero GC on the hot path, bounded memory by
construction, single native binary, no runtime install.

**Status:** Current release is **`v0.3.0`** on [GitHub Releases](https://github.com/patrikpop10/bellows/releases/tag/v0.3.0)
— adds the **Bellows Streams** sidecar deliverables (`bstreams` released alongside as
[`bstreams-v0.3.0`](https://github.com/patrikpop10/bellows/releases/tag/bstreams-v0.3.0)) and
`Bellows.Client` parity fixes on top of v0.2.0's opt-in native **WebSocket lane (`--ws-port`)** /
v0.1.x (M9 mesh, NATS ingest bridge, Docker support). NativeAOT binaries for linux-x64, **linux-arm64**,
win-x64 (~3.0–3.8 MB compressed archives; early v0.1.0 archives were ~1.5 MB before mesh/bridge additions),
SHA-256 `checksums.txt`, version stamped in-binary (`bell --version`, reporting real host mode `aot`/`jit`).
CI downloads its own published assets and runs them as the gate (`verify-assets` green on all three RIDs
for `v0.2.0`; every new tag, including `v0.3.0`, runs the same gate). M8 ✅ — the ISA ladder is built and **executed** at every x86-64 baseline on real
and CPUID-verified qemu-masked CPUs (43/43 cells green, 58/58 AotSmoke per RUN cell, zero SIGILL,
refusals verified by message not just exit code; `docs/PORTABILITY.md`), and the new
`portability-matrix` CI leg is green on main.
M9 ✅ — clustering: a static route mesh over `CAP_ROUTE`. Interest is announced (`RSUB`/`RUNSUB`,
OPTIONAL-flagged so an old node skips them instead of closing), forwarded traffic is a plain `PUB`, and
loop-freedom is structural — a node announces only its own local subscriptions and never re-forwards
what arrived from a peer — so the "origin slot" the plan assumed was never needed (it also never
existed in the code: `docs/CLUSTERING.md §5`). 24 cluster tests + `scripts/mesh-check.sh` prove links
form exactly-once per pair, cross-node delivery is exact, queue groups span nodes with balanced
weights, 100 flaps converge with no native drift, and a SIGKILLed node leaves the survivor at 200/200. M6 🚧 — hardening is otherwise done (10 k-conn churn ✅, 80 M-iter fuzz ✅,
wire-abuse ✅, memory-model review ✅, ISA-masked CI matrix ✅) but its final 12-h soak gate is
**still open**: the run started 2026-12-22 00:05 on artifact `0.1.4+23b84c2` ended at 01:22 when the
machine powered off (77 min, 169 telemetry rows — no drain/completion marker in
`soak-artifacts/soak-20261222-0005.meta`, so it does not count). What the partial data does show:
`pool_outstanding=0` on every row, `delivered==publishes` exactly, zero slow/protocol-error closes,
`native_live_blocks` a **sawtooth with a stable floor** (resets to ~615–650, i.e. churn retirement
working, not a leak) — while RSS floors crept 36.9→46.9 MB across cycles, the same unexplained creep
the handover flagged. Suite 169 + 48 messaging, green ×3; benchmarks in `docs/BENCHMARKS.md`
(best cell 3.85 M deliveries/s exact, gnatsd measured).
post-1.0 step 1 ✅ — the **NATS ingest bridge**: `nats.go`/natscli clients connect to a dedicated
`--nats-port`, and their subscriptions are ordinary local interest, so they interoperate with BWP
clients and cross the M9 mesh in both directions. Verified with raw-socket tests (12), the real natscli
(7 checks incl. inbox muxing and queue split), and three containers (`docker compose`). Plus first-class
**Docker support** (`Dockerfile`, `docker-compose.yml`, acceptance scripts). Post-1.0 native
**WebSocket lane** ✅ — opt-in `--ws-port` serves native BWP frames over RFC 6455 binary messages using
the exact same `Conn` sessions (browsers can speak BWP directly to `bell`, auth/drain/queue groups/mesh
included; `docs/PROTOCOL.md` §13, DESIGN §26). **Bellows Streams** ✅ — durable-log sidecar `bstreams`
(M2.0–M2.6) sits beside the unchanged stateless broker: segmented `MemoryMap` log with CRC recovery,
confirmed `$STREAM.PUB`, pull + push consumers (`ackPolicy: explicit|none`), C# `StreamsClient` +
`bellows-ts/streams`, full `bstreams` CLI, NativeAOT smoke, `scripts/streams-check.sh` and a separate
`bstreams-v*` release workflow (`docs/STREAMS.md`; user guide `docs/USAGE.md` §8). `bstreams` artifacts
are separate from the broker release (`bstreams-v0.3.0` is the first Streams release; `bell` assets do not
contain them; future releases use `bstreams-v*` tags). `bellows-draw` replays boards with zero peers online from the Streams disk log
(`bellows-draw/streams.json` + browser auto-detect). Next: TLS, `MPUB` — DESIGN §7 tail (durable
streams are the separate sidecar product, not broker disk state). Open
non-code items: M6's 12-h soak still needs one uninterrupted powered window (`scripts/soak.sh`,
harness hardened and validated in M9), and M9's named gaps in `docs/PORTABILITY.md`-style honesty:
real-AVX-512 hardware for the v4-positive cell, and a multi-host mesh run (the suite proves a 3-node
mesh on one host).

**New here?** [`docs/GUIDE.md`](docs/GUIDE.md) is the walkthrough — install to clustering to
troubleshooting, including the nuances that are hard to infer from a reference doc.

## Quick start

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release            # 211 tests on Linux (both engines; epoll rows Linux-only)
dotnet test tests/Bellows.Messaging.Tests -c Release  # 48 tests, typed bus over the raw client
dotnet test tests/Bellows.Streams.Tests -c Release    # 124 Streams tests (storage/config/API/SDK/push)
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke   # 74/74 incl. epoll + native WS engine
dotnet publish tests/Bellows.Streams.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.Streams.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.Streams.AotSmoke   # 25/25 Streams AOT
# real AOT processes: bell + bstreams loop-prevention, kill -9 zero-loss, push flow-control, drain:
dotnet publish tools/Bellows.Cli -c Release -r linux-x64 && dotnet publish tools/Bellows.Streams -c Release -r linux-x64 && \
  bash scripts/streams-check.sh                                                      # 20/20 checks
```

### Installing on a fresh machine (no build)

```bash
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
                              # ...or from a clone:  bash scripts/install.sh
pwsh scripts/install.ps1      # Windows x64: -> %LOCALAPPDATA%\Programs\bell + user PATH
```

After that first install, keep it current with the CLI itself: `bell update --check` (exit code
tells scripts) or `bell update` to self-replace — checksum-verified against `checksums.txt`.

The Streams sidecar has its **own installer** for its separate `bstreams-v*` release line (it does
not overwrite or stand in for `bell`, and `bell update` only updates `bell`):

```bash
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install-streams.sh | bash
# pin / choose prefix (same flags/env contract as the bell installer):
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install-streams.sh \
  | bash -s -- --version bstreams-v0.3.0 --prefix "$HOME/.local/bin" --no-path
# Windows x64 (from a clone; script is also runnable from the repo):
pwsh scripts/install-streams.ps1      # -> %LOCALAPPDATA%\Programs\bstreams\bstreams.exe + user PATH
```

`install-streams.sh` resolves the newest `bstreams-v*` GitHub release, downloads
`bstreams-<version>-<rid>.tar.gz`, verifies it against `checksums.txt`, installs `bstreams` on
PATH, and smoke-checks `bstreams --version`. Env equivalents: `BSTREAMS_VERSION`,
`BSTREAMS_PREFIX`, `BSTREAMS_REPO`; `--version` accepts `bstreams-v0.3.0`, `v0.3.0`, or `0.3.0`.

The scripts use `gh` when present, otherwise plain `curl`/`Invoke-WebRequest` — the repo is
public, no token needed; `--version TAG` / `-Version` pins a release. What a fresh
machine needs to **run** the binary is nothing beyond the OS: the NativeAOT build links
only `libc`/`libm` (glibc >= 2.34 floor — checked by `install.sh`, `musl` rejected with a
pointer) and Windows 10+ ships the required UCRT in-box. The **CPU floor is x86-64-v2 — SSE4.2 +
POPCNT, i.e. Nehalem (2008) or newer** (M8, measured on masked CPUs in `docs/PORTABILITY.md`). That
floor belongs to NativeAOT itself, not to us: the JIT path refuses the same pre-2008 CPU identically,
so there is no old-hardware fallback — but both refuse *cleanly* (a one-line diagnostic, never a
SIGILL), and `install.sh` now checks the CPU flags before downloading. No .NET runtime, no clang — those
only appear on the **build-from-source** path, which needs the .NET 11 SDK and (for AOT legs,
Linux) clang. Manual asset fetch still works: `gh release download v0.3.0 -R patrikpop10/bellows
-p 'bell-*' -p 'checksums.txt'` (verify with `sha256sum -c checksums.txt --ignore-missing`; run the extracted
`./bell serve`). `install.sh` with no `--version` resolves GitHub's `releases/latest`, which is `v0.3.0` today;
pass `--version v0.3.0` (or `BELL_VERSION=v0.3.0`) to pin it explicitly.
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

### Browser / WebSocket usage (`bellows-ts` over native `--ws-port`)

Start a broker with the WebSocket lane enabled (off by default; separate port from TCP `4222` so
`HELLO`-first framing on TCP is untouched):

```bash
bell serve --port 4222 --ws-port 4225 --token my-token
# ws://<host>:4225/bwp  (default path /bwp, optional subprotocol 'bwp')
```

Browsers and `bellows-ts` **0.2.0** clients speak **identical BWP frames inside WebSocket Binary
messages** — same `Conn` state machine on the broker, so `START.token` auth, wildcards, queue groups,
request/reply inboxes, `maxPayload`, slow-consumer `CLOSE`, M9 mesh forwarding, and `SIGTERM` backlog-first
drain all behave the same as TCP. No Node relay process needed:

```ts
import { BellowsClient } from 'bellows-ts'; // 0.2.0 — browser-safe ESM, zero runtime deps

// Browser native WebSocket; pass token via START.token (browsers cannot set WS HTTP headers).
const client = await BellowsClient.connect('ws://127.0.0.1:4225/bwp', {
  token: 'my-token',
  autoReconnect: true, // opt-in; replays SUBs sid/queue-stably after broker restarts/drains
});

client.subscribe('chat.room.>', (msg) => {
  console.log(msg.subject, new TextDecoder().decode(msg.payload));
});
client.publish('chat.room.1', new TextEncoder().encode('hello from browser'));

const reply = await client.request('svc.echo', new TextEncoder().encode('hi'));
await client.close();
```

- `bell` has no native TLS yet: terminate **`wss://`** at Caddy/nginx and proxy `/bwp` to
  `ws://127.0.0.1:4225` with `Upgrade`/`Connection` headers (snippet in `docs/OPS.md`).
- Set `--ws-origins https://your.app` to restrict browser `Origin` headers (CSWSH defence; empty = any origin).
- `bell` answers client `PING` and does not push interval `PING` to BWP clients — `bellows-ts` 0.2.0 runs
  client-side heartbeat `PING`s and closes/reconnects on missing `PONG` (`HEARTBEAT_MISSED`).
- Full details, wire binding and client interop: `docs/USAGE.md` §7 and `docs/PROTOCOL.md` §13.

## Streams sidecar (`bstreams`)

`bell` stays 100% stateless/zero-disk. Durable history, replay and acknowledged consumers live in the
in-repo **Bellows Streams** sidecar (contract: [`docs/STREAMS.md`](docs/STREAMS.md); guide:
[`docs/USAGE.md` §8](docs/USAGE.md#8-bellows-streams-sidecar-bstreams)):

```
browser / publisher ──BWP──▶ bell serve ──BWP (TCP)──▶ bstreams serve
                                   ▲                      │  segmented MemoryMap log on local disk
                                   └──── consumers ◀──────┘  ($STREAM.INFO/CONSUMER.*/PUB/ACK)
```

No changes to `bell`'s frame protocol or routing; no changes to Anvil. `bstreams` is its own NativeAOT
binary (`tools/Bellows.Streams`, `<PublishAot>true</PublishAot>`, `<AssemblyName>bstreams</AssemblyName>`):

```bash
# 1. a broker (same one as above)
bell serve --port 4222 --ws-port 4225

# 2. the sidecar, recording the configured streams into a local data directory
dotnet publish tools/Bellows.Streams -c Release -r linux-x64     # -> publish/bstreams
./tools/Bellows.Streams/bin/Release/net11.0/linux-x64/publish/bstreams serve \
  --data ./bstreams-data --connect 127.0.0.1:4222 --config streams.json [--api-token T]

# 3. inspect / publish / tail
bstreams info --connect 127.0.0.1:4222
bstreams pub  --connect 127.0.0.1:4222 --stream DRAW --subject draw.abc.events --payload '...' --sync   # prints seq
bstreams pub  --connect 127.0.0.1:4222 --subject raw.subject --payload hi                                # raw broker lane
bstreams tail --connect 127.0.0.1:4222 --stream DRAW --filter 'draw.abc.events' --start last
```

`streams.json` (see root `bellows-draw/streams.json` for a working example):

```jsonc
{
  "apiPrefix": "$STREAM.",
  "segmentBytes": 67108864,   // 64 MiB default, 8-aligned, max 1 GiB
  "syncMs": 50,               // group-commit msync+fsync barrel
  "streams": [
    { "name": "DRAW", "subjects": ["draw.*.events"], "maxSegments": 64, "maxBytes": 536870912 }
  ]
}
```

- Six fixed control subjects under `apiPrefix`: `$STREAM.INFO` (JSON), `$STREAM.CONSUMER.CREATE` /
  `DELETE` (JSON), `$STREAM.CONSUMER.FETCH` (binary, or JSON when the body starts with `{`),
  `$STREAM.PUB` (binary confirmed publish with `seq` + optional `sync` and bounded `msgId` dedupe),
  `$STREAM.ACK` (fixed binary ack/nack subject; also push `DELIVER.replyTo`). Optional `--api-token`
  is checked constant-time on mutating/admin endpoints (`INFO` is open).
- Pull consumers: durable cursor + serial lease, cumulative `ackSeq` piggyback, `filterSubject`,
  long-poll `expiresMs` on append signals, lease-expiry/NACK redelivery (`Redelivered` flag).
- Push consumers: log-only FIFO pumps with bounded `maxInFlight`/`maxInFlightBytes`, redelivery
  timer (`attempts`, optional `maxDeliveries` park), `ackPolicy: none` at-most-once, debounced durable
  `ackFloor`, ephemeral consumers memory-only (no `.json`/`.cur` files, inactivity reaped).
- **Honest semantics:** broker ingress is at-most-once (gap markers on reconnect + counters), the
  mmap log survives crash/`kill -9` (CRC scan recovery), consumer delivery is at-least-once.
  `>` streams skip `apiPrefix`/`_INBOX.`/`$SYS.` (no self-ingest loop); subject patterns are validated
  pairwise non-overlapping within a stream.
- **Install / release:** `scripts/install-streams.sh` (Linux) and `scripts/install-streams.ps1`
  (Windows) mirror `bell`'s installers against the separate `bstreams-v*` release line; the
  `bstreams-v0.3.0` release ships `bstreams-0.3.0-{linux-x64,linux-arm64}.tar.gz`,
  `bstreams-0.3.0-win-x64.zip`, `checksums.txt`, and the release workflow verifies the installer
  against the downloaded assets on all three RIDs.
- **C# SDK** (`src/Bellows.Streams.Client`, `StreamsClient`): one persistent muxed inbox
  (`_INBOX.streams.<hex>`) + `requestId` correlation and inline server replies — no per-request REG
  alias burn. `InfoAsync`, `CreateConsumerAsync`, `DeleteConsumerAsync`, `PublishAsync`, `FetchAsync`,
  `AckAsync`/`NackAsync`, `SubscribePush` (auto-ack after handler completion / nack on throw), and
  `ConsumeAsync` auto-ack long-poll iterator.
- **TypeScript/browser SDK** (`bellows-ts/streams` subpath): pure `DataView` codecs byte-compatible
  with the C# control plane; `StreamsClient` wrapping `BellowsClient` with `info`, `createConsumer`,
  `deleteConsumer`, `publish`, `fetch`, `ack`/`nack`, `subscribePush`
  (`Promise.resolve(handler(env)).then(ack, nack)`), `consume` async generator, and `apiToken`/`apiPrefix`.
- Tests: `tests/Bellows.Streams.Tests` (124 xUnit), `tests/Bellows.Streams.AotSmoke` (25/25 under
  NativeAOT), `scripts/streams-check.sh` (real AOT `bell` + `bstreams`, 20/20 checks incl. `kill -9`
  recovery, loop prevention, push flow-control, SIGTERM drain), `bellows-ts` offline 63 + live
  TCP/WS streams 2/2, `bellows-draw` zero-peer replay/concurrency/kill-9 tests. CI jobs
  `streams-tests`, `streams-aot-smoke` (3 RIDs), `streams-e2e`; `release-streams.yml` publishes
  `bstreams-v*` tags.

## What's in the box

| Path | What | Status |
|---|---|---|
| `docs/PROTOCOL.md` | BWP v0.1 — normative spec + frozen golden vectors | ✅ M1 |
| `src/Bellows/Protocol/Wire` | `FrameReader`, `Frames` codec (G2 headers), `WireBuffer`, `Goldens` | ✅ M1 (13 ns encode / 8 ns decode / 0 B) |
| `src/Bellows/Routing` | `InternTable` + COW `Router` (exact map + wildcard trie + queue groups) | ✅ M3 (1.56 M deliveries/s) |
| `src/Bellows.Client` | `BellowsClient`: handshake, alias-cached pub, sub, request, ping, **AutoReconnect + subscription replay**, `PublishInline` (no REG burn for one-shot replies) | ✅ M1–M5, M2.0 |
| `src/Bellows/Transport` | `IConnTransport` seam + `SocketTransport` (BCL, default) + `WebSocketTransport` (opt-in `--ws-port`, RFC 6455 carrier into the same `Conn`) + **epoll/eventfd reactor engine** (opt-in, B16 ADR) | ✅ M2–M4, post-1.0 WS |
| `src/Bellows/Runtime` | `Server`, `Conn` (rings + writer claim-wake), `MsgBufPool` (native refcounted buffers), `OpsServer` (`/varz`/`/healthz`), `FixedHistogram` (B15) | ✅ M2–M5 |
| `src/Bellows/Protocol/FrameParser` | NATS text parser — reference/bridge seed (DESIGN §15) | archived M0 |
| `tools/Bellows.GenGoldens` | regenerates §12 wire vectors | ✅ M1 |
| `tools/Bellows.Cli` | `bell serve/sub/pub/req/ping/bench/update/stop` — the product binary (fan-out, engines, ops port, `--ws-port` native WebSocket lane, `--nats-port` bridge, mesh flags, SIGTERM drain, self-update, machine lock, **NativeAOT publish**) | ✅ M2–M6, v0.2.0 WS |
| `tools/Bellows.Stress` | hardening harness: `churn` (10 k-conn), `fuzz` (both decoders, seeded), `wire` (socket abuse), `wschurn` (WebSocket lifecycle churn) | ✅ M6, post-1.0 `wschurn` |
| `src/Bellows.Streams` | Streams engine: `[NativeStruct]` segment/record headers, `MemoryMap` log + CRC recovery, retention, source-gen config, native ingest/writer, API server, pull/push consumers | ✅ M2.1–M2.4 |
| `src/Bellows.Streams.Client` | `StreamsClient` C# SDK over `Bellows.Client` (muxed inbox, pull/push/ack helpers, `ConsumeAsync`) | ✅ M2.3–M2.4 |
| `tools/Bellows.Streams` | `bstreams` NativeAOT CLI: `serve/info/pub/tail/consumers/--version`, flags > `BSTREAMS_*` env > default, exit codes 0/1/2/3, held signal registrations | ✅ M2.4–M2.5 |
| `tests/Bellows.Streams.Tests` / `tests/Bellows.Streams.AotSmoke` | Streams xUnit gates (124) / NativeAOT smoke (25/25 checks) | ✅ M2.1–M2.5 |
| `docs/STREAMS.md` | Streams design contract: storage format, ingest/commit, 6-subject wire formats, pull/push, SDKs, CLI, bellows-draw replay, CI gates | ✅ M2.0–M2.6 |
| `scripts/streams-check.sh` | Real AOT `bell` + `bstreams` e2e: loop prevention, `kill -9` zero-loss `--sync` recovery, pull redelivery, push flow-control, ephemeral hygiene, SIGTERM drain | ✅ M2.5 |
| `.github/workflows/release-streams.yml` | Separate `bstreams-v*` release pipeline (AOT bstreams ×3 RIDs + checksums + `--version` verify); `bell` release/installers untouched | ✅ M2.5 |
| `examples/chat` | ~90-line console chat over the raw client — connect/publish/subscribe/rooms/liveness dogfood | ✅ M8 |
| `examples/chat-bus` | the same chat on `Bellows.Messaging` — [Message] records + consumers + fluent registration | ✅ P4 |
| `tests/Bellows.AotSmoke` | NativeAOT publish + run: goldens, stream replay, live handshake + ring echo + MsgBuf pool, **epoll engine fan-out** (SUB registration count-gated, waits named — M8), **WebSocket lane + TCP↔WS cross fan-out** | ✅ 74/74 on linux-x64 (prior 66 checks untouched + 8 WS checks) |
| `bench/` | BDN harness + WireBench | ✅ M1 |
| `docs/BENCHMARKS.md` | M4 bake-off tables (engine matrix, ingest ceilings, gnatsd yardstick, freeze postmortem map) | ✅ M4 |
| `docs/OPS.md` | deployment: config, systemd, health/metrics semantics, memory bound, drain/failover | ✅ M5 |
| `docs/USAGE.md` | client SDK + CLI + WebSocket/browser + Streams sidecar guide (subscribe/publish/request/reconnect, `bell` flags, browser `bellows-ts` interop, `bstreams`/`bellows-ts/streams`/C# SDK) | ✅ M6, updated v0.2.0 + Streams |
| `docs/MESSAGING.md` | Bellows.Messaging plan: typed bus + `[Message]` source-gen over the raw client (P0–P4 ✅, CI legs live) | ✅ M10 |
| `docs/CLUSTERING.md` | M9 plan + record: route wire (RSUB/RUNSUB), link ownership, interest/forwarding semantics, measurements, **named gaps** | ✅ M9 |
| `docs/GUIDE.md` | **The user guide** — install/Docker/build, subjects & semantics, every CLI verb and exit code, client SDK nuances, `/varz` decoded, mesh, NATS bridge, limits, symptom-first troubleshooting | ✅ post-1.0 |
| `Dockerfile` + `docker-compose.yml` | NativeAOT image (91 MB, non-root, `bell ping` healthcheck, no runtime installed) + a three-node mesh stack | ✅ post-1.0 |
| `scripts/natscli-check.sh` | Third-party conformance: real natscli/nats.go against the bridge (muxed inboxes, queue split, interop both directions) | ✅ post-1.0 |
| `scripts/docker-check.sh` / `scripts/docker-mesh-check.sh` | Container acceptance: both protocols across the boundary, health, drain rc=0, cross-node cross-protocol delivery, heal after restart | ✅ post-1.0 |
| `scripts/ws-check.sh` + `scripts/ws-check.mjs` / `scripts/docker-ws-check.sh` | Native WebSocket acceptance: real `bell` WS+TCP cross-delivery, queue groups, token auth, `/varz` counters, drain rc=0, container boundary (zero npm deps) | ✅ v0.2.0 |
| `scripts/mesh-check.sh` | 3 real `bell serve` processes: links form 2/2/2, cross-node delivery exact, SIGKILL a node → survivor 200/200 → mesh heals → drains rc=0 | ✅ M9 |
| `docs/MEMORY-MODEL.md` | app-level fence tables: every cross-thread edge, both engines (M6 review) | ✅ M6 |
| `docs/PORTABILITY.md` | M8: measured CPU floors per cell, masked-CPU proof the SIMD ladder falls back, refusal semantics, **named untested gaps** | ✅ M8 |
| `scripts/portability-matrix.sh` | the M8 harness — builds every x86-64 baseline, RUN-or-REFUSE on real + qemu-masked CPUs (43 cells, CI-gated) | ✅ M8 |

## Roadmap (docs/DESIGN.md §7)

| Milestone | Deliverable |
|---|---|
| ~~M0~~ ✅ | Standalone repo, build/AOT/CI machinery, parser discipline |
| ~~M1~~ ✅ | BWP spec + codec + client SDK core + loopback handshake gate |
| ~~M2~~ ✅ | Server skeleton: `SocketTransport`, connection lifecycle on rings, full `REG/SUB/PUB/DELIVER` plumbing, `bell pub/sub/bench` CLI |
| ~~M3~~ ✅ | Router core: COW registry, wildcard trie, queue groups, `MsgBuf` fan-out — 1.56 M deliveries/s achieved |
| ~~M4~~ ✅ | Backpressure locked; BCL-vs-epoll bake-off + gnatsd yardstick — B16 ADR: BCL default, reactor opt-in (best cell 3.85 M/s exact) |
| ~~M5~~ ✅ | Ops: `/varz`+`/healthz`, latency histograms, graceful drain, client auto-reconnect, systemd docs — 12-h soak scheduled as M6 entry |
| M6 🚧 | Hardening: fuzz soak (80 M ✅), 10 k-conn churn ✅, wire abuse ✅, memory-model review ✅, JIT↔AOT interop ✅ — **12-h soak gate still open**: the run started 2026-12-22 00:05 on the release artifact (`0.1.4+23b84c2`) ended at 01:22 when the machine powered off, 77 min / 169 rows, no drain marker (`soak-artifacts/`). Partial evidence is clean where it is measurable (`pool_outstanding=0` every row, `delivered==publishes`, zero slow/perr, `native_live_blocks` sawtooth with a stable ~615–650 floor), RSS floor still creeping 36.9→46.9 MB. Harness is repo-resident (`scripts/soak.sh`, artifacts in `soak-artifacts/`) after the first run's evidence died in a `/tmp` wipe; gate = RSS slope + drain exit 0 |
| ~~M7~~ ✅ | Releases: tag → AOT binaries ×3 platforms + checksums, CI verifies its own published assets; repo public since Dec-18; `bell --version` stamped — v0.1.0 live |
| ~~M8~~ ✅ | Portability: x86-64 baseline ladder (shipped floor = **v2 / SSE4.2+POPCNT**, measured) built **and run** on real + CPUID-verified qemu-masked CPUs — 43/43 cells green, zero SIGILL, CI leg `portability-matrix` green on main; `docs/PORTABILITY.md` names the gaps that need hardware (v4-positive, pre-2008 box) |
| ~~M9~~ ✅ | Clustering: static route mesh over `CAP_ROUTE` — RSUB/RUNSUB interest announcements, structural loop-freedom (announce local-only + never re-forward, replacing the never-materialized "origin slot" plan), per-publish peer mask that also collapses overlapping legs to one copy, route heartbeat + redial + full replay, mesh-wide queue groups with member-count weighting; 24 cluster tests + a 3-process `mesh-check.sh` gate (see `docs/CLUSTERING.md`) |
| post-1.0 NATS bridge + Docker ✅ | `--nats-port` bridge reviving the retained M0 text parser (`nats.go`/natscli clients share subjects, queue groups and mesh), plus NativeAOT container image + acceptance scripts |
| post-1.0 WebSocket lane ✅ | Native opt-in `--ws-port` serving BWP over RFC 6455 on the exact same `Conn` session class (browsers via `bellows-ts` 0.2.0 with no relay) — released in **v0.2.0** (`docs/PROTOCOL.md` §13, `docs/DESIGN.md` §26) |
| Phase 2 Bellows Streams ✅ | Separate in-repo sidecar `bstreams`: segmented MemoryMap log, 6-subject API, pull/push consumers, C# `StreamsClient` + `bellows-ts/streams`, CLI/AOT smoke/streams-check/CI/release-streams, `bellows-draw` zero-peer replay — `docs/STREAMS.md` (M2.0–M2.6; released as `bstreams-v0.3.0`) |

Still deferred in `bell` core: native TLS (`SslStream` trim/AOT audit — use `wss://` via edge proxy), `MPUB`,
MQTT, `$SYS` telemetry. Durable streams / JetStream-style persistence ship as the **separate sidecar product**
**Bellows Streams** (`bstreams`, `docs/STREAMS.md`), keeping `bell`'s core broker 100% zero-disk
(`docs/DESIGN.md` §1/§7/§13). Clustering moved **into** scope — M9 (`docs/DESIGN.md` §15).
