# Bellows — Usage (client SDK · CLI · server · Streams)

## 1. Client SDK (`Bellows.Client`)

Add the project reference (or build against the sources; the SDK is AOT/trim-clean by CI gate).

```csharp
using Bellows.Client;
using System.Net;

var opts = new ClientOptions
{
    Token = "s3cret",                        // or User/Password
    AutoReconnect = true,                    // survives server restarts / drains (M5)
    OnReconnected = () => Console.WriteLine("re-established, subs replayed"),
};
await using var client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, 4222), opts);
```

### Subscribe

```csharp
uint sid = client.Subscribe("orders.created", msg =>
{
    Console.WriteLine($"{msg.Subject} [{msg.Payload.Length}B] reply={msg.ReplyTo}");
});
client.Subscribe("orders.*", ...)      // '*' = one token; wildcards are wire-level
client.Subscribe("orders.>", ...)      // '>' = trailing match
client.Subscribe("work", h, queue: "workers");   // queue group: one member per message, balanced
client.Unsubscribe(sid);                          // or Unsubscribe(sid, maxMsgs: 100) for a tail
```

Handler runs on the client's pump task — keep it short or hop threads yourself. Handlers that
throw never kill the pump.

**Zero-alloc lane** (for hot consumers, exactly what `bell bench` uses):

```csharp
client.OnRawDelivery = payloadSpan => { /* valid only during the call — copy if kept */ };
client.SubscribeRaw("metrics.*");
```

Raw deliveries skip `BellowsMessage` allocation and payload copies entirely.

### Publish

```csharp
client.Publish("orders.created", "order-42"u8);                   // immediate: hits the socket before return
client.Publish("events", data, replyTo: "_INBOX.me");            // request/reply: reply subject is just a subject

// throughput loops — batched lane:
for (...) client.PublishBatched("metrics.cpu", sample);
client.Flush();   // one syscall per batch; Flush also happens automatically when a control frame goes out

// inline subject: no REG alias burn, for server replies to high-cardinality one-shot inboxes
client.PublishInline("_INBOX.one-shot", "reply-bytes"u8);
```

Ordering contract: frames leave in call order; `Flush()` (or any control frame) ships everything
staged before it. `Publish` (immediate) never waits on the batch buffer. `PublishInline(subject,
payload, replyTo)` writes `SubjectRef.OfInline` instead of calling `EnsureAliasLocked(subject)` —
`AliasMax` slots (default 1M, never evicted) are not spent on per-request inbox subjects; `Publish`
itself is byte-identical to before.

### Request/reply

```csharp
var reply = await client.RequestAsync("billing.charge", "amount=9"u8);  // inbox sub + timeout built in
```

At-most-once like everything else: timeout means "no answer seen", not "not processed".

### Failure semantics

- Publishes while disconnected **throw** `ConnectionClosedException` (with `AutoReconnect`,
  they throw during the reconnect window — including the pre-`WELCOME` handshake window after the
  TCP reconnect attaches — and succeed after `WELCOME` + subscription replay; nothing is silently
  queued). `OnReconnected` fires only after the state is open again, so publishing inside the
  callback works.
- Slow-consumer closes affect the *subscriber's server-side conn*: your handler stops receiving
  and the next client operation reports the close reason; with `AutoReconnect` the subscriptions
  come back automatically. Size consumers so you stay inside `MaxPendingBytes`/`MaxPendingMsgs`.

## 2. CLI (`bell`)

```bash
bell serve  [--port 4222] [--token T] [--id NAME] [--max-payload N]
            [--engine bcl|epoll] [--workers N] [--pin] [--ops-port N] [--auth-ms N] [--f]
            [--routes h1:p1,h2:p2] [--route-port N] [--route-token T] [--nats-port N]
            [--ws-port N] [--ws-path /bwp] [--ws-origins o1,o2]
bell sub    SUBJECT [--queue Q] [--count N] [--url host:port] [--token T]
bell pub    SUBJECT [MESSAGE] [--reply R] [--url host:port] [--token T]
bell req    SUBJECT [MESSAGE] [--url host:port] [--token T]
bell ping   [--url host:port] [--token T]
bell bench  [--msgs N] [--size N] [--embedded] [--url host:port]
            [--engine bcl|epoll] [--workers N] [--pin]
            [--pub-conns N] [--sub-conns N] [--sub-conns 0 = ingest-only]
            [--subject S] [--window N]
bell update [--check] [--to TAG]
```

Notes:
- Every `serve` flag has a `BELLOWS_*` env fallback (see `docs/OPS.md` §1 and `docs/GUIDE.md` §5).
- `--ws-port N` (`BELLOWS_WS_PORT`, default `-1` off) opens the native **WebSocket listener** on its own port
  for browser and WebSocket BWP clients (`ws://host:N/bwp` by default; `--ws-path` overrides path, `--ws-origins`
  sets an optional Origin allowlist). Shares auth (`--token` via `START.token`), subjects, queue groups, limits
  and the mesh with TCP clients — see **§7** below. `--nats-port` (`BELLOWS_NATS_PORT`, default `-1` off) opens
  the NATS text-protocol bridge for `nats.go`/natscli clients. CLI verbs `sub`/`pub`/`req`/`ping`/`bench`
  themselves connect over **TCP** BWP (`--url host:port`).
- SIGINT/SIGTERM → graceful drain: backlog delivered, `CLOSE(Shutdown)`, exit 0.
- `bell sub` fails fast: when the connection dies (drain, crash, network loss) it prints
  `connection lost: <reason>` and exits nonzero — watchers/CI steps never hang on a dead broker.
- `bell stop`: graceful shutdown of the running server via its lock-file pid (SIGTERM → drain → exit 0).
  Needed because Ctrl-C only reaches a serve attached to your terminal — a detached/soak server ignores
  `kill -INT` (.NET needs a console for SIGINT dispatch). Exit 0 = stopped or none was running.
- `bell serve --f` (or `--force`): replace the running serve in one step — graceful stop of the holder,
  then start. Refuses instead of fighting if the holder won't drain; never SIGKILLs.
- `bell update [--check] [--to TAG]`: self-replaces this binary from GitHub Releases, verifying
  the archive against `checksums.txt` before swap (atomic same-dir rename on Unix; Windows stages
  `bell.exe.new` beside the running exe). `--check` is a scriptable probe — exit 0 = current,
  1 = update available. `BELL_REPO`/`GH_TOKEN` point it at a private mirror.
- `--embedded` co-hosts the server (self-test mode; expect lower absolute numbers than
  out-of-process — clients share cores with workers).
- Bench conservation: every subscriber must receive every message exactly once (`--sub-conns 1`
  runs same-connection echo; 0 = ingest-only with no conservation).
- `--window` must stay below the server's `MaxPendingMsgs` (default 4096) or the slow-consumer
  policy will correctly fire (DESIGN §20, freeze layer 4).

## 3. Operations

Health `/healthz`, metrics `/varz`, systemd, memory bounds, slow-consumer tuning loop:
**`docs/OPS.md`**. Protocol spec: `docs/PROTOCOL.md`. Benchmarks: `docs/BENCHMARKS.md`.
Threading/fence rules for contributors: **`docs/MEMORY-MODEL.md`**. Streams sidecar operations,
storage layout and control-plane wire formats: **`docs/STREAMS.md`** (user guide below in §8).

WebSocket `/varz` fields: `ws_port` (`0` when lane off) and `ws_clients` (attached WebSocket sessions) are
appended after `max_pending_bytes`; `active_connections` keeps its historical TCP BWP client meaning, so add
`ws_clients` (and `nats_clients` for bridge clients) if you want total attached front-door sessions.

WebSocket acceptance scripts (use isolated ports/TMPDIR; safe alongside a running server):
- `bash scripts/ws-check.sh` — runs against JIT `bell` from `dotnet build`; `BELL_BIN=/path/to/bell` tests a
  NativeAOT binary. Checks `/varz` fields, cross TCP↔WS delivery, queue groups, auth, and `SIGTERM` drain `rc=0`.
- `IMG=bellows:local bash scripts/docker-ws-check.sh` — container WS+TCP acceptance from the host (ops port
  intentionally **not** published — `OpsServer` is loopback-only inside containers by design).
- `dotnet run --project tools/Bellows.Stress -c Release -- wschurn --conns 300 --cycles 6` (`--engine epoll` on
  Linux) — WebSocket lifecycle churn with pool/native-block leak canaries.

## 4. Embedding the server (tests, exotic hosts)

`ServerConfig` also exposes `WsPort` (`-1` off by default, `0` ephemeral), `WsPath` (default `"/bwp"`),
`WsAllowedOrigins` and `WsSendTimeoutMs`; when enabled, read the bound port from `server.WsEndpoint`.
WebSocket clients speak ordinary BWP frames over WebSocket Binary messages (`docs/PROTOCOL.md` §13).

```csharp
using Bellows.Runtime;
var server = new Server(new ServerConfig
{
    ServerId = "app-embedded",
    Engine = ServerEngine.EpollReactor,   // or BclAsync (default, cross-platform)
    OpsPort = 0,                          // ephemeral /varz+/healthz; -1 = off
    MaxPayload = 16 * 1024,               // per-conn ring sizing driver (OPS.md §4 formula)
    MaxPendingMsgs = 4_096,
    WsPort = 0,                           // optional native WebSocket lane (0 = ephemeral, -1 = off by default)
});
await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
// ... server.Port / server.OpsHttpPort / server.WsEndpoint now bound (WS URL: ws://127.0.0.1:<WsEndpoint>/bwp) ...
await server.DrainAsync(TimeSpan.FromSeconds(5));   // graceful; StopAsync() for hard stop
```

Everything message-shaped is native memory (`MsgBufPool`): `server.Pool.Outstanding` returns to
0 under quiescence — the built-in leak canary (`LeakCanary_*` tests + stress harness gate it).

## 5. Typed bus (`Bellows.Messaging`)

The layer above the byte API: messages are records, topics are attributes, consumers are classes —
everything bound at compile time (source generator, closed generics, zero reflection; the
`Bellows.Messaging.AotSmoke` proves it natively, `messaging-aot` CI leg).

```csharp
[Message("orders.*")]                     // subscribe pattern (wildcards legal)
[MemoryPackable]                          // D-3 codec — required, enforced (BELLM002)
public sealed partial record OrderPlaced  // must be partial
{
    public required string Region { get; init; }
    public decimal Total { get; init; }
}

public sealed class Audit : IConsumer<OrderPlaced>
{
    public ValueTask Consume(MessageContext ctx, OrderPlaced m)
    {
        Console.WriteLine($"{ctx.Subject}: {m.Total}");
        ctx.Reply(new Ack { Ok = true });         // when the delivery came from RequestAsync
        return default;
    }
}

await using var bus = await BellowsBus.CreateAsync(o => o
    .Connect("127.0.0.1:4222", c => c.Token("secret").AutoReconnect())
    .UseMiddleware<Metrics>()                     // filters: woven once per endpoint×type
    .Endpoint("audit", e => e
        .QueueGroup("workers")                    // competing consumers
        .Concurrency(4)                           // default 1 = zero-hop pump lane (span decode)
        .Consume<OrderPlaced, Audit>()
        .OnError((ex, ctx) => log.Fail(ctx.Subject, ex))));

bus.Publish("orders.eu", new OrderPlaced { Region = "eu", Total = 9.99m });
var ack = await bus.RequestAsync<OrderPlaced, Ack>("orders.billing", req);
```

Rules that matter:

- **Publish subjects are concrete** (`D-2`): patterns are subscribe-side only; the generator
  rejects malformed topics (`BELLM004`), the bus rejects wildcards at publish (`ArgumentException`).
- **At-most-once stays** (§6 of `docs/MESSAGING.md`): `ctx.Ack()`/`OnError` are observation, not
  redelivery — failures count in `bus.HandlerFailures` / `bus.DecodeFailures`, the lane survives.
  Schema skew (producer `Version` bump) throws `SchemaMismatchException` instead of misparsing.
- **Consumer instances are singletons per binding** (factory runs at registration; the hot path
  allocates no consumer object).
- NativeAOT apps publishing with this lib need the scoped `--nowarn` brace for MemoryPack's
  runtime-dead dynamic resolver — see `tests/Bellows.Messaging.AotSmoke/*.csproj` (copy the two
  `IlcArg` lines) — justified in `docs/MESSAGING.md` §9.
- Side-by-side samples: `examples/chat` (raw client) vs `examples/chat-bus` (typed bus) — same
  wire, half the lines.

## 6. The mesh, from a client's seat (M9)

**Nothing in the client API changes.** A cluster is servers, not a client feature: you connect to one
node's client port and the mesh behind it is invisible. What clustering changes is what a few
guarantees *mean*, so they are spelled out here rather than discovered under load:

- **Subscriptions are mesh-wide.** A subscriber anywhere in the cluster receives a publish made
  anywhere else, when the subject matches. Interest converges in milliseconds (gate: < 100 ms,
  measured as the minimum over repeated rounds — a single-sample latency assert is a flake with a
  number attached).
- **Queue groups span nodes.** `queue: "workers"` members on different servers join the same
  round-robin, so one message goes to exactly one member cluster-wide — and a remote member counts as
  the real membership behind its leg, not as one anonymous hop (that weighting is what keeps a
  2-worker node from receiving half of what a 2-local-worker node does).
- **At-most-once is now end-to-end.** A message can be lost at a mesh hop (a peer being torn down, a
  slow-peer close) exactly as it can be lost to a slow client. Nothing is queued, retried, or replayed
  by the broker, and `delivered` counts legs a node enqueued — not legs an application saw.
- **No ordering across nodes.** Per-connection order holds; cluster-wide order does not exist.
- **Reply subjects work across the mesh** with no special handling: your `_INBOX` is just another
  subscription, announced like any other, so a service on the far side can answer it.
- **Publishes still throw while *your* link is down** (unchanged from §1), and a publish that succeeds
  is delivered as far as the mesh knew the interest at that moment.

```csharp
// A service on node B answers a request published on node A — no client-side change at all:
await using var svc = await BellowsClient.ConnectAsync(new IPEndPoint(bHost, 4222), opts);
svc.Subscribe("svc.echo", m => svc.Publish(m.ReplyTo!, m.Payload));

// One queue group, members on two servers:
await using var w1 = await BellowsClient.ConnectAsync(new IPEndPoint(aHost, 4222), opts);
await using var w2 = await BellowsClient.ConnectAsync(new IPEndPoint(bHost, 4222), opts);
w1.Subscribe("jobs.>", OnJob, queue: "workers");
w2.Subscribe("jobs.>", OnJob, queue: "workers");   // same group, different node
```

Server-side setup, link ownership, and `/varz` route fields: `docs/OPS.md §8`. Design, decisions, and
measurements: `docs/CLUSTERING.md`.
## 7. WebSocket and browser clients (v0.2.0+, current release v0.3.0)

`bell` **0.2.0** can terminate RFC 6455 WebSocket directly on a dedicated port (`--ws-port`) and run **the
exact same `Conn` BWP session class** over it. There is no JSON proxy protocol and no Node relay required —
browsers running [`bellows-ts`](https://github.com/patrikpop10/bellows-ts) **0.2.0** send and receive ordinary
BWP binary frames inside WebSocket **Binary** messages.

### Getting a `bell` with `--ws-port` (current release `v0.3.0`; WS lane since `v0.2.0`)

`install.sh` installs the latest GitHub release by default — currently **`v0.3.0`** — and `bell update` from an
older release upgrades to it (asset naming and `checksums.txt` format unchanged):

```bash
# One-line install (defaults to GitHub releases/latest = v0.3.0 today):
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
# Or pin explicitly:
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash -s -- --version v0.3.0
bell --version    # bell 0.3.0+<commit> (linux-x64, aot)

# Or download release assets manually (linux-x64, linux-arm64 .tar.gz; win-x64 .zip) + checksums.txt:
gh release download v0.3.0 -R patrikpop10/bellows -p 'bell-*' -p 'checksums.txt'
sha256sum -c checksums.txt --ignore-missing
```

From a clone: `dotnet publish tools/Bellows.Cli -c Release -r linux-x64` → single NativeAOT binary linking only
`libc`/`libm` (size ~8.05 MB uncompressed, ~3.8 MB `.tar.gz`). `ServerConfig.WsPort` works identically when
embedding `Bellows.Runtime` (§4).

### Server configuration for WebSocket

| flag | env / `ServerConfig` | default | notes |
|---|---|---|---|
| `--ws-port N` | `BELLOWS_WS_PORT` / `WsPort` | `-1` (off) | WebSocket listener port; `0` = ephemeral (tests/embedded). Never shares TCP `4222`. |
| `--ws-path P` | `BELLOWS_WS_PATH` / `WsPath` | `/bwp` | HTTP Upgrade request path (query strings ignored). Must start with `/`. |
| `--ws-origins o1,o2` | `BELLOWS_WS_ORIGINS` / `WsAllowedOrigins` | empty = any | Comma-separated exact `Origin` allowlist; mismatched/missing `Origin` refused `403` when set. |
| (embedded only) | `WsSendTimeoutMs` | `5000` | Per-send budget on a stalled WebSocket peer before aborting it. |

Conventional local port layout: `4222` TCP BWP, `4223` route mesh, `4224` NATS bridge, **`4225` WebSocket**
(all secondary lanes opt-in; WebSocket and NATS ports are separate sockets so "HELLO is the first BWP frame"
never has to port-sniff).

### Browser client (`bellows-ts` 0.2.0)

Install options for `bellows-ts` (zero runtime dependencies; ESM):
- From GitHub as a git dependency: `npm install github:patrikpop10/bellows-ts` — `prepare` builds `dist`.
  **npm 12 script gating:** recent npm versions block install/`prepare` scripts unless allowed (`allowScripts`
  prompt/config); if `prepare` was skipped, either approve the package's script or use the clone/tarball route.
- From a clone or packed tarball (most explicit/reproducible):
  `git clone https://github.com/patrikpop10/bellows-ts && cd bellows-ts && npm install && npm run build && npm pack`
  → `npm install /path/to/bellows-ts-0.2.0.tgz` in your app.

Browser code (bundled with Vite/webpack — `package.json` `exports` `browser` condition selects `browser.js`):

```ts
import { BellowsClient } from 'bellows-ts';

// 1. Connect (native browser WebSocket; subprotocol 'bwp' is offered by default and optional on server).
//    Bare ws://host:port with no path defaults to /bwp; explicit paths are kept verbatim.
const browser = await BellowsClient.connect('ws://127.0.0.1:4225/bwp', {
  token: 'my-token',        // goes in BWP START.token — browsers cannot set custom WS HTTP headers
  autoReconnect: true,      // opt-in (default false = 0.1.x loud close behaviour)
  heartbeat: true,          // client-driven PING/PONG dead-server detection (default true after WELCOME)
});

// 2. Subscribe / publish (payloads are Uint8Array; TextEncoder/TextDecoder for UTF-8 text)
const sub = browser.subscribe('orders.>', (msg) => {
  console.log(msg.subject, msg.replyTo, new TextDecoder().decode(msg.payload));
}, { queue: 'workers' });   // queue groups work identically over WS and across mesh

browser.publish('orders.created', new TextEncoder().encode('order-1'));
const answer = await browser.request('svc.echo', new TextEncoder().encode('ping'), 5_000);

// 3. Close (sends BWP CLOSE(NORMAL), then WebSocket close; flushed before WS close)
sub.unsubscribe();
await browser.close();
```

Behind an HTTPS reverse proxy on the same origin (`wss://your.domain/bwp` forwarded to `ws://127.0.0.1:4225/bwp`):
use `await BellowsClient.connect('/bwp', { token, autoReconnect: true })` — relative paths resolve against
`location.href` and map `https:` → `wss:`.

Node 20 note: global `WebSocket` is built in from Node **22.4** (and Bun). On Node **20**, pass
`webSocketFactory: (url, protocols) => new (require('ws'))(url, protocols)` from the `ws` package (or use TCP
transport on Node which works without any options via `(host, port)`).

### What is identical to TCP vs what differs on WebSocket

Identical on broker (`Conn` reused unchanged):
- `HELLO` is the first BWP frame after handshake completes; `START` (with `token`, `user`/`password`, `clientId`)
  within `HELLO.authTimeoutMs` → `WELCOME`; `protocolVersion` stays `1` (`VERSION_MISMATCH` rules unchanged).
- Per-connection `REG` aliases (immutable binding, separate spaces per direction), wildcard `*`/`>` matching,
  queue groups (shared between TCP and WS members in the same group — tested splitting 30 jobs 15/15),
  request/reply inboxes, `maxPayload` (`CLOSE(7)`), `MaxSubscriptions` (`CLOSE(9)`), `AliasMax` (`CLOSE(11)`),
  `SLOW_CONSUMER` (`CLOSE(8)` sent as a Binary WS message **before** WS close), M9 mesh forwarding (WS rows are
  ordinary local interest and are retracted on WS disconnect), and `SIGTERM` drain (`CLOSE(1 SHUTDOWN)` after
  delivery-ring backlog, WS Close + TCP FIN ordered after BWP frames).
- `/varz` `delivered`, `publishes`, `bytes` and `pool_outstanding` counters all include WS traffic.

Differences / wire rules (full normative text: `docs/PROTOCOL.md` §13):
- **Transport bytes:** HTTP `101 Switching Protocols` → BWP byte stream carried in WebSocket **Binary** frames.
  A BWP frame may span multiple WS messages or share one WS message with other BWP frames — receivers MUST feed
  WS payloads into BWP's stream reassembler (`FrameReader`), never assume 1 BWP frame per WS message. `bell`
  sends each `Conn` write as one complete Binary message, but clients must not rely on that.
- **Text WS frames rejected:** opcode text from client closes with WS Close code **`1003`** (`UnsupportedData`),
  not BWP `CLOSE`. Binary garbage inside WS still gets normal BWP `CLOSE` (`ProtocolViolation`, etc.).
- **Close handshake:** on close `bell` sends BWP `CLOSE` first, then a WS Close frame (`1000`) followed by TCP FIN
  (`Socket.Shutdown(Send)` — never `Close(0)` RST). Subprotocol `bwp` is negotiated if offered, omitted if not.
- **Liveness (`§7`):** `bell` answers client `PING` with `PONG` and (like TCP client lanes) does **not** push
  interval `PING` to BWP clients. Use `bellows-ts` `heartbeat` (default on) or send your own periodic BWP `PING`
  and declare the peer dead if `PONG` age exceeds `pingIntervalMs × pingMax`. Side benefit: client heartbeat
  traffic keeps reverse-proxy idle timeouts from killing quiet WebSocket sessions.
- **Compression:** `permessage-deflate` is never negotiated — frames travel uncompressed.

### Cross-language interop (C# TCP responder ↔ browser WS caller)

Both speak BWP through the same broker, so they interoperate without adapters:

```csharp
// .NET service on TCP (bell serve --port 4222 --ws-port 4225 --token my-token):
await using var svc = await BellowsClient.ConnectAsync(
    new IPEndPoint(IPAddress.Loopback, 4222),
    new ClientOptions { Token = "my-token", AutoReconnect = true });
svc.Subscribe("svc.echo", m => svc.Publish(m.ReplyTo!, m.Payload));
```

Browser `const answer = await browser.request('svc.echo', new TextEncoder().encode('ping'));` receives
`"ping"` — and works identically if the responder is another browser or a Node `bellows-ts` client on TCP or WS.

### `wss://` behind nginx / Caddy (production TLS)

`bell` has no native TLS (`SslStream` trim/AOT audit deferred, `docs/DESIGN.md` §12). Terminate TLS at the edge:

```nginx
location /bwp {
    proxy_pass http://127.0.0.1:4225;            # --ws-port 4225 and default --ws-path /bwp
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_read_timeout 3600s;                    # avoid nginx default 60s cutting quiet tabs
    proxy_send_timeout 3600s;
}
```

Caddy: `reverse_proxy /bwp 127.0.0.1:4225` (handles Upgrade headers automatically). In Docker publish `4225`
explicitly (`docker run -p 4222:4222 -p 4225:4225 <image> serve --ws-port 4225`); container healthcheck still
uses TCP `bell ping` on `4222`.

**Security posture for browser-facing endpoints:** `bell` authenticates connections (`--token`), not individual
subjects — **anyone who holds `--token` can publish/subscribe any subject on any open listener**. For a public
browser app either use a dedicated `bell` broker/network segment for browser traffic, set a distinct token, and
restrict `--ws-origins https://your.app` to stop cross-site browser scripts from connecting without the token.
`START.token` is sent inside BWP after WS upgrade — safe over `wss://` TLS to your proxy (cleartext only inside
your proxy-to-broker LAN hop, like TCP `bell` clients). `ops` `/varz` and `/healthz` remain loopback-only and
unauthenticated (`docs/OPS.md`) — never publish the ops port publicly.

## 8. Bellows Streams sidecar (`bstreams`)

`bell` remains a stateless, at-most-once router. Durable history, acknowledged consumers and replay
live in the in-repo sidecar **Bellows Streams** (`bstreams`), designed in **`docs/STREAMS.md`**.
The broker's wire protocol and routing are unchanged; Anvil is consumed only via the already-pinned
NuGet packages. Browsers still speak BWP directly to `bell --ws-port` (§7); `bstreams` talks ordinary
BWP over TCP to `bell`.

```
publishers / browser clients ──BWP──▶ bell serve ◀── BWP (TCP) ── bstreams serve
                                            │                          │ segmented MemoryMap log
                                            └──── $STREAM.* control ───┘ consumers + admin
```

### 8.1 Install, build, run, release

```bash
# Install the released sidecar (same contract as bell's installer, separate bstreams-v* tags)
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install-streams.sh | bash
# or pin/prefix/no-path:
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install-streams.sh \
  | bash -s -- --version bstreams-v0.3.0 --prefix "$HOME/.local/bin" --no-path
# Windows x64 (from a clone):
pwsh scripts/install-streams.ps1 [-Version bstreams-v0.3.0] [-Prefix "$env:LOCALAPPDATA\Programs\bstreams"] [-NoPath]
bstreams --version
```

`install-streams.sh` / `install-streams.ps1` resolve the latest `bstreams-v*` release (not GitHub
`releases/latest`, which is `bell`), download `bstreams-<version>-<rid>.tar.gz|.zip`, verify
SHA-256 against `checksums.txt`, install `bstreams` (`bstreams.exe`) and add it to PATH; env
equivalents `BSTREAMS_VERSION`, `BSTREAMS_PREFIX`, `BSTREAMS_REPO`; `--version` accepts
`bstreams-v0.3.0`, `v0.3.0`, or `0.3.0`; the x86-64-v2 + glibc >= 2.34 platform gates match `bell`.

Build from source instead (no broker changes required):

```bash
# NativeAOT sidecar binary (separate from `bell`)
dotnet publish tools/Bellows.Streams -c Release -r linux-x64
# -> tools/Bellows.Streams/bin/Release/net11.0/linux-x64/publish/bstreams
bstreams --version

# serve against a running broker; data dir is locked exclusively while serving
bstreams serve --data ./bstreams-data --connect 127.0.0.1:4222 --config streams.json \
  [--token BROKER_TOKEN] [--api-token STREAMS_API_TOKEN]
```

- `bstreams-v*` tags trigger `.github/workflows/release-streams.yml`, which publishes
  `bstreams-<version>-<linux-x64|linux-arm64>.tar.gz`, `bstreams-<version>-win-x64.zip` and
  `checksums.txt`, then verifies `--version` **and the `install-streams.sh` / `.ps1` installers**
  on downloaded assets. The first Streams release is
  [`bstreams-v0.3.0`](https://github.com/patrikpop10/bellows/releases/tag/bstreams-v0.3.0) (assets:
  `bstreams-0.3.0-*.tar.gz|.zip`, `checksums.txt`). `release.yml`, `install.sh`, `install.ps1` and
  `bell` packaging are untouched; the `bell` release assets do **not** include `bstreams`.
  or install it with `curl -fsSL .../scripts/install-streams.sh | bash`; manual asset fetch:
  `gh release download bstreams-v0.3.0 -R patrikpop10/bellows -p 'bstreams-*' -p 'checksums.txt'`
  + `sha256sum -c checksums.txt --ignore-missing`.
- `<dataDir>` layout: `bstreams.lock` (`FileShare.None`; a second `serve` exits **3**),
  `streams/<NAME>/seg-<20-digit index>.bst` (fixed-size preallocated segments; header 64 B, record
  header 40 B), `consumers/<STREAM>/<NAME>.json` + `.cur` (durable consumers only; ephemeral
  consumers never write files). Retention deletes oldest sealed segments only, never the active
  segment.

### 8.2 Config `streams.json`

`System.Text.Json` source-generated; comments and trailing commas accepted; camelCase fields.
Defaults: `apiPrefix "$STREAM."`, `segmentBytes 67108864` (64 MiB; 8-aligned; 128 B..1 GiB),
`syncMs 50`.

```jsonc
{
  "apiPrefix": "$STREAM.",
  "segmentBytes": 67108864,
  "syncMs": 50,
  "streams": [
    {
      "name": "DRAW",
      "subjects": ["draw.*.events"],       // patterns are pairwise non-overlapping within a stream
      "maxSegments": 64,                   // optional retention budget
      "maxBytes": 536870912
    }
  ]
}
```

Validation (exit 2 on failure): stream/consumer names `^[A-Za-z0-9_-]{1,64}$` and unique
(case-insensitive); subjects non-empty, no empty tokens, `>` only as the last token; patterns within
one stream must not overlap (`*` one token, trailing `>` one-or-more tokens); overlap between
different streams is allowed (fan-out copy per stream). Reserved ingest prefixes (`apiPrefix`,
`_INBOX.`, `$SYS.`, and the engine-only `$STREAM.GAP`) are filtered so a stream with `subjects:
[">"]` never ingests its own API traffic. `bellows-draw/streams.json` is a working example.

### 8.3 `bstreams` CLI

```text
bstreams --version
bstreams serve    --data <dir> --connect host:port [--config streams.json]
                  [--token T] [--api-token T] [--api-prefix P] [--sync-ms N]
                  [--segment-bytes N] [--lease-ms N] [--ephemeral-ms N]
bstreams info     [--connect host:port] [--token T] [--api-token T] [--api-prefix P] [--pretty]
bstreams consumers [--connect host:port] [--token T] [--api-token T] [--api-prefix P]
bstreams pub      SUBJECT [PAYLOAD...] [--subject S] [--payload P] [--payload-file F]
                  [--stream NAME] [--reply-to R] [--msg-id N] [--sync]
bstreams tail     --stream NAME [--consumer N] [--start first|last|seq:N] [--filter PATTERN]
                  [--count N] [--durable] [--long-poll-ms N]
                  [--push-deliver SUBJECT] [--max-in-flight N] [--max-in-flight-bytes N]
                  [--ack-wait-ms N] [--max-deliveries N] [--ack-policy explicit|none] [--delay-ms N]
```

- Precedence: **CLI flag > env (`BSTREAMS_<FLAG>`, hyphens become underscores) > default**. Default
  `--connect` is `127.0.0.1:4222`; `--data` is required for `serve`.
- Exit codes: **0** clean drain/success, **1** fatal/API error, **2** usage/config/unreachable
  broker, **3** data-directory lock held. SIGTERM/SIGINT use `PosixSignalRegistration` held in
  `using` locals -> graceful drain (flush segments + cursors, delete ephemerals, release lock) -> 0.
- `serve` opens/recovers the disk engine before dialing the broker and retries until the broker is
  reachable or signalled.
- `pub --stream NAME` sends confirmed `$STREAM.PUB` and prints the assigned `seq` (`--sync` waits
  for msync+fsync; `--msg-id` opts into bounded dedupe); without `--stream` it is a raw broker
  publish (passive-ingest testing).
- `tail` pull mode uses `ConsumeAsync` auto-ack and prints `seq=… subject=… redelivered=… payload=…`;
  by default it creates an ephemeral consumer and deletes it on exit/Ctrl-C; `--durable --consumer N`
  resumes/leaves an existing durable consumer. `--push-deliver SUBJECT` switches to the push helper
  subscription (handler delay via `--delay-ms`; auto-acks after handler resolves).
- `info` prints the `$STREAM.INFO` JSON response; `consumers` prints `{"ok":true,"consumers":[…]}`.
- Optional `--api-token`: constant-time checked on mutating/admin endpoints (`PUB`,
  `CONSUMER.CREATE/DELETE`, `FETCH`, `ACK`); `INFO` is open. Broker `--token` authenticates the BWP
  connection itself; `bell` has no per-subject ACLs.

### 8.4 Semantics and loss honesty

| Stage | Guarantee | Failure surfaced |
|---|---|---|
| publisher -> broker -> ingest | **at-most-once** | drops before the log append cannot be recovered from `bell`; counted (`ingested`, `droppedIngest`, `skippedReserved`) and marked by engine-generated gap records (`RecordFlags.Gap`, subject `$STREAM.GAP`) on broker reconnect (never read from wire) |
| log on disk | crash / `kill -9` durable | `MemoryMap` pages survive process death; group commit (`syncMs`, default 50 ms) pairs `msync(MS_SYNC)` + `fsync`; startup scans `SimdSpan.Crc32` to the last valid contiguous record, rewrites stale headers, overwrites slack on next append |
| ingestion queuing | non-blocking | pump callback copies into preallocated `NativeBlock` size-class slots + `MpMcRing<nint>` free lists and TryEnqueue into `MpMcRing<IngestItem>` — zero managed allocation, never blocks the broker pump; full ring/pool drops and increments `droppedIngest` |
| consumer delivery | **at-least-once** (explicit ack) | lease expiry / NACK / push `ackWaitMs` redelivers with `Redelivered` + incremented attempts; optional `maxDeliveries` parks; `ackPolicy: none` push is explicitly at-most-once |

### 8.5 Control subjects (fixed six, under `apiPrefix`, default `$STREAM.`)

| Subject | Encoding | Purpose |
|---|---|---|
| `$STREAM.INFO` | JSON request/reply | streams (seqs/committed/segments), consumers (leases/in-flight/parked), counters, broker health |
| `$STREAM.CONSUMER.CREATE` | JSON | create pull or push consumer; durable (`.json` + `.cur`) or `ephemeral: true` (memory-only, inactivity reaped) |
| `$STREAM.CONSUMER.DELETE` | JSON | remove consumer (+ files for durable) |
| `$STREAM.CONSUMER.FETCH` | binary request/reply, or JSON when the request body starts with `{` | pull batch, cumulative piggyback `ackSeq`, `nack`, long-poll `expiresMs` |
| `$STREAM.PUB` | binary request/reply | confirmed publish: replies `seq` after append; `sync` waits for msync+fsync; bounded per-stream `FlatMap<ulong,ulong>` msgId dedupe window |
| `$STREAM.ACK` | binary publish (fire-and-forget) | cumulative ack / nack (`stream, consumer, seq, nack`); also push delivery `replyTo` |

Binary request bodies start `u16 tokenLen | token UTF-8`, `u8 version=1`; replies carry
`version, ok, flags, reserved, u64 requestId` at offset 4 for muxed-inbox correlation. Exact
layouts (PUB/FETCH/ACK/PushEnvelope) are frozen in `docs/STREAMS.md` §6.3/§6.4. Server replies use
`BellowsClient.PublishInline` (zero server-side alias burn).

### 8.6 Pull consumers

```jsonc
// request fields (JSON; token optional when --api-token is unset)
{ "stream":"DRAW", "name":"replay-1", "ephemeral":true,
  "filterSubject":"draw.abc.events", "start":"first" }   // first|all, last|new, seq:N
```

- Durable `ackSeq` persisted atomically in `.cur`; serial lease `(leaseFrom, leaseTo,
  leaseDeadlineUnixMs)` — at most one outstanding batch per consumer (no bitmaps).
- Each next `Fetch` piggybacks cumulative `ackSeq` (clamped `<= stream.lastSeq`; bogus acks cannot
  skip future records). `filterSubject` skips advance the cursor through the lease (`leaseTo`
  remains exact); filtered-only tails auto-advance `ackSeq`.
- Lease expiry or `nack:true` (request flag or `$STREAM.ACK` with nack) redelivers from
  `ackSeq+1` with `Redelivered`; `skipped` reports retention cursor clamping (`firstSeq` floor).
- `expiresMs` parks the request on the stream's append signal (never blocks the API pump) and
  replies once via a single-completion guard; `maxMessages` defaults 100 (cap 10,000).

### 8.7 Push consumers

`CONSUMER.CREATE` adds an optional `push` object:

```jsonc
{ "stream":"DRAW", "name":"viewer-1", "ephemeral":true, "start":"last",
  "filterSubject":"draw.abc.events",
  "push": { "deliverSubject":"deliver.abc", "maxInFlight":64, "maxInFlightBytes":1048576,
            "ackWaitMs":30000, "maxDeliveries":0, "ackPolicy":"explicit" } }  // or "none"
```

- Pump reads only from the log (woken by append/ack signals + bounded tick), keeps `pumpCursor`,
  `inFlight` map and advances `ackFloor` while `ackFloor < pumpCursor && !inFlight[ackFloor+1]`
  (filter-skipped seqs skipped automatically; `maxInFlight`/`maxInFlightBytes` pause delivery).
- Publishes the binary **PushEnvelope** via `PublishInline(deliverSubject, bytes, replyTo:
  "$STREAM.ACK")`. Envelope: 48-byte header (`version, flags[bit0=redelivered], seq,
  timestampUnixMs, attempts, recordFlags, stream/consumer/subject/replyTo/payload lengths`) +
  UTF-8 stream | consumer | subject | replyTo + payload. `msg.replyTo` on the subscriber points at
  `$STREAM.ACK`.
- Overdue entries (`now - lastDeliveredMs >= ackWaitMs`) are re-read via `ReadRecordAt(seq)` and
  re-published with `Redelivered` + `attempts+1`; `maxDeliveries` parks (counts in `parked`).
  Durable push consumers debounce-persist `ackFloor` (dirty cursors are flushed on delete/API dispose).
  `ackPolicy:"none"` is at-most-once (no in-flight tracking/redelivery).

### 8.8 C# SDK (`src/Bellows.Streams.Client`, `Bellows.Streams.Client`)

One persistent muxed inbox (`_INBOX.streams.<hex>`) with `requestId` correlation in request/response
bodies — no per-request inbox aliases / never `BellowsClient.RequestAsync` per call. Tested with a
server `AliasMax = 100` over 150+ request/reply calls (zero alias burn).

```csharp
using System.Net;
using System.Text;
using Bellows.Streams.Client;
using Bellows.Streams.Wire;

await using var streams = await StreamsClient.ConnectAsync(
    new IPEndPoint(IPAddress.Loopback, 4222),
    new StreamsClientOptions { ApiToken = "streams-api-token", RequestTimeout = TimeSpan.FromSeconds(5) });

InfoResponse info = await streams.InfoAsync();
PubReply reply = await streams.PublishAsync("DRAW", "draw.abc.events", "…bytes…"u8, sync: true, msgId: 42);
CreateConsumerResponse c = await streams.CreateConsumerAsync("DRAW", "replay-1",
    ephemeral: true, filterSubject: "draw.abc.events", start: "first");

// pull: cumulative ack on the next Fetch
FetchReply batch = await streams.FetchAsync("DRAW", "replay-1", maxMessages: 100);
FetchReply next = await streams.FetchAsync("DRAW", "replay-1", maxMessages: 100, ackSeq: batch.leaseTo);
await streams.AckAsync("DRAW", "replay-1", batch.leaseTo);   // or NackAsync / nack on Fetch

// push helper: normal Subscribe (reconnect replays it), auto-ack after handler completes, nack on throw
using IDisposable sub = streams.SubscribePush("deliver.abc", env => {
    Console.WriteLine($"{env.Seq} {env.Subject} {Encoding.UTF8.GetString(env.Payload)}");
    return Task.CompletedTask;
});
await streams.PingAsync();
await streams.CreateConsumerAsync("DRAW", "push-1", ephemeral: true, start: "last",
    push: new PushConfigDto { DeliverSubject = "deliver.abc", MaxInFlight = 64, AckWaitMs = 30_000 });

// auto-ack long-poll iterator (never busy-spins; cumulative ackSeq rides the next Fetch)
await foreach (FetchRecordWire rec in streams.ConsumeAsync("DRAW", "pull-1"))
    Console.WriteLine(rec.Seq);
```

`StreamsClient.ConnectAsync` owns and disposes the underlying `BellowsClient`; wrapping an existing
`BellowsClient` (`new StreamsClient(client, options)`) shares its connection. `DisposeAsync`
completes pending requests and closes the client. `ConsumeAsync` acks each record when the caller
advances past the yielded record; breaking out early leaves it unacked (at-least-once honesty).

### 8.9 TypeScript / browser SDK (`bellows-ts/streams`)

`bellows-ts` exposes a browser-safe `./streams` subpath (zero `node:*` imports, zero runtime deps,
`DataView` codecs byte-compatible with the C# control plane):

```ts
import { BellowsClient } from 'bellows-ts';
import { StreamsClient } from 'bellows-ts/streams';

const bwp = await BellowsClient.connect('ws://127.0.0.1:4225/bwp', { autoReconnect: true });
const streams = new StreamsClient(bwp, { apiPrefix: '$STREAM.', apiToken: 'streams-api-token' });

await streams.info();
const pub = await streams.publish('DRAW', 'draw.abc.events', new TextEncoder().encode('…'), { sync: true, msgId: 42n });
// pub.seq is bigint; sync publish waits msync+fsync, msgId dedupes in the bounded window

await streams.createConsumer('DRAW', 'replay-1', {
  ephemeral: true, filterSubject: 'draw.abc.events', start: 'first',
});
const batch = await streams.fetch('DRAW', 'replay-1', { maxMessages: 100 });
// batch.records: FetchRecordWire[] (seq/timestamp bigint, subject, replyTo?, payload)
await streams.fetch('DRAW', 'replay-1', { ackSeq: batch.leaseTo });
streams.ack('DRAW', 'replay-1', batch.leaseTo); // or nack()

// push helper: underlying normal subscribe (auto-reconnect replays it); Promise.resolve(handler).then(ack, nack)
const sub = streams.subscribePush('deliver.abc', async (env) => {
  console.log(env.seq, env.subject, new TextDecoder().decode(env.payload));
});

// pull iterator: server long-poll + cumulative ackSeq piggyback after each advanced yield
for await (const rec of streams.consume('DRAW', 'pull-1', { longPollMs: 5000 })) {
  console.log(rec.seq, rec.subject);
}
sub.unsubscribe();
await bwp.close();
```

`bellows-ts` `client.request()` already uses an inline inbox (no inbox alias burn), so `fetch`/
`publish` go through it directly; acks publish to the constant `$STREAM.ACK` subject (one cached
alias). `bellows-ts/streams` is also typechecked in both NodeNext and DOM-only Bundler consumers by
`npm run test:package`.

### 8.10 `bellows-draw`: zero-peer replay example

`bellows-draw/streams.json` configures `DRAW` with `subjects: ["draw.*.events"]` (cursors/presence/
snapshots stay off `.events`). The browser `BoardSync` auto-detects Streams at startup with a short
`$STREAM.INFO` request (~800 ms; disable with `?streams=0` or `BD_STREAMS=0`, optional
`?api-token=` / `BD_API_TOKEN`):

1. create an ephemeral pull consumer (`start:"all"`, `filterSubject:"draw.<session>.events"`);
2. buffer live `.events` deliveries from the moment subscriptions exist;
3. replay the consumer from `firstSeq` in ordered batches (ack now => next fetch advances) into a
   fresh `SessionStore`;
4. drain buffered live events through a bounded unique-event-id (`eid`) dedupe set — concurrent
   writes during replay converge in log order;
5. delete the ephemeral consumer (no `.json`/`.cur` files left on disk; server also reaps leaked
   ephemerals on inactivity).

If Streams is unreachable, lacks `DRAW`, or rejects a request, `BoardSync` falls back to the Phase 1
peer-snapshot path. `tests-live/streams-draw.live.ts` and the Playwright suite verify zero-peer
disk replay, concurrent-write convergence, `bstreams` `kill -9` + restart recovery, and ephemeral
disk hygiene; see `bellows-draw/README.md`.

### 8.11 Streams tests and CI

```bash
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Streams.Tests -c Release            # 124 tests (storage/config/API/SDK/push)
dotnet publish tests/Bellows.Streams.AotSmoke -c Release -r linux-x64 && \
  ./tests/Bellows.Streams.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.Streams.AotSmoke  # 25/25

# real AOT `bell` + `bstreams` processes (20/20 checks): loop prevention, kill -9 zero-loss sync
# recovery, pull lease redelivery, push flow-control window, ephemeral cleanup, SIGTERM exit 0
dotnet publish tools/Bellows.Cli -c Release -r linux-x64
dotnet publish tools/Bellows.Streams -c Release -r linux-x64
bash scripts/streams-check.sh
```

CI `.github/workflows/ci.yml` adds `streams-tests`, `streams-aot-smoke` (linux-x64, linux-arm64,
win-x64) and `streams-e2e` (ubuntu-24.04: publishes AOT `bell` + `bstreams`, runs
`scripts/streams-check.sh`); all pre-existing CI jobs/steps are untouched. `bellows-ts` offline
63 tests + live TCP/WS streams tests and `bellows-draw` Streams tests are separate gates.
