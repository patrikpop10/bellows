# Bellows — Usage (client SDK · CLI · server)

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
```

Ordering contract: frames leave in call order; `Flush()` (or any control frame) ships everything
staged before it. `Publish` (immediate) never waits on the batch buffer.

### Request/reply

```csharp
var reply = await client.RequestAsync("billing.charge", "amount=9"u8);  // inbox sub + timeout built in
```

At-most-once like everything else: timeout means "no answer seen", not "not processed".

### Failure semantics

- Publishes while disconnected **throw** `ConnectionClosedException` (with `AutoReconnect`,
  they throw during the reconnect window and succeed after replay — nothing is silently queued).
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
Threading/fence rules for contributors: **`docs/MEMORY-MODEL.md`**.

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
## 7. WebSocket and browser clients (v0.2.0)

`bell` **0.2.0** can terminate RFC 6455 WebSocket directly on a dedicated port (`--ws-port`) and run **the
exact same `Conn` BWP session class** over it. There is no JSON proxy protocol and no Node relay required —
browsers running [`bellows-ts`](https://github.com/patrikpop10/bellows-ts) **0.2.0** send and receive ordinary
BWP binary frames inside WebSocket **Binary** messages.

### Getting a `bell` with `--ws-port` (release `v0.2.0`)

`install.sh` installs the latest GitHub release by default — currently **`v0.2.0`** — and `bell update` from an
older release upgrades to it (asset naming and `checksums.txt` format unchanged):

```bash
# One-line install (defaults to GitHub releases/latest = v0.2.0 today):
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
# Or pin explicitly:
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash -s -- --version v0.2.0
bell --version    # bell 0.2.0+<commit> (linux-x64, aot)

# Or download release assets manually (linux-x64, linux-arm64 .tar.gz; win-x64 .zip) + checksums.txt:
gh release download v0.2.0 -R patrikpop10/bellows -p 'bell-*' -p 'checksums.txt'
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
