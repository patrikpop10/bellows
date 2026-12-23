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
            [--engine bcl|epoll] [--workers N] [--pin] [--ops-port N]
bell sub    SUBJECT [--queue Q] [--count N] [--url host:port] [--token T]
bell pub    SUBJECT [MESSAGE] [--reply R] [--url host:port]
bell req    SUBJECT [MESSAGE] [--url host:port]
bell ping   [--url host:port]
bell bench  [--msgs N] [--size N] [--embedded] [--url host:port]
            [--engine bcl|epoll] [--workers N] [--pin]
            [--pub-conns N] [--sub-conns N] [--sub-conns 0 = ingest-only]
            [--subject S] [--window N]
bell update [--check] [--to TAG]
```

Notes:
- Every `serve` flag has a `BELLOWS_*` env fallback (see `docs/OPS.md` §1).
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
});
await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
// ... server.Port / server.OpsHttpPort now bound ...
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
