# Bellows: the complete guide

Everything you need to run, program, operate, cluster, and debug Bellows — and the small sharp details
that turn "it works" into "it works and I know why". Written so you can read it top to bottom once,
then use it as a place to look things up.

Reference docs live beside this one and are not duplicated here:
[PROTOCOL.md](PROTOCOL.md) (the wire) · [DESIGN.md](DESIGN.md) (decisions) ·
[OPS.md](OPS.md) (deployment detail) · [PORTABILITY.md](PORTABILITY.md) (CPU floors) ·
[CLUSTERING.md](CLUSTERING.md) (mesh design + measurements) · [MEMORY-MODEL.md](MEMORY-MODEL.md) ·
[BENCHMARKS.md](BENCHMARKS.md) · [MESSAGING.md](MESSAGING.md) (the typed bus).

---

## 1. The thirty-second version

Bellows is a message router. You run one binary, you point clients at a TCP port, and subjects you
publish to are delivered to the subscriptions that match them. There is no database, no broker
scheduling, no retries, no queue of stored messages. One binary, one port, in-memory, fast.

Three things define its behavior and everything else follows from them:

1. **At-most-once.** A message is either handed to a subscriber's socket buffer or it is not. Nothing
   is ever re-sent. If a subscriber is too slow, its connection is *closed* rather than buffered —
   a broker that silently grows is a broker that will one day be down.
2. **Subjects are dot-separated tokens**, matched exactly, with `*` meaning "exactly one token here"
   and `>` meaning "one or more tokens, and only at the end". That's the whole pattern language.
3. **Everything is bounded before it starts.** Memory usage is a formula you can compute from your own
   config, not something you discover during an incident.

A mental model that will not mislead you:

```
        publisher ──PUB──▶ ┌─────────────┐
                           │   server    │  subject → interned id → routing snapshot (exact map + trie)
        subscriber ◀─DELIVER─│  (router)  │  queue groups: one member chosen per message, round-robin
                           └─────────────┘  slow subscriber ⇒ CLOSE(SLOW_CONSUMER), counted in /varz
                                ▲   route mesh (optional): nodes announce subscriptions to each other
                                │   NATS bridge (optional): nats.go clients on a separate port
```

## 2. Ten minutes to your first message

Pick one path; the rest of the guide assumes you have a `bell` on your PATH and a server reachable at
`127.0.0.1:4222`.

### Option A — download a binary (no toolchain needed)

```bash
curl -fsSL https://raw.githubusercontent.com/patrikpop10/bellows/main/scripts/install.sh | bash
bell --version        # → bell 0.1.4+<sha> (linux-x64, aot)
```

The installer picks your platform, verifies the SHA-256 against the release's `checksums.txt`, and puts
`bell` on your PATH. Useful knobs: `--version v0.1.4` to pin, `--prefix /opt/bin` to choose the
directory, `BELL_REPO=you/bellows GH_TOKEN=*** for a private fork.

Two machine requirements it checks for you, because both produce confusing failures otherwise:
**glibc ≥ 2.34** (musl/Alpine cannot load the binary at all — build from source or use a glibc
container) and an **x86-64-v2 CPU** (SSE4.2 + POPCNT, i.e. 2008 or newer — see §14).

### Option B — Docker

```bash
docker build -t bellows:local .
docker run -d -p 4222:4222 -p 6222:6222 --name bell bellows:local serve --ops-port 6222
```

The image is ~91 MB, runs as a non-root user, and its healthcheck runs the product's own client
(`bell ping`) rather than a TCP trick, so a wedged-but-listening process is reported unhealthy. Details,
compose mesh, and the four portability traps that bit us while writing it: §13.

### Option C — build from source

```bash
git clone https://github.com/patrikpop10/bellows && cd bellows
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release              # 181 tests
dotnet run --project tools/Bellows.Cli -c Release -- serve
```

Building the AOT binary additionally needs clang. Publishing it is
`dotnet publish tools/Bellows.Cli -c Release -r linux-x64`.

### The first round trip

Two terminals:

```bash
$ bell sub greet.world
subscribed: greet.world (Ctrl-C to quit)
```

```bash
$ bell pub greet.world hello
published 5B to greet.world
```

Back in the first terminal:

```
[greet.world] hello
```

That's the whole product. Everything below is about what happens at the edges.

## 3. Subjects, precisely

| subject | matches | does not match |
|---|---|---|
| `orders.created` | exactly `orders.created` | `orders.created.eu` |
| `orders.*` | `orders.created` | `orders`, `orders.created.eu` |
| `orders.>` | `orders.created`, `orders.created.eu` | `orders` |
| `>` | anything with two or more tokens | `orders` |

Nuances that matter in practice:

- **Wildcards are whole tokens.** `a*b` is a literal token, not a wildcard; `orders.*x` never matches.
  The router splits on `.` and compares token by token.
- **`>` is only meaningful last.** `a.>.b` is rejected with `PROTOCOL_VIOLATION` rather than quietly
  doing something surprising.
- **Subjects are case-sensitive byte strings**, compared by hash of the interned token. `Orders` ≠ `orders`.
- **Length ceiling:** 65 535 bytes (the wire's string prefix). Real subjects are ~30; hitting the ceiling
  usually means you put an ID payload in a subject by mistake.
- **Performance nuance (the reason BWP exists):** a repeated subject should be *registered* once with
  `REG` and then referenced by alias, after which the router never touches the string again. The SDK
  does this for you; the raw lane and the NATS bridge send subject bytes per frame.
- **Empty tokens** (`a..b`) are just a token of length zero — they will not match anything that does not
  contain the same hole. Avoid them.

## 4. Delivery semantics you can rely on (and two you can't)

**You can rely on:**

- **Per-subscription order.** A message published before another on the same connection arrives before
  it, for every subscriber.
- **One copy per matching subscription, non-queue.** A publish to `a.b` with three subscribers
  (`a.b`, `a.*`, `a.>`) is delivered three times — once per subscription, even on the same connection.
- **Queue groups pick exactly one member per message**, round-robin across the whole group — including
  members on other nodes if the mesh is on.

**You cannot rely on:**

- **Delivery.** If the subscriber's buffer is full, the message is dropped *and the connection is
  closed*. That is the design talking: Bellows will not hold your traffic hostage to a slow consumer.
- **Global ordering.** Two publishers racing produces whichever order the router saw. If you need one
  writer per subject, that is your application's job.

`delivered` in `/varz` counts **legs the server enqueued**, not messages your application handled. The
two numbers differ by whatever sat in socket buffers when something died. Keep that in mind before you
build an alert on it.

## 5. The server: every knob, and what it protects

```
bell serve [--port 4222] [--id NAME] [--token T] [--max-payload N]
           [--engine bcl|epoll] [--workers N] [--pin] [--ops-port N] [--auth-ms N] [--f]
           [--routes h1:p1,h2:p2] [--route-port N] [--route-token T] [--nats-port N]
           [--ws-port N] [--ws-path /bwp] [--ws-origins o1,o2]
```

Precedence is **flag > environment variable > default**, always. There is no config file, by design:
a container needs only env, and a human debugging at 3 a.m. needs only `--help`.

| flag | env | default | what it is |
|---|---|---|---|
| `--port` | `BELLOWS_PORT` | `4222` | client (BWP) listener |
| `--id` | `BELLOWS_ID` | machine name | identity in `HELLO`/`/varz`; **must be distinct per node in a mesh** |
| `--token` | `BELLOWS_TOKEN` | none (open) | client auth; compared in constant time |
| `--max-payload` | `BELLOWS_MAX_PAYLOAD` | 1 MiB | larger publishes are rejected before buffering |
| `--engine` | `BELLOWS_ENGINE` | `bcl` | `epoll` = the Linux reactor engine (§11) |
| `--workers` | `BELLOWS_WORKERS` | 0 = auto | reactor workers |
| `--pin` | `BELLOWS_PIN` | off | pin workers to cores (Linux) |
| `--ops-port` | `BELLOWS_OPS_PORT` | `-1` off | `/varz` + `/healthz` on loopback (0 = ephemeral) |
| `--auth-ms` | `BELLOWS_AUTH_MS` | `1000` | how long a connection has to send `START` |
| `--f` | — | off | take over from a running `bell serve` on this machine |
| `--routes` | `BELLOWS_ROUTES` | none | mesh peers (§10) |
| `--route-port` | `BELLOWS_ROUTE_PORT` | `--port + 1` when meshing | route listener |
| `--route-token` | `BELLOWS_ROUTE_TOKEN` | none | **required with `--routes`** |
| `--nats-port` | `BELLOWS_NATS_PORT` | `-1` off | NATS text-protocol bridge (§12) |
| `--ws-port` | `BELLOWS_WS_PORT` | `-1` off | WebSocket lane: BWP frames over RFC 6455 binary messages (`ws://host:port/bwp`, see subsection below) |
| `--ws-path` | `BELLOWS_WS_PATH` | `/bwp` | HTTP path accepted for WebSocket Upgrade |
| `--ws-origins` | `BELLOWS_WS_ORIGINS` | empty = any | Comma-separated `Origin` allowlist (CSWSH guard for browser traffic) |

### The machine lock (this one surprises people)

One `bell serve` per machine, by default. The server takes an advisory lock file in the temp directory
for the lifetime of the handle; the OS releases it even on `kill -9`, so there is no stale-lock
cleanup. A second server prints which process holds it and exits with code **3**.

Three deliberate escape hatches:

```bash
bell serve --f          # ask the current holder to drain (SIGTERM), wait, then start
bell stop               # just drain the holder
TMPDIR=/tmp/other bell serve   # run a second broker on purpose (containers get this free)
```

A supervisor that restarts your service will fight `--f` (it re-takes the lock within seconds).
Under systemd, stop the unit instead.

### Stopping, and why it is graceful

`SIGTERM` → stop accepting → every connection gets its backlog written → `CLOSE(SHUTDOWN)` → exit **0**.
There is no flag for this and no configuration: it is the only shutdown path. That exit code is a
tested gate, not a hope (`scripts/soak.sh` asserts it, and the Docker check asserts it under PID 1).
`Ctrl-C` works in a terminal; for a detached or `nohup`'d server use `bell stop`, because .NET only
delivers SIGINT to processes attached to a console.

## 6. The CLI, verb by verb

```bash
bell sub SUBJECT [--queue Q] [--count N] [--url host:port] [--token T]
bell pub SUBJECT [MESSAGE] [--reply R] [--url host:port] [--token T]
bell req SUBJECT [MESSAGE] [--url host:port] [--token T]
bell ping [--url host:port]
bell bench [--msgs N] [--size N] [--pub-conns N] [--sub-conns N] [--window N] [--subject S]
           [--embedded] [--engine bcl|epoll] [--workers N] [--pin]
bell update [--check] [--to TAG]
bell stop
```

What the output looks like, so you can script against it:

```
$ bell sub orders.* --count 2
subscribed: orders.* (will exit after 2)
[orders.created] {"id":42}
[orders.paid] {"id":42}

$ bell req svc.echo ping
reply on svc.echo: ping (1.4ms)

$ bell ping
pong in 2.3ms

$ bell bench --msgs 100000 --size 256 --pub-conns 4 --sub-conns 8
bench: 100000 msgs x 256B, fan-out x8 (cross-connection router)
  wall            : 642 ms (1,246,106 delivery/s)
  publish-side    : 642 ms (155,763 msg/s offered)
  latency p50     : 4.120 ms
  latency p99     : 21.748 ms
  latency max     : 27.815 ms
  conservation    : exact

(Real output from this repo's dev box, small cell — BENCHMARKS.md has the measured matrix and the
gnatsd comparison; the `conservation: exact` line is the one to care about, since a bench that is fast
but loses messages is not a bench, it is a bug report.)
```

**Exit codes, complete** (this is what makes them usable in scripts):

| code | meaning |
|---|---|
| `0` | success; `bench` only prints `conservation: exact` |
| `1` | a subscriber lost its broker connection (`sub`), or a benchmark lost messages |
| `2` | usage error, unreachable broker, bind failure, missing route credential |
| `3` | the machine lock is held by another server (or `--f` could not take over) |

### `bench` gotchas

`--window` is a **per-ring in-flight credit**, and it must be smaller than the server's
`--max-pending-msgs` (default 4096). Pacing on an aggregate window instead lets one lagging subscriber
trigger slow-consumer closes and then a deadlock in your own measurement — that exact mistake cost a
day and is written up in DESIGN §20. `--sub-conns 0` measures pure ingest with no subscribers.
`--embedded` runs a broker inside the process so you can instrument a server you did not start.

## 7. Programming the client

```csharp
using Bellows.Client;

var opts = new ClientOptions
{
    AutoReconnect = true,               // survive restarts and drains
    ReconnectBackoff = TimeSpan.FromMilliseconds(50),
    ReconnectMaxBackoff = TimeSpan.FromSeconds(2),
    ReconnectAttempts = 0,              // 0 = try forever
    OnReconnected = () => log("mesh back"),
};

await using var c = await BellowsClient.ConnectAsync(new IPEndPoint(host, 4222), opts);

uint sid = c.Subscribe("orders.>", m => Handle(m.Subject, m.Payload, m.ReplyTo));
c.Publish("orders.created", payload, replyTo: "_INBOX.7f3a");

var reply = await c.RequestAsync("svc.echo", Encoding.UTF8.GetBytes("ping"));   // inbox + timeout
```

The details that will otherwise bite you:

- **Publishes while disconnected throw.** With `AutoReconnect` on, a publish attempted during the
  reconnect window raises `ConnectionClosedException`. That is intentional: silent queuing would be
  exactly the unbounded buffer the broker refuses to have. Catch it and decide what your app does.
- **Subscriptions come back automatically.** After a reconnect the client replays every live
  subscription — same sids, queue groups included, into a fresh alias space. `OnReconnected` fires
  *after* the replay, so it is a safe point to refresh state.
- **Your handler runs on the client's pump task.** Block it and you stall every subscription on that
  connection; throw in it and it is caught (the pump must never die silently — that was a real bug we
  fixed by making faults loud, not by hiding them).
- **Three delivery lanes**, pick deliberately:
  - `Subscribe(subject, handler[, queue])` — convenient; hands you a `BellowsMessage`.
  - `SubscribeRaw(subject[, queue])` + `c.OnRawDelivery = span => …` — zero-allocation sink, one
    callback for the whole connection.
  - `SubscribeSpan(subject, (sid, subject, reply, span) => …)` — span lane for hot paths. The span is
    **only valid during the callback**: copy before you `await` anything.
- **`PublishBatched` + `Flush`** coalesce frames into one write. `Flush` is a real syscall; batching
  without flushing leaves data in the staging buffer. Ordering is preserved (a `REG` always precedes the
  publish that needs it, and staged publishes precede a `CLOSE`).
- **`DisposeAsync` sends `CLOSE` and drains**, which is why graceful client shutdown matters for tail
  subscriptions.

## 8. Request/reply without a framework

There is no "request" verb in the wire protocol — it is a convention the SDK implements: subscribe a
unique inbox, publish with `replyTo` set, await the first answer.

```csharp
svc.Subscribe("svc.echo", m => svc.Publish(m.ReplyTo!, m.Payload));
```

Nuances:

- `DELIVER` echoes the reply reference exactly as it arrived: an alias stays an alias, an inline stays
  inline. The service must reply on the node where the *requester's* inbox is visible — which, with the
  mesh, is anywhere, because inboxes are just subscriptions and are announced like any other
  (§10). No special casing.
- `RequestAsync` honors `ClientOptions.RequestTimeout` and returns a fault on timeout rather than
  hanging.
- Nobody answered? You get a timeout, not an error frame. NATS' no-responders hint (`LS-`) is not
  implemented (§16).

## 9. Reading `/varz` (and what to actually alert on)

Enable with `--ops-port`. Loopback only, hand-written JSON, no auth — it is a debug surface, so do not
publish it from a container to a host interface.

| field | meaning | alert when |
|---|---|---|
| `subscriptions` | live rows, **including mesh rows learned from peers** | context, not alarm |
| `publishes` / `delivered` | legs accepted / legs enqueued | `delivered` far below `publishes × fan-out` ⇒ drops |
| `slow_consumer_closes` | connections killed for saturating their lane | **> 0 in steady state = act** (§11) |
| `protocol_error_closes` | malformed or disallowed frames | > 0 = a client is broken; check the bridge first |
| `auth_timeouts` | connections that never sent `START` in `--auth-ms` | spikes = saturation or a network problem |
| `active_connections` / `total_connections` | current / lifetime **client** connections | mesh links are deliberately excluded |
| `pool_outstanding` | native buffers currently handed out | must return to ~0 at quiescence |
| `native_live_blocks` | OS blocks held by the pool | flat over time; growth = leak |
| `rss_bytes` / `gc_allocated_bytes` | process / allocated | slope, not level (§11) |
| `enqueue_latency_us` | B15 histogram, µs buckets, `p50`/`p99` | p99 climbing while `pool_outstanding` is 0 ⇒ consumers, not router |
| `routes_up` / `route_table` / `route_port` | mesh health: `dir`, `up`, `up_ms`, `heartbeat_age_ms`, `interest` per peer | `routes_up` < expected (§10) |
| `nats_port` / `nats_clients` | bridge listener + attached text clients | `nats_clients` flapping = client-side restarts |
| `ws_port` / `ws_clients` | WebSocket listener (`0` when off) + attached WS sessions (kept separate from `active_connections`) | `ws_clients` flapping = client/proxy idle timeouts or reconnect loops |

`/healthz` answers `200` normally and `503 draining` during a drain — the right thing to wire to a
load balancer or a `docker` readiness gate.

## 10. Clustering: the mesh

Three nodes, full mesh. **Node ids decide who dials whom**: for each pair, the lexicographically
lower id owns the link and dials it. Listing a peer on both sides is normal and creates exactly one
link, because each side independently reaches the same conclusion.

```bash
# n1 (lowest id) dials both peers
bell serve --id n1 --port 4222 --routes n2:4223,n3:4223 --route-port 4223 --route-token SECRET

# n2 owns only the n2↔n3 pair
bell serve --id n2 --port 4222 --routes n3:4223 --route-port 4223 --route-token SECRET

# n3 owns nothing: it just listens
bell serve --id n3 --port 4222 --route-port 4223 --route-token SECRET
```

What to know:

- **It must be a full mesh.** Interest is announced only from local subscriptions and a message that
  arrives from a peer is never re-forwarded. So a missing edge means *no delivery* on that pair —
  never a loop and never a duplicate. `/varz` `route_table` shows what is actually connected.
- **`--route-token` is mandatory with `--routes`.** A route sees the whole subject universe of the
  cluster and can inject traffic into it; an unauthenticated mesh lane is not a thing we will let
  someone do by accident. The CLI exits 2 and the server refuses to start.
- **Duplicate `--id` refuses to link**, loudly. Two nodes that think they are the same node cannot
  dedupe their pair.
- **Failure behavior:** a dead peer is noticed by TCP reset immediately, and by the heartbeat
  (`ping_interval × ping_max`, using the peer's advertised values) when it vanishes *without* one.
  The dialer then retries with 50 ms → 2 s backoff and, once connected, **replays the entire current
  interest set**. Subscriptions created during the outage are not lost to the mesh — they are carried
  by that replay.
- **Loss across an outage is real and bounded.** At-most-once means messages published toward interest
  nobody could see are dropped. Verify with `publishes` vs `delivered`, never by hoping.
- **Cost model:** n nodes ⇒ n(n−1)/2 links; a node with S subscriptions and R peers can hold up to
  S×R interest rows. Queue-group dedupe covers 64 concurrent links; past that, overlapping remote
  interest can double-forward. This is a static, small-mesh design, not a discovery system.
- **Queue groups span nodes.** Members of `queue: "workers"` on different nodes share one round-robin,
  and a peer's leg carries its member count so the split is fair *per subscriber*, not per node.

## 11. Performance, memory, and slow consumers

Memory is computable before you start:

```
worst case ≈ connections × min(max_pending_msgs, max_pending_bytes / avg_frame) × avg_frame
```

with defaults (`4222`, 4096 msgs, 8 MiB bytes budget, 1 MiB max payload) a saturated connection costs
up to its 8 MiB budget and no more. That is B10's whole point: the bound is a property of config, not
of behavior.

**When a subscriber falls behind** the server closes it with `SLOW_CONSUMER` and increments
`slow_consumer_closes`. What to do, in order:

1. Check whether the client is doing blocking work in its handler (the most common cause — handlers run
   on the pump). Move work off it.
2. Add subscribers or split the subject space (queue groups are the intended answer).
3. Raise `--max-pending-msgs` / `--max-pending-bytes` only if you can afford the memory (see formula).
   It converts a fast failure into a slower one; it does not fix a rate mismatch.

**Engine choice:** `bcl` is the default and the one to stay on unless you have measured. The `epoll`
reactor is Linux-only and gained ~25–30 % at pipeline depth in the M4 bake-off, with a caveat: it was
2.4× behind at 256 B fan-out. Both engines are covered by the same test suite; `--engine epoll
--workers N --pin` is the whole switch. Numbers in BENCHMARKS.md.

## 12. The NATS bridge

Run `nats.go`, `natscli`, and Python/JS NATS clients against Bellows, on the same subjects as your
BWP clients:

```bash
bell serve --port 4222 --nats-port 4224
nats sub "orders.*" --server nats://127.0.0.1:4224
nats pub orders.created '{"id":42}' --server nats://127.0.0.1:4224
```

The bridge is a **separate listener**, not a mode on 4222. BWP requires the server to speak first
(`HELLO` is the first bytes), and protocol detection would turn that rule into "wait and guess", which
breaks every BWP client. A separate port also means you can firewall and credential the two lanes apart.

What it speaks:

| direction | frames |
|---|---|
| client → server | `CONNECT`, `SUB`, `UNSUB`, `PUB`, `PING`, `PONG` |
| server → client | `INFO` (first, unprompted), `+OK` (only if `verbose`), `MSG`, `PING`, `PONG`, `-ERR` |

Five nuances that will cost you an afternoon if you don't know them:

1. **`SUB` argument order is `<subject> [queue] <sid>` — sid last.** It reads wrong to anyone used to
   `SUB subj sid`, and `nats.go` writes it that way. There is a test pinning both directions so nobody
   "fixes" the parser into breaking real clients.
2. **Headers are not supported, and the bridge says so** (`"headers": false` in INFO). A conformant
   client then never sends `HPUB` and never expects `HMSG`. Anything that arrives anyway gets `-ERR` and
   a closed session, because silent metadata loss is worse than a loud refusal.
3. **`-ERR` is terminal.** The server closes immediately after writing it — that is NATS behavior, and
   it means a test or tool must reconnect rather than keep writing.
4. **The server pings you.** `INFO` carries `ping_interval` **in seconds** (nats.go multiplies it into a
   duration; milliseconds there would make clients ping 1000× too slowly). Answer `PING` with `PONG` or
   the bridge will tear your connection as stale.
5. **Bridge subscriptions are first-class mesh citizens.** A NATS subscriber on node B is *local
   interest* on B, so it is announced to the mesh and receives traffic published from node A over BWP —
   verified across three containers in `scripts/docker-mesh-check.sh` (BWP→NATS, NATS→BWP, NATS→NATS).

Also: `MSG`/`HMSG` are route verbs and are **refused from a client** — otherwise any connection could
inject traffic as if it were a routing node. And `auth_token`/`user` in `CONNECT` are checked against
`--token`, with `auth_required: true` advertised in INFO.

**Verified against a real client, not just our own tests.** `scripts/natscli-check.sh` runs
[natscli](https://github.com/nats-io/natscli) (built on nats.go) against a live server and asserts
seven things: wildcard subscription matching a BWP publish, a natscli publish reaching a BWP subscriber,
a BWP request answered by a natscli responder (6.6 ms in the last run), a full natscli
request/reply round trip (this is the one that exercises nats.go's inbox **muxing** — a wildcard
subscription on `_INBOX.<token>.*`, not an exact one), queue-group members splitting four publishes
2/2 with no duplicates, `/varz` bridge fields, and a clean `rc=0` drain with clients attached. It
skips with a printed reason if natscli is not installed, so it never fails a build on a download.

What the bridge does **not** do: headers, JetStream, leafnodes, route discovery, no-responders hints,
TLS.

### Native WebSocket lane (`--ws-port`, opt-in)

Browsers cannot open raw TCP sockets. With `--ws-port 4225`, `bell` terminates RFC 6455 WebSocket on a
dedicated port and runs **the exact same BWP session** (`Conn`) over it — not a JSON relay and not a
different protocol:

```bash
bell serve --port 4222 --ws-port 4225 --token my-token
# ws://127.0.0.1:4225/bwp   (path /bwp by default; 'bwp' subprotocol optional)
```

* Browsers/clients speak **ordinary BWP frames inside WebSocket Binary messages** (BWP byte stream
  carried opaquely — `docs/PROTOCOL.md` §13). `START.token` carries `--token` auth because browser
  `new WebSocket(...)` cannot set custom HTTP headers.
* Subscriptions on WebSocket are ordinary local interest: queue groups, wildcards, request/reply inboxes,
  `maxPayload` and `SLOW_CONSUMER` closes, M9 mesh forwarding, and `SIGTERM` backlog-first drain
  (`CLOSE(SHUTDOWN)` before WS Close) all behave identically to TCP.
* **Dead-server detection in browsers:** `bell` answers client `PING` with `PONG` on WS just like TCP,
  and (like TCP client lanes) does not push interval PINGs to BWP clients — clients that want dead-peer
  detection send their own periodic BWP `PING` and close/reconnect when PONG age exceeds
  `pingIntervalMs × pingMax` (also keeps reverse proxies with 60 s read timeouts from reaping idle tabs).
* **TLS (`wss://`) and proxies:** `bell` has no native TLS yet (§16). Terminate `wss://` at Caddy/nginx
  and forward to `ws://127.0.0.1:4225` preserving `Upgrade`/`Connection` headers (see `docs/OPS.md` for
  an nginx snippet — note nginx's default 60 s `proxy_read_timeout` unless client heartbeats run).
  Security reminder: `bell` has no per-subject ACLs — anyone holding `--token` can subscribe any subject
  on any enabled listener, so don't share one production token between public browsers and internal
  services.

## 13. Docker

```bash
docker build -t bellows:local .
docker compose up -d                      # three-node mesh, see below
bash scripts/docker-check.sh              # single node: both protocols + health + drain
bash scripts/docker-mesh-check.sh         # mesh: cross-node, cross-protocol, restart healing
docker compose down
```

Facts about the image: ~91 MB, `debian:bookworm-slim` base, single binary at `/usr/local/bin/bell`,
**non-root** (`uid 10001`), `EXPOSE 4222 4223 4224 4225` (WebSocket lane `4225` off unless `--ws-port 4225`
or `BELLOWS_WS_PORT=4225` passed; acceptance check `IMG=… bash scripts/docker-ws-check.sh`), healthcheck is `bell ping`, entrypoint is `bell`
so `docker run bellows:local sub foo` works like the CLI. `--build-arg VERSION=… REVISION=…` stamps
`bell --version` the same way the release pipeline does.

The compose file is a **three-node full mesh** and the service names are load-bearing: link ownership
comes from serverId, so `n1 < n2 < n3` means n1 dials both peers and n3 dials nobody. Rename them to
equal ids and the mesh refuses to form — on purpose.

Four traps we hit writing this, so you don't have to:

1. **Do not switch the runtime base to Alpine.** The AOT binary is glibc-linked; musl's loader refuses
   it outright (see the CPU/glibc floors in PORTABILITY.md). Bookworm's glibc 2.36 clears the 2.34 need.
2. **`TARGETARCH`/`TARGETPLATFORM` are buildx-only.** Without buildx they arrive empty; the Dockerfile
   declares `TARGETARCH` with a default so the legacy builder works.
3. **`ARG` before `FROM` is global** and invisible inside the stage unless re-declared — an empty
   `-p:Version=` fails deep in the SDK with a message that names neither file nor cause.
4. **Cached images are per-architecture and the legacy builder prefers what it has.** If you have ever
   built for arm64 on this machine, `docker build --platform linux/amd64` can still select the arm64
   layers and die with `exec format error`. Pull the base with `--platform` first (or use buildx).

For arm64: `docker build --platform linux/arm64 --build-arg TARGETARCH=arm64 .` builds natively under
emulation. There is no cross-publish setup — that combination (arm64 ilc toolpack + cross-clang) has
never been wired up here and is deliberately not claimed.

## 14. CPU and OS floors (why a binary might refuse to start)

The published linux-x64 binary needs **SSE4.2 + POPCNT** — x86-64-v2, i.e. Intel Nehalem (2008) or
newer. That is NativeAOT's own floor, not a Bellows choice, and the JIT path refuses the same hardware,
so there is no "fall back to .NET" option on 2006-era machines. Failure is deliberately boring:

```
$ bell --version
The current CPU is missing one or more of the following instruction sets: SSE, SSE2, SSE3, SSSE3, SSE4.1, SSE4.2, POPCNT
$ echo $?
134
```

Two reading notes: that list is the *baseline's dependency chain*, not a bit-exact report of what your
CPU lacks (a chip can have a listed set), and rc=134 is also what an unhandled crash produces — confirm
the text. Windows needs 10+ (in-box UCRT). There is no macOS asset yet. Full matrix with the gaps named:
[PORTABILITY.md](PORTABILITY.md).

## 15. Troubleshooting by symptom

| symptom | almost always | check |
|---|---|---|
| `REFUSED … another bell serve holds the machine lock` (exit 3) | a real server is running | `bell stop`, or `bell serve --f`, or isolate with `TMPDIR=` |
| `cannot reach broker` (exit 2) | nothing listening / wrong port | `ss -ltnp`, container port mapping |
| `bell sub` exits 1 without messages | the broker died mid-session | server log, `routes_up`, container health |
| `delivered` ≪ `publishes × fanout` | slow consumers being closed | `slow_consumer_closes`, client handler cost |
| Clients reconnect constantly | they *are* slow, or `--auth-ms` too tight for a cold pool | `auth_timeouts`, `protocol_error_closes` |
| `native_live_blocks` climbs and never falls | a leak, or the intern arena growing (that one is expected) | MEMORY-MODEL.md, `pool_outstanding` |
| Mesh won't form | duplicate `--id`, wrong `--route-port`, token mismatch, or a non-full mesh | `/varz` `route_table` (`dir`, `up`, `heartbeat_age_ms`) |
| `publishes` fine, remote subscriber silent | interest never crossed | `routes_up`, `route_table[].interest`, peer's `subscriptions` |
| NATS client connects then closes instantly | `-ERR` — usually headers or a bad arg order | server `protocol_error_closes`; check `SUB subject [queue] sid` |
| NATS client never receives | subscribed on the wrong port (4224, not 4222) | `nats_clients` in `/varz` |
| `bell --version` prints the instruction-set line | CPU below x86-64-v2 | §14 |
| Container `unhealthy` but pings work from host | healthcheck can't reach the port (wrong internal port) | `docker inspect --format '{{json .State.Health}}'` |
| `bench` reports `LOST` | your `--window` exceeded `--max-pending-msgs` | lower `--window` |
| p99 rising, `pool_outstanding` ≈ 0 | consumers, not the router | `enqueue_latency_us` p99 vs client handler cost |
| Everything fine but "no messages" after a restart of one node | interest replay still in flight | `routes_up`, then `route_table[].interest` |

## 16. Deliberately absent

Not laziness — each is a separate product surface with a written reason in DESIGN §1/§7:

- **Persistence, streams, at-least-once, acks, replay.** JetStream-lite is on the post-1.0 list and
  would be a different product.
- **TLS.** Deferred as its own milestone because `SslStream` needs a trim/AOT audit, not a flag. Run the
  mesh and the bridge on a private network until then.
- **Leafnodes, gateways, route discovery, multi-account, clusterless auto-join.** Static mesh only.
- **Headers/no-responders on the NATS bridge**, MQTT. (WebSockets shipped post-1.0 as an opt-in native
  `--ws-port` lane — see §12's WebSocket subsection and `docs/PROTOCOL.md` §13. Native TLS `wss://` is
  still absent; terminate `wss://` at an edge proxy.)
- **Adaptive heartbeats.** Fixed interval × miss count, on both client and route lanes.
- **Metrics exporters.** `/varz` is the interface; scrape or poll it and map it yourself.

## 17. Where to go next

- `examples/chat` — ~90 lines, the raw client, rooms, liveness exit codes.
- `examples/chat-bus` — the same chat on the typed bus (`[Message]` records, codegen, schema-skew refusal).
- `docs/MESSAGING.md` — when to use the bus instead of the raw client.
- `docs/CLUSTERING.md` — how the mesh was built, what was measured, what is still open.
- `docs/PROTOCOL.md` — byte-level truth, including the golden corpus that keeps three implementations honest.
