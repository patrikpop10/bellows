# Bellows — Operations (M5)

One static binary, no runtime install, no config files, no reflection (DESIGN B14). Everything
below is the complete operator surface of `bell serve`.

## 1. Deploying

```bash
bell serve [--port 4222] [--token T] [--id NAME] [--max-payload N]
           [--engine bcl|epoll] [--workers N] [--pin] [--ops-port N]
           [--ws-port N] [--ws-path /bwp] [--ws-origins o1,o2]
```

Configuration precedence: **flag > env > default**. Env names: `BELLOWS_PORT`, `BELLOWS_TOKEN`,
`BELLOWS_ID`, `BELLOWS_MAX_PAYLOAD`, `BELLOWS_ENGINE`, `BELLOWS_WORKERS`, `BELLOWS_PIN`,
`BELLOWS_OPS_PORT`, `BELLOWS_AUTH_MS` (auth deadline, default 1000 — CI runners and cold caches
want more; see OPS §6 drain). (`--ops-port`/`BELLOWS_OPS_PORT`: `-1`/unset = disabled, `0` = ephemeral —
the bound port is printed at startup and served at `/varz`.)

### CPU floor: the binary needs x86-64-v2 (M8)

`bell` linux-x64 requires **SSE4.2 + POPCNT** (Nehalem, 2008+). That floor is NativeAOT's own — the
JIT path refuses the same CPU identically, so there is no old-hardware workaround to reach for.
Failure is deliberately boring: the process exits **immediately, before binding any port**, with

```
The current CPU is missing one or more of the following instruction sets: SSE, SSE2, SSE3, SSSE3, SSE4.1, SSE4.2, POPCNT
```

(rc=134 via `abort`, never a SIGILL — no partial startup, no corrupted state). Two cautions when
reading that line: it is the *baseline's dependency chain*, not a bit-exact report of what the CPU
lacks (measured: a CPU that has SSE4.1 still gets SSE4.1 listed), and rc=134 is also what an
unhandled exception produces — so confirm the text, not just the code. `scripts/install.sh` checks
`/proc/cpuinfo` and refuses before downloading. Evidence, ladder, and named gaps:
`docs/PORTABILITY.md`.

### Single server per machine (M8)

`bell serve` takes a machine-wide advisory lock (`bellows.serve.lock` in the temp dir — `/tmp` by
default, honors `TMPDIR`; ProgramData on Windows) for the lifetime of the handle — the OS
releases it on any exit, `kill -9` included, so there is no stale-lock recovery. A second serve
REFUSES to start (exit 3) and prints the holder's pid/id/port. Containers and per-user dev boxes
get the guarantee for free; to run two brokers on one host deliberately, use a container per
broker or an isolated `TMPDIR` (the lock is per-filesystem).

**Restarting over a running server: `bell serve --f`** (or `--force`) — one step: SIGTERM the lock
holder, wait for its graceful drain (max 12 s), then start and claim the lock. Never SIGKILL: if
the holder won't die, `--f` refuses rather than fights. Caveat: a supervisor-style script that
auto-restarts its server (e.g. the soak harness) will simply re-take the lock seconds later —
stop the script first.

**Stopping a server you can't Ctrl-C:** from the launching terminal, Ctrl-C (SIGINT) drains — but
only with a real terminal attached. A detached/backgrounded server (`setsid`, `nohup`,
systemd-less daemon, the soak harness) has **no console, and .NET does not deliver `kill -INT` to
a managed handler without one** — so Ctrl-C/`kill -INT` there is a no-op by runtime design. Use
**`bell stop`**: it reads the holder pid from the lock file and sends SIGTERM, which the serve
handles with its normal graceful drain. (Given the pid, `kill -TERM <pid>` always works too.)

`bell sub` exits nonzero the moment its connection dies (server drained/crashed/lost) — it never
hangs on a finished socket. The client primitive is `BellowsClient.Closed` (reason as result).

### systemd unit

```ini
[Unit]
Description=Bellows messaging broker
After=network-online.target

[Service]
ExecStart=/usr/local/bin/bell serve --port 4222 --ops-port 14222
Environment=BELLOWS_ID=node-1
Environment=BELLOWS_TOKEN=change-me
# SIGTERM → graceful drain (CLOSE(Shutdown) after backlogs, 5 s budget) → exit
KillSignal=SIGTERM
TimeoutStopSec=15
MemoryMax=2G          # advisory: real bound is the formula in §4
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

`bell serve` exits 0 on SIGTERM after completing the drain; pending deliveries are sent before
the wire closes (verified: `OpsTests.Drain_DeliversBacklogThenClosesShutdown`, both engines).

### Engine choice

- **`bcl`** (default): portable, mature, cross-platform — the production path (DESIGN §20 B16).
- **`epoll`**: Linux-only reactor (`--workers N`, optional `--pin`), measured +16 % at pipeline
  depth with deep client windows, equal otherwise. Opt-in until the M6 weak-memory review.

## 2. Health — `GET /healthz` (ops port)

| state | code | body |
|---|---|---|
| serving | 200 | `ok` |
| draining (SIGTERM received / `DrainAsync` running) | 503 | `draining` |
| ops disabled | — | connection refused |

Use as the systemd `ExecStartPost`/`ExecReload` probe or an external watchdog target. While
503, the data plane keeps serving existing sessions (drain semantics: existing conns live until
backlog + CLOSE finish, new TCP accepts are already stopped).

## 3. Metrics — `GET /varz`

Single JSON document, static field list, zero allocation shape (no reflection; built on a
StringBuilder):

| field | meaning |
|---|---|
| `server_id`, `engine`, `bwp_protocol_version`, `version`, `workers`, `port`, `ops_port`, `uptime_ms` | identity / config |
| `total_connections`, `active_connections` | accept counter, live sessions |
| `subscriptions` | live subscriptions in the router snapshot |
| `publishes` | PUB frames routed |
| `delivered` | successful per-subscriber deliveries enqueued (fan-out unit) |
| `in_bytes`, `out_bytes` | wire bytes (out counts staged-and-written frame bytes) |
| `slow_consumer_closes` | B10 policy closes (ring-full or byte-budget) |
| `protocol_error_closes`, `auth_timeouts`, `control_drops` | other close paths; `control_drops` = control frames dropped on saturated rings (bounded-retry, M4) |
| `pool_outstanding`, `pool_chunk_bytes`, `native_live_blocks` | native memory canaries — `outstanding` returns to ~0 when traffic stops; sustained growth = report |
| `enqueue_latency_us` | B15 histogram (bucket µs upper edges, counts, `p50_us`, `p99_us`) over the fan-out enqueue path, both engines |
| `delivery_window`, `max_pending_bytes` | the two per-conn backpressure limits (§4) |
| `ws_port`, `ws_clients` | native WebSocket listener (`0` when off) and attached WS sessions (separate from `active_connections`, appended after `max_pending_bytes` so existing field positions are unchanged) |
| `draining`, `ops_requests` | lifecycle, ops self-counters |

Scrape cheaply: responses are built on demand; the ops accept loop cannot apply back-pressure
to the data plane (separate socket, cold path, time-boxed).

### WebSocket listener & TLS reverse proxy (`wss://` behind nginx/Caddy)

`--ws-port` is off unless set (`BELLOWS_WS_PORT`). In Docker publish `4225` only when you pass
`--ws-port 4225` (`docker run -p 4222:4222 -p 4225:4225 <img> serve --ws-port 4225`).

`bell` has no native TLS (`SslStream` trim/AOT audit still pending, DESIGN §12). For `wss://` put Caddy
or nginx in front on 443:

```nginx
location /bwp {
    proxy_pass http://127.0.0.1:4225;           # matches --ws-port 4225 (and --ws-path /bwp)
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_read_timeout 3600s;                   # avoid 60 s default killing quiet tabs
    proxy_send_timeout 3600s;
}
```

Caddy handles WebSocket Upgrade headers automatically (`reverse_proxy /bwp 127.0.0.1:4225`). Put
`--token` on `bell serve` (browsers present it in BWP `START.token`) and set `--ws-origins https://your.app`
when the browser origin is fixed, so cross-site scripts without the token are rejected twice. Note
`START` token is visible to the broker and to your TLS endpoint in cleartext after TLS termination —
normal `wss://` proxy trust boundary.

## 4. Memory is computable before you start it (B10)

Nothing in the process grows unboundedly:

```
max RSS ≈ conns × (delivery ring: MaxPendingMsgs × avg frame
                 + byte budget:   MaxPendingBytes (default 8 MiB, the real per-conn cap)
                 + read ring:     ~2 × (MaxPayload + 20) bytes
                 + per-conn managed state (few hundred B))
        + pool chunks (≈ high-water of concurrent payloads)
        + intern table (bytes of ALL ever-seen subjects — one arena, never rewound)
```

Defaults: `MaxPendingMsgs 4096`, `MaxPendingBytes 8 MiB`, `MaxPayload 1 MiB`, `MaxSubs 1024`.
Example: 1 000 conns × 8 MiB budget → **worst case ~8 GiB, typical (healthy consumers) near a
few hundred MiB.** Lower `--max-payload` and the budget for embedded deployments; the byte
budget — not the message cap — is what actually trips slow-consumer closes.

## 5. Slow consumers

A subscriber whose ring or byte budget overflows gets `CLOSE(SLOW_CONSUMER)` + FIN, and the
router counts every refusal in `slow_consumer_closes` — **there is no silent drop path**
(gated by `RingSaturation_ClosesSlowConsumer_NeverSilentDrop`, both engines). Tuning loop:

1. Watch `slow_consumer_closes` + `enqueue_latency_us.p99_us`.
2. A consumer closing repeatedly is too slow (fix it) or legitimately needs a bigger budget
   (`MaxPendingBytes` is per-connection by design — no global queue exists).
3. Bench-side: keep client `--window` **below** the server `MaxPendingMsgs` — aggregate
   windows let one lagging subscriber legally trip the policy (DESIGN §20, M4 freeze layer 4).

## 6. Drain & client-side failover

On SIGTERM: stop accepting → per-conn: flush delivery backlog → `CLOSE(Shutdown, "server
draining")` → FIN, within a 5 s budget (then hard stop). Wire-level reason 1 (`Shutdown`) is
defined in `docs/PROTOCOL.md` §7.

Clients: `ClientOptions { AutoReconnect = true }` (opt-in) — on unplanned loss the SDK retries
with exponential backoff (`ReconnectBackoff`→`ReconnectMaxBackoff`, `ReconnectAttempts` 0 =
forever), then replays every live subscription on the new session (same sids, fresh alias
space; `OnReconnected` fires after replay). Publishes attempted while the link is down throw
`ConnectionClosedException` — at-most-once stays explicit, never silently queued. Queue groups
make failover load-balanced: a draining member's share redistributes automatically on close.

## 7. Logging

Deliberate: none. The process writes stdout (startup banner) and stderr for anomaly prints only
(`[worker N] FATAL / EVENT FAULT / epoll_wait failed` — each one is a bug-report-worthy event,
never routine traffic). All operational state lives in `/varz`; wire it into your monitoring.

## 8. Route mesh (M9)

```bash
bell serve --port 4222 --id n1 \
           --routes 10.0.0.2:6223,10.0.0.3:6223 --route-port 4223 --route-token SECRET
```

Env equivalents: `BELLOWS_ROUTES`, `BELLOWS_ROUTE_PORT`, `BELLOWS_ROUTE_TOKEN`. The mesh lane is a
**separate BWP listener** (default `--route-port` = `--port + 1`), not a mode on the client port: it
can and should be firewalled apart, and a plain client that connects there is refused rather than
silently downgraded.

| knob | default | notes |
|---|---|---|
| `--routes` | none | `host:port` peers; a bare `host` dials that host's `--route-port` convention (port + 1) |
| `--route-port` | `-1` → `--port + 1` | set it explicitly (or `0` for ephemeral) if +1 collides with another node's client port on the same host |
| `--route-token` | unset | **required with `--routes`** — the CLI exits 2 and the server refuses to start without it |
| `--id` | machine name | must be **distinct per node**: link ownership is decided by serverId |

Ownership: for each pair, the node with the **lexicographically lower `--id` owns the link and is the
side that dials**. Both ends derive this from the same two ids, so you can (and normally should) list
each peer on both sides — the redundant dial is superseded, not duplicated. Duplicate links would mean
duplicate announcements and duplicate delivery, which is why the rule exists at all. Two nodes sharing
an `--id` refuse to link (they cannot dedupe); that is a config error, and it is loud by design.

**The mesh must be a full mesh.** Every node lists every other node. Interest is only ever announced
from local subscriptions, and a message that arrives from the mesh is delivered locally and never
re-forwarded, so with a missing edge, traffic on that pair simply does not flow — no looping, no
duplicates, but no delivery either. `/varz` `route_table` shows `dir` (`out`/`in`), `up`, `up_ms`,
`heartbeat_age_ms`, `interest` and `peer_aliases` per link; `routes_up` is the health number to alert
on. `route_port` reports the bound listener.

Failure semantics (all bounded, none require your intervention):

- **Dead peer** — a link is torn when no PONG has been seen for `pingIntervalMs × pingMax` (the peer's
  own HELLO advertisement when it dialed us, ours when it accepted us). A TCP reset ends a session
  immediately; the heartbeat is what catches a peer that vanished *without* one.
- **Reconnect** — the dialer retries with exponential backoff (`--routes` peers only; floor 50 ms,
  cap 2 s) and on success **replays the entire current interest set in both directions**, so a
  subscription created while the link was down still propagates. Loss across the outage is bounded by
  at-most-once: messages published to interest nobody could see are dropped, never queued or replayed.
- **Slow peer** — a route whose delivery lane saturates is closed with `SLOW_CONSUMER` and counted in
  `slow_consumer_closes`, exactly like a slow client; the mesh never buffers without bound.
- **Drain** — SIGTERM closes route links with `CLOSE(NORMAL)` and exits 0; the peers redial once the
  node returns.

Scale limits worth knowing before you grow the mesh: mesh size is `n×(n−1)/2` links, and remote
interest is replicated per link, so a node with S subscriptions and R peers can hold up to S×R interest
rows. Queue-group dedupe covers 64 concurrent links (a per-publish bitmask); beyond that a link gets no
bit and overlapping remote interest can double-forward. One account per mesh, and the route lane is
unencrypted in v1 (`§12` posture) — run it on a private network or a tunnel.

Evidence and design: `docs/CLUSTERING.md` (phases, decisions, measurements),
`scripts/mesh-check.sh` (three real nodes: links form, cross-node delivery 2/2, SIGKILL one node →
survivor 200/200 → mesh heals → drains rc=0).
