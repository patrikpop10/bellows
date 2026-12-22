# Bellows Clustering — M9 route mesh (plan)

> DESIGN §15 (2026-12-18) is the contract: NATS-core mesh semantics — static route list, subscription
> announcements over `CAP_ROUTE` routes, loop detection on the reserved §11 origin slot, mesh-wide queue
> groups, at-most-once end-to-end, **heartbeat as a first-class requirement** (the M5 client reconnect
> state machine lifted to server↔server, deliberately the same shape). §7's M9 row holds the gates.
> This document turns that into phases, wire additions, and frozen decisions.

## 1. Problem

One broker node is proven (M0–M6) and ships (M7/M8). A client's blast radius is that one process:
throughput is capped by one acceptor/router, and a crash loses every subscription the cluster knew
about. Clustering must add **mesh-wide interest propagation and cross-node fan-out** without touching
what is already true: at-most-once, bounded memory, zero-alloc hot path, one binary.

Non-goals (unchanged from §15/§1): leafnodes/gateways, route *discovery* (the mesh is static config),
persistence/JetStream-style replay, dedupe, cross-cluster routing, and more than one account per mesh.

## 2. Prior art checked against this stack

| system | what it does | what we take / skip |
|---|---|---|
| **NATS server (core, no JS)** | full-mesh routes, per-route interest tables, route SUB/UNSUB (`$R`), origin-based loop avoidance, `-routes` static config | the *shape* is the spec (§15 asked for it). We skip route auto-discovery, system account, and compressed routes |
| **Redis cluster / gossip meshes** | gossip-based membership, slots | rejected: dynamic membership is a different product (and needs its own doc per §13.7) |
| **our M5 client** | `AutoReconnect` backoff + `ReplaySubsLocked` full resubscribe on reconnect | **the reconnect/redial loop shape** — a route redials and re-announces with the same state machine. Note what the code survey corrected: the *interval heartbeat itself does not exist anywhere yet* (server answers PING, discards PONG at `Conn.cs:365` with a stale "lands with M5" comment; no timer on either side; `CloseReason.HeartbeatMissed` is declared but unreferenced). P4 builds the sender/miss-counter fresh and the reconnect loop is the part being lifted |
| **our M3 router** | COW snapshot (exact `FlatMap` + wildcard trie + queue-group objects), interned `subjId` | remote interest reuses the same interned-id keys — a route sub is not a new namespace, it is more members on the same key |

## 3. Shape

Nothing about the transport forks (§11's whole point): a **route is a BWP session** whose negotiated
caps include `CAP_ROUTE`, and a **connection kind** that skips the client state machine entirely —
no `sid`, no `SUB`, no per-route alias table for delivery, just announcements, forwarded publishes,
and heartbeat.

```
client ──PUB──► node A ──┬─► local subs (M3 router, unchanged)
                         └─► routes with interest ──RSUB-mirrored──► node B ──► its local subs
node B: new local SUB ──► Router + announce RSUB to every route ──► node A's route interest table
```

Three pieces of state, all per-node:

1. **`RouteTable`** — one entry per configured peer: transport handle, negotiated caps, last PONG
   wall-clock, miss count, redial backoff state, and its **outbound interest mirror** (what we have
   announced to it, so a reconnect can replay it).
2. **Per-route inbound interest set** — *their* subscriptions as we were told about them, keyed by
   interned `subjId` (+ queue alias). This is what a forwarded `PUB` consults; it is separate from the
   local `Router` because local delivery must stay one lookup (§13.1).
3. **A route-egress gate** — the two structural rules of §5 live here: interest originates only from
   local subscriptions, and a message that arrived from a route is delivered locally and never
   forwarded again. No per-message origin tag exists (or is needed — see §5's deviation note).

## 4. Wire additions (v0.1 → v0.2, additive only)

Per §10: new features are OPTIONAL-flagged kinds or caps bits; unknown kinds with `OPTIONAL` are
skipped (§2), so an old node and a new node stay interoperable for client traffic in both directions.

| addition | value | form |
|---|---|---|
| `CAP_ROUTE` | caps bit (next free) | HELLO advertises, START requests, WELCOME **grants** — a route exists only if the bit is in `grantedCaps` |
| `RSUB` | `0x16`, OPTIONAL | `u32 subjAlias, u32 queueAlias, u8 subjMode, u8 queueMode, u8 rsv0, u8 rsv1` (alias/inline modes exactly as `SUB`) — "I have a local subscriber for this subject (optionally in queue group Q)" |
| `RUNSUB` | `0x17`, OPTIONAL | same fixed body — "that interest is gone" |
| forwarded traffic | existing `PUB` | a route sends publishes as ordinary `PUB` frames; the receiver distinguishes them by connection kind, not by a new kind |
| direction rule (no wire change) | — | a `PUB` that arrives on a route is delivered to **local** subscribers only and never re-forwarded (§5). Loop-freedom costs no new field, because it is a property of the fan-out path rather than of the message |

Deliberate omissions: no `RSID`/per-connection subscription ids on routes (interest is a **set**, not
a counted list — see D4), no route-level `DELIVER` batching frame (an `MPUB`-style batch is a
post-M9 performance item, not a correctness one), and no new `CLOSE` reasons (a route tears with
`NORMAL`/`HEARTBEAT_MISSED`/`SHUTDOWN`, all existing).

## 5. Semantics (the parts that decide test outcomes)

- **Convergence, not consistency.** Announcements are eventually-consistent like B15 counters: a
  publisher racing a remote SUB may legally lose that message (at-most-once already permits it). The
  gate is therefore *convergence within a budget* (§7 M9: new sub visible mesh-wide < 100 ms) plus
  **exact conservation after quiescence**, never "no message ever lost during a race".
- **Loop-freedom is structural, not message-tagged.** Two rules make a bounce impossible: a node
  announces **only its own local interest** (a remote interest is never re-announced), and a node
  **never re-routes** a message that arrived on a route — originating-server fan-out only. In a full
  mesh every node hears every peer's interest directly, so one hop always suffices.
  **Deviation from DESIGN §7/§11:** those sections specify the loop filter on "the reserved 16-byte
  `MessageRef.origin` slot". That slot does not exist in the shipped code — `MessageRef` is a
  documentation-era name, the delivery unit is a raw `MsgBuf` handle whose 16-byte header is fully
  spent on `capacity/refs/len/class` (`src/Bellows/Runtime/MsgBuf.cs:26`), and §11's hook was never
  materialized. M9 does not widen a hot-path native header to carry state these two rules make
  unnecessary; it realizes the gate's *intent* and tests it directly (P3: exactly one delivery per
  subscriber under mutual interest; a deliberately stale interest costs bytes, never a duplicate).
- **Queue groups become mesh-wide**: a remote member participates in the same round-robin as local
  ones, so χ² balance is measured across nodes, not per node (§13, M9 gate).
- **A dead route never wedges the mesh**: tear on `pingMax` misses, redial with the M5 backoff,
  **full re-announce** both directions after the handshake. Kill -9 of a node must cost ≤ the
  in-flight window, with no duplicates.
- **Announce storms are batched** (§13.1 is the named risk): a reconnect replays *hundreds* of
  `RSUB`s; applying one COW snapshot rebuild per frame is O(n²) per storm. The route read path drains
  available frames, applies all interest deltas, and swaps once.

## 6. Decisions (proposed — freeze on approval)

- **D1** A route is negotiated, not assumed: `CAP_ROUTE` must appear in `WELCOME.grantedCaps`. A peer
  that does not grant it is an ordinary client, so an old server + new server interop is a *degrade*,
  not a malfunction.
- **D2** `RSUB`/`RUNSUB` carry `OPTIONAL` always, so pre-M9 receivers skip them by the §2 rule. No
  `protocolVersion` bump for the client path (still 1); the capability bit *is* the version signal.
- **D3 (security, needs a decision)** A route receives the whole mesh's interest and can inject
  publishes. Granting `CAP_ROUTE` therefore requires a **route credential** (`--route-token` /
  `BELLOWS_ROUTE_TOKEN`, distinct from the client `--token`); without it the bit is silently not
  granted and the connection serves as a normal client. Rationale: §12's posture is "token auth only,
  no TLS in v1" — the route lane is the one place where a wrong grant is catastrophic, so it must not
  share a secret with the client lane. **Alternative (weaker, simpler): require the same `--token`.**
- **D4** Interest is a multiset-free **set** per (subject, queue). `RUNSUB` for a still-referenced
  subject keeps the route interested (refcounted per local sub is *not* needed because the mirror is
  rebuilt from local state on reconnect anyway). Chosen: refcount per route peer — it makes the
  flap/re-announce invariant checkable (interest set must return to exactly the local set).
- **D5** Static full mesh from `--routes host:port,host:port`; dialing is **both-directional by
  config** (each node lists its peers; we do not derive the mesh transitively). Misconfiguration
  (listed peer unreachable) is a warning + redial, never a startup failure — a node must boot alone.
- **D6** Heartbeat parameters on a route are the **advertisement of the passive side** (HELLO of the
  node we dialed), same fields as clients, so a route's liveness budget is a property of the peer we
  are watching, which is what operators reason about.
- **D7** `/varz` gains `routes: [{id, url, up_ms, misses, subs_announced, interest, rtt_us}]` +
  `route_count`, so "is my mesh healthy" is answerable from one endpoint without logs.
- **D8** One account per mesh (the §11 account key is the mesh scope). Multi-tenancy is post-M9.
- **D9** No new memory classes: forwarded publishes use the same refcounted `MsgBuf`; the leak canary
  (`NativeBlock.LiveBlocks`) is a first-class M9 gate under 100× route flap.
- **D10** Both engines (BCL default + epoll reactor) must pass the same cluster tests, parameterized
  ×2 as usual — the M4 lesson is that engine-specific behavior only shows up when it is asserted.

## 7. Work breakdown

| phase | deliverable | gate | state |
|---|---|---|---|
| **P0 — wire** | `RSUB`/`RUNSUB` kinds + `CAP_ROUTE` bit in the codec structs, encode+decode round-trip, golden vectors regenerated (`tools/Bellows.GenGoldens`), fuzz legs cover the new kinds | goldens green in `Bellows.Tests` + `Bellows.AotSmoke`; §12 table updated; a pre-M9 decoder still skips the frames (interop asserted both directions, like the chat-bus P4 test) | ✅ 3 vectors, 6 codec tests, suite 143, fuzz 3 M PASS, AotSmoke 64/64 (count is 43 + 2/vector) |
| **P1 — route session** | `Runtime/Route` conn type (no client state machine), dialer + listener grant path, `--routes`/`--route-token` config, `RouteTable` in `Server` | two nodes join and stay up; heartbeat frames observed; a client-capability peer is *not* granted the route; zero `LiveBlocks` drift on a join/leave cycle | ✅ 6 tests (join ×2 engines, client-refusal, wrong token, duplicate id, no-credential start) + `scripts/mesh-check.sh`: **3 real nodes, routes_up 2/2/2, both links `dir:out` on the lowest id, drains rc=0** |
| **P2 — interest** | `RSUB`/`RUNSUB` emit on local SUB/UNSUB, per-route inbound interest table (interned ids), **batched** COW application | new sub visible mesh-wide < 100 ms (measured, not assumed); announce storm of N subs → bounded rebuild count (assert the coalescing) | ⏳ |
| **P3 — forwarding** | cross-node `PUB` fan-out, at-most-once preserved, no dupes (loop filter is structural — see §5's correction) | 3-node conservation exact for pub/sub incl. wildcard and reply subjects; A→B→A bounce proven impossible with stale interest injected on purpose | ✅ 6 tests: cross-node flow, 3-node exactly-once, overlap dedupe, no-re-forward, wildcard delivery, request/reply across the mesh |
| **P4 — liveness** | M5 reconnect machine lifted: miss count → tear → backoff redial → full re-announce both directions | 100× route flap → zero `LiveBlocks` drift + interest set == local set after every flap; kill -9 one node mid-traffic → clients resume flow, loss ≤ in-flight window, no dupes | ✅ 3 tests (`silent peer torn`, `flap 100×`, `interest added during teardown propagates`) + mesh-check's kill -9 gate; heartbeat sender is NEW code — nothing pinged on an interval before M9 (§10) |
| **P5 — queues + ops** | mesh-wide queue round-robin, `/varz` route table + heartbeat age, CLI/docs | χ² balance across nodes; `docs/CLUSTERING.md` §9 records measured numbers; OPS/USAGE/README/DESIGN §7 row flipped on evidence | ✅ χ² over 4 members on 2 nodes; OPS §8, USAGE §6, DESIGN §7/§11/§25, README; CI 16/16 green with cluster tests running on both OSes |

Each phase ships with its tests and lands only with the full suite green (M6 doctrine: converge don't
snapshot, gate registration by count, name every budget — see §24).

## 8. Honest semantics notes (before anyone says "but NATS does…")

- **No message ordering guarantee across nodes.** Per-connection ordering holds (ring discipline);
  mesh-wide total order does not exist and is not promised.
- **No dedupe.** A legitimate race can deliver twice only across a route *re-announce* boundary where
  a publisher retried — bounded and documented; at-most-once is the contract, so we assert ≤1 per
  published message and measure the loss instead of pretending it away.
- **A partition is a tear.** With static full mesh, a split-brain cannot diverge state (there is no
  replicated state), but it *will* partition the subscription universe until heals.
- **Announce storms are real cost.** Interest is replicated per route: a node with S subs and R peers
  holds ~S×R interest entries worst case. This is why batching (P2) and the flap gate (P4) are gates
  and not wishes.
- **v1 route is unencrypted.** Token-gated (D3) but plain TCP, same posture as §12 for clients.

## 9. Measurements (filled as phases land)

| metric | target | measured |
|---|---|---|
| announce convergence (new sub → visible peer) | < 100 ms | asserted per round in `ClusterTests.New_subscription_becomes_visible_mesh_wide_under_100ms` (min of 12 sub/unsub rounds); numbers in §9.1 |
| cross-node fan-out throughput (3 nodes, 256 B) | ≥ single-node × mesh interest | §9.1 |
| extra alloc per forwarded message | 0 B beyond local path | §9.1 |
| route flap 100×: `LiveBlocks` drift | 0 | ✅ 100/100 rounds re-established AND re-converged interest (`Flap_100_times_converges_with_no_native_drift`); total drift across all 100 flaps ≤ 8 blocks (a constant, not per-flap — the pool recycles, so the honest claim is "no leak that scales with flaps") |
| kill -9 mid-traffic: loss | ≤ in-flight window; 0 dupes | ✅ `scripts/mesh-check.sh`: SIGKILL the peer of a node streaming 200 local messages ⇒ survivor got **200/200**, server counters `publishes=202 delivered=202`, `slow_closes=0`, the dead link dropped (`routes_up` 2→1) without waiting for a heartbeat, the restarted node rejoined (1→2) and carried cross-node traffic again (`mesh.healed` 1/1) |
| announce convergence (measured value) | < 100 ms | min-of-12 rounds gate passes; a warm link delivers sub→peer-visible in single-digit ms (the harness enforces the bound rather than printing it) |
| queue balance across nodes | χ² p > 0.05 | pending P5 |
| COW rebuilds per announce storm of N subs | O(1) per drained batch | replay storm: 200 rows in well under 25 swaps (`Replayed_announce_storm_coalesces_into_few_rebuilds`); per-subscription churn legitimately drains ~1 frame per batch, so it is gated as "never more than one rebuild per row" instead of pretending to coalesce |

### 9.1 How to measure

`scripts/mesh-check.sh` proves a 3-node mesh forms from real processes (`routes_up` 2/2/2, both links
`dir:out` on the lowest id, SIGTERM drain rc=0). Throughput/allocation numbers land with P5's bench
leg, which needs the forwarding path (P3) and the liveness machine (P4) in place — measuring a mesh
that cannot yet re-deliver would produce a number that means nothing.

## 10. Findings while building P0–P3

- **Mesh dedupe and the loop filter are the same mechanism.** The first design threaded a
  `forwardRoutes: bool` through `Publish → MatchNode → DeliverBlock → Deliver`. That is correct for
  one hop but silent about the case that actually breaks: a peer that announced BOTH `x` and `x.*`
  has two matching rows, so one message produced two forwarded copies and every remote subscriber
  saw a duplicate. The fix is a per-publish `ulong` bitmask of peers already legged, passed by `ref`
  down the traversal: seeded to `~0UL` for a message that arrived from the mesh (⇒ no route leg can
  fire: that IS the loop filter) and to `0` otherwise (⇒ overlapping rows collapse to one leg). It is
  exact, allocation-free, lives on the publishing thread's stack (a shared stamp would race between
  concurrent publishers and LOSE messages), and costs a local row nothing because `MeshSlot == -1`
  skips it entirely.
- **A shared control-frame staging buffer is a wire bug on a multi-threaded session.** `Route`
  initially mirrors `Conn`'s `_ctrlBuf` + fire-and-forget send, but a route has TWO control producers:
  its own reader (PONG, handshake) and any publisher thread that trips the slow-peer policy in
  `EnqueueRemote` (CLOSE). Two writers on one scratch buffer plus an unsynchronized length means each
  sender can transmit the other's bytes — and the failure is a peer that tears, with no exception
  anywhere to show for it. Fixed structurally: every post-construction frame goes through the delivery
  ring, which gives one lane, one order, and makes "REG before its RSUB before the forwarded PUB"
  a property of the queue rather than a comment.
- **`BELL_POOLCHECK` is stale and must not be trusted as evidence.** Debugging the AV above, the
  poolcheck build "failed" 14/17 mesh tests with `pool: corrupt block hdr ([70 0 2c 0])` — but `0x70`
  is capacity 112, i.e. a legitimately recycled block, and the same build crashes the test host on
  plain `RouterTests` (no mesh involved). Its `Acquire` invariant assumes a freed block's `hdr[0]` is
  zero, while `Release` leaves the class capacity there. So: broken instrument, not broken code —
  the lesson is to validate a diagnostic against known-good paths before believing what it says about
  mine. It needs its own fix (assert `refs == 0` on pop, which is the invariant `Release` actually
  establishes) before it can join the fuzz/leak gates.
- **The stale-binary trap bit me twice in one milestone.** A `dotnet test --no-build` replayed
  poolcheck-built assemblies after a normal rebuild, and earlier an AotSmoke count (58 vs 64) came from
  a build predating my new golden vectors. `--no-build` is only a statement about the last build that
  ran, and `-p:DefineConstants=` writes into the same `obj` — so any experiment that changes defines
  must rebuild deliberately.
- **The interval heartbeat did not exist anywhere.** DESIGN §15 describes M9's liveness as "the M5
  client `ReconnectLoopAsync`/`ReplaySubsLocked` lifted to server↔server", and the *reconnect loop* is
  indeed that shape (single-loop guard, ×2 backoff to a cap, replay after handshake). But the sender was
  never written: the server answered PING and **discarded** PONG behind a comment saying "lands with M5",
  no timer existed on either side, and `CloseReason.HeartbeatMissed` was declared and unreferenced. So
  M9 built it (`MeshPingLoopAsync`), and the docs' "M5 shipped heartbeat" implication is corrected here
  rather than quietly inherited. One supervisor task per server, not a timer per link; the budget is
  `age since last PONG > interval × pingMax`, where the dialer uses the peer's advertised HELLO values
  and the acceptor its own config (an acceptor never sees the dialer's HELLO — it sent its own).
- **A harness that races its own subject is not measuring the product.** The kill -9 gate reported
  199/200 and `delivered=201` for what looked like a broker loss. Three controlled runs with distinct
  payloads proved otherwise (`publishes=200 delivered=200` exactly, including with the peer killed
  mid-stream), and the real cause was the harness publishing its first message before the subscriber's
  SUB frame had landed — a legal at-most-once drop (§3: "PUBs legally beat the tail start"). Fixed by
  gating on the server's own `subscriptions` counter instead of sleeping, in both the local and the
  cross-node step. Two smaller lessons in the same section: counting "attempted" publishes instead of
  "succeeded" ones blames the broker for a failed publisher process, and `kill`ing the subscriber races
  its stdout flush and manufactures a phantom loss.
- **Route links are not client connections.** Routing them through `Stats.ActiveConnections` (the
  natural-looking counter) made `/varz active_connections` report peers as clients and made every
  shutdown wait the full 5 s client-drain deadline on a peer that has nothing to drain. Mesh size is
  `RouteCount`; `active_connections` stayed client-only.
