# Bellows Benchmarks — M4 (BCL-vs-epoll bake-off, backpressure policy, gnatsd yardstick)

**Methodology.** All numbers on the toolkit dev box: **i9-12900K, 24 logical cores, loopback TCP**,
Linux (Manjaro), .NET 11 SDK, Release builds (`dotnet build -c Release`). Two harness modes:

- **out-of-process** (`bell serve` + separate `bell bench`) — the primary protocol; the client gets
  its own process/cores, the server is measured clean.
- **embedded** (`bench --embedded`) — server co-hosted with the client; used as the M4 freeze
  regression probe (the original bug lived here). Lower absolute rates are expected and honest.

`bell bench` credit-paces publishers against the **slowest subscriber** (`--window`, default 1024,
must stay below server `MaxPendingMsgs` 4096) and asserts **exact conservation** (every subscriber
receives every published message exactly once — index-stamped payloads, set-equality accounting).
Every cell below that is not marked `exact` was discarded or explained in §6.
gnatsd rows are NOT conservation-verified and NOT paced (its CLI floods freely) — they are the
upper bound of a C implementation's data path, not a same-terms comparison.

**Reproduce:**

```bash
# server (one per engine config)
./tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli serve --port 14223 --engine bcl
./tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli serve --port 14223 --engine epoll --workers 16
./tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli serve --port 14223 --engine epoll --workers 8 --pin

# client cell (500k msgs, fan-out N×N, sizes 64/256/1024 B)
... bench --url 127.0.0.1:14223 --subject X --msgs 500000 --size 256 --sub-conns 16 --pub-conns 16
... bench ... --sub-conns 0                 # ingest-only (no subscriptions, no pacing)

# embedded regression probe (the M4 freeze repro)
... bench --embedded --engine epoll --workers 8 --msgs 500000 --size 256 --sub-conns 16 --pub-conns 16

# gnatsd yardstick (nats-server 2.10.22, natscli 0.5.2 — split pub/sub commands)
nats-server -p 14224 &
nats bench sub yard -s nats://127.0.0.1:14224 --clients 16 --msgs 1000000 --size 256 &
nats bench pub yard -s nats://127.0.0.1:14224 --clients 16 --msgs 1000000 --size 256
```

---

## 1. Engine matrix — deliveries/s (out-of-process, exact conservation, window 1024)

| engine | size | 4s/4p | 8s/8p | 16s/16p |
|---|---|---:|---:|---:|
| BCL (default) | 64 B | 2,554,278 | 3,267,974 | 3,315,375 † |
| BCL | 256 B | 2,257,336 | 3,014,318 | 3,022,289 |
| BCL | 1 KiB | 2,277,904 | 2,768,166 | 2,788,428 |
| epoll w4 | 64 B | 2,493,766 | 1,993,024 | 1,713,062 |
| epoll w4 | 256 B | 2,053,388 | 2,560,819 | 2,390,200 |
| epoll w4 | 1 KiB | 1,605,136 | 2,021,223 | 2,509,410 |
| epoll w8 | 64 B | 2,383,790 | 3,988,036 | 3,223,207 |
| epoll w8 | 256 B | 2,424,242 | 2,982,849 † | 3,561,888 |
| epoll w8 | 1 KiB | 2,053,388 | 2,533,249 | 2,894,356 |
| epoll w16 | 64 B | 2,212,389 | 3,707,136 | 3,233,630 † |
| epoll w16 | 256 B | 2,267,574 | 3,238,866 | 3,686,636 |
| epoll w16 | 1 KiB | 2,132,196 | 2,382,370 | 2,989,537 |
| epoll w8 + pin | 64 B | 2,229,654 | 2,826,855 | 3,908,158 |
| epoll w8 + pin | 256 B | 2,125,399 | 2,886,003 | 3,334,723 † |
| epoll w8 + pin | 1 KiB | 2,100,840 | 1,916,627 | 3,049,943 † |

† cells re-run on the post-freeze-fix binary (see §6): the originals were the frozen/NO-REPORT
cells. All other cells ran on the pre-fix binary and completed exact — the freeze only triggered
when one subscriber's lag exceeded its ring, which the completed cells never hit.

**Reading the table:** the deltas are noisy and window-bound, not engine-bound. Best cells:
epoll w8/w16 at small payloads (3.7–4.0 M/s); BCL is competitive at 8s/8p. More workers than
connections hurts (w4 wins some 4s/4p cells — fewer cross-worker handoffs). Pin helps only at
16×16 64 B (3.9 M). Aggregate **≥5 M msg/s (DESIGN §8) was not met by either engine**.

## 2. Ingest-only ceilings (no subscriptions; `--sub-conns 0 --pub-conns 16`, 256 B, 2 M msgs)

| engine | msg/s absorbed |
|---|---:|
| BCL | 2,447,980 |
| epoll w4 | 2,695,418 |
| epoll w8 | 2,890,173 |
| epoll w16 | 2,824,859 |
| epoll w8 + pin | 2,739,726 |

PUB parse+route-with-no-subscribers ceiling: **~2.8 M msg/s** (≈ 2× M3's delivered-rate baseline;
the bench client's per-publish syscall cost is co-limiting — MPUB batching is the post-1.0 lever).

## 3. Headline cells on the final (freeze-fixed) binary, 256 B, 16s/16p, window 1024

| config | delivery/s | p50 | conservation |
|---|---:|---:|---|
| BCL | 3,051,106 | 3.552 ms | exact |
| epoll w16 | 2,937,936 | 2.530 ms | exact |
| epoll w8 + pin | 3,323,639 | 2.376 ms | exact |
| **epoll w8 + pin, window 3000** | **3,851,709** | 5.351 ms | exact |
| BCL, window 3000 | 2,892,263 | — | exact |
| embedded (co-hosted) epoll w8 ×3 | 2,145,923 / 2,148,805 / 2,370,370 | — | exact ×3 |

The window experiment isolates pipeline depth: the reactor converts deeper credit windows into
+16 % throughput (3.32→3.85 M/s); the BCL engine does not (2.89M). Cross-worker `writev` gather +
inline per-connection flush are the mechanism (DESIGN B5b theory, now measured).

## 4. Latency (idle-ish, out-of-process)

From §1 best cells: p50 0.15–1.2 ms / p99 8–30 ms at 500 k×16 saturation-level loads (deep
queues inflate tail — this bench is a throughput gate, not a latency gate). §8's <50 µs p50
target requires an idle-server, small-N cell — deferred to the M5 ops work (histograms + soak).

## 5. gnatsd yardstick (nats-server 2.10.22, own client, same box, NOT conservation-checked)

| cell | aggregate deliveries/s | offered pubs/s |
|---|---:|---:|
| 1p/1s, 64 B, 100 k | 4.06 M (subscriber) | 4.10 M |
| 8p/8s, 256 B, 1 M | ~6.86 M (8 × 857 k) | 0.83 M |
| 16p/16s, 256 B, 1 M | **9.43 M** | 0.58 M |
| 16p/16s, 64 B, 1 M | ~11.8 M | 0.72 M |
| 16p/16s, 1 KiB, 1 M | ~3.70 M | 0.23 M |

`nats bench` semantics (calibrated): `--msgs` is AGGREGATE for pub, PER-CLIENT for sub — the
16×16 sub total is 16 M received messages per cell. gnatsd clients are unpaced and unchecked;
Bellows cells above are credit-paced with exact conservation. Same-shape ratio (16×16, 256 B,
aggregate): **9.43 vs 3.85 ≈ 2.4×**. At 1 KiB it is 3.70 vs 3.05 ≈ **1.2×** — payload cost, not
message cost, is where Bellows already competes. The §8 "within 2× of gnatsd" claim **misses at
small-payload fan-out and holds at ≥1 KiB** — reported as such.

## 6. The M4 freeze (postmortem summary — full narrative in DESIGN.md §20)

Symptom: embedded/out-of-process 16×16 runs froze with constant counters; both engines; ~15–20 %
of suite runs under load. Four stacked causes, all resolved (final binary: §3 rows all `exact`,
embedded repro 3/3, suite 12/12 consecutive):

1. `QueueControl` owner-thread unbounded spin (EAGAIN'd backlog needs the very epoll iteration
   the spin was blocking) — bounded attempts, drop-with-policy-teardown fallback.
2. Foreign-thread `QueueClose` ran full frame machinery + unconditional notifies during owner
   `Die()` gate-wait — replaced by owner-executed `_pendingCloseReason`/`_policyDead` intents.
3. `QueueControl` enqueued CLOSE frames outside the mini-epoch gate → buffers into drained rings
   (`Pool.Outstanding` leak canary caught it: 2 = the two policy CLOSEs) + owner-thread gate
   re-entrancy could deadlock `Die()` on its own counter — gate is now foreign-only and fenced.
4. The bench/probe paced on AGGREGATE in-flight while caps are PER RING: one lagging subscriber
   could legally overflow its ring, the (correct) B10 slow-consumer close then wedged any
   conservation meter with its undeliverable tail. Pacing is per-ring now (`min received`);
   the slow-consumer test was redesigned to flood past kernel socket buffers, which the old
   400×1 KiB flood never reliably did on the inline-writev path.

## 7. Suite + AOT gates (pre-commit, final binary)

- `dotnet test tests/Bellows.Tests -c Release`: **126/126 × 12 consecutive** (dual-engine
  parameterized; earlier 1-fail runs led to causes 3 and 4 above).
- `dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64` + run: **56/56**, including the
  new epoll-engine live section (handshake, cross-worker fan-out, ping, stop).

## 8. M5 soak-proxy (BCL engine, churn + steady traffic, ops polled every 10 s)

Reproduce: `bell serve --port 14230 --ops-port 14231 --engine bcl` + one long-lived subscriber
on `soak.flow`, loop of one-shot `bell pub` publishers and one-shot `bell sub` joiners (~2/s),
`/varz` polled every 10 s × 48 (full 12-h run = M6 entry task, §7 gate). Final 8-min run:

| metric | range | trend |
|---|---|---|
| RSS | 49.7 → ~60 MB warmup, then 58.0–61.5 flat | no leak slope after warm chunks |
| `pool_outstanding` | 0 | 0 at every single poll |
| `native_live_blocks` | 292–322 | bounded oscillation, no drift |
| `enqueue_latency p99` | 16–32 µs bucket | stable entire run |
| slow/protocol closes | 0 | 0 |

Delivery accounting: `delivered == publishes − 1` at every poll (the −1 is the message published
after the sample) — conservation under connect/sub churn at 4/s.
**End-of-soak SIGTERM: `server exit after TERM: 0`** (graceful drain under live traffic, full
exit — the unit-level `Drain_DeliversBacklogThenClosesShutdown` ×2 + the mid-stream 36 ms drain
check cover ordering and wire reason).

## 9. M6 hardening gates (dev box, final binaries; commands in `tools/Bellows.Stress`)

| gate | result |
|---|---|
| fuzz soak, both decoders, seed 20261218 | **80,000,000 iterations PASS** (bwp ok 35.7 M / reject 44.3 M; text ok 78.8 M / reject 1.2 M; 0 violations; RSS flat 42 MB) |
| wire abuse (random/RST/truncated through real sockets) | PASS — perr closes only, `LiveBlocks` → baseline, no outstanding accumulation |
| churn 10 k conns × 60 cycles (BCL, `MaxPayload 16 K`) | PASS — `delivered = published × 1250` exact, core conservation TRUE after convergence quiesce, slow=0, native reclaimed |
| hot-path GC alloc (server `/varz gc_allocated_bytes` ÷ delivered, 1.6 M deliveries) | **reactor 0.45 B/delivery** · BCL 22.1 B/delivery (BCL async socket machinery) |
| CLI NativeAOT publish | 2.7 MB linux-x64 baseline-ISA binary, 0 analyzer errors |
| JIT↔AOT interop | AOT-epoll-server↔JIT-client 2.37 M/s exact · JIT-server↔AOT-client 1.41 M/s exact |
| suite × CI | 133/133 (×5 consecutive this milestone) |
| 12-h soak | **in flight** at commit time (self-healing driver); results appended to this section when complete |
