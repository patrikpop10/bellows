# Bellows Streams — durable log, consumers, and replay on top of Bellows

Status: **PLAN — Phase 2 design frozen 2026-12-23.** Sibling doc for the v1 broker
([DESIGN.md](DESIGN.md)); answers DESIGN.md §13 risk 7 ("persistence needs its own design doc").
M2.0–M2.6 are landed (design doc + `Bellows.Client` fixes; segmented `MemoryMap` storage engine;
source-gen config, wildcard non-overlap validation, non-blocking native ingest + writer thread,
group commit, gap markers and PING health probes; six-subject API, pull consumers, confirmed
`$STREAM.PUB`, the C# `StreamsClient` SDK; push consumers with FIFO flow-control/redelivery and
the `bellows-ts/streams` subpath; full `bstreams` CLI, AOT smoke matrix, `streams-check.sh` e2e,
CI gates and `release-streams.yml`; `bellows-draw` Streams replay + `eid` dedupe + zero-peer
killer e2e — 124 C# storage/API/SDK/push tests, 25/25 AOT smoke checks, 20/20 streams-check
checks, 63 TS unit tests, live TCP/WS `bell`+`bstreams` tests, and bellows-draw 42 unit tests,
10/10 legacy e2e, 8/8 Playwright UI tests, 2/2 Streams killer live tests).

## 1. Problem and boundary

`bell` is a stateless, at-most-once router: once a PUB is delivered it is gone. Several uses of
Bellows (a drawing board whose strokes must survive every tab closing, an order stream a consumer
may restart over, an audit trail) need **durable, replayable, acknowledged** subjects — the
JetStream role NATS fills — without turning the broker into a disk-backed server.

Streams is a **sidecar product** that consumes the broker like any other client:

```
publishers ──BWP──▶ bell serve ──BWP──▶ bstreams (ingest subscription[s])
                                             │  segmented log on local disk
                      consumers ◀──BWP───────┘  ($STREAM.* control subjects, pull + push)
```

- **`bell` does not change.** No `$STREAM` routing in the broker, no storage in the broker, no new
  BWP frame kind. The broker's `>` wildcard already delivers what Streams needs.
- **`Anvil` does not change.** Streams consumes the pinned toolkit (`AnvilSharp.Toolkit` 0.1.3,
  `AnvilSharp.Toolkit.CodeGen` 0.1.2 — already in `Directory.Packages.props`): `MemoryMap`,
  `SimdSpan.Crc32`, `[NativeStruct]` codecs, `MpMcRing`, `NativeBlock`, `BinWriter`/`BinReader`.
- **Disk persistence is honest about its layer.** The broker ingress is still at-most-once (see
  §3); the log survives process crash/`kill -9`; consumer delivery is at-least-once.

## 2. Shape (projects inside the `bellows` repo)

| Project | Purpose |
|---|---|
| `src/Bellows.Streams` | storage & engine library: segments, ingest rings, writer thread, consumer leases/pumps, API handlers, config. Needs `AnvilSharp.Toolkit` and `AnvilSharp.Toolkit.CodeGen` (`OutputItemType="Analyzer" ReferenceOutputAssembly="false"`) like `Bellows.csproj` for `[NativeStruct]` source-gen. |
| `src/Bellows.Streams.Client` | C# SDK over `Bellows.Client` (project reference — `Bellows.Client` is deliberately not on NuGet, which is why the SDK lives in-repo). |
| `tools/Bellows.Streams` | `bstreams` CLI, NativeAOT (`<PublishAot>true</PublishAot>`, `<AssemblyName>bstreams</AssemblyName>` → `bstreams` / `bstreams.exe`). |
| `tests/Bellows.Streams.Tests` | xUnit unit/integration tests (overrides and temp-dir rules in §10). |
| `tests/Bellows.Streams.AotSmoke` | NativeAOT smoke exe (plain Exe like `Bellows.AotSmoke`). |
| `docs/STREAMS.md` | this contract. |

Add the projects to `Bellows.slnx` under the matching `/src/`, `/tools/`, `/tests/` folders (sorted
style matches the existing entries).

Release and packaging stay separate from `bell`: **do not modify** `release.yml`, `install.sh`,
`install.ps1`, or `bell` packaging. `bstreams` ships through a new
`.github/workflows/release-streams.yml` triggered on `bstreams-v*` tags (does not match
`release.yml`'s `v*` filter).

## 3. Semantics contract

| Stage | Guarantee | Failure mode surfaced |
|---|---|---|
| publisher → broker → `bstreams` ingest | **at-most-once** | A disconnect/drop before the log append cannot be recovered from `bell` (it never stored it). Surfaced as per-stream counters (`ingested`, `droppedIngest`, `gapMarkers`) and **gap-marker records** appended by the engine on broker reconnect. |
| log on disk | durable across process crash / `kill -9` | mmap pages already in kernel page cache survive process death; `msync(MS_SYNC)` + `fsync` bounds the power-loss window to the configured sync interval (`syncMs`, default 50 ms). Valid prefix recovered by CRC scan on startup. |
| `bstreams` → consumers | **at-least-once** (pull + push with acks) | Redelivery after lease expiry / NACK / ack wait timeout; same `seq` may be delivered more than once (carries `Redelivered` flag). `ackPolicy: none` push is explicit at-most-once. |

Additional invariants:

- **One stream append per publish per stream.** A stream's `subjects` patterns are validated at
  config load to be pairwise **non-overlapping** (a pure token-level wildcard overlap checker:
  `*` matches one token, `>` matches one-or-more/trailing), so a publish can match at most one
  subscription pattern of a given stream — no heuristic payload dedupe. Overlap **between
  different streams** is allowed and means fan-out copies into each stream's log.
- **Reserved prefixes are never ingested.** On ingest, subjects starting with the configured
  `apiPrefix` (default `$STREAM.`), `_INBOX.`, or `$SYS.` are skipped. The broker's `>` matches
  all of these (the router has no `$` filter), so a stream configured with `subjects: [">"]`
  would otherwise ingest its own API replies and loop forever. Gap markers use the internal
  subject `$STREAM.GAP` and are appended by the engine only — never accepted from the wire.
- **Order.** Per stream, records are sequenced strictly `1..N` and appended in delivery order.
  Subjects/payloads are opaque bytes; JSON control endpoints are the only place JSON appears.
- **Names.** Stream and consumer names match `^[A-Za-z0-9_-]{1,64}$` (rejecting anything that
  could traverse paths).

## 4. Storage engine (M2.1)

### 4.1 Directory layout

```
<dataDir>/
  bstreams.lock                     OS lock held exclusively while serving (exit 3 if held)
  streams/<NAME>/seg-<20-digit>.bst fixed-size preallocated segments
  consumers/<STREAM>/<NAME>.json    durable consumer definition (ack policy, filter, push opts)
  consumers/<STREAM>/<NAME>.cur     durable consumer cursor (ackSeq / ackFloor)
```

- `bstreams.lock` is a `FileStream` opened `FileShare.None` — the same idiom as `bell`'s serve
  lock. A second `serve` on the same data directory exits **3**.
- Ephemeral consumers **never** create `.json`/`.cur` files on disk (they live in memory and
  expire on inactivity).
- Cursor/consumer metadata writes are atomic: write to a temp file then
  `File.Move(tmp, target, overwrite: true)`.

### 4.2 Anvil `MemoryMap` facts the design relies on

Verified against the toolkit (`anvil/src/Anvil/IO/MemoryMap.cs`):

- `MemoryMap` maps **pre-existing, non-empty** files only (`OpenRead(path)` read-only,
  `OpenReadWrite(path)` for append). File size is fixed at map time; no public `ftruncate`.
- `AsSpan()` returns `Span<byte>` even for read-only maps — **never write to an `OpenRead` span**.
- `AsSpan()` casts length to `int`: keep `segmentBytes` far below `int.MaxValue` — default
  **64 MiB**, hard cap **1 GiB**.
- `Flush()` is `msync(MS_SYNC)` / `FlushViewOfFile` **without `fsync`**, and `Dispose()` does not
  flush. Pair `map.Flush()` with `FileStream.Flush(true)` on a `FileStream` kept open with
  `FileShare.ReadWrite | FileShare.Delete` to get the disk barrier.
- Segment creation: `FileStream` with `SetLength(segmentBytes)` + `Flush(true)` before mapping.
- Never truncate on crash. Logical `writeOffset` lives in the segment header/scan; the scanner
  validates `SimdSpan.Crc32` over records to find the last contiguous valid record on startup,
  and the next append overwrites slack bytes after it.

### 4.3 On-disk format (`[NativeStruct]` headers, explicit LE `WriteTo`/`ReadFrom`)

All multi-byte scalars are little-endian (Anvil `BinWriter`/`BinReader` default). `[NativeStruct]`
rules: public fields only, top-level partial struct, primitive scalars only — strings/arrays live
after the fixed struct in the record body.

**SegmentHeader — 64 bytes** at offset 0 of every `seg-<index>.bst`:

| Field | Size | Notes |
|---|---|---|
| `Magic` | 4 | `0x31475342` ("BSG1" little-endian) |
| `Version` | 4 | format version (1) |
| `Size` | 4 | segment capacity (`segmentBytes`) |
| `SegmentIndex` | 8 | monotonic 0-based file index |
| `FirstSeq` | 8 | logical first sequence in this segment |
| `LastSeq` | 8 | logical last committed sequence (updated on commit) |
| `WriteOffset` | 8 | end offset of the last valid contiguous record |
| `CreatedUnixMs` | 8 | creation timestamp |
| `Flags` | 4 | reserved (0) |
| `HeaderCrc32` | 4 | at offset 56: `SimdSpan.Crc32` over the 56 prefix bytes before it |
| reserved | 4 | zero; pads to 64 bytes |

**RecordHeader — 40 bytes**, at `WriteOffset`, immediately before the record body:

| Field | Size | Notes |
|---|---|---|
| `Magic` | 4 | `0x31525342` ("BSR1" little-endian) |
| `Crc32` | 4 | `SimdSpan.Crc32` over bytes `[8 .. RecordLen)` (excludes Magic+Crc itself) |
| `Seq` | 8 | per-stream sequence 1..N |
| `TimestampUnixMs` | 8 | ingest/append wall-clock timestamp |
| `SubjectLen` | 4 | subject bytes length |
| `ReplyToLen` | 4 | reply-to bytes length (0 = none) |
| `PayloadLen` | 4 | payload bytes length |
| `RecordFlags` | 4 | bit 0 `Gap = 1` (engine-generated gap marker; subject `$STREAM.GAP`, empty payload), other bits reserved |

Body layout: `subject bytes | replyTo bytes (if any) | payload bytes`. Total record length
(`40 + SubjectLen + ReplyToLen + PayloadLen`) is padded to **8-byte alignment**; padding bytes are
zero and included in the record length/CRC coverage consistently.

### 4.4 Retention and cached maps

- Retention deletes the oldest **sealed** segments only, never the active segment, and only after
  closing any cached `MemoryMap` for that segment under the stream's read lock before
  `File.Delete` (Windows cannot delete mapped files; Linux would keep the inode alive otherwise).
- A consumer cursor that falls below the new `FirstSeq` is clamped to `FirstSeq` and the number
  of skipped records is reported via the `skipped` field on fetch/ack responses.

### 4.5 Read path

Segments keep a per-stream offset index (`seq → segment, offset`) so `ReadRecordAt(seq)` is O(1)
(needed by push redelivery and pull fetches). Reads validate the record CRC; a bad tail record is
treated as uncommitted.

## 5. Ingest and runtime (M2.2)

### 5.1 Config `streams.json`

`System.Text.Json` **source-generated** `JsonSerializerContext` (no reflection, no
`System.IO.Pipelines`). Parse failure / invalid pattern / overlapping patterns within a stream
are startup errors (exit 2 usage/config). Shape:

```jsonc
{
  "apiPrefix": "$STREAM.",
  "segmentBytes": 67108864,      // 64 MiB default, max 1073741824 (1 GiB)
  "syncMs": 50,                  // group-commit barrel (msync + fsync)
  "streams": [
    {
      "name": "DRAW",
      "subjects": ["draw.*.events"],
      "maxBytes": 536870912,     // optional retention budget
      "maxSegments": 64
    }
  ]
}
```

CLI flags override env (`BSTREAMS_*`) override defaults.

### 5.2 Subscriptions and ingest callback

- One `SubscribeSpan` subscription per configured subject pattern; `sid → streamIndex` is an O(1)
  array lookup. `BellowsClient` replays subscriptions with the **same sids** on reconnect, so the
  mapping survives reconnects unchanged.
- The callback runs on the single broker pump thread: **no `await`, no file I/O, no GC
  allocation**. It copies the live wire view (or for the copied lane, the payload) into
  preallocated native size-class buffers (`NativeBlock` backing arrays + `MpMcRing<nint>` free
  lists) and offers an `IngestItem` into `MpMcRing<IngestItem>` via `TryEnqueue`. If the ring is
  full it **drops and increments `droppedIngest`** — it never blocks the pump into a broker
  `SLOW_CONSUMER` close.
- Reserved prefixes (`apiPrefix`, `_INBOX.`, `$SYS.`) are filtered at ingest before enqueue.

### 5.3 Writer thread and group commit

A dedicated writer thread drains `MpMcRing<IngestItem>`:

1. Assigns per-stream `seq` `1..N` in arrival order.
2. Computes `SimdSpan.Crc32` and copies the record into the active segment's `MemoryMap.AsSpan()`.
3. Group-commits every `syncMs` (default ~50 ms): `map.Flush()` then `FileStream.Flush(true)`.
4. Signals append TCS waiters (long-polls, push pumps) after commit/append.

On broker reconnect (`OnReconnected`), the engine appends synthetic gap-marker records
(`RecordFlags.Gap`, `$STREAM.GAP`) to every stream and increments `gapMarkers` — the honest
"publisher traffic may have been lost while disconnected" marker. Never read gap markers from the
wire.

### 5.4 Broker health and lifetime

Track broker health with periodic `PingAsync` probes plus `OnReconnected` / reconnect callbacks.
**Never `await client.Closed` as process lifetime**: `BellowsClient.Closed` completes on the first
fault even when `AutoReconnect = true` (it reports the failed session, not final process exit).
Start the engine/disk recovery before/alongside the broker connect so the log is usable even while
the broker is briefly unreachable; the API simply is not reachable until the broker connection is
up (the control subjects ride BWP).

## 6. API control surface (M2.3/M2.4)

**Six fixed exact control subjects**, independent of stream/consumer counts (keeps API
subscriptions at **6** regardless of how many streams exist, vs `MaxSubscriptions = 1024`). All
live under the configurable `apiPrefix` (`$STREAM.` default):

| Subject | Encoding | Purpose |
|---|---|---|
| `$STREAM.INFO` | request/reply JSON | streams, consumers, counters, broker health, segment state |
| `$STREAM.CONSUMER.CREATE` | request/reply JSON | create durable (`ephemeral:false`, default) or ephemeral consumer, pull or push |
| `$STREAM.CONSUMER.DELETE` | request/reply JSON | remove consumer (durable removes files; ephemeral always memory-only) |
| `$STREAM.CONSUMER.FETCH` | request/reply binary, or JSON if first byte is `{` | pull batch (long-poll with `expiresMs`), piggyback cumulative `ackSeq`, optional `nack` flag |
| `$STREAM.PUB` | request/reply binary | confirmed publish: reply reports `seq` after append, `sync:true` after msync+fsync; optional `msgId` dedupe in a bounded `FlatMap<ulong,…>` window |
| `$STREAM.ACK` | fire-and-forget binary | single fixed ack subject; also used as `DELIVER.replyTo` for push deliveries |

- Every response is published with `BellowsClient.PublishInline(replyTo, …)` — server replies to
  one-shot inboxes must never burn REG alias slots (§8).
- Request/reply uses `replyTo` from the incoming PUB (`msg.ReplyTo`). No request creates a
  server-side inbox subscription.
- **`--api-token`**: optional token checked constant-time on mutating/admin endpoints (`PUB`,
  `CONSUMER.CREATE/DELETE`; documented as producer/consumer metadata, since the broker itself has
  no per-subject ACLs). Read endpoints can be scoped similarly; document the boundary honestly —
  broker-level auth (`--token`) authenticates connections, not subjects.
- Consumer leases and long-poll state live in memory per process; durable consumers reload from
  `.json`/`.cur` on startup. `expiresMs` long-polls park waiters on the per-stream append signal
  and never block the API pump; completion is guarded with `Interlocked.CompareExchange` so the
  reply publishes exactly once (`PublishInline(replyTo, …)`).

### 6.3 Control wire formats (frozen in M2.3)

- **Binary requests** start with `u16 tokenLen | token UTF-8 bytes`, then `u8 version (=1)` and
  the message fields. JSON requests carry an optional `"token"` string property instead. When the
  server has `--api-token`, mutating/admin endpoints (`PUB`, `CONSUMER.CREATE`, `CONSUMER.DELETE`,
  `FETCH`, `ACK`) check it constant-time (`CryptographicOperations.FixedTimeEquals`); `INFO` is
  read-only and open.
- **Replies** echo `requestId` for muxed-inbox correlation. Every binary reply starts
  `u8 version, u8 ok, u8 flags, u8 reserved, u64 requestId` (requestId at byte offset 4) so the
  SDK can route any binary reply from its 12-byte prefix; JSON replies include `requestId`.
- **`$STREAM.PUB`** request: token prefix, version, flags (bit0 `sync`), reserved u16, requestId
  u64, msgId u64, streamLen/subjectLen/replyToLen/payloadLen (u32), then stream | subject |
  replyTo | payload. Reply: version, ok, flags (bit0 `synced`, bit1 `deduplicated`), reserved,
  requestId u64, seq u64, errorLen u32, error bytes. `msgId=0` disables dedupe; a non-zero id is
  looked up in the stream's bounded `FlatMap<ulong,ulong>` window (evicting FIFO).
- **`$STREAM.CONSUMER.FETCH`** binary request: token prefix, version, flags (bit0 `hasAckSeq`,
  bit1 `nack`), reserved u16, requestId u64, streamLen/consumerLen/maxMessages (u32), ackSeq u64,
  expiresMs u32, stream | consumer. If the request body's first byte is `{` the whole
  request/reply pair is JSON (`stream`, `consumer`, `maxMessages`, optional `ackSeq`, `nack`,
  `expiresMs`; records carry base64 `payload`).
- Binary **FETCH reply** — 64-byte fixed header: version, ok, flags (bit0 `redelivered`, bit1
  `more`), reserved, requestId u64, errorLen u32, recordCount u32, ackSeq u64, leaseFrom u64,
  leaseTo u64, leaseDeadlineUnixMs i64, skipped u64, reserved u32; then error bytes, then records
  each `seq u64, timestampUnixMs i64, subjectLen/replyToLen/payloadLen/flags/deliveryFlags (u32)`
  (deliveryFlags bit0 `redelivered`) + subject | replyTo | payload bytes.
- **`$STREAM.ACK`** binary request: token prefix, version, flags (bit0 `nack`), reserved u16,
  streamLen u32, consumerLen u32, seq u64, stream | consumer. Fire-and-forget (no reply); serves
  pull cursor acks and push delivery replies (`DELIVER.replyTo` = `$STREAM.ACK`).
- **`CONSUMER.CREATE`** JSON: `requestId`, `stream`, `name`, optional `ephemeral`, `filterSubject`,
  `start` (`first`/`all`, `last`/`new`, `seq:N`), `token`; reply `ok/error/requestId`, stream,
  name, ephemeral, filterSubject, start, `ackSeq`, `firstSeq`. `CONSUMER.DELETE` JSON:
  `stream`, `name`; reply `deleted`. Cursors/definitions stay under `consumers/<STREAM>/`.

### 6.1 Pull consumers

- Durable state = `ackSeq` (last cumulative acked seq, 0 initially) + **serial lease**
  `(fromSeq, toSeq, deadline)` — at most **one outstanding batch per consumer**, so no bitmaps.
- `Fetch` explicitly acks previous batch via cumulative `ackSeq` (clamped `≤ stream.lastSeq` so a
  bogus ack cannot skip future records) and starts the next lease `fromSeq = ackSeq+1`, `toSeq =
  min(ackSeq+maxMessages, lastSeq)`, filtering by `filterSubject` (skipped records are never
  needed by the consumer, so the cumulative ack `toSeq` stays exact).
- `filterSubject` is matched with the same token wildcard matcher as stream subjects.
- Lease expiry or `nack` flag → redeliver from `ackSeq+1` with the `Redelivered` flag; per-record
  delivery attempt count increments (`attempts`).
- `start` creates from `first` (default: stream `firstSeq`), `last`/`new` (lastSeq at create), or
  `seq:N`. Ephemeral consumers expire after an inactivity timeout (no fetches/acks/open pushes).

### 6.2 Push consumers

- Push consumers read **only from the log** too — no live-sub handoff race. Per-consumer pump is
  woken by append/ack signals plus a bounded tick.
- Delivery envelope is published binary via
  `PublishInline(deliverSubject, envelopeBytes, replyTo: "$STREAM.ACK")`. Client messages expose
  `replyTo` (already `BellowsMessage.ReplyTo` in C# and `msg.replyTo` in `bellows-ts`), so acks
  go to the single constant `$STREAM.ACK` subject (one cached alias in both clients).
- `filterSubject`-skipped records advance the cursor without delivery.
- Flow control: bounded `maxInFlight` and `maxInFlightBytes`; pause push when full — a slow
  browser/client must never trigger a broker `SLOW_CONSUMER` close. Track `inFlightSet`
  (`HashSet<ulong>` of unacked seqs) + `pumpCursor`; advance `ackFloor` while
  `ackFloor < pumpCursor && !inFlightSet.Contains(ackFloor + 1)` (skipped seqs are skipped
  automatically).
- Redelivery on timer tick: entries with `now - lastDeliveredMs >= ackWaitMs` are re-read by O(1)
  `ReadRecordAt(seq)` and re-published with `Redelivered` and `attempts + 1`; optional
  `maxDeliveries` drops/parks the record with a per-consumer counter.
- `ackPolicy: "none"` → at-most-once push (no in-flight tracking).
- Durable push consumers debounce-persist `ackFloor` to `.cur`; ephemeral push consumers are
  memory-only and expire on inactivity.
- Envelope fields (binary codecs defined in M2.4): stream, consumer, `seq`, timestamp, subject,
  replyTo (optional), payload, flags (`Redelivered`), attempts.

## 7. Client SDKs (M2.3 pull / M2.4 push)

### 6.4 Push consumers + PushEnvelope (M2.4)

- `CONSUMER.CREATE` accepts an optional `push` object: `deliverSubject` (concrete subject, no
  wildcards), `maxInFlight` (default 64), `maxInFlightBytes` (default 1 MiB, counts payload
  bytes), `ackWaitMs` (default 30 s), `maxDeliveries` (0 = unlimited) and `ackPolicy`
  (`explicit` default or `none`). A consumer with `push` becomes a push pump; otherwise it is a
  pull consumer.
- Each push pump reads ONLY from the log (woken by append/ack signals plus a bounded tick),
  keeps `pumpCursor`, an `inFlight` map (seq → attempts/last-delivered/payload bytes) and advances
  `ackFloor` while `ackFloor < pumpCursor && !inFlight.ContainsKey(ackFloor+1)` (filter-skipped
  seqs are skipped automatically). Filtered records advance the cursor without delivery. The
  window pauses when `inFlight.Count` or `inFlightBytes` reaches the configured bounds.
- Deliveries publish the binary **PushEnvelope** to `deliverSubject` via
  `PublishInline(deliverSubject, bytes, replyTo: apiPrefix + "ACK")` — `msg.replyTo` exposes the
  fixed ACK subject to both C# and TS clients. Envelope layout (48-byte fixed header, little-endian):
  `u8 version, u8 flags (bit0 redelivered), u16 reserved, u64 seq, i64 timestampUnixMs,
  u32 attempts, u32 recordFlags, u32 streamLen, u32 consumerLen, u32 subjectLen, u32 replyToLen,
  u32 payloadLen`, then stream | consumer | subject | replyTo | payload UTF-8/raw bytes.
- Acks/NACKs arrive on `$STREAM.ACK` (`stream`, `consumer`, `seq`, `nack`). An ack removes the
  seq from `inFlight` (and advances `ackFloor`); a NACK forces it overdue for immediate
  redelivery. Overdue entries are re-read by O(1) `ReadRecordAt(seq)` and re-published with
  `Redelivered = true`, `attempts + 1`; when `maxDeliveries` is reached the entry is parked
  (dropped from `inFlight`, counted in `parked`). `ackPolicy: none` is at-most-once: no in-flight
  tracking, cursor advances on delivery, no redelivery.
- Durable push consumers debounce-persist `ackFloor` to `.cur` (flushed on delete/API dispose);
  on restart `pumpCursor = ackFloor` and unacked records are delivered again (at-least-once).
  Ephemeral push consumers stay memory-only, are cleaned on inactivity, and never create files.
- C# push helper: `StreamsClient.SubscribePush(deliverSubject, handler)` uses the underlying
  client's normal `Subscribe` (auto-reconnect replays it sid-stably), decodes the envelope,
  invokes `handler`, and on completion publishes ACK (or NACK if the handler throws) to the
  envelope replyTo; `Dispose()` unsubscribes. TS equivalent: `StreamsClient.subscribePush`
  with `Promise.resolve(handler(env)).then(ack, nack)`.

### 7.1 C# `StreamsClient` (`src/Bellows.Streams.Client` — landed M2.3)

- Built over `BellowsClient` with **one muxed persistent inbox**: `client.Subscribe("_INBOX.streams.<hex>")`
  once, with `requestId` correlation inside request/response bodies. Do **not** use
  `BellowsClient.RequestAsync` per call: it `Subscribe`s a fresh `_INBOX.<guid>` each call and
  `EnsureAliasLocked` burns one permanent REG alias per call. Server replies with `PublishInline`;
  client acks through the constant `$STREAM.ACK` subject.
- Surface (implemented): `InfoAsync`, `CreateConsumerAsync` (durable & ephemeral), `DeleteConsumerAsync`,
  `FetchAsync` (binary long-poll Fetch), `PublishAsync` (binary confirmed PUB + sync/msgId),
  `AckAsync`/`NackAsync` (constant `$STREAM.ACK`), and `ConsumeAsync` async iterator
  (`IAsyncEnumerable<FetchRecordWire>`, auto-acks each record after the caller advances past the
  yield and piggybacks the cumulative `ackSeq` on the next long-poll Fetch; never busy-spins).
  `StreamsClientOptions.ApiToken` flows into JSON and binary request token fields.
- Gate (implemented): 150+ request/reply calls over one inbox under `ServerConfig.AliasMax = 100`
  prove zero per-request alias burn; durable reload/cursor persistence and ephemeral no-file/
  expiry hygiene are tested against a real in-process `bell` Server.
- Push helper: subscribe `deliverSubject` with `client.Subscribe` so `AutoReconnect` replays it;
  handler acks/nacks via binary frames to `$STREAM.ACK`.
- Gate: run against a server configured with `AliasMax` very small (e.g. 100) to prove zero
  per-request alias burn without reflection.

### 7.2 `bellows-ts/streams` (in the `bellows-ts` repo — landed M2.4)

- `src/streams.ts` + `"./streams"` export subpath (built to `dist/streams.js`/`.d.ts`); pure TS
  `DataView`/`Uint8Array` codecs matching `ControlWire` byte-for-byte (browser-safe: zero node:*
  imports, zero runtime deps). Exports `StreamsClient` + exported wire codecs for tests/tools.
- `StreamsClient`: `info`/`createConsumer`/`deleteConsumer` (JSON via `client.request`),
  `publish`/`fetch` (binary request/reply), `ack`/`nack` (binary publish to constant `$STREAM.ACK`),
  `subscribePush` (normal underlying `subscribe` so auto-reconnect replays it; parses the
  `PushEnvelope` via DataView and `Promise.resolve(handler(...)).then(ack, nack)`), and `consume`
  async generator (long-poll Fetch + cumulative `ackSeq` piggyback after each advanced yield).
  `apiPrefix`/`apiToken` options flow into requests and ACK frames.
- TS `client.request()` uses an inline inbox (no inbox alias burn), so pull `fetch` uses it
  directly; `publish`'s control subject is one of the fixed subjects (one cached alias), acks to
  constant `$STREAM.ACK` (1 alias).
- Live gate (landed): `tests-live/streams.live.ts` spawns real AOT `bell` + `bstreams serve` and
  exercises TCP (Node entry) and native WebSocket (browser entry, cross-transport push delivery)
  pull/push paths; `tests/streams.test.ts` covers codecs/auto-ack/consume offline.
  `scripts/package-compat-check.mjs` also typechecks `bellows-ts/streams` in NodeNext and
  DOM-only Bundler consumers.

## 8. Dogfood fixes to `Bellows.Client` (M2.0 — landed)

Both are additive and landed with regression tests in
`tests/Bellows.Tests/Runtime/ClientAdditionsTests.cs`; all pre-existing tests remain unmodified.

1. **`PublishInline(string subject, ReadOnlySpan<byte> payload = default, string? replyTo = null)`** —
   `PublishCore` gained an `aliasSubject` flag; `Publish`/`PublishBatched` pass `true` and produce
   byte-identical frames to before; `PublishInline` writes `SubjectRef.OfInline(Encoding.UTF8.GetBytes(subject))`
   with no REG frame. Without it, every reply to a one-shot `_INBOX.<guid>` permanently consumed
   an `AliasMax` slot (default 1M, never evicted).
2. **Reconnect pre-WELCOME window** — while a reconnect attempt is attached but has not finished
   `WELCOME` + `ReplaySubsLocked()`, the client stays non-open (`_state != 0`) so `Publish`/`Subscribe`
   throw `ConnectionClosedException` instead of writing frames pre-START/pre-WELCOME; handshake
   control frames (`START`, `PONG`, replay `REG`/`SUB`) use an internal send gate. `_state` flips
   to `0` **before** `OnReconnected` fires so publishing inside the callback works. (Publishing
   inside `OnReconnected` is how the SDK and `bstreams` announce recovery.)

## 9. `bstreams` CLI and process contract (M2.5 — landed)

```
bstreams --version
bstreams serve    --data <dir> --connect host:port [--config streams.json]
                  [--token T] [--api-token T] [--api-prefix P] [--sync-ms N]
                  [--segment-bytes N] [--lease-ms N] [--ephemeral-ms N]
bstreams info     [--connect host:port] [--token T] [--api-token T] [--api-prefix P] [--pretty]
bstreams pub      SUBJECT [PAYLOAD...] [--subject S] [--payload P] [--payload-file F]
                  [--stream NAME] [--reply-to R] [--msg-id N] [--sync]
bstreams tail     --stream NAME [--consumer N] [--start first|last|seq:N] [--filter PATTERN]
                  [--count N] [--durable] [--long-poll-ms N]
                  [--push-deliver SUBJECT] [--max-in-flight N] [--max-in-flight-bytes N]
                  [--ack-wait-ms N] [--max-deliveries N] [--ack-policy explicit|none] [--delay-ms N]
bstreams consumers [--connect ...] [--token ...] [--api-token ...] [--api-prefix ...]
```

- Precedence: CLI flag > env (`BSTREAMS_<FLAG>` with hyphens as underscores, e.g.
  `BSTREAMS_CONNECT`, `BSTREAMS_DATA`, `BSTREAMS_API_TOKEN`, `BSTREAMS_STREAM`) > default.
- Exit codes: **0** clean drain/success, **1** fatal/API error, **2** usage/config/unreachable
  broker, **3** data-dir lock held.
- Signal handling: `PosixSignalRegistration` for SIGTERM/SIGINT held in `using` locals (a finalized
  registration lets SIGTERM kill with rc=143 instead of graceful 0). The CLI tracks its own PIDs;
  process gates never touch an unrelated serve/broker.
- Goodbye path: cancel API/long-polls, drain ingest ring + writer, flush/fsync segments, flush
  durable push cursors, remove ephemeral consumers, close client, release `bstreams.lock`.
- `serve` starts engine/disk recovery (lock + stream segments scan) before/alongside the broker
  dial and retries until the broker is reachable or signalled.
- `pub --stream NAME` sends confirmed `$STREAM.PUB` and prints `seq` (add `--sync` for msync+fsync);
  without `--stream` it is a raw broker publish for passive-ingest tests.
- `tail` pull mode uses `ConsumeAsync` (auto-ack as the iterator advances, printing
  `seq=… subject=… redelivered=… payload=…`), creates an ephemeral consumer by default and deletes
  it on Ctrl-C/SIGTERM; `--durable` resumes an existing durable consumer (used by redelivery
  tests). `--push-deliver SUBJECT` switches to the push helper subscription (auto-ack after the
  handler settles; `--delay-ms` exercises the bounded flow-control window).
- `consumers` prints `{ "ok": true, "consumers": [...] }` JSON from `$STREAM.INFO`.

## 10. `bellows-draw` integration (M2.6 — landed)

Implementation notes (beyond the design bullets below):
- `streams.json` at the bellows-draw root declares `DRAW` with `subjects: ["draw.*.events"]`.
- `web/src/lib/sync.ts` keeps the locked public surface (`BoardSync` constructor/methods,
  `SyncHandlers`) and auto-detects `$STREAM.INFO` (800 ms) after the PING barrier:
  `?streams=0` / `BD_STREAMS=0` disables; `?api-token=` / `BD_API_TOKEN` flows to
  `StreamsClient`. Write events now carry a unique `eid` alongside stroke `id`.
- Streaming replay: create ephemeral pull consumer `replay-<member>-<rand>` on `DRAW`
  (`filterSubject: draw.<session>.events`, `start: 'first'`), fetch up to 500 records per
  batch with cumulative `ackSeq = leaseTo` until empty, apply strokes/clears in order into the
  fresh `SessionStore` while buffering live `.events` deliveries from the moment subscriptions
  exist, then drain buffered live events through the same bounded `eid` dedupe set; delete the
  ephemeral consumer in `finally` before announcing open (no peer snapshot request when Streams
  is active). Any Streams timeout/API error/missing `DRAW` falls back to the unchanged Phase 1
  peer-snapshot path.
- Verification: `tests/streams-replay.test.ts` (7 unit tests: auto-detect fallback, replay order
  + clear, buffering/eid dedupe, hostile replay, config flags) keeps existing 35 tests untouched;
  `tests-live/streams-draw.live.ts` (real AOT bell + bstreams): zero-peer disk replay + no
  consumer files, concurrent writes during replay converge, `kill -9` bstreams restart recovery;
  `e2e/ui.pw.mjs` adds 2 real-Chromium Streams tests (zero-peer board survival + ephemeral disk
  hygiene, concurrent replay convergence) on top of the original 6 UI tests; CI e2e job builds
  sibling bstreams and runs the Streams live + Playwright suites.

- Example `streams.json` adds a `DRAW` stream with `subjects: ["draw.*.events"]` — matches only
  strokes + clears. This is why Phase 1 keeps cursors on `draw.<s>.cursor`, presence on
  `draw.<s>.presence`, snapshots on `draw.<s>.snapshot`; none of those are recorded.
- Extend the `draw.<s>.events` event envelope with an event id (`eid`, unique per published board
  event alongside the stroke `id`): needed to dedupe live-vs-replay overlap.
- `bellows-ts/streams` browser flow for session `s`:
  1. Create an **ephemeral pull consumer** (`start: 'all'`, `filterSubject: 'draw.<session>.events'`)
     and capture `firstSeq` from the create response.
  2. Buffer live `draw.<session>.events` messages arriving while replaying.
  3. Replay the consumer from `firstSeq` → apply in order to a fresh `SessionStore` board.
  4. Drain buffered live events deduped by `eid` (bounded `Set` of applied ids), then hand the
     board to the live pump.
  5. Delete the ephemeral consumer when leaving the board; server also reaps leaked consumers on
     inactivity. Verify disk hygiene: no `.json`/`.cur` files left behind per join.
- Auto-detect Streams at startup: request `$STREAM.INFO` with a short timeout (~800 ms) or an
  explicit `?streams=0` flag. Reachable → Streams replay; unreachable → existing Phase 1
  peer-snapshot path. Both modes have zero relay process.
- Killer e2e (must be a real gate, not a smoke):
  - Browser A draws strokes → all tabs closed (zero browsers online) → browser B opens a fresh
    URL `?session=abc` later → the board reappears from the `bstreams` disk log with no peers
    present.
  - Concurrent writes during replay converge to an identical state hash.
  - `bstreams` `kill -9` + restart recovery preserves confirmed records.
  - Ephemeral consumer disk hygiene (no leftover consumer files).

## 11. Testing and CI gates (M2.5/M2.6 — landed M2.5)

- `tests/Bellows.Streams.Tests`: xUnit; overrides `<IsAotCompatible>false</IsAotCompatible>` and
  `<EnableTrimAnalyzer>false</EnableTrimAnalyzer>`, plus `AssemblyInfo.cs`
  `[assembly: CollectionBehavior(DisableTestParallelization = true)]` (NativeBlock.LiveBlocks
  global canary); per-test temp dir cleaned in `finally`. 124 tests (storage/config/API/pull/
  push/SDK).
- `tests/Bellows.Streams.AotSmoke` (landed): NativeAOT plain Exe exercising on-disk headers +
  recovery/retention, source-gen config JSON, pattern overlap, binary control/PushEnvelope codecs,
  live in-process broker + runtime/API + C# SDK confirmed PUB/pull fetch/ack and push auto-ack:
  25/25 checks pass under NativeAOT (linux-x64 verified locally; CI matrix Linux x64/arm64 +
  Windows x64).
- `scripts/streams-check.sh` (landed; real NativeAOT `bell` + `bstreams`, isolated bell TMPDIR,
  dynamic ports, readiness by polling `bstreams info`):
  - exit-code checks (unknown verb 2, second serve lock held 3);
  - `>` loop prevention with `$STREAM.`/`_INBOX.`/`$SYS.` chatter and passive raw ingest;
  - `kill -9` bstreams recovery after five `$STREAM.PUB --sync` confirms → replay of all 6 records
    (zero loss) via `bstreams tail`;
  - pull consumer lease-expiry redelivery (durable `tail`, `redelivered=true`);
  - push flow-control with slow handler + `maxInFlight=2` (observed in-flight exactly 2, all 4
    delivered), ephemeral cleanup/no files, SIGTERM tail exit 0;
  - SIGTERM drain of `bstreams serve` and `bell serve` both exit 0.
  Locally: 18/18 checks pass.
- CI `ci.yml`: additive jobs `streams-tests`, `streams-aot-smoke` (linux-x64, linux-arm64,
  win-x64), `streams-e2e` (publishes AOT bell + bstreams, runs `scripts/streams-check.sh`);
  all pre-existing jobs/steps untouched.
- Release: `.github/workflows/release-streams.yml` triggered on `bstreams-v*` tags publishes
  `bstreams-<ver>-<rid>.tar.gz|.zip` + checksums and verifies `--version` plus
  `scripts/install-streams.sh` / `scripts/install-streams.ps1` (same contract as bell's installers
  against the separate `bstreams-v*` release line); first Streams release **`bstreams-v0.3.0`**.
  `release.yml`, `install.sh`, `install.ps1` and `bell` packaging untouched.
- Local suites after M2.0 edits: `dotnet build Bellows.slnx -c Release`, `dotnet test
  tests/Bellows.Tests -c Release`, `dotnet test tests/Bellows.Messaging.Tests -c Release`,
  `dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64` and run the smoke.

## 12. Non-goals / deferred

- No broker changes (`bell` stays stateless); no changes to Anvil; no `Directory.Packages.props`
  bump.
- Single sidecar instance per data directory (enforced by `bstreams.lock`); no multi-node
  replication or cross-node stream redelivery in Phase 2 (broker mesh remains at-most-once).
- No TLS inside `bstreams`; broker/TLS termination is the broker's / operator's layer.
- No subject-level broker ACLs; `--api-token` documents the sidecar-side boundary only.
- No log compaction beyond retention segment deletion; no transactions, no exactly-once delivery
  (dedupe window on `$STREAM.PUB` `msgId` is bounded and opt-in).

## 13. Milestone checklist

| Milestone | Deliverable |
|---|---|
| **M2.0** (done) | `docs/STREAMS.md`; `PublishInline`; reconnect pre-WELCOME state window; regression tests; all pre-existing suites green ×3 + AotSmoke. |
| **M2.1** (done) | Segmented `MemoryMap` storage engine: headers, CRC scan recovery, group commit, retention, `ReadRecordAt` (plus data-dir lock, cursor atomic store, 25 tests). |
| **M2.2** (done) | Config source-gen, wildcard non-overlap validation, reserved-prefix filter, non-blocking native size-class ingest (`NativeBlock` + `MpMcRing<nint>` free lists → `MpMcRing<IngestItem>`, zero managed allocation on the pump callback), writer thread (seq/CRC/mapped copy), group commit every `syncMs`, append/commit signals, reconnect gap markers, periodic `PingAsync` health probes. |
| **M2.3** (done) | Six-subject API (binary + JSON FETCH), pull consumers with durable cursor + serial lease/long-poll/filter/NACK redelivery, confirmed `$STREAM.PUB` (sync barrier + bounded `FlatMap` msgId dedupe), constant-time `--api-token` on mutating endpoints, C# `StreamsClient` muxed inbox SDK; tiny-`AliasMax` no-burn test; durable reload/ephemeral expiry gates. |
| **M2.4** (done) | Push consumers on the same engine (FIFO `pumpCursor`/`inFlight`/`ackFloor`, bounded window, filter skip, O(1) redelivery timer + attempts/maxDeliveries park, ackPolicy none, debounced durable cursor, ephemeral reap); binary PushEnvelope codec; C# `SubscribePush` auto-ack/nack helper; `bellows-ts/streams` subpath exporting `StreamsClient` + DataView codecs; offline TS tests + real bell+bstreams TCP/WS live tests; minimal `bstreams serve` host. |
| **M2.5** (done) | `bstreams` CLI (serve/info/pub/tail/consumers + version, flags > `BSTREAMS_*` env > defaults, SIGTERM/SIGINT via held `PosixSignalRegistration`, exit 0/1/2/3); pull/push tail modes + durable resume + ephemeral cleanup; `Bellows.Streams.AotSmoke` (25/25 checks); `scripts/streams-check.sh` (18/18 checks); additive CI jobs `streams-tests`/`streams-aot-smoke`/`streams-e2e`; `release-streams.yml` on `bstreams-v*`. |
| **M2.6** (done) | `bellows-draw` Streams integration: root `streams.json` DRAW stream; `eid` on board events; `BoardSync` auto-detect (`$STREAM.INFO` 800 ms / `?streams=0` / `BD_STREAMS=0`, api-token support), ephemeral pull replay from `firstSeq` + live buffering + bounded `eid` dedupe + consumer delete + peer-snapshot fallback; zero-peer replay, concurrent-write convergence, `kill -9` restart recovery and ephemeral disk hygiene covered by unit (7), live (2) and Playwright (2 new, 8 total) tests; bellows-draw CI builds bstreams. |

## 14. Change notes

- 2026-12-23 — M2.6 landed (`bellows-draw`: repacked vendor `bellows-ts-0.2.0.tgz` with
  `streams` export, root `streams.json`, `web/src/lib/sync.ts` Streams auto-detect/replay/eid
  buffering/dedupe + fallback, `vitest.config.ts` BD_STREAMS=0 for existing unit tests,
  `tests/streams-replay.test.ts`, `tests-live/streams-harness.mjs` +
  `tests-live/streams-draw.live.ts`, `e2e/ui.pw.mjs` real-Chromium Streams replay/concurrency
  tests, CI e2e job builds sibling bstreams and runs Streams live + 8 Playwright tests, README).
  Verified: bellows-draw 42/42 unit, 10/10 legacy e2e, 2/2 live sync, 2/2 Streams killer live,
  8/8 Playwright UI.
- 2026-12-23 — M2.5 landed (`tools/Bellows.Streams/Program.cs`, `scripts/streams-check.sh`,
  `tests/Bellows.Streams.AotSmoke`, `.github/workflows/ci.yml` additive jobs,
  `.github/workflows/release-streams.yml`, `docs/STREAMS.md`): full `bstreams` CLI with
  flag/env precedence, usage/lock/unreachable/API exit-code mapping, signal-held graceful drain,
  retrying broker dial after disk recovery, confirmed/raw `pub`, pull/push `tail` (auto-ack,
  durable resume, ephemeral cleanup), `info`/`consumers` JSON; NativeAOT AOT smoke project +
  matrix; real-process `streams-check.sh` (loop prevention, kill -9 sync zero-loss replay, pull
  redelivery, push flow-control maxInFlight window, ephemeral hygiene, SIGTERM 0); separate
  `bstreams-v*` release workflow. Verified: AOT smoke 25/25, streams-check 18/18, C# Streams
  tests 124/124, existing suites green.
- 2026-12-23 — M2.4 landed (`Api/StreamsApiServer` push pump + ack handling, `Wire/ControlWire`
  PushEnvelope codec, `ControlJson` push config/info fields, `StreamsClient.SubscribePush`,
  `tests/Bellows.Streams.Tests/PushTests.cs`, `bellows-ts/src/streams.ts` + package export,
  `tests/streams.test.ts`, `tests-live/streams.live.ts` + harness, `tools/Bellows.Streams`
  minimal `serve` host): push consumers read only the log via per-consumer pumps; flow control
  pauses at maxInFlight/maxInFlightBytes; redelivery timer with Redelivered/attempts and
  maxDeliveries parking; ackPolicy none; debounced durable ackFloor persisted in `.cur` with
  reload; ephemeral push consumers memory-only and reaped. C# and TS push helpers auto-ack/nack
  after handler completion; live tests pass over TCP and native WebSocket. 124 C# Streams tests,
  63 TS unit tests, 2 live TS tests green.
- 2026-12-23 — M2.3 landed (`src/Bellows.Streams/Api/StreamsApiServer.cs`,
  `src/Bellows.Streams/Wire/ControlWire.cs` + `ControlJson.cs`, `StreamsRuntime` confirmed-PUB
  queue + `FlatMap<ulong,ulong>` dedupe window, `src/Bellows.Streams.Client/StreamsClient.cs`,
  `tests/Bellows.Streams.Tests/ApiAndSdkTests.cs`): six fixed control subjects, binary/JSON
  FETCH codecs, pull consumer state (durable cursor via atomic `.cur`, serial lease
  from/to/deadline, cumulative ack clamping, filterSubject scanning/auto-skip, lease/NACK
  redelivery, long-poll on append signals with single-completion guard), confirmed PUB with
  msync+fsync sync barrier and bounded msgId dedupe, constant-time API token, info JSON,
  durable `.json` definitions + reload, ephemeral memory-only consumers with inactivity reaper,
  muxed-inbox `StreamsClient` (Info/Create/Delete/Fetch/Publish/Ack/Nack/Consume async iterator).
  119 Streams tests green.
- 2026-12-23 — M2.2 landed (`Config/`, `Runtime/`, `tests/Bellows.Streams.Tests`):
  `SubjectPatterns` (token wildcard matcher + symmetric overlap checker with `>` = ≥1 token);
  `StreamsConfig` loaded through the System.Text.Json source-gen `StreamsJsonContext` (camelCase,
  comments/trailing commas, defaults, name/dup/overlap/limit validation); `IngestFilter` skipping
  `apiPrefix`, `_INBOX.`, `$SYS.` and the engine-only `$STREAM.GAP`; `IngestBufferPool`
  (`NativeBlock` per size class + `MpMcRing<nint>` free lists, preallocated, drops non-blocking);
  `StreamsRuntime` with O(1) sid→stream array (same-sids reconnect replay), pump-thread callback
  copying subject/reply/payload into native slots (zero managed allocations verified by test),
  dedicated writer thread (Append assigns seq/CRC/mapped copy, group commit every `syncMs`,
  `SeqSignal` append/commit waiters), reconnect gap markers (`RecordFlags.Gap`) triggered from
  `OnReconnected`, and periodic `PingAsync` health probes (never awaiting `Closed`).
  `StreamLog.LastCommittedSeq` added for sync/commit waits. 111 storage/runtime tests green.
- 2026-12-23 — M2.1 landed (`src/Bellows.Streams/Storage`, `tests/Bellows.Streams.Tests`):
  `[NativeStruct]` `SegmentHeader` (64 B) / `RecordHeader` (40 B), preallocated fixed-size `.bst`
  segments created via `FileStream.SetLength` + `Flush(true)`, mapped read-write via
  `MemoryMap`, group commit (`MemoryMap.Flush()` = msync + `FileStream.Flush(true)` = fsync),
  startup CRC scan recovering uncommitted mapped records and stopping at torn tails, slack
  overwrite on next append, `bstreams.lock` (FileShare.None), sealed-segment retention with
  cursor clamp `(AckSeq, Skipped)`, and atomic `.cur` writes (16-byte magic/version/ackSeq via
  temp file + `File.Move(overwrite: true)`). 25 tests green.
- 2026-12-23 — initial document (M2.0), collected from the approved Phase 2 brief. Landed in the
  same milestone: additive `BellowsClient.PublishInline` and the reconnect handshake state gate
  (`src/Bellows.Client/BellowsClient.cs`), with regression coverage in
  `tests/Bellows.Tests/Runtime/ClientAdditionsTests.cs`.
