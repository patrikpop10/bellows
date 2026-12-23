# BWP — Bellows Wire Protocol · v0.1 (normative)

> Protocol version byte: **1**. Transport: TCP (and an optional RFC 6455 WebSocket transport binding
> carrying the identical BWP byte stream — §13). All integers little-endian. This document is the
> source of truth; `src/Bellows/Protocol/Wire/Goldens.cs` (byte-exact vectors, §12) is validated
> against it by both the server and client test suites (DESIGN.md B2/§9).
>
> Semantics intentionally mirror NATS where it matters (subjects, `*`/`>` wildcards, queue groups,
> inbox request/reply, at-most-once). The *framing* is BWP's own: per-connection subject **aliases**
> mean the hot path (`PUB`/`DELIVER`) never carries, parses, or hashes subject strings.

---

## 1. Notation

```
u8/u16/u32/u64      fixed-width little-endian unsigned
string              u16 byteLength + UTF-8 bytes (BINARY-SAFE; max 65 535 bytes; no NUL rules)
rest                remaining bytes of the frame body (length known from the frame header)
ref                 a subject/reply reference: mode byte + payload —
                    0 = none, 1 = alias (u32 follows), 2 = inline (string follows)
```

## 2. Framing

Every frame, both directions:

```
u32 frameLen │ u16 kind │ u8 flags │ u8 reserved │ body[frameLen - 4]
```

* `frameLen` counts everything after itself (`kind+flags+reserved+body`); minimum 4.
* The whole frame is `4 + frameLen` bytes. A frame NEVER spans partial writes in a way the reader
  cannot recover: readers buffer until `4 + frameLen` bytes are present.
* `reserved` MUST be zero on the wire, violation = `ProtocolViolation`.
* `flags` in v0: only bit 7 (`OPTIONAL = 0x80`) is defined; all other bits MUST be zero on write.
  Reader rule: **unknown frame `kind`** ⇒ if `OPTIONAL` is set, skip the frame (it has zero effect
  on state) and continue; otherwise close with `UnknownKind`. Unknown `flags` bits follow the same
  rule (OPTIONAL set ⇒ ignore the bit and process, else `ProtocolViolation`).
* Writers MUST reject, before emitting, any frame whose `frameLen` or body length exceeds the
  negotiated limits (§9); readers enforce §9 pre-allocation rules on every length they read.

## 3. Frame catalog

| kind | value | direction | body |
|---|---|---|---|
| `HELLO` | 0x01 | server→client | `u8 protocolVersion, u8 pingMax, u32 caps, u32 maxPayload, u32 pingIntervalMs, u16 authTimeoutMs` + `string serverId` |
| `START` | 0x02 | client→server | `u8 protocolVersion, u8 reserved0, u16 reserved1, u32 caps` + `string clientId, string token, string user, string password` (empty string = not supplied; all four always present) |
| `WELCOME` | 0x03 | server→client | `u32 grantedCaps, u32 aliasMax, u64 connId, u64 serverTimeMs` + `string serverId` |
| `PING` | 0x04 | both | `u64 opaque` |
| `PONG` | 0x05 | both | `u64 opaque` |
| `CLOSE` | 0x06 | both | `u16 reason, u16 reserved` + `string message` |
| `REG` | 0x10 | both | `u32 alias` + `string subject` |
| `SUB` | 0x11 | client→server | `u32 sid, u32 subjAlias, u32 queueAlias, u8 subjMode, u8 queueMode, u8 rsv0, u8 rsv1` + (`string subject` if subjMode=2) + (`string queue` if queueMode=2) |
| `UNSUB` | 0x12 | client→server | `u32 sid, u32 maxMsgs` |
| `PUB` | 0x13 | client→server | **hot path** — `u32 subjAlias, u32 replyAlias, u8 subjMode, u8 replyMode, u16 reserved` (12 bytes) + (`string subject` if subjMode=2) + (`string reply` if replyMode=2) + `rest = payload` |
| `DELIVER` | 0x14 | server→client | `u32 sid, u32 subjAlias, u32 replyAlias, u8 subjMode, u8 replyMode, u16 reserved` (16 bytes) + (`string subject` if subjMode=2) + (`string reply` if replyMode=2) + `rest = payload` |
| `MPUB` | 0x15 | client→server | **reserved** — capability-gated (`CAP_MPUB`); body undefined in v0; a v0 receiver treats the kind as unknown (OPTIONAL rule applies) |
| `RSUB` | 0x16 | route→route | **M9** — `u32 subjAlias, u32 queueAlias, u8 subjMode, u8 queueMode, u16 memberCount` (12 B) + inline strings per mode. Announces ONE local subscription (with its queue group, if any) to a mesh peer. `memberCount` is how many local subscribers this leg represents (saturating at 65535), which is what lets the receiver weight a mesh leg by its real membership instead of starving it. Always written with `OPTIONAL` |
| `RUNSUB` | 0x17 | route→route | **M9** — identical body; retracts that interest (the weight field is ignored on retraction) |

**Caps bits** (`HELLO.caps`, `START.caps`, `WELCOME.grantedCaps`): `CAP_MPUB = 0x1` (reserved, body
undefined in v0) · `CAP_ROUTE = 0x2` (M9 route sessions: `RSUB`/`RUNSUB` + forwarded `PUB` + route
heartbeat). A peer may *request* caps without receiving them — the grant is the receiver's answer in
`WELCOME.grantedCaps`, and for `CAP_ROUTE` a server grants it **only** to a START carrying the route
credential (§12's trust rule, `docs/CLUSTERING.md` D1/D3). A connection that is not granted it is an
ordinary client, whatever it asked for.

`RSUB`/`RUNSUB` are legal **only** on a session whose negotiated caps include `CAP_ROUTE`; either frame
on an ordinary client session closes `PROTOCOL_VIOLATION` (a client must not be able to inject or
delete mesh-wide interest). They carry no `sid`: route interest is a per-`(subject, queue)` **set**,
re-announcing an existing entry must not create a second delivery row, and §5's alias rules apply
unchanged (alias mode ⇒ non-zero alias, inline mode ⇒ alias field zero).

Field groups that are fixed-width are encoded in declaration order (G2 `[NativeStruct]` codecs —
wire layout is field order, never memory layout; padding fields are explicit `u8/u16`).
`ref`-encoded alias fields carry the mode byte's value only when mode=1 (mode 0 ⇒ field MUST be 0,
mode 2 ⇒ field MUST be 0 and the string follows) — receivers verify and fail with `ProtocolViolation`.

## 4. Handshake

```
TCP open ──────────────────────────────────────────────── server
      ◄── HELLO ───  (MUST be the first bytes the server sends)
      ─── START ──►  (MUST arrive within HELLO.authTimeoutMs)
      ◄── WELCOME ──  success — normal traffic from here on
      ─── CLOSE ──►  failure/cleanup (or ◄── CLOSE ──)
```

* A server MUST send `HELLO` immediately on accept, before reading anything.
* Until `WELCOME` is received by the client (sent by server), only `START`/`CLOSE` are legal from the
  client; violations close with `ProtocolViolation`.
* `authTimeoutMs` elapse with no `START` ⇒ server sends `CLOSE(AUTH_TIMEOUT)` and drops.
* Auth mismatch ⇒ `CLOSE(AUTH_FAILED)`; the message string is operator-facing, not machine-parsed.
* `protocolVersion` mismatch: if `START.protocolVersion > HELLO.protocolVersion`, close
  `VERSION_MISMATCH`; equal ⇒ proceed.

## 5. Aliases and refs

* Alias space is **u32, per-direction, per-connection**: a client's `REG` aliases name subjects the
  *client* references (`PUB/SUB`); the server's `REG` aliases name subjects the *server* references
  (`DELIVER`). The two spaces are independent and share no state.
* Bindings are established by `REG(alias, subject)` and are **immutable for the connection
  lifetime**. Re-binding a used alias, or `REG(alias=0)`, or referencing an unbound alias ⇒
  `CLOSE(BAD_ALIAS)` (loud failure: silent no-op delivery hides client bugs).
* A receiver MAY cap the table at `WELCOME.aliasMax`; exceeding it ⇒ `CLOSE(MAX_ALIASES)`.
* **Inline mode (ref=2)** always works without prior `REG` — the one-shot escape hatch for
  per-call inboxes. Cost: subject bytes on that frame. The alias path is the hot path; a conformant
  client that publishes repeatedly to a subject MUST `REG` it.
* `DELIVER` echoes the reply `ref` exactly as it arrived on the `PUB` (alias stays alias with the
  same number — it refers to the *publisher's* alias space; an inline reply stays inline).

## 6. Subscriptions

* `SUB` binds `sid` (u32, chosen by the client, unique per connection while active) to a subject
  (alias or inline) + optional queue group. Duplicate active `sid` ⇒ `CLOSE(DUPLICATE_SID)`.
* `UNSUB(sid, maxMsgs)` with `maxMsgs = 0` removes immediately; `> 0` removes after that many
  further deliveries (tail-flush, NATS semantics).
* `DELIVER` to an `sid` that is no longer subscribed: **dropped silently** (race is legal; clients
  handle it with local handler teardown).
* Server-side delivery, ordering, wildcards (`*`, `>`), queue groups: routing semantics (DESIGN.md
  §3) are independent of the wire — this spec pins encoding only.

## 7. Heartbeat

* Either side MAY send `PING(opaque)` at any time after `WELCOME`; receiver MUST answer `PONG` with
  the same `opaque`, unchanged.
* The server pings every `HELLO.pingIntervalMs` and closes with `HEARTBEAT_MISSED` after
  `pingMax` unanswered pings. A client that wants to detect a dead server measures PONG latency
  against the same advertised parameters.

## 8. Close semantics

`CLOSE` is the only termination frame; both sides SHOULD send it, and both MUST stop reading after
sending (TCP FIN follows; a reader may see data already in flight before `CLOSE` — process it).
Reasons (u16):

| value | name | meaning |
|---|---|---|
| 0 | `NORMAL` | voluntary, clean |
| 1 | `SHUTDOWN` | server draining/stopping |
| 2 | `AUTH_FAILED` | bad credentials |
| 3 | `AUTH_TIMEOUT` | no `START` in time |
| 4 | `PROTOCOL_VIOLATION` | any framing/semantics error (bad mode, unknown flags, dup REG…) |
| 5 | `BAD_FRAME` | impossible `frameLen` (< 4 or > limit) |
| 6 | `UNKNOWN_KIND` | non-OPTIONAL kind the receiver cannot parse |
| 7 | `PAYLOAD_TOO_BIG` | frame body exceeds negotiated `maxPayload` |
| 8 | `SLOW_CONSUMER` | client's delivery buffer saturated (DESIGN.md B10) |
| 9 | `MAX_SUBSCRIPTIONS` | per-connection subscription cap reached |
| 10 | `HEARTBEAT_MISSED` | ping interval exceeded |
| 11 | `MAX_ALIASES` | `REG` count exceeded `aliasMax` |
| 12 | `BAD_ALIAS` | alias collision / alias-0 / unknown alias reference |
| 13 | `DUPLICATE_SID` | `SUB` on active `sid` |
| 14 | `VERSION_MISMATCH` | client speaks a newer protocol than the server |

## 9. Limits & safety

* **Never allocate from a wire length before bounding it.** Readers cap `frameLen` at
  `maxPayload + 128` (header+refs slack) and control-frame bodies at 4 KiB; larger ⇒ `PAYLOAD_TOO_BIG`/
  `BAD_FRAME`. (Anvil M12 rule: trust nothing from the socket.)
* `maxPayload` (bytes of payload in `PUB`/`DELIVER`) is advertised in `HELLO` (server default
  1 048 576, must fit u32). Client frames exceeding it are rejected before buffering.
* Strings > 65 535 bytes cannot be encoded (u16 prefix) — subjects are bounded by the same limit.
* A conformant reader MUST survive hostile byte streams: truncation ⇒ wait (stream framing),
  any violation ⇒ one `CLOSE`, then drop; never unbounded buffering.

## 10. Versioning

* v0.x = this spec (`protocolVersion = 1`). New optional features = new `OPTIONAL`-flagged kinds or
  caps bits; readers that don't know them skip them (the OPTIONAL rule makes forward traffic possible).
  Any change to §2/§3 fixed layouts or §4/§5/§8 semantics is a new major: version byte bumps and
  old kinds become illegal.
* `reserved` fields/bits are zero on write, ignored (with the §2 rules) on read.

## 11. Mapping from NATS (for migrators)

| NATS | BWP |
|---|---|
| `INFO` | `HELLO` (+ `WELCOME` ack) |
| `CONNECT` | `START` |
| `PING/PONG` | `PING/PONG` (binary opaque) |
| `SUB subj queue sid` | `SUB` (alias or inline; sid u32) |
| `PUB subj reply n` | `REG` + `PUB` (alias path), or inline mode |
| `MSG subj sid reply n` | `DELIVER` |
| `-ERR '…'` + close | `CLOSE(reason, msg)` |
| `\r\n` line framing | `u32 frameLen` records |
| subject strings every message | u32 aliases (strings once per connection) |

## 12. Golden vectors

The byte-exact frames below are asserted by `Goldens.cs` (encode ⇒ bytes, decode ⇒ fields) in
`Bellows.Tests`, `Bellows.Client` usage, and `Bellows.AotSmoke` (DESIGN.md §9: one corpus, three
consumers). Vectors auto-generated from the reference implementation — regenerate with
`dotnet run --project tools/Bellows.GenGoldens`.

Reference encoder vectors (regenerate: `dotnet run --project tools/Bellows.GenGoldens`):

| name | bytes | hex |
|---|---|---|
| `hello` | 43 | 27000000010000000103000000000000100088130000e803110062656c6c6f77732d676f6c64656e2d3031 |
| `start` | 43 | 270000000200000001000000000000000d00676f6c64656e2d636c69656e74060073336372337400000000 |
| `welcome` | 51 | 2f000000030000000000000000000100bebafecaefbeadde00060ff693010000110062656c6c6f77732d676f6c64656e2d3031 |
| `ping` | 16 | 0c00000004000000efcdab8967452301 |
| `pong` | 16 | 0c00000005000000fecaefbecefaedfe |
| `close` | 45 | 2900000006000000080000001f00736c6f7720636f6e73756d65723a20353132206d7367732070656e64696e67 |
| `reg` | 28 | 1800000010000000650000000e006f72646572732e63726561746564 |
| `reg_queue` | 21 | 1100000010000000660000000700776f726b657273 |
| `sub` | 24 | 140000001100000001000000650000006600000001010000 |
| `sub_inline` | 29 | 1900000011000000020000000000000000000000020000000300612e62 |
| `unsub` | 16 | 0c000000120000000200000003000000 |
| `rsub` | 20 | 1000000016008000650000006600000001010100 |
| `rsub_weighted` | 20 | 1000000016008000650000006600000001010700 |
| `rsub_inline` | 25 | 15000000160080000000000000000000020001000300612e62 |
| `runsub` | 20 | 1000000017008000650000000000000001000100 |
| `pub` | 52 | 30000000130000006500000000000000010200000d007265706c792e696e626f782e7868656c6c6f20676f6c64656e2077697265 |
| `pub_empty` | 20 | 1000000013000000650000000000000001000000 |
| `deliver` | 44 | 2800000014000000010000006500000000000000010200000d007265706c792e696e626f782e78776f726c64 |
| `optional_unknown` | 8 | 04000000ffff8000 |


## 13. WebSocket transport binding (post-1.0, native `--ws-port`)

BWP frames are identical in kind, layout, aliasing, limits (§9) and liveness (§7); only the underlying
byte carrier changes. Native WebSocket support lives on its **own listener port** (`--ws-port` /
`BELLOWS_WS_PORT` or `ServerConfig.WsPort`, default `-1` = off), never on the TCP BWP port, so the
"HELLO is the first bytes on the connection" rule (§4) is never overloaded with HTTP detection.

* **HTTP/1.1 Upgrade (RFC 6455 §4)**: client sends `GET` on `WsPath` (default `/bwp`, query string
  ignored). Server responds `101 Switching Protocols` with `Upgrade: websocket`, `Connection: Upgrade`,
  and `Sec-WebSocket-Accept` (`base64(SHA1(key + 258EAFA5-E914-47DA-95CA-C5AB0DC85B11))`).
* **Subprotocol**: optional. If client offers `bwp` in `Sec-WebSocket-Protocol`, server selects `bwp`;
  if client offers none (or none matching `bwp`), server accepts without a subprotocol. BWP semantics
  are identical either way.
* **Message framing**: BWP is a **byte stream** over WebSocket, not one-BWP-frame-per-WS-message.
  Binary WS messages (opcode `0x2`) carry opaque stream bytes: a receiver MUST treat them like TCP
  chunks (feed into the BWP reassembler). A sender MAY put one BWP frame per WS Binary message;
  `bell` never splits a single `Conn` write across two WS messages (each `IConnTransport.SendAsync`
  becomes one complete Binary message), but receivers must still tolerate arbitrary stream chunking.
* **Non-binary messages**: Text WS messages (opcode `0x1`) are refused with WebSocket Close code
  **1003** (Unsupported Data) and stream EOF — never fed to the BWP parser.
* **Handshake after 101**: immediately after the HTTP `101` response bytes, server sends **`HELLO`**
  as its first BWP bytes inside a Binary WS message. Client sends **`START`** (with `token` in
  `START.token` if broker uses `--token` — browsers cannot set custom HTTP headers on WebSocket, so
  `START` token auth is the mechanism that works in browsers unchanged) within `HELLO.authTimeoutMs`.
* **Liveness**: BWP `PING`/`PONG` frames travel inside WebSocket Binary messages, end-to-end between
  client and `bell` (WebSocket-protocol Ping/Pong keepalive on the server transport is disabled).
  Note: like TCP client sessions, `bell` answers client `PING` and does not run a periodic client-side
  PING timer — clients wanting dead-broker detection run their own PING timer (§7).
* **Close**: BWP `CLOSE(reason, msg)` is sent as a Binary WS message first (including `SLOW_CONSUMER`,
  `SHUTDOWN`, `AUTH_FAILED` and protocol error closes); then `bell` completes half-close by sending a
  WebSocket Close frame (`1000` normal) followed by TCP FIN (`Shutdown(Send)`), preserving TCP FIN
  ordering so in-flight BWP frames are readable before EOF. Peers may close either direction.
* **Security / TLS**: Origin allowlist via `--ws-origins` / `WsAllowedOrigins` (empty = allow all Origins,
  same posture as the NATS bridge; `START` token auth still applies). Per-message compression
  (`permessage-deflate`) is never negotiated. `bell` itself has no native TLS yet (§12 / DESIGN §12):
  use `wss://` behind a TLS-terminating reverse proxy (Caddy/nginx) forwarding WebSocket Upgrade headers
  to `ws://127.0.0.1:<ws-port>` (OPS.md).
* **Engine & mesh**: the WS lane uses the BCL transport lane on both `bcl` and `epoll` servers and
  registers ordinary local `Router` interest, so WS subscriptions queue-group and forward across an
  M9 mesh identically to TCP and NATS-bridge subscriptions. In `/varz`, `ws_port` is the bound WS
  listener port (`0` when off) and `ws_clients` counts attached WS sessions (kept separate from
  `active_connections` so existing metric semantics do not change).
