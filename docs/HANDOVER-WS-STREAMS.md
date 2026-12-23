# Handover — Browser-native Bellows & Bellows Streams (multi-repo project)

Written: 2026-12-23 (checkpoint before starting Milestone 1.3 — `bellows-draw` migration).
Audience: whoever continues this work next (same agent in a new session, or another engineer/agent).

This document is the **canonical handover** and lives in the `bellows` repo (`docs/HANDOVER-WS-STREAMS.md`).
A short pointer also exists at `/home/patrikpop/Documents/git/projects/HANDOVER.md`.

---

## 1. Project goal and locked user decisions

The user chose two sequenced builds across their Bellows / Anvil ecosystem, and chose how to integrate them:

1. **Phase 1 — Browser-native Bellows** (first):
   - Native WebSocket listener in `bell` (`--ws-port`, opt-in) — **DONE (M1.1)**.
   - Browser-native `bellows-ts` (`0.2.0`) with WebSocket transport, auto-reconnect + subscription replay,
     client-side dead-server detection — **DONE (M1.2)**.
   - Migrate `bellows-draw` to browser-direct `bellows-ts` over WebSocket to `bell --ws-port` (removing the
     custom JSON WS relay at cutover after parallel verification) — **NEXT (M1.3, not started)**.
2. **Phase 2 — Bellows Streams** (second, after Phase 1 is done):
   - JetStream-lite style durable sidecar (`bstreams`) running **inside the `bellows` repo**, separate NativeAOT
     process connecting to `bell` over `Bellows.Client` — core broker `bell` stays 100% zero-disk.
   - Both **pull and push consumers in v1** (user explicitly chose "Both pull and push in v1"). Build **pull
     consumers first** as the foundation + SDK async iterator, then push consumers on the same engine.
   - Finish with `bellows-draw` replaying late-joiner history from Bellows Streams (`DRAW` stream on
     `draw.*.events`) with automatic peer-snapshot fallback when Streams is not running (M2.6).

**Top priority stated by the user:** *"I want to have strong regression testing and make sure that, what exists
today does not break."*
Therefore throughout all milestones:
- Existing test files run **unmodified** wherever possible; never weaken assertions, never add `.skip`/`it.todo`
  to hide failures, never delete CI gates or ISA cells.
- Verify baselines **measured by running**, never trust README test counts (README had stale 137 / 169 / 58 counts).
- Compare test-name inventories (TRX for C#, Vitest JSON for TS), not just totals — every baseline test name must
  still run and pass, with 0 failures and 0 new skips.
- `anvil` repo is **NOT modified at all**. Bellows consumes Anvil via NuGet `AnvilSharp.Toolkit` (`0.1.3`) and
  `AnvilSharp.Toolkit.CodeGen` (`0.1.2`) — do not bump package versions in `Directory.Packages.props`.

### Git rules for continuation
- The user explicitly requested **this checkpoint commit only** ("write a handover doc and commit everything
  that is yet to be commited"). Commits made at this checkpoint:
  - `bellows` (`main`): `176a4a0` — M1.1 native `--ws-port` (22 files, +3294/-70).
  - `bellows-ts` (`main`): `ab77add` — `bellows-ts` 0.2.0 (31 files, +4771/-712). Includes the user's previously
    **uncommitted** persistent `'error'` listener fix (now in `src/transports/node-tcp.ts`) and its EPIPE test in
    `tests/integration.test.ts` (which was committed byte-for-byte as it existed in their working tree).
- UPDATE (after checkpoint): user asked to push changes and bump Bellows version. We committed `f757b21`
  (`VersionPrefix` `0.1.0` → `0.2.0` and `/varz` version literal `0.2.0`), pushed `bellows` `main` to `f757b21`,
  pushed annotated tag **`v0.2.0`** (GitHub `release` run `51409691824` succeeded — all 3 RIDs built, published,
  `verify-assets` green on linux-x64 / linux-arm64 / win-x64, installers verified; `releases/latest` = `v0.2.0`),
  and pushed `bellows-ts` `main` (`ab77add`). `bellows` `main` CI run `51409686750` completed **success**.
  User then asked to update README & USAGE docs and push; a `bellows-ts` CI fix commit (below) accompanies those.
- **Ask the user before any future commits, amends, pushes, or PRs.** Do not run `git reset` / `git checkout --`.
- Git identity works as `Patrik Pop <ppatrik771@gmail.com>` (verified via `git var GIT_AUTHOR_IDENT`; `git config
  user.name` prints blank but git resolves ident cleanly — do not edit git config).

---

## 2. Repository map and user's live processes (do NOT touch)

All repos live under `/home/patrikpop/Documents/git/projects/`:

| Repo | Path | Branch | Role in this project |
|---|---|---|---|
| Bellows broker | `/home/patrikpop/Documents/git/projects/bellows` | `main` | `bell` broker, `Bellows.Client`, M1.1 (done), M2 Bellows Streams sidecar (pending) |
| TS client | `/home/patrikpop/Documents/git/projects/bellows-ts` | `main` | `bellows-ts` 0.2.0 (done); M2.4 adds `bellows-ts/streams` subpath later |
| Draw sample | `/home/patrikpop/Documents/git/projects/bellows-draw` | `main` | M1.3 browser-direct migration (next), M2.6 Streams replay (last) |
| Anvil toolkit | `/home/patrikpop/Documents/git/projects/anvil` | `master` | **Do not modify.** Consumed via NuGet only. |

**User processes running on this machine at handover (NEVER kill, never steal their ports/locks):**
- `PID 42187`: `bell serve --f` — holds the default machine lock (`/tmp/bellows.serve.lock`) and listens on
  TCP `4222`. Never run `bell serve --f` / `--force` (it SIGTERMs the lock holder!). Never `pkill` / `killall`.
- User's `bellows-draw` dev session was running (PIDs around 56630–56657): `concurrently -k -n relay,web "tsx
  server/relay.ts" "vite"` — legacy relay on `:8080` and Vite on `:5173` (proxying `/ws` to `:8080`).
  - Note for M1.3: editing `web/src/*` or `vite.config.ts` will trigger Vite HMR in any open browser tab of the
    user (normal for dev edits, just don't kill their process; mention it in your final message). Editing
    `server/relay.ts` will not restart their running plain `tsx` process (no `watch` flag).

**Process safety rules for all tests/scripts you run:**
- Spawned `bell` processes MUST get an **isolated `TMPDIR`** (on Unix `bell` lock dir = `Path.GetTempPath()`
  which honors `TMPDIR`; also set `TEMP`/`TMP` on Windows) and explicit ports (`--port 0` ephemeral in tests, or
  script-allocated non-default ports like `14xxx`/`18xxx`). Read actual bound ports from a **complete newline-terminated**
  startup banner line (`bell serve: <id> on :<P> (BWP v0) ops :<O> ws :<W>`) — never regex partial stdout chunks
  (can match `ws :4` before remaining port digits arrive!).
- Kill **only** exact child PIDs you spawned yourself after verifying command line (`/proc/<pid>/cmdline`),
  with `SIGKILL` fallback after bounded graceful drain and `finally`/`afterAll`/`process.on('exit')` cleanup.
- `tests-live/bell-harness.mjs` in `bellows-ts` already implements all of this correctly (process registry +
  exit hook + `cleanupAllSpawned()`) — **reuse it** for M1.3 / Streams external-process tests.
- Do NOT run heavy `dotnet publish` (NativeAOT) concurrently with socket/queue timing test suites on this box:
  we saw a pre-existing load flake `ClusterTests.A_remote_member_leaving_keeps_the_group_serving` (`Expected 80,
  Actual 64` — queue group count timing out under CPU starvation from concurrent AOT publishes). Run heavy suites
  serially. Clean serial re-run passes 181/181.

---

## 3. Measured baselines (Step 0 — completed before edits)

Baseline inventory saved at `/tmp/opencode/baselines/inventory.json` (note: `/tmp` may not survive reboot —
key numbers recorded here so doc is self-contained):

| Suite | Baseline measured | After M1.1 / M1.2 (measured) |
|---|---|---|
| `bellows` `Bellows.Tests` | **181/181** (1 load flake under concurrent AOT build; clean serial run 181/181) | **206/206 ×3** on Linux (all 181 baseline names verified present & passing via TRX diff; +25 new WS tests in new file `tests/Bellows.Tests/Runtime/WebSocketTests.cs`; **0 modified `.cs` test files**) |
| `bellows` `Bellows.Messaging.Tests` | **48/48** | **48/48 ×3** (all 48 baseline names verified present & passing) |
| `Bellows.AotSmoke` (NativeAOT `linux-x64`) | **66/66** | **74/74** (66 old checks untouched + 8 appended WS checks; also ran 74/74 under qemu masked CPUs in portability matrix) |
| `Bellows.Messaging.AotSmoke` (NativeAOT) | **10/10** | **10/10** (untouched, re-verified) |
| `bellows` stress / scripts | `wire` PASS (`liveBlocks base=0 end=0`), `churn` `conserved=True`, `fuzz` PASS, `scripts/mesh-check.sh` `fail=0` (3 processes drain `rc=0`), `scripts/docker-check.sh` `fail=0` (image 91,230,820 B) | All still PASS; plus `fuzz` 2M PASS, new `wschurn` PASS on `bcl` & `epoll` (`poolOut=0`, `liveBlocks` below baseline), **portability matrix 43/43 cells 0 failures** run locally with fresh builds |
| `bellows` NativeAOT `bell` | size **7,875,952 B**, `ldd` = `libm` + `libc` only | size **8,050,864 B** (**+171 KiB, ~2.2%**), `ldd` still `libm`+`libc` only; container ~91 MB |
| `bellows-ts` offline | **26/26** Vitest (`npm test`), **26/26** `bun test` (including user's uncommitted EPIPE test) | **57/57** Vitest & **57/57** `bun test` (26 baseline names all present & passing via Vitest JSON, **0 diff on existing test files**), also **57/57 on Node v20.20.2** |
| `bellows-draw` baseline | **15/15** unit tests (`proto.test.ts` + `store.test.ts` = 15, not 14), `typecheck` & `vite build` pass, legacy `scripts/e2e.mjs` passes | untouched so far (`bellows-draw` still clean at commit `03eb5b2`) |

Legacy `bellows-draw` e2e detail discovered: `scripts/e2e.mjs` prints **8 named `PASS` lines** and then a
**hardcoded string `E2E PASS: 9/9 checks`**. When migrating `bellows-draw` keep all 8 named `PASS` lines and print
computed `<passed>/<total>` (`total >= 9` with real added checks so `N/N` is honest).

Ephemeral `/tmp` artifacts currently present (useful for cross-version tests, regenerate if `/tmp` wiped):
- `/tmp/opencode/baselines/bell-aot/Bellows.Cli` — pre-change NativeAOT `bell` binary (built from `4f3d15f`).
  Regenerate if lost: `git archive 4f3d15f | tar -x -C /tmp/oldsrc && dotnet publish /tmp/oldsrc/tools/Bellows.Cli -c Release -r linux-x64 -o <out>`.
- `/tmp/opencode/baselines/bellows-ts-uncommitted.patch` — user's original uncommitted `bellows-ts` patch.
- `/tmp/opencode/old-bell-0.1.4/bell` — downloaded **released `bell v0.1.4`** binary
  (`https://github.com/patrikpop10/bellows/releases/download/v0.1.4/bell-0.1.4-linux-x64.tar.gz`) — tested and passing against new TS client on TCP!
- `/tmp/opencode/m12-bell-aot/Bellows.Cli` — latest NativeAOT `bell` built with M1.1 (includes burst fix).
  Regenerate with `dotnet publish tools/Bellows.Cli -c Release -r linux-x64 -o <dir>` in `bellows`.

Note on `bellows/portability-artifacts/bin`: `portability-matrix.sh` skips rebuilding any binary that already
exists in `portability-artifacts/bin` (line ~119 cache check) — a stale-artifact trap. Before running
`portability-matrix.sh` locally we moved old `portability-artifacts/bin` to
`/tmp/opencode/portability-bin-prev-backup` (gitignored cache) so fresh binaries were built. Always move/clear
`portability-artifacts/bin` before re-running the matrix after source changes.

---

## 4. What landed in M1.1 (`bellows` commit `176a4a0`)

Native WebSocket listener (`--ws-port` / `BELLOWS_WS_PORT` or `ServerConfig.WsPort`, default **-1 = off**):
- Files added:
  - `src/Bellows/Transport/WebSocketUpgrade.cs` — hand-rolled HTTP/1.1 RFC 6455 Upgrade (no ASP.NET, no
    Kestrel, no `System.IO.Pipelines`): 8 KiB header cap (`431`), `AuthTimeoutMs` linked header-read timeout,
    method/path/Upgrade/Connection/`Sec-WebSocket-Version: 13`/key validation, `Origin` allowlist (`--ws-origins`
    / `BELLOWS_WS_ORIGINS`, 403 on mismatch), optional `bwp` subprotocol (`bwp` offered → echoed, none offered →
    accepted without subprotocol), `PushbackStream` replays over-read bytes, `WebSocket.CreateFromStream`
    (`IsServer = true`, `KeepAliveInterval = TimeSpan.Zero` so BWP `PING`/`PONG` is the only heartbeat).
  - `src/Bellows/Transport/WebSocketTransport.cs` — `IConnTransport` adapter feeding `Conn` byte stream.
- `Server.cs` wiring:
  - `StartWebSockets()` runs before engine branch (BCL lane on **both** `BclAsync` and `EpollReactor`), `Listen(512)`,
    `NoDelay = true`, accept loop never awaits HTTP header read inline (spawns `HandleWsUpgradeAsync` per socket so
    slowloris headers cannot stall accepts).
  - WS `Conn`s are tracked in `_ws` (separate from `_conns` so `active_connections` and `ReactorDump` keep their
    exact historical meanings); `WsEndpoint` bound port and `WsConnections` (`ws_clients` count) exposed publicly.
  - Retire/dispose single-flight via `Interlocked` flags (`Router.RemoveConn` once after `Task.WhenAll(reader, writer)`
    joins, `DisposeNative` only when session completed, `WebSocketTransport.DisposeAsync` idempotent).
  - On `EpollReactor` WS lane starts its own `SweepLoopAsync` (`_wsSweeper` on `_wsCts.Token`) because BCL
    `_sweeper` only starts on the BCL engine branch — ensures retired WS `Conn` delivery rings are swept within 2s.
  - `DrainAsync` closes `_wsListener` and drains live WS `Conn`s on **both** engines and waits on
    `_wsActiveCount` as well as `ActiveConnections` (reduces to exact legacy loop when WS off). `StopAsync` calls
    `StopWebSocketsAsync()` before `_reactor` early-return branch.
- `/varz` (`OpsServer.cs`): `ws_port` and `ws_clients` appended **after `max_pending_bytes`**, preserving every
  prior byte/offset (`soak.sh` field extraction and `OpsTests` pass unmodified).
- CLI: `bell serve` banner appends ` ws :<port>` only when `WsEndpoint > 0` (banner unchanged when WS off).
  `PrintUsage` updated (note: I also fixed the NATS usage example from stale `--nats-port 4223` to `4224`).
- `Dockerfile`: `EXPOSE 4222 4223 4224 4225` + comment (`4225` off unless `--ws-port 4225` passed). `docker-compose.yml`
  untouched. `release.yml` and installer scripts **untouched**.
- Docs updated: `docs/PROTOCOL.md` **§13 WebSocket transport binding** (normative wire rules over WS), `DESIGN.md`
  §26 + burst-leak note, `GUIDE.md` (flags table, `/varz` table, WebSocket subsection in §12, Docker `EXPOSE`,
  §16 absent list now only MQTT not WebSockets), `OPS.md` (flags, `/varz`, nginx `wss://` snippet), `USAGE.md`, `README.md`.
- Additive CI jobs in `.github/workflows/ci.yml`: `ws-check` (Linux JIT + AOT `ws-check.sh`, `wschurn` bcl/epoll,
  `ldd` guard; Windows `ws-check.mjs`) and `docker-ws-image`. **0 changes to the 8 pre-existing jobs.**
- New scripts: `scripts/ws-check.mjs` (zero npm deps, raw masked RFC 6455 client over `node:net`, protocol-native
  `PING`/`PONG` registration barriers, no `/varz` dependency inside `.mjs`), `scripts/ws-check.sh` (host `/varz`
  checks + SIGTERM drain `rc=0`), `scripts/docker-ws-check.sh` (no ops port published — respects OpsServer
  loopback-only posture in containers).
- Stress harness: additive `wschurn` mode in `tools/Bellows.Stress` (`--conns`, `--cycles`, `--engine bcl|epoll`);
  `churn`/`fuzz`/`wire` untouched.

### Real broker-side fixes discovered & tested in M1.1
1. `WebSocketTransport.ShutdownSend` is synchronous `CloseOutputAsync` + `Socket.Shutdown(Send)` (never `Close(0)`
   which is `LingerOption(0)` TCP RST). `ReceiveAsync` translates non-cancellation WS/network errors to
   `SocketException` (or `0` on clean close / local shutdown) so normal browser closes never increment
   `protocol_error_closes`, while real BWP violations still do (`NegativeControl_*` tests prove both directions).
2. `ManagedWebSocket.ReceiveAsync` aborts WS on token cancellation → pre-WELCOME `authCts` path races uncancellable
   read into transport-owned `_scratch` (64 KiB) against `Task.Delay(∞, ct)`; `Conn` receives `OperationCanceledException`
   and still sends `CLOSE(AuthTimeout=3)`. Abandoned read writes only `_scratch` and has its fault observed.
3. **Burst-rollover native buffer leak fixed** in `Conn.cs`, `Route.cs`, `NatsConn.cs` `DrainBurstAsync`: handle
   dequeued at loop top was released only *after* `await SendBatchAsync` on burst rollover — send exception leaked
   `refs=1` buffer outside every ring (`pool_outstanding=1` for 8+s). Now `_pool.Release(ptr)` in per-iteration `finally`.
   Before fix: WS slow-consumer test failed ~60% on repeats (6/8 WS runs failed). After fix: 15/15 slow-consumer and
   8/8 WS suites (~200 executions) green, zero pool-wait timeouts.

---

## 5. What landed in M1.2 (`bellows-ts` commit `ab77add`, version `0.2.0`)

Key architecture & contracts (full details in `bellows-ts/README.md`):
- File map:
  - `src/client-core.ts` — transport-agnostic `BellowsClient` (pure TS, zero `node:*` imports).
  - `src/client.ts` — Node entry module (`import './transports/node-tcp.js'` then re-exports `BellowsClient`, `DEFAULTS`).
    **Why separate from `client-core.ts`:** `tests/integration.test.ts` imports `../src/client.js` directly — routing
    that file through `client.ts` registers TCP transport without any test edit, while `browser.ts` imports
    `client-core.ts` directly so browser graph never sees `node-tcp`.
  - `src/browser.ts` — browser entry (pure graph). `src/index.ts` — Node default entry (`import './transports/node-tcp.js'`).
    `src/node.ts` — explicit `bellows-ts/node` entry.
  - `src/transport.ts` — `Transport` (`open(connectTimeoutMs)` / `write` / `close` / `abort`), `TransportFactory`,
    `TransportHandlers`, `WebSocketLike` (`any` + `| null` handler property types for DOM `strictFunctionTypes` match),
    TCP factory registry (`registerTcpFactory` / `getTcpFactory` / `requireTcpFactory`).
  - `src/transports/websocket.ts` (`WebSocketTransport`) and `src/transports/node-tcp.ts` (`NodeTcpTransport`).
  - `src/bytes.ts` — `allocBytes` / `copyBytes` checking `globalThis.Buffer` via property lookup: Node/Bun get real
    `Buffer` instances at runtime (so unmodified `goldens.test.ts` `d.payload.toString()` returns `'world'` and
    `integration.test.ts` `.readUInt8` works), browsers get plain `Uint8Array`, zero bundler polyfill.
  - `scripts/clean-dts.mjs` — strips bare `import '.../node-tcp.js'` lines from emitted `.d.ts` (`npm run build`
    runs `tsc -p tsconfig.json && node scripts/clean-dts.mjs`) — **do not remove this from build script**: without it
    `dist/index.d.ts` side-effect import pulls `node-tcp.d.ts` (`node:net` types) into `types: []` DOM consumers!
- `package.json` `exports`:
  - `"."`: `{ "browser": { "types": "./dist/browser.d.ts", "default": "./dist/browser.js" }, "types": "./dist/index.d.ts", "default": "./dist/index.js" }`
  - `"./browser"`, `"./node"`, `"./package.json"`.
  - Note TS `moduleResolution: Bundler` skips `"browser"` unless `customConditions` set — falls through to `"types": "./dist/index.d.ts"`.
    Verified by real `tsc` in `package-compat-check.mjs` that `index.d.ts` is also 100% DOM-safe. Runtime Vite resolves `browser.js` (verified in Playwright bundle purity check via absence of `'Node-oriented entry module'` comment).
- Client behavior:
  - Default `autoReconnect: false` → **exact 0.1.x behavior** (`closed` resolves on first drop incl. `CLOSE(8)` with
    `reason`/`reasonName`/`message`; publish after link death throws `ConnectionClosedError` and never queues).
  - `autoReconnect: true`:
    - `closed` resolves **only on terminal close** (user `close()`, non-retryable `CLOSE`, or `reconnectAttempts` exhausted).
    - `client.state` getter: `'connecting' | 'open' | 'reconnecting' | 'closed'`.
    - Durable user subs kept in `subs` map (separate from `handlers`); request inboxes never in `subs`.
    - On reconnect after `WELCOME`: aliases reset (`nextAlias = 1`, `aliases` & `serverAliases` cleared), replay writes
      `REG` + `SUB` with **same `sid`** and inline queue ref **synchronously inside `onWelcome` before resolving `dialWaiter`**,
      then `reconnectLoop` calls `opts.onReconnected` and `onReconnected(fn)` listeners — so user publishes inside
      `onReconnected` are guaranteed after replay `SUB` bytes on the wire.
    - Tail-unsub (`unsubscribe(sid, maxMsgs > 0)`) sets `rec.tailRemaining = maxMsgs`, decrements per delivery in
      `onDeliver` removing at `<= 0`, and skips replay while `tailRemaining !== undefined`.
    - Non-retryable default reasons (`NON_RETRYABLE_REASONS`): 0, 2, 3, 4, 5, 6, 7, 9, 11, 12, 13, 14. Retryable: reason
      `undefined` (transport loss), 1 (`SHUTDOWN`), 8 (`SLOW_CONSUMER`), 10 (`HEARTBEAT_MISSED`). `shouldReconnect` overrides.
      Local protocol `closeWith` / `violation` is always terminal (never reconnects on protocol garbage).
    - Publishes/subscribes/requests during `'reconnecting'` throw `ConnectionClosedError('connection is reconnecting')`
      and are never queued. In-flight `requestWaiters` rejected on drop and never retried. `close()` during backoff
      wakes `sleepInterruptible` immediately.
  - Heartbeat after `WELCOME` (`heartbeat` default `true`, `pingIntervalMs === 0` disables; optional `heartbeatIntervalMs`
    and `heartbeatTimeoutMs` overrides): single `setInterval` (tick `clamp(min(iv,1000), 50..1000)`, Node `.unref()`),
    sends `PING` via direct `transport.write` (no `Deferred` per tick), updates `lastPongAtMs` on any `PONG`, on budget
    exceed writes best-effort `CLOSE(10)` then `handleLinkLoss(info with reason 10, forceRetryable=true, hardAbort=true)`
    which sets `linkDead = true` **before** `transport.abort()` so reentrant close callbacks cannot overwrite reason 10.
  - Request inbox hygiene: sends **`UNSUB(sid, 0)`** (immediate) both on reply receipt and on timeout — fixes server
    `Tail=1` inbox rows lingering forever and exhausting `MaxSubscriptions` (1024) at ~1024 requests. Verified with
    1,500 sequential requests on one connection against real `bell` default settings leaving `subscriptions = 1`.
  - WebSocket same-tick write coalescing: `WebSocketTransport.write` stages copies and flushes on `queueMicrotask` into
    one Binary WS message (immediate flush at 64 KiB; `close()` flushes synchronously before `ws.close`). **Important
    consequence for M1.3 callers:** `client.publish(...)` over WS sends on the microtask queue (not synchronously inside
    `publish`); `close()` flushes it, so `publish(); close();` never loses messages. Ordering between `publish` and
    `onReconnected` callbacks is preserved.

### `bellows-ts` test layout & how to run locally
- Offline (`npm test` Vitest, `bun test` Bun, Node 20/22/24/26 compatible — **no `vi.*` APIs used in new tests**):
  `tests/goldens.test.ts` (untouched), `tests/integration.test.ts` (user's +11 EPIPE test, unchanged), plus new
  `tests/websocket-client.test.ts` (8), `tests/heartbeat.test.ts` (6), `tests/reconnect.test.ts` (11), `tests/wire-regression.test.ts` (6) → **57 total** (**58** after CI-fix regression test).
  Live tests use extension `.live.ts` in `tests-live/` and browser tests use `.pw.mjs` in `e2e/` so neither Vitest's
  `tests/**/*.test.ts` include nor Bun's `*.test.ts`/`*.spec.ts` discovery ever picks them up.
- Live against real `bell` (spawns own `bell` processes, 7 tests incl. 1,500-request test, `SIGSTOP`/`SIGCONT` heartbeat
  test, `SIGTERM` restart on same ports, `bell` CLI cross-language tests, old-binary and old-0.1.0-client interop):
  ```bash
  cd /home/patrikpop/Documents/git/projects/bellows-ts
  npm run build
  BELL_BIN=/tmp/opencode/m12-bell-aot/Bellows.Cli \
  OLD_BELL_BIN=/tmp/opencode/old-bell-0.1.4/bell \
    npx vitest run --config vitest.live.config.ts
  # Or JIT bell from local ../bellows checkout (harness auto-finds DLL):
  npm run test:live
  ```
- Real Chromium Playwright (packs tarball, installs into temp external consumer, builds Vite bundle, checks purity,
  runs 4 browser tests against real `bell --ws-port`):
  ```bash
  # Local browsers already installed inside workspace via PLAYWRIGHT_BROWSERS_PATH=0:
  ls /home/patrikpop/Documents/git/projects/bellows-ts/node_modules/playwright-core/.local-browsers
  BELL_BIN=/tmp/opencode/m12-bell-aot/Bellows.Cli PLAYWRIGHT_BROWSERS_PATH=0 npm run test:browser
  ```
  If `.local-browsers` was pruned by an `npm install` later, reinstall with
  `PLAYWRIGHT_BROWSERS_PATH=0 npx playwright install chromium` (keeps browser download inside `node_modules` —
  do not write to `~/.cache` without asking user). `@playwright/test` devDep version is `^1.66.1` (Chromium build 1260).
- Package compatibility (`npm run test:package` → `scripts/package-compat-check.mjs`): tarball contents & size
  budget (currently ~50 KB tgz, budget 200 KiB), `dependencies` empty, `engines` unchanged, `NodeNext` tsc consumer,
  DOM-only Bundler `types: []` `skipLibCheck: false` tsc consumer (`new WebSocket` factory), Node ESM runtime connect
  from installed tarball.
- CI (`.github/workflows/ci.yml`): existing `build-test` (`['22','24']`) and `bun` jobs untouched (verified 0 removed
  diff lines). Appended jobs `node20`, `package-compat`, `live-ws`, `browser-playwright`.
  - **Remote CI dependency to know:** `live-ws` and `browser-playwright` checkout `patrikpop10/bellows` at `ref: main`
    to get `--ws-port`. They will fail on GitHub Actions **until `bellows` M1.1 commit `176a4a0` is pushed/merged to
    `patrikpop10/bellows` `main`** (or `ref:` changed to the branch/SHA containing it). Locally we verified everything
    via `BELL_BIN` / `BELLOW_REPO_DIR` without needing GitHub. Tell the user this clearly when reporting M1.3.

---

## 6. NEXT TASK — Milestone 1.3: `bellows-draw` browser-direct migration

Nothing in `bellows-draw` has been modified yet (clean at `03eb5b2`). Follow the **parallel-run-before-cutover**
plan so `bellows-draw` always has a green working state and legacy tests stay byte-untouched.

### 6.1 Hard non-breaking contracts for `bellows-draw` (verified from source/tests)

1. **Keep `server/proto.ts` and `server/store.ts` at their exact paths with UNMODIFIED code.**
   - `tests/proto.test.ts` imports `../server/proto.js` and `tests/store.test.ts` imports `../server/store.js` —
     with these two files untouched and at those paths, **both test files pass with ZERO edits** (baseline 15 tests).
   - Both modules are already **pure TS with zero `node:*`/`ws` runtime imports** (`store.ts` has only
     `import type { Stroke } from './proto.js'`). Browser code can import them via relative paths
     `../../server/proto.js` and `../../server/store.js`. `server/tsconfig` (`root tsconfig.json`) already includes
     `"server"`; `web/tsconfig.json` uses `moduleResolution: "Bundler"` (resolves `.js` → `.ts`), `noEmit: true`, no
     `rootDir` restriction — imported files outside `web/src` typecheck fine. Verify with `npm run typecheck` (`tsc -p
     tsconfig.json && vue-tsc -p web/tsconfig.json --noEmit`).
2. **Do NOT change session grammar.** `SESSION_RE = /^[a-z0-9][a-z0-9-]{0,31}$/` in `proto.ts` (`isSession`):
   lowercase letters, digits, hyphens, must start alphanumeric, max 32 chars. `proto.test.ts` asserts `'UPPER'`,
   `'-lead'`, `''`, `'x'.repeat(33)`, `'has.dot'`, `'star*'`, `'gt>'`, `'../etc'` are all `false`. Do NOT use the
   broader regex discussed earlier in planning — keep `isSession` as the single source of truth. `App.vue` already
   maps invalid/missing `?session=` URL param to `'default'` and `history.replaceState`s it (line 11-15) — leave `App.vue`'s
   session handling alone.
3. **Keep `BoardSync`'s exact public interface** (`web/src/lib/sync.ts`):
   - Exports: `type SyncStatus = 'connecting' | 'open' | 'closed'` and `interface SyncHandlers`:
     `onSnapshot(strokes: Stroke[])`, `onStroke(s: Stroke)`, `onClear()`, `onPresence(n: number)`, `onBroker(up: boolean)`,
     `onCursor(c: PeerCursor)`, `onError(msg: string)`, `onStatus(st: SyncStatus)`.
   - Class `BoardSync`: `constructor(session: string, h: SyncHandlers)`; methods `connect(): void`, `close(): void`,
     `sendStroke(d: Stroke): void`, `sendClear(): void`, `sendCursor(d: PeerCursor): void`.
   - `App.vue` uses these callbacks (`onSnapshot` replaces `strokes` and clears `peerCursors`; `onStroke` ignores ids
     in `ownIds` and upserts in place by `id`; `onClear` empties; `onCursor` ignores `c.id === clientId` and sets
     `seen: Date.now()`; `onBroker(up)` sets `brokerUp`; `onStatus` sets `status`; `onError(msg)` shows 4 s toast).
   - **Header status & toast parity:** `App.vue` computes `displayStatus` = `status !== 'open' ? status : brokerUp ? 'open' : 'reconnecting broker'`
     and toast when `lastError || (status === 'open' && !brokerUp)` shows `'broker offline — sharing paused, reconnecting automatically…'`.
     So on transient disconnect emit `onBroker(false)` (and `onStatus('open')` if previously open) → UI displays the
     **exact legacy `'reconnecting broker'` label, dot class, and toast**; on reconnect emit `onBroker(true)` → `'open'`.
     On initial dial before first connect emit `onStatus('connecting')` (`brokerUp` starts false).
4. **UI features to preserve & verify via Playwright** (all in `App.vue`, `DrawCanvas.vue`, `Toolbar.vue` — leave
   components untouched!):
   - `DrawCanvas.vue` emits `@live` at ~30 Hz with cumulative `Stroke.p` (upsert in place so strokes grow without
     jumping) and `@stroke` on pointer-up, and `@cursor` at ~30 Hz (even when not drawing). Two canvases (`base` + `overlay`).
   - Toolbar: 6 color swatches (`aria-label="color #..."`), eraser (`aria-label="eraser"`), width slider (`min=1 max=16`),
     `clear board` button. Eraser draws with `BOARD_BG` (`#ffffff`) and width `max(16, width*4)`.
   - Named pointers: `userName` input (`maxlength=24`, `localStorage 'bd-name'`), rename triggers immediate cursor
     update, pointer colors hashed from per-tab `clientId`, idle >5 s pointers fade (`cursorPruneTimer` in `App.vue`),
     presence count in header `· {{ presence }} online`, session chip button copies invite URL via clipboard → toast
     `'invite link copied'`, `localStorage 'bd-user'`.

### 6.2 Recommended wire/subject design for browser-direct mode

Keep existing validation functions from `server/proto.ts` (`validateRelayEvent`, `validateStroke`, `validateCursor`,
`isSession`) so validation rules and `MAX_POINTS`/`MAX_STROKES` stay identical:

- **Subjects** (all per-session, no `draw.>` wildcard needed from browser — subscribe only the 3 subjects of your session):
  - `draw.<session>.events` — durable board mutations: JSON of `{ t: 'stroke', s: session, d: stroke }` and
    `{ t: 'clear', s: session }`. **Keep cursors off `.events`** so Phase 2's Streams `DRAW` stream with filter
    `draw.*.events` records strokes+clears without 30 Hz cursor noise.
  - `draw.<session>.cursor` — ephemeral `{ t: 'cursor', s: session, d: cursor }` (still validated by `validateRelayEvent`
    on receive — it already validates `t: 'cursor'`). Invalid cursor frames → **drop quietly** (`relay.ts:205` rule —
    never toast at 30 Hz).
  - `draw.<session>.presence` — decentralized presence & presence-carrying membership, e.g. JSON
    `{ t: 'presence', s: session, m: clientId, n: userName, k: 'join'|'bye'|'hb' }` (note `validateRelayEvent` rejects
    `'presence'` type so validate presence messages separately with a small local validator — session must pass
    `isSession`, `m` non-empty string bounded length). Publish on connect, on `userName` change (update name without
    re-count), every ~5 s heartbeat (`hb`), and `bye` on `pagehide` / `close()`. Peer table `Map<memberId, lastSeenMs>`
    expires entries older than ~15 s; count = live unique members **including self** (so 1 tab → 1, 2 tabs → 2 — never 0
    online when yourself are connected). On `close()` publish `bye` best-effort (or broadcast via connection before closing).
  - `draw.<session>.snapshot` — peer snapshot over native BWP **request/reply** (Phase 1 late-joiner fallback before Streams):
    - Subscribing browsers also `subscribe('draw.<session>.snapshot', handler)` (no queue group → all current peers get
      the request; or choose deterministic **oldest peer responder** from peer `joinedAt`/`firstSeenMs` + tiebreak `clientId`
      so only one peer normally answers, with requester falling back to empty board after ~400 ms timeout).
    - Request payload: JSON `{ t: 'snapshot-req', s: session }` (small validator).
    - Responder replies via `client.publish(msg.replyTo, ...)` with `{ t: 'snapshot', s: session, strokes: [...] }`
      built from local `SessionStore` state (which is fed by broker DELIVER legs / board state — `SessionStore.addStroke`,
      `clear`, `join`/`leave` reused so its `MAX_STROKES = 5000` cap & draw-order upsert semantics apply in production!).
    - Requester uses `client.request('draw.<session>.snapshot', bytes, 400)` (catch `RequestTimeoutError` → empty board
      when no peers online). Validate response: `isSession(parsed.s) && parsed.s === this.session` and strokes validated
      (`validateStroke` each item, cap to `MAX_STROKES`).
  - Using `BellowsClient` from `'bellows-ts'` in browser (`import { BellowsClient } from 'bellows-ts'` — Vite resolves
    the `browser` export condition to `browser.js`):
    - `client = await BellowsClient.connect(wsUrl, { token, autoReconnect: true, clientId: 'bellows-draw-' + ... })`
      where `wsUrl` defaults to `/bwp` (same origin, Vite proxies `/bwp` to `ws://127.0.0.1:4225`) overridable via
      `?broker=ws://...` URL query param or `localStorage` token if needed. Keep `token` support so `bell serve --token`
      works from browser (`token` from URL `?token=` or `sessionStorage`/prompt — e2e tests pass `token` via option/URL).
    - `client.subscribe(...)` three subjects, then **`await client.ping()`** — **critical registration barrier**:
      `Conn` processes frames on a connection sequentially, so `PONG` after `SUB` proves server `Router.Subscribe`
      already ran (prevents at-most-once publish-before-sub races and gates initial `snapshot` readiness). Do this
      before emitting `onStatus('open')` + `onBroker(true)` + initial snapshot callback so joiners never publish before
      they can receive peers' snapshots and vice versa.
    - **On `onReconnected`: DO NOT call `subscribe` again.** `bellows-ts` `autoReconnect: true` **already replays
      active subscriptions** with their original sids. Calling `subscribe` again would create duplicate subscriptions
      (new sids) and duplicate stroke deliveries! Instead in `onReconnected` just: set `onBroker(true)`, re-send presence
      `join`/`hb`, re-request peer snapshot (with merge-by-id keeping local strokes so optimistic local strokes are not
      lost), and re-gate if needed (replay `SUB`s were already written before `onReconnected`; broker registration of
      replayed `SUB` on the new session is async — gate re-sync via `client.ping()` barrier which runs **after** replayed
      `SUB` frames on the wire, proving they were processed before PONG!). That `ping()` barrier in `onReconnected` also
      proves replayed subs registered before snapshot queries run — clean and exact.
    - Broker `publish` throws while reconnecting → catch in `sendStroke`/`sendClear`: for strokes/clear either surface
      `onError('broker offline — stroke not sent (reconnecting)')` (legacy relay behavior was error toast `'broker
      unreachable — stroke not sent (reconnecting)'` and did not queue!) — match legacy: **do not silently queue strokes
      while offline**; cursor sends while offline drop silently (legacy `relay.ts:206` did exactly that). For local
      optimistic stroke on `onLocalStroke`, `App.vue` already adds locally to `strokes` immediately; failed broker publish
      surfaces error toast so user knows it wasn't shared (or attempt resync on reconnect via peer snapshot merge).
  - Origin echo & dedupe (`relay.ts` + `App.vue` honesty):
    - Publish to `draw.<session>.events` via broker → broker delivers back to **our own** `DELIVER` subscription
      (true broker round-trip). `BoardSync` invokes `onStroke` for received DELIVERs — `App.vue` already ignores
      stroke ids in `ownIds` for render dedupe, while local store is upserted. `clear` is idempotent.
    - Feed browser's local `SessionStore` on received broker DELIVERs (stroke/clear) just like relay did — then peer
      snapshots served from this store reflect **what actually round-tripped through broker** (preserves the
      repo's core design invariant in README: "What the store holds is what every peer would converge on").
    - Stroke order/draw order: `SessionStore.addStroke` upserts by `id` in place preserving first-seen draw order
      and caps at `MAX_STROKES` dropping oldest — reuse it rather than reimplementing `App.vue`'s separate list logic.

### 6.3 Parallel run then cutover (CI & local)

1. **Vendor `bellows-ts` `0.2.0`** per `bellows-draw/.npmrc` instructions:
   - In `bellows-ts`: `npm run build && npm pack --pack-destination /home/patrikpop/Documents/git/projects/bellows-draw/vendor`
     → creates `vendor/bellows-ts-0.2.0.tgz` (check size ~50 KB).
   - In `bellows-draw/package.json`: `"bellows-ts": "file:vendor/bellows-ts-0.2.0.tgz"`, run `npm install --no-audit --no-fund`
     to update `package-lock.json` (do NOT run `npm install` on git URL; keep `file:vendor/...` tarball flow).
   - Update `.npmrc` comment path example to `bellows-ts-0.2.0.tgz`. Keep old `vendor/bellows-ts-0.1.0.tgz` during
     parallel phase (legacy `relay.ts` + old client interop check uses new `0.2.0` anyway — test both), remove
     `0.1.0` tarball only at cutover cleanup.
2. **Parallel run (before deleting `relay.ts` / touching `App.vue`):**
   - Keep `server/relay.ts` and legacy `BoardSync` untouched initially (or add new `BellowsBoardSync` in
     `web/src/lib/bellows-sync.ts` alongside `sync.ts`, exporting `BoardSync` from `sync.ts` unchanged).
   - Verify legacy relay still works with `bellows-ts` `0.2.0` TCP (backwards-compatible default) — run legacy
     `scripts/e2e.mjs` on isolated ports (`TMPDIR` isolated, `BELLOW_PORT=<free>`, `WS_PORT=<free>`, `E2E_RELAY_URL=ws://127.0.0.1:<free>/ws`) — must still pass.
   - Build new direct-WS sync implementation + unit tests in NEW test files (e.g. `tests/bellows-sync.test.ts` —
     never modify `tests/proto.test.ts` or `tests/store.test.ts`!). Mock `BellowsClient` or run against real local
     `bell --ws-port` for integration tests. Note `vitest.config.ts` has `environment: 'node'` and `include: ['tests/**/*.test.ts']`
     — keep new unit test files in `tests/*.test.ts` node-friendly (if needing `location`/`WebSocket` use fake or mock).
3. **Cutover (only once new direct path passes all parity + Playwright tests locally):**
   - Switch `web/src/lib/sync.ts` `BoardSync` to direct-WS implementation (same exports/class/methods — `App.vue`
     diff zero or tiny). Delete `server/relay.ts` (keep `server/proto.ts` & `server/store.ts`!) and old relay-only
     `scripts`/`devDeps` (`concurrently`, `tsx` if unused, `ws` + `@types/ws` if `scripts/e2e.mjs` uses `bellows-ts`
     instead of `ws` — new `e2e.mjs` can drive `bellows-ts` over `ws://` directly from Node, dropping `ws` runtime dep!).
     Keep `package.json` `"dev": "vite"` and `"e2e": "node scripts/e2e.mjs"` — update `package-lock.json` via `npm install`.
     Update root `tsconfig.json` `include` if needed (`["server", "tests"]` still valid with `proto.ts`/`store.ts` in `server/`).
   - Update `vite.config.ts`: proxy `/bwp` (`{ target: process.env.BELLOW_WS_TARGET ?? 'ws://127.0.0.1:4225', ws: true }`)
     to `bell --ws-port` (keep `host: true`, `port: 5173`, `strictPort: true`; keep `/ws` proxy only if needed during
     transition — remove `/ws` at cutover).
   - Update `scripts/e2e.mjs` to drive 5 real `bellows-ts` clients over `ws://` against a running `bell --ws-port` (and/or
     spawn its own isolated `bell`? Better: keep convention where CI starts `bell`, but also support self-spawn via
     harness or env for local one-command run — document exact usage). Keep **all 8 named legacy `PASS` lines verbatim**
     and `E2E PASS: <passed>/<total> checks` computed (`total >= 9` by adding a real session-isolation / cross-transport
     check as 9th+ check). Map legacy checks 1:1:
     1. `A joined` (initial board/snapshot ready)
     2. `B joined, both see presence 2`
     3. `stroke a1 round-tripped via bell serve to both browsers` (A receives `a1` from broker DELIVER too!)
     4. `stroke b1 delivered cross-client`
     5. `late joiner C received the full board (2 strokes)` (`a1, b1`)
     6. `clear reached all browsers` (B and C)
     7. `fresh joiner D sees a cleared board` (0 strokes)
     8. `hostile session id rejected` — keep this exact text on a real check: (a) invalid session rejected by `isSession`
        and hostile payload `{s:'../evil'}` or `{s:'BAD'}` injected onto session subject is rejected by receiving
        `BoardSync` with `onError` callback and board state unchanged (assert error callback fired). Keep hostile
        session behavior loud & non-destructive.
     Add new real checks after those (isolation `clear` in session A doesn't clear B; `token` auth enforced on WS
     (`wrong token` fails and doesn't loop; right token works); broker SIGTERM restart → clients auto-reconnect,
     re-sync via snapshot/replay, new strokes flow without page reload).
   - Add Playwright UI e2e for `bellows-draw` (`e2e/*.pw.mjs` + `playwright.config.mjs` with `outputDir` inside
     `node_modules/.cache/...` and `testMatch: '**/*.pw.mjs'` — mirrors `bellows-ts` setup so Vitest `tests/**/*.test.ts`
     never collides!). Run against `vite preview` serving production `vite build` + real NativeAOT/JIT `bell serve --ws-port`:
     - Two browser contexts draw real mouse strokes → peer canvas pixels change (`canvas.toDataURL` before/after or
       non-white pixel count > 0) and converge.
     - Presence `2 online` → close tab (`context.close()`) → `1 online` (via `pagehide` bye or TTL budget).
     - Named pointer label visible on peer, rename updates label, >5 s idle fades cursor.
     - Clear board wipes peer canvas; session isolation (`?session=a` clear doesn't affect `?session=b`); invalid
       `?session=../evil` falls back to `default`.
     - Toolbar eraser/width/color work; invite link button shows `'invite link copied'` toast (grant `clipboard-write`
       permission on context).
     - Kill/restart `bell` → header shows `'reconnecting broker'` and `'broker offline — sharing paused, reconnecting
       automatically…'` toast → after restart returns to `'open'` and strokes still sync.
   - **Cross-version note:** `bell` released `v0.1.4` has **no `--ws-port`**. Update `bellows-draw/.github/workflows/ci.yml`:
     - Keep `build-test` job unchanged in steps (`npm install`, `typecheck`, `test`, `build`).
     - During parallel phase keep existing `e2e` job (`v0.1.4` + legacy relay) running untouched AND add new job
       `e2e-direct-ws` that checks out `patrikpop10/bellows` (ref with `--ws-port` — once pushed to `main` use `main`;
       locally/CI branch support) and runs `dotnet publish tools/Bellows.Cli -c Release -r linux-x64` (AOT) or `dotnet build`
       (JIT) then starts `bell serve --port <free> --ws-port <free>` with private `TMPDIR` and runs `scripts/e2e.mjs` + Playwright.
     - At cutover switch default `e2e` to direct-WS against source-built `bell` (or released `bell` once a WS-enabled
       release exists — document pin to update then). Never leave CI pointing at `v0.1.4` `--ws-port` (would fail `unknown flag`).

### 6.4 `bellows-draw` README & env docs to update after cutover
- Architecture diagram becomes `browser (Vue 3 + bellows-ts) ──BWP over WebSocket (ws:// / wss://)──▶ bell serve --ws-port`
  — no Node relay process. Explain subjects (`draw.<session>.events` strokes+clear, `.cursor` ephemeral pointers,
  `.presence` decentralized presence, `.snapshot` peer request/reply fallback), Phase 2 Streams note coming.
- Run instructions: `bell serve --port 4222 --ws-port 4225` + `npm install` + `npm run dev` (Vite on `:5173` proxying
  `/bwp` to `:4225`). Keep `BELLOW_WS_TARGET` env for dev proxy target (default `ws://127.0.0.1:4225`).
- Production: `npm run build` → static `dist/` behind one origin (Caddy/nginx) proxying `/bwp` to `127.0.0.1:4225`
  with `Upgrade`/`Connection` headers and `wss://` TLS termination (update nginx snippet matching `bellows/docs/OPS.md`).
- Note that `--token` works from browser via `START.token` and recommend `--ws-origins` allowlist in production.

---

## 7. Phase 2 brief — Bellows Streams (after Phase 1 complete & verified)

User decisions locked:
- Lives **inside `bellows` repo**:
  - `src/Bellows.Streams/Bellows.Streams.csproj` — storage & engine library.
  - `src/Bellows.Streams.Client/Bellows.Streams.Client.csproj` — C# SDK over `Bellows.Client` (project reference —
    `Bellows.Client` is not on NuGet, which is why sidecar lives in-repo).
  - `tools/Bellows.Streams/Bellows.Streams.csproj` — NativeAOT CLI with `<PublishAot>true</PublishAot>` and
    `<AssemblyName>bstreams</AssemblyName>` (produces `bstreams` / `bstreams.exe` directly).
  - `docs/STREAMS.md` — its own design doc (`DESIGN.md` §13 risk 7 says persistence needs its own design doc).
  - Add projects to `Bellows.slnx` under matching `<Folder>` nodes (`/src/`, `/tools/`, `/tests/`). Note `tools/`
    and `src/` folders in slnx are sorted alphabetically-ish — match style.
- Do not modify `release.yml`, `install.sh`, `install.ps1`, or `bell` packaging. Release `bstreams` via a separate
  `.github/workflows/release-streams.yml` triggered on `bstreams-v*` tags (does not match `release.yml`'s `'v*'` filter).
- Do not modify `Anvil` or bump `Directory.Packages.props` (`AnvilSharp.Toolkit` `0.1.3`, `CodeGen` `0.1.2` already
  centrally pinned). `Bellows.Streams.csproj` needs `AnvilSharp.Toolkit` and `AnvilSharp.Toolkit.CodeGen`
  (`OutputItemType="Analyzer" ReferenceOutputAssembly="false"`) package references like `Bellows.csproj` for
  `[NativeStruct]` source-gen.

### 7.1 Milestone order for Streams
- **M2.0** — Write `docs/STREAMS.md` + small additive `Bellows.Client` dogfood fixes with regression tests (all existing
  tests unmodified & passing ×3):
  1. `PublishInline(string subject, ReadOnlySpan<byte> payload = default, string? replyTo = null)` on `BellowsClient`
     (private `PublishCore` overload with `aliasSubject: bool` — existing `Publish` passes `true` and produces byte-identical
     frames; `PublishInline` uses `SubjectRef.OfInline(Encoding.UTF8.GetBytes(subject))`). Rationale: `Bellows.Client`
     `Publish` calls `EnsureAliasLocked(subject)` even for `replyTo` inbox subjects, permanently burning `REG` aliases
     (`AliasMax` default 1M, never evicted) when server replies to many one-shot inboxes.
  2. Reconnect pre-WELCOME `_state` window in `BellowsClient.cs` (~line 697 sets `_state = 0` before `WELCOME`): keep
     reconnecting state non-open until `WELCOME` + `ReplaySubsLocked()` complete, flip `_state = 0` **before**
     `OnReconnected` fires so publishing inside `OnReconnected` still works. Run all `Bellows.Tests` + `Bellows.Messaging.Tests`
     unmodified (watch `OpsTests` reconnect tests and `BusLiveTests`) + AotSmoke.
- **M2.1** — Segmented `MemoryMap` storage engine:
  - **Anvil `MemoryMap` facts (verified from `/home/patrikpop/Documents/git/projects/anvil/src/Anvil/IO/MemoryMap.cs`):**
    - Only maps pre-existing, non-empty files (`OpenRead(path)` read-only, `OpenReadWrite(path)` for append);
      file size fixed at map time, no `ftruncate` in public Anvil (`Native` internal); `AsSpan()` returns `Span<byte>`
      even on read-only maps (never write to `OpenRead` spans!); `AsSpan` casts length to `int` → **keep `segmentBytes`
      well below `int.MaxValue` (e.g. 64 MiB default, max 1 GiB)**; `Flush()` calls `msync(MS_SYNC)` / `FlushViewOfFile`
      **without `fsync`** and `Dispose()` does not flush — pair `map.Flush()` with `FileStream.Flush(true)` (keep a
      `FileStream` opened with `FileShare.ReadWrite | FileShare.Delete` for `Flush(true)` disk barriers) and create
      files via `FileStream` with `SetLength(segmentBytes)` + `Flush(true)` first.
    - Preallocate fixed-size segment files (never truncate on crash — track logical `writeOffset`, scan records
      validating `SimdSpan.Crc32` on startup to find last valid contiguous record; overwrite slack bytes on next append).
    - `[NativeStruct]` rules (Anvil source-gen): public fields only, top-level partial struct, primitive scalars (no
      strings/arrays/enums/nuint inside fixed struct — strings written separately via `BinWriter`). Explicit `WriteTo`/`ReadFrom`
      or use `BinWriter`/`BinReader` with `ByteOrder` default LE. Verified plan sizes: `SegmentHeader` **64 bytes**
      (magic, version, size, segmentIndex, firstSeq, lastSeq, writeOffset, createdUnixMs, flags, headerCrc32 placed with CRC
      over prefix bytes before CRC field, reserved tail) and `RecordHeader` **40 bytes**
      (`u32 Magic, u32 Crc32, u64 Seq, i64 TimestampUnixMs, u32 SubjectLen, u32 ReplyToLen, u32 PayloadLen, u32 RecordFlags`
      = 40B, padded record length to 8-byte alignment; CRC over bytes from offset 8..RecordLen computed with
      **`SimdSpan.Crc32`** which already exists in Anvil `SimdSpan.Search.cs:191` and `LogShipper` sample uses it!).
    - Directory layout: `<dataDir>/bstreams.lock` (`FileStream` `FileShare.None` OS lock — exit 3 if held, mirrors `bell`
      lock idiom), `streams/<NAME>/seg-<20-digit index>.bst`, `consumers/<STREAM>/<NAME>.json` + `.cur` (cursor written via
      tmp file + `File.Move(overwrite: true)`). Stream/consumer names validated `^[A-Za-z0-9_-]{1,64}$` (prevents path traversal).
      Retention deletes oldest **sealed** segments only (close cached `MemoryMap` under per-stream read lock before
      `File.Delete`), never active segment; cursor clamp to new `firstSeq` reported via `skipped` count.
- **M2.2** — Non-blocking ingest & runtime:
  - Config `streams.json` via `System.Text.Json` source-gen context (`JsonSerializerContext`) — no reflection, no
    `System.IO.Pipelines`.
  - Validate each stream's `subjects` wildcard patterns pairwise **non-overlapping** within the same stream (pure
    token overlap checker — ensures one delivery per publish per stream without heuristic payload dedupe!). Overlap
    *between different streams* allowed. Map subscription `sid` → `streamIndex` in O(1) array — C# `SubscribeSpan`
    replays with **same sids** on reconnect (`BellowsClient.cs:747`) so mapping survives reconnect.
  - **Reserved-prefix filter on ingest:** skip `$STREAM.` (configured `apiPrefix`), `_INBOX.`, `$SYS.` — broker `>`
    matches ALL of these (`Router` has no `$` filter), so without this a stream with `subjects: [">"]` ingests its own
    API replies → infinite feedback loop. Synthetic gap-marker records (`RecordFlags.Gap = 1`, internal subject
    `$STREAM.GAP`) are appended **by engine internally** on broker reconnect (never read from wire).
  - Ingest callback runs on single pump thread: **no `await`, no file I/O, no GC alloc** — copy serialized record into
    preallocated native size-class buffers (`NativeBlock` backing arrays + `MpMcRing<nint>` free lists) into `MpMcRing<IngestItem>`
    (`TryEnqueue`, non-blocking; drop + count `droppedIngest` if full — never block pump into broker `SLOW_CONSUMER` close).
    Dedicated writer thread assigns per-stream `seq` (1..N), computes `SimdSpan.Crc32`, copies into `MemoryMap.AsSpan`,
    group-commits every `syncMs` (default ~50 ms), signals append TCS for long-polls & push pumps. Track broker health
    via periodic `PingAsync` probes + `OnReconnected` — **never** `await client.Closed` as process lifetime (C#
    `BellowsClient.Closed` completes on first fault even when `AutoReconnect = true`!).
  - Explicitly document loss honesty: broker ingress is at-most-once (disconnects/drops before log cannot be recovered
    from `bell` — surfaced via counters + gap-marker records); log durability survives crash/`kill -9` (mmap pages already
    in kernel page cache survive process death; `msync`+`fsync` bounds power-loss window); consumer delivery is at-least-once.
- **M2.3** — API server + Pull consumers + confirmed `$STREAM.PUB` + C# SDK:
  - **6 fixed exact control subjects** (never `$STREAM.<stream>.FETCH` per stream — keeps API subscriptions at **6**
    regardless of stream/consumer count vs `MaxSubscriptions = 1024`):
    `$STREAM.INFO` (JSON), `$STREAM.CONSUMER.CREATE` (JSON), `$STREAM.CONSUMER.DELETE` (JSON),
    `$STREAM.CONSUMER.FETCH` (binary, or JSON if first byte `{`), `$STREAM.PUB` (binary confirmed publish returning
    `seq` after append / `sync` after msync+fsync, optional `msgId` dedupe window in bounded `FlatMap<ulong,…>`),
    `$STREAM.ACK` (single fixed ack subject; used also as `DELIVER.replyTo` for push deliveries!). Optional `--api-token`
    checked constant-time on mutating/admin endpoints (document broker has no per-subject ACLs).
  - Pull consumer model: durable `ackSeq` + serial lease `(fromSeq, toSeq, deadline)` per consumer (single outstanding
    batch per consumer — no bitmaps needed!). Piggybacked cumulative `ackSeq` on next `Fetch` (clamped ≤ stream `lastSeq`
    so bogus acks can't skip future records). `filterSubject` per consumer supported: skipped-by-filter records are
    never needed so cumulative ack `toSeq` remains exact. Lease expiry / `NACK` flag → redeliver from `ackSeq+1` with
    `Redelivered` flag. Long-poll `expiresMs` parks waiters on per-stream append signal (never blocks API pump) with
    `Interlocked.CompareExchange` single-completion guard publishing once via `PublishInline(replyTo, ...)`.
  - **C# `StreamsClient` SDK:** must use **muxed persistent inbox** (one stable `_INBOX.streams.<hex>` `client.Subscribe`
    with `requestId` correlation in request/response body) — NOT `BellowsClient.RequestAsync` per call (C# `RequestAsync`
    `Subscribe`s a fresh `_INBOX.<guid>` via `EnsureAliasLocked` → burns 1 permanent `REG` alias per call!). Server replies
    via `PublishInline` so zero alias burn on server either. Expose `FetchAsync`, `AckAsync`, `NackAsync`,
    `CreateConsumerAsync` (durable & ephemeral — ephemeral consumers never write `.json`/`.cur` files and expire on
    inactivity), `PublishAsync`, and `ConsumeAsync` async iterator (auto-ack after yield advances cleanly; loop uses
    server long-poll so never busy-spins).
  - Test with server `AliasMax` set tiny (e.g. 100) to prove zero per-request alias burn without reflection.
- **M2.4** — Push consumers on same engine + SDKs (C# push helper + `bellows-ts` `bellows-ts/streams` subpath):
  - Push consumers read **only from the log** too (no live-sub handoff race) via per-consumer pump woken by append/ack
    signals + bounded tick. Deliver binary push envelope via `PublishInline(deliverSubject, bytes, replyTo: "$STREAM.ACK")`
    (`DELIVER.replyTo` = ack subject — `msg.replyTo` already exposed in both C# and TS clients!). `filterSubject` skips
    advance cursor. Unacked window bounded by `maxInFlight` & `maxInFlightBytes` — pause push when full (prevents slow
    browsers/clients ever triggering broker `SLOW_CONSUMER` closes!). Track `inFlightSet` (`HashSet<ulong>` of unacked
    seqs) + `pumpCursor`; advance `ackFloor` while `ackFloor < pumpCursor && !inFlightSet.Contains(ackFloor+1)` (skipped
    seqs automatically skipped). Redelivery on a timer tick checks overdue entries (`now - lastDeliveredMs >= ackWaitMs`)
    and re-reads by O(1) offset index from segments (`ReadRecordAt(seq)`) with `Redelivered` flag & `attempts+1` (optional
    `maxDeliveries` drop/park counter). Support `ackPolicy: 'none'` at-most-once push. Durable push consumers persist
    `ackFloor` debounced; ephemeral push consumers cleaned on inactivity. Push SDK helper subscribes `deliverSubject`
    using underlying client's normal `Subscribe` so auto-reconnect replays it; acks via publishing binary ack to `$STREAM.ACK`
    (constant subject → 1 cached alias in TS too).
  - `bellows-ts/streams` (`src/streams.ts` in `bellows-ts` + `"./streams"` export subpath, pure TS `DataView` codecs):
    - TS `client.request()` already uses **inline inbox** (does not burn inbox aliases — verified `bellows-ts` code),
      so TS pull `fetch` can use `client.request` directly or muxed inbox; `ack` `publish` to constant `$STREAM.ACK` (1 alias).
    - Push subscribe parses `PushEnvelope` via `DataView`, auto-acks after handler promise resolves (`Promise.resolve(handler(...)).then(ack, nack)`).
    - Test against live `bell` + `bstreams` over both native WS (browser build) and TCP.
- **M2.5** — `bstreams` CLI & process gates:
  - Verbs: `bstreams serve --data <dir> --connect host:port [--config streams.json] [--token ...] [--api-token ...] ...`,
    `info`, `pub` (`--stream` = confirmed `$STREAM.PUB` with `seq` output; without `--stream` raw broker `publish` for
    testing passive ingest), `tail` (`ConsumeAsync` printing records, auto-ack, ephemeral consumer cleanup on Ctrl-C),
    `consumers`. Flag > env (`BSTREAMS_*`) > default. Hold `PosixSignalRegistration` in `using` locals (repo lesson:
    finalized registration lets SIGTERM kill with rc=143 instead of graceful 0). Exit codes: 0 clean drain, 1 fatal,
    2 usage/config/unreachable, 3 data-dir lock held.
  - Start local engine/disk recovery before/alongside broker connect so engine runs even if broker briefly unreachable.
  - New test projects: `tests/Bellows.Streams.Tests` (xUnit — **must** override `<IsAotCompatible>false</IsAotCompatible>`
    and `<EnableTrimAnalyzer>false</EnableTrimAnalyzer>` because `Directory.Build.props` sets both `true` explicitly plus
    Release `TreatWarningsAsErrors`, and add `AssemblyInfo.cs` `[assembly: CollectionBehavior(DisableTestParallelization = true)]`
    for `NativeBlock.LiveBlocks` global canary; temp dir per test with `finally` cleanup) and `tests/Bellows.Streams.AotSmoke`
    (`<PublishAot>true</PublishAot>`, plain Exe like `Bellows.AotSmoke` — add new CI jobs `streams-tests` in `build-test`
    or separate new job, `streams-aot-smoke` on 3 RIDs, `streams-e2e` running `scripts/streams-check.sh` on `ubuntu-24.04`
    — leave all pre-existing CI jobs & steps untouched).
  - `scripts/streams-check.sh` (real NativeAOT `bell` + `bstreams` processes, isolated `TMPDIR` per `bell`, dynamic ports,
    readiness via polling `bstreams info`, `kill -9` recovery test using `$STREAM.PUB --sync` confirmed publishes for
    deterministic zero-loss assertion, `>` loop-prevention test with `$STREAM.`/`_INBOX.` chatter, consumer redelivery
    test, push flow-control test, SIGTERM drain exit 0).
- **M2.6** — `bellows-draw` Streams integration:
  - Example `streams.json` adds `DRAW` stream with `subjects: ["draw.*.events"]` (matches `draw.<session>.events`
    strokes+clear only — cursors/presence/snapshot on other subjects not matched!). This is why M1.3 puts cursors on
    `.cursor` and events on `.events`!
  - Add Streams client helpers in `bellows-ts/streams` → browser replays `DRAW` for session `s` using an **ephemeral**
    pull consumer (`start: 'all'`, `filterSubject: 'draw.<session>.events'`) from seq `firstSeq` while buffering live
    `draw.<session>.events` messages, applies replay in order to fresh `SessionStore` board, drains buffered live events
    deduped by event id (include `eid` in event envelope or dedupe via id+points hash — simplest: include `eid` unique
    per published board event alongside stroke `id`, and dedupe applied event ids in bounded `Set`), deletes ephemeral
    consumer (server also reaps leaked ephemeral consumers on inactivity timeout — verify disk has no `.json`/`.cur`
    files left per join!). Auto-detect Streams at startup (`$STREAM.INFO` request with short ~800 ms timeout or `?streams=0`
    flag): if reachable → Streams replay; if not → existing peer-snapshot path from Phase 1. Both modes zero relay.
  - Killer E2E test: browser A draws strokes → **all tabs closed (zero browsers online)** → browser B opens fresh URL
    `?session=abc` later → board reappears from `bstreams` disk log (no peers present!). Plus concurrent writes during
    replay converge to identical state hash, `bstreams` `kill -9` + restart recovery, ephemeral consumer disk hygiene.

---

## 8. Verification cheat-sheet & hard-learned pitfalls checklist

**Commands that were green locally (run serially for C# suites):**
```bash
# C# broker repo (/home/patrikpop/Documents/git/projects/bellows)
dotnet build Bellows.slnx -c Release
dotnet test tests/Bellows.Tests -c Release -c Release --results-directory /tmp/<dir> --logger "trx;LogFileName=core.trx"
dotnet test tests/Bellows.Messaging.Tests -c Release
dotnet publish tests/Bellows.AotSmoke -c Release -r linux-x64
./tests/Bellows.AotSmoke/bin/Release/net11.0/linux-x64/publish/Bellows.AotSmoke   # 74/74
bash scripts/ws-check.sh            # JIT bell
BELL_BIN=<aot bell> bash scripts/ws-check.sh
bash scripts/mesh-check.sh          # uses ports 14500.. — safe, they are free; never touches user's 4222

# TS client (/home/patrikpop/Documents/git/projects/bellows-ts)
npm run typecheck && npm run build && npm test && bun test
BELL_BIN=<aot bell> OLD_BELL_BIN=<v0.1.4 bell> npm run test:live
BELL_BIN=<aot bell> PLAYWRIGHT_BROWSERS_PATH=0 npm run test:browser
npm run test:package
```

**TRX parsing gotcha (bit us once):** `UnitTest` elements use attribute **`name`** (NOT `testname`); `UnitTestResult`
elements use `testId` and `outcome`. Map `{id: name}` and look up `result.attrib['testId']` — and namespace is
`http://microsoft.com/schemas/VisualStudio/TeamTest/2010`.

**Other pitfalls we already paid for — do not repeat:**
1. Never run `node` probes against `dist/` without running `npm run build` first (we saw old `UNSUB max 1` from stale dist).
2. Never trust hand-typed hex strings for frames without checking `len(hex)/2 === 4 + u32le(frameLen)` (wasted 15 min
   on a 42-byte paste of a 43-byte HELLO). Prefer building test frames with `ByteWriter`/`BinWriter`.
3. `DELIVER` wire layout: `DeliverFixed` is 16 bytes with **both mode bytes inside fixed header** (`subjMode` at body
   offset 12, `replyMode` at 13, `u16 reserved` at 14); inline strings start at **offset 16 as `u16 length + bytes`
   with NO extra mode byte**, subject then reply, then `rest = payload`. `PUB` fixed prefix is **12 bytes** (`subjMode`
   at 8, `replyMode` at 9, strings from 12). `SUB` fixed is **16 bytes** (`sid` 0, `subjAlias` 4, `queueAlias` 8,
   `subjMode` 12, `queueMode` 13). Use `BinWriter`/`Frames` or `ByteWriter` in C#/TS, never guess offsets.
4. BWP `PUB` subject in `request()`/`publish()` is alias mode after `aliasRef` (`subjMode = 1`) — mock servers parsing
   `PUB` must handle alias mode AND inline subject mode.
5. Server `bell` has NO periodic PING to BWP clients and ignores PONG for liveness (`Conn` answers client PING). Client
   dead-server detection must be client-driven `PING` timer.
6. `bell` `OpsServer` binds `IPAddress.Loopback` — inside Docker containers host `-p` port mapping CANNOT reach `/varz`
   or `/healthz` from host (container healthcheck `bell ping` runs inside container so it works). Design container
   tests using broker `PING`/`PONG` barriers, never host `/varz`.
7. `OpsServer` `/healthz` body is `ok\n` (plain text, NOT JSON) — don't `JSON.parse` it.
8. `ManagedWebSocket` (`WebSocket.CreateFromStream` or `ClientWebSocket`): never cancel its `ReceiveAsync` via
   `CancellationToken` and keep reading on the same socket (aborts WS); never call `ws.ReceiveAsync` concurrently from
   two tasks on the same socket (stream desync). Use one reader per WS in test harnesses (see `WsPeer` in
   `WebSocketTests.cs` and `tests-live` helpers) and never close normal sockets via `Socket.Close(0)` (Linger=0 RST).
9. Do not parse startup banner ports from partial stdout chunks — wait for `\n`.
10. Always clean up test child processes with `afterAll` / `finally` / process-exit kill hooks and assert `ps` has zero
    leftover test servers afterwards (we had one leak from a Vitest hard test timeout — harness now registers children
    in a global map with `process.on('exit')` SIGKILL guard and `cleanupAllSpawned()` in `afterAll`).

---

## 9. Post-push CI fix record (`bellows-ts`)

After pushing `ab77add` to `bellows-ts`, GitHub CI had 2 failing jobs (all other jobs incl. `browser-playwright`
and `package-compat` passed):
1. `node20` job: extra `node -e import('bellows-ts')` step relied on `prepare` having built `dist` during
   `npm install`; npm 12 script gating skipped it. Fixed by running `npm run build` explicitly before import check.
2. `live-ws` job: all 7 live tests passed, but Vitest failed on 2 `Unhandled Rejection` events
   (`ConnectionClosedError: transport error: connect ECONNREFUSED ...`) from background reconnect attempts on
   `c2` in the cross-version test. Root cause: `handleLinkLoss` rejected `this.dialWaiter` (`ready.promise`)
   while `openSession` was still suspended on `await t.open(...)` before attaching its `ready.promise` consumer.
   Fix in `client-core.ts`: attach `ready.promise.catch(() => {})` immediately on Deferred creation (original
   promise still rejects to `await` consumers, prevents spurious `unhandledRejection` in the gap); same guard +
   `pingWaiters` cleanup on `ping()` write throw. Added offline regression test `early transport error before
   open() resolves rejects cleanly with ZERO unhandledRejection events` in `tests/reconnect.test.ts`
   (offline total now **58** — baseline 26 still untouched & passing). Verified locally: 8/8 targeted runs,
   5/5 full live suite runs with `BELL_BIN` AOT + `OLD_BELL_BIN` released v0.1.4 green, zero leaked processes,
   Node 20 explicit build + `import('bellows-ts')` check green, `test:package` green.
