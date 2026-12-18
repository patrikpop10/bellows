# bell-chat — the minimal Bellows app (~90 lines)

One persistent TCP session per user: publish your lines to `chat.<room>`, get everyone's pushed
back on the pump thread, and die cleanly when the broker does (`BellowsClient.Closed`, M8).

## Run it

```bash
# terminal 1 — the broker
bell serve --port 14300

# terminals 2..N — the users
dotnet run --project examples/chat -- --port 14300 --name alice
dotnet run --project examples/chat -- --port 14300 --name bob --room crew
```

In-app commands: `/room <name>` to hop rooms live (unsubscribe + resubscribe), `/quit` to leave.
Your own lines come back to you too — BWP fan-out has no sender filter (NATS semantics), so a
sender matching its own subscription is *delivered*, which is what makes `--embedded` a solo demo.

## Flags

| flag | default | meaning |
|---|---|---|
| `--port N` | 4222 | broker port on 127.0.0.1 |
| `--name X` | `$USER` | display name, prefixed into each message |
| `--room X` | lobby | initial subject `chat.<X>` |
| `--embedded` | off | run a broker in-process (solo demo only) |

## What it demonstrates

- `ConnectAsync` + `Subscribe`/`Publish` — the raw byte API, zero codegen
- pump-thread delivery (no Task hops, no allocation beyond the copy at the client boundary)
- live room switching via `Unsubscribe`/`Subscribe` on the same session
- broker-loss liveness: message on stderr, exit code 1, no hung terminal
- the machine-lock story: `bell serve --f` to restart over a running demo broker

Built under the repo-wide AOT/trim-as-errors gate — same discipline as the product.
