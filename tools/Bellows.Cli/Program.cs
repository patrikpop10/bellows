using System.Diagnostics;
using System.Formats.Tar;
using System.IO.Compression;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bellows.Client;
using Bellows.Runtime;

// `bell` — Bellows operator CLI: serve | sub | pub | req | ping | bench (DESIGN.md §7 M2).
// Own bench tool is a v1 deliverable precisely because BWP is not NATS-compatible (B2): it is
// also the conformance harness — server and client only meet through this protocol.

if (args.Length == 0)
{
    PrintUsage();
    return 2;
}

// release identity (M7): version + commit are stamped at publish time via -p:Version /
// -p:SourceRevisionId; --version must self-report exactly what the release pipeline claims.
if (args[0] is "--version" or "version")
{
    var asm = typeof(Program).Assembly;
    string info = asm.GetCustomAttribute<System.Reflection.AssemblyInformationalVersionAttribute>()?.InformationalVersion
                  ?? asm.GetName().Version?.ToString(3) ?? "dev";
    // The aot|jit label describes the HOST, not the build. PublishAot turns
    // RuntimeFeature.IsDynamicCodeSupported into a compile-time constant (false), so the managed
    // dll run via `dotnet Bellows.Cli.dll` — the JIT lane of ci.yml's jit-aot-interop job and the
    // documented dev workflow — self-reported "aot" (M8 finding, docs/PORTABILITY.md §5).
    // Assembly.Location would say the same thing but is IL3000 under this repo's AOT-as-errors gate,
    // so the probe is the host executable's name: `dotnet …dll` runs inside the CLR host, a published
    // apphost/binary runs as itself.
    string host = System.IO.Path.GetFileNameWithoutExtension(Environment.ProcessPath ?? string.Empty);
    string mode = host.Equals("dotnet", StringComparison.OrdinalIgnoreCase) ? "jit" : "aot";
    Console.WriteLine($"bell {info} ({System.Runtime.InteropServices.RuntimeInformation.RuntimeIdentifier}, {mode})");
    return 0;
}

AppDomain.CurrentDomain.UnhandledException += (_, e) =>
    Console.Error.WriteLine($"[unhandled] {e.ExceptionObject}");
TaskScheduler.UnobservedTaskException += (_, e) =>
    Console.Error.WriteLine($"[unobserved] {e.Exception.GetType().Name}: {e.Exception.Message}");

string cmd = args[0];
var opts = ParseFlags(args[1..]);

switch (cmd)
{
    // Operator ergonomics: an unreachable broker is a one-line diagnosis, not an abort dump.
    case "serve":
        try { return await ServeAsync(opts); }
        catch (Exception e) when (e is SocketException or InvalidOperationException)
        { Console.Error.WriteLine($"bell serve: cannot bind/listen — {e.Message}"); return 2; }
    case "sub":
    case "pub":
    case "req":
    case "ping":
    case "bench":
        try { return await RunClientCmd(cmd, opts); }
        catch (Exception e) when (e is SocketException or OperationCanceledException or ConnectionClosedException)
        { Console.Error.WriteLine($"bell {cmd}: cannot reach broker — {e.Message}"); return 2; }
    case "update":
        try { return await UpdateAsync(opts); }
        catch (Exception e) when (e is HttpRequestException or SocketException or OperationCanceledException)
        { Console.Error.WriteLine($"bell update: cannot reach GitHub — {e.Message}"); return 2; }
    case "stop":
        return StopServe(opts);
    default:
        PrintUsage();
        return 2;
}

async Task<int> RunClientCmd(string c, Dictionary<string, string?> o) => c switch
{
    "sub" => await SubAsync(o),
    "pub" => await PubAsync(o),
    "req" => await ReqAsync(o),
    "ping" => await PingAsync(o),
    "bench" => await BenchAsync(o),
    _ => throw new UnreachableException(),
};

void PrintUsage()
{
    Console.WriteLine("""
        bell — Bellows broker CLI (BWP v0)
          bell --version | version
          bell serve  [--port 4222] [--token T] [--max-payload N] [--id NAME]
                      [--engine bcl|epoll] [--workers N] [--pin] [--ops-port N]
                      [--auth-ms N] [--f]        (--f: replace the running serve, see stop)
                      [--routes h1:p1,h2:p2] [--route-port N] [--route-token T]
                      (M9 mesh: --routes dials peers as routes; --route-token is REQUIRED with it,
                       --route-port defaults to --port+1, and every node needs a distinct --id)
          bell serve  ... [--nats-port 4224]
                      (post-1.0 bridge: accepts NATS text clients -- nats.go, natscli -- on that port,
                       sharing subjects, queue groups and the mesh with BWP clients; no headers yet)
          bell serve  ... [--ws-port 4225] [--ws-path /bwp] [--ws-origins o1,o2]
                      (post-1.0 WebSocket lane: browsers/clients speak BWP frames over RFC 6455
                       binary messages on ws://host:4225/bwp (subprotocol 'bwp' optional); off by default)
          bell sub    SUBJECT [--queue Q] [--count N] [--url host:port] [--token T]
          bell pub    SUBJECT [MESSAGE] [--reply R] [--url host:port] [--token T]
          bell req    SUBJECT [MESSAGE] [--url host:port] [--token T]
          bell ping   [--url host:port]
          bell bench  [--msgs N] [--size N] [--embedded] [--url host:port]
                      [--engine bcl|epoll] [--workers N] [--pin]
                      [--pub-conns N] [--sub-conns N (0=ingest)] [--window N] [--subject S]
          bell update [--check] [--to TAG]   self-update from GitHub Releases; BELL_REPO/GH_TOKEN
                      for private forks
          bell stop     graceful SIGTERM to the lock-holding serve (for detached/headless servers
                      you cannot Ctrl-C)
        """);
}

static Dictionary<string, string?> ParseFlags(string[] args)
{
    var map = new Dictionary<string, string?>(StringComparer.Ordinal);
    var positional = new List<string>();
    for (int i = 0; i < args.Length; i++)
    {
        if (args[i].StartsWith("--"))
        {
            string key = args[i][2..];
            bool hasValue = i + 1 < args.Length && !args[i + 1].StartsWith("--");
            map[key] = hasValue ? args[++i] : "";
        }
        else
        {
            positional.Add(args[i]);
        }
    }
    map[""] = positional.Count > 0 ? string.Join(' ', positional) : null;
    return map;
}

IPEndPoint Endpoint(Dictionary<string, string?> o)
{
    string url = o.TryGetValue("url", out string? u) && u is not null ? u : "127.0.0.1:4222";
    string[] parts = url.Split(':', 2);
    return new IPEndPoint(IPAddress.Parse(parts[0]), int.Parse(parts[1]));
}

async Task<int> ServeAsync(Dictionary<string, string?> o)
{
    // M6/arm64-CI finding: async-socket servers take handshakes down the threadpool (accept →
    // reader/writer continuations); the pool's default inject-rate heuristic starves them on
    // loaded machines — TCP connects SUCCEED from the backlog while WELCOME never arrives.
    // A server process opts into a real floor at startup (standard .NET socket-server guidance).
    System.Threading.ThreadPool.GetMinThreads(out int minW, out int minC);
    if (minW < 64 || minC < 64)
        System.Threading.ThreadPool.SetMinThreads(Math.Max(64, minW), Math.Max(64, minC));

    // config discipline (DESIGN §1/B14): flags win, env fills gaps — no files, no reflection,
    // nothing dynamic; a container needs exactly these knobs.
    string? Env(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : null;
    string? Flag(string name, string envName) =>
        o.TryGetValue(name, out string? v) && v is not null ? v : Env(envName);

    // M9 mesh config. "host:port,host:port"; a bare "host" dials this node's own port+1, the derived
    // route-port convention (ServerConfig.RoutePort), so a homogeneous deployment needs no per-peer
    // port bookkeeping.
    string[] routes = (Flag("routes", "BELLOWS_ROUTES") ?? "")
        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
    string? routeToken = Flag("route-token", "BELLOWS_ROUTE_TOKEN");

    var cfg = new ServerConfig
    {
        Port = int.Parse(Flag("port", "BELLOWS_PORT") ?? "4222"),
        AuthToken = Flag("token", "BELLOWS_TOKEN"),
        ServerId = Flag("id", "BELLOWS_ID") ?? Environment.MachineName,
        Engine = (Flag("engine", "BELLOWS_ENGINE") == "epoll") ? ServerEngine.EpollReactor : ServerEngine.BclAsync,
        WorkerCount = int.Parse(Flag("workers", "BELLOWS_WORKERS") ?? "0"),
        PinWorkers = o.ContainsKey("pin") || Env("BELLOWS_PIN") is not null,
        OpsPort = int.TryParse(Flag("ops-port", "BELLOWS_OPS_PORT"), out int ops) ? ops : -1,
        AuthTimeoutMs = int.Parse(Flag("auth-ms", "BELLOWS_AUTH_MS") ?? "1000"),
        Routes = routes,
        RouteToken = routeToken,
        RoutePort = int.TryParse(Flag("route-port", "BELLOWS_ROUTE_PORT"), out int rp) ? rp : -1,
        // post-1.0 NATS ingest bridge: nats.go/natscli clients on their own port. Off unless asked for.
        NatsPort = int.TryParse(Flag("nats-port", "BELLOWS_NATS_PORT"), out int np) ? np : -1,
        // post-1.0 native WebSocket lane: BWP frames over RFC 6455 binary messages. Off unless asked for.
        WsPort = int.TryParse(Flag("ws-port", "BELLOWS_WS_PORT"), out int wsp) ? wsp : -1,
        WsPath = Flag("ws-path", "BELLOWS_WS_PATH") ?? "/bwp",
        WsAllowedOrigins = (Flag("ws-origins", "BELLOWS_WS_ORIGINS") ?? "")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
    };
    if (routes.Length > 0 && Flag("id", "BELLOWS_ID") is null)
        Console.Error.WriteLine($"bell serve: mesh needs distinct --id per node (link ownership); using '{cfg.ServerId}'");
    if (routes.Length > 0 && string.IsNullOrEmpty(routeToken))
    {
        // Exit code 2 = usage/config error, the same contract as a bad --port: a silently open mesh
        // lane is worse than a refused start.
        Console.Error.WriteLine("bell serve: routing needs a route credential — --route-token / BELLOWS_ROUTE_TOKEN (an unauthenticated mesh lane lets any peer join and learn every subject)");
        return 2;
    }
    if ((Flag("max-payload", "BELLOWS_MAX_PAYLOAD") is string mp))
        cfg = cfg with { MaxPayload = int.Parse(mp) };

    // One server per machine (OPS §1): the lock lives as long as the FileStream handle — the OS
    // drops it on ANY exit including kill -9, so there is no stale-lock protocol to get wrong.
    // Unix: the temp dir (TMPDIR-aware: machine-wide /tmp by default, isolated under containers
    // and private-tmp sandboxes); Windows: ProgramData is the per-machine equivalent.
    string lockDir = ServeLockDir();
    string lockPath = Path.Combine(lockDir, "bellows.serve.lock");
    string infoPath = lockPath + ".info"; // companion, shared-readable: holder diagnostics without
                                          // fighting the exclusive handle (flock blocks re-opens)
    FileStream? machineLock = null;

    bool TryAcquire()
    {
        if (machineLock is not null)
            return true;
        try
        {
            Directory.CreateDirectory(lockDir);
            machineLock = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            byte[] who = Encoding.UTF8.GetBytes($"{Environment.ProcessId} {cfg.ServerId} :{cfg.Port} {DateTime.UtcNow:O}\n");
            machineLock.SetLength(0);
            machineLock.Write(who);
            machineLock.Flush(flushToDisk: false);
            File.WriteAllBytes(infoPath, who);
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    bool force = o.ContainsKey("f") || o.ContainsKey("force");
    if (!TryAcquire())
    {
        if (force)
        {
            // --f: take over the machine — gracefully stop the current holder, then start.
            // Never SIGKILL: if the holder won't drain within its budget, refusing beats fighting.
            if (TryHolderPid(out int holderPid, out string holderDesc))
            {
                Console.WriteLine($"bell serve --f: stopping current holder (pid {holderPid} — {holderDesc})…");
                if (Posix.Kill(holderPid, 15) != 0)
                { Console.Error.WriteLine($"bell serve --f: cannot signal pid {holderPid} (another user's server?) — giving up"); return 3; }
                if (!WaitProcessGone(holderPid, 12_000)) // serve drain budget is 5 s; generous margin
                { Console.Error.WriteLine($"bell serve --f: pid {holderPid} still up after 12s (stuck drain?) — giving up"); return 3; }
            }
            // holder gone (or was stale) — claim it; one retry covers a race with another starter
            if (!TryAcquire())
            { Console.Error.WriteLine($"bell serve: lock still held after --f takeover attempt (race?) — try again"); return 3; }
        }
        else
        {
            TryHolderPid(out _, out string holder);
            Console.Error.WriteLine($"bell serve: REFUSED — another bell serve holds the machine lock {lockPath}\n  holder (last claimed): {holder}\n  one server per machine (docs/OPS.md §1)\n  to replace it: bell serve --f  |  to stop it: bell stop  |  to coexist: TMPDIR=/tmp/bell2 bell serve");
            return 3;
        }
    }

    try
    {
        var server = new Server(cfg);
        await server.StartAsync(new IPEndPoint(IPAddress.Any, cfg.Port));
        // Every listening port, on one line: with the bridge and the mesh lane this is the first thing
        // an operator (and `docker logs`) needs to see that the right surfaces are actually open.
        Console.WriteLine($"bell serve: {cfg.ServerId} on :{server.Port} (BWP v0)" +
            (cfg.OpsPort >= 0 ? $" ops :{server.OpsHttpPort}" : "") +
            (server.RouteEndpoint > 0 ? $" routes :{server.RouteEndpoint}" : "") +
            (server.NatsEndpoint > 0 ? $" nats :{server.NatsEndpoint}" : "") +
            (server.WsEndpoint > 0 ? $" ws :{server.WsEndpoint}" : ""));

        var stop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.TrySetResult(); };
        // SIGINT needs an EXPLICIT registration, not just CancelKeyPress: the cancel-key event
        // only fires while the runtime owns console key handling — with redirected stdio, under
        // service managers, or detached shells, Ctrl-C/kill -INT was silently dropped and the
        // serve never shut down (user-reported, M8). PosixSignalRegistration covers every launch
        // mode; both paths hit the same idempotent TCS, and ctx.Cancel keeps the exit graceful.
        using var sigint = System.Runtime.InteropServices.PosixSignalRegistration.Create(
            System.Runtime.InteropServices.PosixSignal.SIGINT, ctx => { ctx.Cancel = true; stop.TrySetResult(); });
        // MUST hold the registration: a finalized PosixSignalRegistration unregisters the handler
        // and SIGTERM falls back to default-terminate (live check: rc=143 in 2 ms)
        using var sigterm = System.Runtime.InteropServices.PosixSignalRegistration.Create(
            System.Runtime.InteropServices.PosixSignal.SIGTERM, ctx => { ctx.Cancel = true; stop.TrySetResult(); });
        await stop.Task;
        await server.DrainAsync(TimeSpan.FromSeconds(5));
        return 0;
    }
    finally
    {
        machineLock?.Dispose(); // releases the flock/OS handle; the file itself is inert
        try { File.Delete(lockPath); File.Delete(infoPath); } catch { /* best effort — next start truncates anyway */ }
    }
}

async Task<int> SubAsync(Dictionary<string, string?> o)
{
    string? subject = o[""];
    if (subject is null) { Console.Error.WriteLine("sub: SUBJECT required"); return 2; }
    int count = o.TryGetValue("count", out string? c) && c is not null ? int.Parse(c) : 0;
    uint seen = 0;

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    client.Subscribe(subject, m =>
    {
        Console.WriteLine($"[{m.Subject}] {Encoding.UTF8.GetString(m.Payload)}{(m.ReplyTo is not null ? $" -> {m.ReplyTo}" : "")}");
        if (count != 0 && Interlocked.Increment(ref seen) >= count)
            done.TrySetResult();
    }, queue: o.GetValueOrDefault("queue"));
    Console.WriteLine($"subscribed: {subject}{(count != 0 ? $" (will exit after {count})" : " (Ctrl-C to quit)")}");
    // Liveness (M8): a dead broker must take us down too — Closed carries the reason (server
    // CLOSE/EOF/fault). Without this, `bell sub` hangs forever on a FINished socket.
    var closed = client.Closed;
    await Task.WhenAny(done.Task, closed);
    if (done.Task.IsCompleted)
        return 0;
    Exception? why = await closed;
    Console.Error.WriteLine($"sub: connection lost: {why?.Message ?? "peer closed"}");
    return 1;
}

async Task<int> PubAsync(Dictionary<string, string?> o)
{
    string? args = o[""];
    if (args is null) { Console.Error.WriteLine("pub: SUBJECT [MESSAGE] required"); return 2; }
    string[] parts = args.Split(' ', 2);
    string subject = parts[0];
    byte[] payload = parts.Length > 1 ? Encoding.UTF8.GetBytes(parts[1]) : [];

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    client.Publish(subject, payload, replyTo: o.GetValueOrDefault("reply"));
    Console.WriteLine($"published {payload.Length}B to {subject}");
    return 0;
}

async Task<int> ReqAsync(Dictionary<string, string?> o)
{
    string? args = o[""];
    if (args is null) { Console.Error.WriteLine("req: SUBJECT [MESSAGE] required"); return 2; }
    string[] parts = args.Split(' ', 2);
    byte[] payload = parts.Length > 1 ? Encoding.UTF8.GetBytes(parts[1]) : [];

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var sw = Stopwatch.StartNew();
    var reply = await client.RequestAsync(parts[0], payload);
    Console.WriteLine($"reply on {reply.Subject}: {Encoding.UTF8.GetString(reply.Payload)} ({sw.Elapsed.TotalMilliseconds:F1}ms)");
    return 0;
}

async Task<int> PingAsync(Dictionary<string, string?> o)
{
    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var sw = Stopwatch.StartNew();
    bool ok = await client.PingAsync();
    Console.WriteLine(ok ? $"pong in {sw.Elapsed.TotalMilliseconds:F1}ms" : "timeout");
    return ok ? 0 : 1;
}

/// <summary>Round-trip bench: alias-path publishes, subscriber conns measure end-to-end latency
/// (send timestamp embedded in payload). --sub-conns N puts N subscriber connections on the
/// subject (M3 cross-connection fan-out); N=1 runs same-connection echo. Conservation is asserted
/// (every sub must receive every message exactly once).</summary>
async Task<int> BenchAsync(Dictionary<string, string?> o)
{
    int msgs = o.TryGetValue("msgs", out string? m) && m is not null ? int.Parse(m) : 100_000;
    int size = o.TryGetValue("size", out string? s) && s is not null ? int.Parse(s) : 128;
    int subConns = o.TryGetValue("sub-conns", out string? sc) && sc is not null ? int.Parse(sc) : 1;
    int pubConns = o.TryGetValue("pub-conns", out string? pc) && pc is not null ? int.Parse(pc) : 1;
    bool ingestOnly = subConns == 0; // ingest ceiling: no subs, no pacing, pure PUB absorption
    Server? embedded = null;
    IPEndPoint ep = Endpoint(o);

    if (o.ContainsKey("embedded") || ep.Port == 0)
    {
        embedded = new Server(new ServerConfig
        {
            ServerId = "bell-bench-embedded",
            Engine = o.GetValueOrDefault("engine") == "epoll" ? ServerEngine.EpollReactor : ServerEngine.BclAsync,
            WorkerCount = o.TryGetValue("workers", out string? wc2) && wc2 is not null ? int.Parse(wc2) : 0,
            PinWorkers = o.ContainsKey("pin"),
        });
        await embedded.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        ep = new IPEndPoint(IPAddress.Loopback, embedded.Port);
        Console.WriteLine("bench: embedded server");
    }

    string subject = o.GetValueOrDefault("subject") is { Length: > 0 } subj ? subj : "bench.rt";
    long[] sendTicks = new long[msgs];
    var latencies = new double[msgs];
    int received = 0;
    int sentCount = 0;
    var perConn = new int[subConns == 0 ? 1 : subConns];
    int totalExpected = msgs * subConns;
    var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    int exit = 1;

    // the bench co-hosts client pumps on the thread pool: give them room, or spin-pacing
    // publishers starve the very pumps that would unblock them (M4 postmortem)
    System.Threading.ThreadPool.SetMinThreads(128, 128);
    // subscriber connections: N=1 shares the publisher conn (echo mode); N>1 uses dedicated conns
    var subClients = new List<BellowsClient>(subConns);
    try
    {
        bool shared = subConns == 1;
        await using var pub = await BellowsClient.ConnectAsync(ep, new ClientOptions());
        {
            if (shared)
                subClients.Add(pub); // shared echo mode (dispose is idempotent)
            else
            {
                for (int c = 0; c < subConns; c++)
                {
                    var sc2 = await BellowsClient.ConnectAsync(ep, new ClientOptions());
                    subClients.Add(sc2);
                }
            }
            if (!ingestOnly)
            {
                // raw zero-alloc lane: handlers run on the client pump without any delivery copies
                for (int cIdx = 0; cIdx < subClients.Count; cIdx++)
                {
                    var local = subClients[cIdx];
                    int ci = cIdx;
                    local.OnRawDelivery = payload =>
                    {
                        if (ci < perConn.Length)
                            Interlocked.Increment(ref perConn[ci]);
                        int idx = UnsafeReadIndex(payload);
                        if (idx >= 0 && idx < msgs)
                        {
                            if (ci == 0)
                                latencies[idx] = (Stopwatch.GetTimestamp() - sendTicks[idx]) * 1000.0 / Stopwatch.Frequency;
                        }
                        if (Interlocked.Increment(ref received) == totalExpected)
                            all.TrySetResult();
                    };
                    local.SubscribeRaw(subject);
                }
            }

            // §6: no SUB ack on the wire — wait until routing actually sees the subscriptions.
            // Embedded: exact probe. Out-of-process: no server introspection here, so settle
            // long enough for SUB frames to register before publishing (conservation depends on it).
            if (!ingestOnly)
            {
                if (embedded is not null)
                {
                    var readyDeadline = Environment.TickCount64 + 10_000;
                    while (embedded.LiveSubscriptions < subClients.Count && Environment.TickCount64 < readyDeadline)
                        await Task.Delay(5);
                }
                else
                {
                    await Task.Delay(250);
                }
            }

            byte[][] payloads = new byte[msgs][];
            var sw = Stopwatch.StartNew();
            var tickCts = new CancellationTokenSource();
            _ = Task.Run(async () =>
            {
                while (!tickCts.IsCancellationRequested)
                {
                    try { await Task.Delay(2000, tickCts.Token); } catch { return; }
                    if (embedded is not null)
                        Console.Error.WriteLine($"[t {sw.ElapsedMilliseconds / 1000:0}s] recv={Volatile.Read(ref received)}/{totalExpected} delivered={embedded.Stats.Delivered} out={embedded.Pool.Outstanding} subs={embedded.LiveSubscriptions}\n{embedded.ReactorDump()}");
                    else
                        Console.Error.WriteLine($"[t {sw.ElapsedMilliseconds / 1000:0}s] recv={Volatile.Read(ref received)}/{totalExpected} sent={Volatile.Read(ref sentCount)}/{msgs}");
                }
            });
            int inflightWindow = o.TryGetValue("window", out string? win) && win is not null ? int.Parse(win) : 1_024; // credit flow: pace producers to the writer's drain rate
            // parallel publishers round-robin the index space; each conn pipelining independently
            var pubThreads = new List<Thread>();
            int nextIdx = 0;
            var extraPubs = new List<BellowsClient>();
            for (int px = 1; px < pubConns; px++)
                extraPubs.Add(await BellowsClient.ConnectAsync(ep, new ClientOptions()));
            void PaceOrFail(BellowsClient self)
            {
                // unflushed batch bytes are NOT in flight — flush own conn first, or the ghost
                // tail (up to 63 msgs × pubConns) inflates sentCount and the window never opens
                // (M4 postmortem: this read as a delivery freeze with zero server backlog)
                self.Flush();
                var spinDeadline = Environment.TickCount64 + 3000;
                // bound in-flight PER RING, not aggregate: pacing on Σreceived lets one lagging
                // subscriber spend the entire window in ITS ring (cap 4096), tripping B10's
                // slow-consumer close and wedging conservation on the dead tail (M4 postmortem).
                while (true)
                {
                    int minSeen = int.MaxValue;
                    for (int k = 0; k < perConn.Length; k++)
                    {
                        int v = Volatile.Read(ref perConn[k]);
                        if (v < minSeen) minSeen = v;
                    }
                    if (Volatile.Read(ref sentCount) - minSeen <= inflightWindow)
                        break;
                    if (Environment.TickCount64 > spinDeadline)
                    {
                        Console.Error.WriteLine($"stalled at sent={Volatile.Read(ref sentCount)} received={Volatile.Read(ref received)}/{totalExpected} perConn=[{string.Join(",", perConn)}]");
                        if (embedded is not null)
                            Console.Error.WriteLine($"server: delivered={embedded.Stats.Delivered} active={embedded.Stats.ActiveConnections} slow={embedded.Stats.SlowConsumerCloses} perr={embedded.Stats.ProtocolErrorCloses} ctrlDrops={embedded.Stats.ControlFrameDrops} outstanding={embedded.Pool.Outstanding} subs={embedded.LiveSubscriptions}");
                            Console.Error.WriteLine(embedded?.ReactorDump() ?? "");
                        Environment.Exit(3);
                    }
                    Thread.SpinWait(32);
                }
            }

            void MainPublisherLoop()
            {
                while (true)
                {
                    int i = Interlocked.Increment(ref nextIdx) - 1;
                    if (i >= msgs) return;
                    var p = new byte[size];
                    EncodeIndex(p, i);
                    payloads[i] = p;
                    sendTicks[i] = Stopwatch.GetTimestamp();
                    pub.PublishBatched(subject, p);
                    Interlocked.Increment(ref sentCount);
                    if ((i & 63) == 63) pub.Flush(); // amortize syscalls across the batched client
                    if (!ingestOnly) PaceOrFail(pub);
                }
            }
            // Fan publishers across DEDICATED threads — never the thread pool: pool threads busy
            // here starve the subscriber pumps in this same process (uniform-freeze deadlock).
            int chunks = msgs / pubConns;
            foreach (var worker in extraPubs)
            {
                var t = new Thread(() =>
                {
                    while (true)
                    {
                        int i = Interlocked.Increment(ref nextIdx) - 1;
                        if (i >= msgs) break;
                        var p = new byte[size];
                        EncodeIndex(p, i);
                        payloads[i] = p;
                        sendTicks[i] = Stopwatch.GetTimestamp();
                        worker.PublishBatched(subject, p);
                        Interlocked.Increment(ref sentCount);
                        if ((i & 63) == 63) worker.Flush();
                        if (!ingestOnly) PaceOrFail(worker);
                    }
                    worker.Flush();
                }) { IsBackground = true };
                t.Start();
                pubThreads.Add(t);
            }
            MainPublisherLoop(); // main thread takes the remainder (and pacing)
            pub.Flush();
            foreach (var t in pubThreads) t.Join();
            long publishDoneMs = sw.ElapsedMilliseconds;

            if (ingestOnly)
            {
                await Task.Delay(300); // let server drain in-flight
                long ingMs = Math.Max(1, sw.ElapsedMilliseconds);
                Console.WriteLine($"""
                    bench: INGEST-ONLY {msgs} msgs x {size}B over {pubConns} pub conns (no subscriptions)
                      wall         : {ingMs} ms ({msgs / (double)ingMs * 1000:N0} msg/s absorbed)
                      bytes        : {(embedded is not null ? $"{embedded.Stats.BytesIn / 1024 / 1024} MiB in ({msgs * (double)size / Math.Max(1, ingMs) / 1024 * 1000 / 1024:N0} MiB/s payload)" : "")}
                    """);
                return 0;
            }

            try { await all.Task.WaitAsync(TimeSpan.FromSeconds(60)); }
            finally { tickCts.Cancel(); }            long totalMs = sw.ElapsedMilliseconds;

            Array.Sort(latencies);
            Console.WriteLine($"""
                bench: {msgs} msgs x {size}B, fan-out x{subConns} ({(shared ? "same-conn echo" : "cross-connection router")})
                  wall            : {totalMs} ms ({totalExpected / (double)Math.Max(1, totalMs) * 1000:N0} delivery/s)
                  publish-side    : {publishDoneMs} ms ({msgs / (double)Math.Max(1, publishDoneMs) * 1000:N0} msg/s offered)
                  latency p50     : {Percentile(latencies, 0.50):F3} ms
                  latency p99     : {Percentile(latencies, 0.99):F3} ms
                  latency max     : {latencies[^1]:F3} ms
                  conservation    : {(received == totalExpected ? "exact" : $"{received}/{totalExpected} LOST")}
                """);
            exit = received == totalExpected ? 0 : 1;
        }
    }
    catch (TimeoutException)
    {
        Console.Error.WriteLine($"bench TIMEOUT: got {received}/{totalExpected} deliveries");
        Console.Error.WriteLine($"  sent={Volatile.Read(ref sentCount)} perConn=[{string.Join(",", perConn)}]");
        exit = 1;
    }
    finally
    {
        foreach (var sc2 in subClients)
            await sc2.DisposeAsync();
        if (embedded is not null)
            await embedded.StopAsync();
    }
    return exit;
}

static double Percentile(double[] sorted, double p) =>
    sorted[Math.Min(sorted.Length - 1, (int)(p * sorted.Length))];

// ---- helpers: 4-byte index header in payload (no string allocs on the hot send path)

static void EncodeIndex(byte[] payload, int index)
{
    payload[0] = (byte)index;
    payload[1] = (byte)(index >> 8);
    payload[2] = (byte)(index >> 16);
    payload[3] = (byte)(index >> 24);
}

static int UnsafeReadIndex(ReadOnlySpan<byte> payload) =>
    payload.Length >= 4 ? payload[0] | (payload[1] << 8) | (payload[2] << 16) | (payload[3] << 24) : -1;

static ClientOptions ClientOpts(Dictionary<string, string?> o) => new()
{
    Token = o.GetValueOrDefault("token"),
};

// ---- machine lock location (shared by serve and stop) + graceful stop

static string ServeLockDir() => OperatingSystem.IsWindows()
    ? Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "bellows")
    : Path.GetTempPath();

// Holder pid + description from the lock's companion info file (falls back to the lock itself).
static bool TryHolderPid(out int pid, out string holder)
{
    pid = -1;
    holder = "";
    string base_ = Path.Combine(ServeLockDir(), "bellows.serve.lock");
    string raw = "";
    try { raw = File.ReadAllText(base_ + ".info").Trim(); }
    catch { try { raw = File.ReadAllText(base_).Trim(); } catch { } }
    if (raw.Length == 0)
        return false;
    holder = raw;
    string first = raw.Split(' ')[0];
    return int.TryParse(first, out pid) && pid > 0;
}

static bool WaitProcessGone(int pid, int timeoutMs)
{
    for (int waited = 0; waited < timeoutMs; waited += 100)
    {
        bool alive;
        if (OperatingSystem.IsWindows())
        {
            try { alive = !System.Diagnostics.Process.GetProcessById(pid).HasExited; }
            catch { alive = false; } // ArgumentException: no such process
        }
        else
            alive = Posix.Kill(pid, 0) == 0; // ESRCH => gone
        if (!alive)
            return true;
        Thread.Sleep(100);
    }
    return false;
}

static int StopServe(Dictionary<string, string?> o)
{
    // The operator's answer to "kill the running server" when it has no terminal you can Ctrl-C
    // (detached soak, systemd-less daemon, another shell): SIGTERM the lock holder so it drains.
    if (!TryHolderPid(out int pid, out _))
    {
        Console.WriteLine(File.Exists(Path.Combine(ServeLockDir(), "bellows.serve.lock"))
            ? "bell stop: no server pid recorded in the lock — nothing to stop (a new serve can bind freely)"
            : "bell stop: no server is running");
        return 0;
    }
    if (OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine($"bell stop: Windows graceful stop not wired — send Ctrl-Break to pid {pid}, or use the terminal that owns it");
        return 2;
    }
    // SIGTERM (15): bell serve has a PosixSignalRegistration handler → graceful drain, exit 0.
    if (Posix.Kill(pid, 15) != 0)
    {
        int err = System.Runtime.InteropServices.Marshal.GetLastPInvokeError();
        if (err == 3) // ESRCH
        { Console.WriteLine($"bell stop: pid {pid} already gone (stale lock)"); return 0; }
        Console.Error.WriteLine($"bell stop: kill({pid},SIGTERM) failed errno={err} ({(err == 1 ? "EPERM — different user?" : "see errno")})");
        return 1;
    }
    if (WaitProcessGone(pid, 12_000))
    { Console.WriteLine($"bell stop: server pid {pid} drained and exited"); return 0; }
    Console.Error.WriteLine($"bell stop: SIGTERM sent to pid {pid} but it is still up after 12s (stuck drain? client backlog?)");
    return 1;
}

// ---- update: self-replacement from GitHub Releases (AOT-clean: STJ source-gen, no reflection)

async Task<int> UpdateAsync(Dictionary<string, string?> o)
{
    bool check = o.ContainsKey("check");
    string? to = o.GetValueOrDefault("to");
    string repo = Environment.GetEnvironmentVariable("BELL_REPO") is { Length: > 0 } r ? r : "patrikpop10/bellows";
    string rid = System.Runtime.InteropServices.RuntimeInformation.RuntimeIdentifier;
    string self = Environment.ProcessPath ?? "bell";
    string current = typeof(Program).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? "dev";
    string currentVersion = current.Split('+')[0];

    using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(60) };
    http.DefaultRequestHeaders.UserAgent.ParseAdd("bell-cli-update");
    string? tkn = Environment.GetEnvironmentVariable("GH_TOKEN");
    if (string.IsNullOrEmpty(tkn)) tkn = Environment.GetEnvironmentVariable("GITHUB_TOKEN");
    if (!string.IsNullOrEmpty(tkn)) http.DefaultRequestHeaders.Authorization = new("Bearer", tkn);

    string tag = to is null ? "latest" : (to.StartsWith("v") ? to : "v" + to);
    string apiUrl = to is null
        ? $"https://api.github.com/repos/{repo}/releases/latest"
        : $"https://api.github.com/repos/{repo}/releases/tags/{tag}";
    using var resp = await http.GetAsync(apiUrl);
    if (!resp.IsSuccessStatusCode)
    { Console.Error.WriteLine($"bell update: release lookup failed — HTTP {(int)resp.StatusCode} ({apiUrl})"); return 2; }
    GhRelease? info = await resp.Content.ReadFromJsonAsync(GhJson.Default.GhRelease);
    if (info?.TagName is null || info.Assets is null)
    { Console.Error.WriteLine("bell update: unparseable releases response"); return 2; }

    string latest = info.TagName;                    // e.g. v0.1.1
    string version = latest.TrimStart('v');
    bool isCurrent = currentVersion == version;
    if (isCurrent && (to is null || check))
    {
        Console.WriteLine($"bell update: installed {currentVersion}, release {version} — up to date");
        return 0;
    }
    if (check)
    {
        Console.WriteLine($"bell update: installed {currentVersion}, release {version} — update available");
        return 1; // scriptable probe: nonzero = stale
    }

    string ext = rid.StartsWith("win") ? "zip" : "tar.gz";
    string assetName = $"bell-{version}-{rid}.{ext}";
    GhAsset? asset = Array.Find(info.Assets, a => a.Name == assetName);
    if (asset?.Url is null)
    { Console.Error.WriteLine($"bell update: release {latest} has no asset for this platform ({assetName})"); return 2; }

    Console.WriteLine($"bell update: {currentVersion} -> {version} ({assetName})");
    byte[] pack = await http.GetByteArrayAsync(asset.Url);
    byte[] sumsRaw = await http.GetByteArrayAsync($"https://github.com/{repo}/releases/download/{latest}/checksums.txt");
    if (!VerifySha256(pack, assetName, System.Text.Encoding.UTF8.GetString(sumsRaw)))
    { Console.Error.WriteLine("bell update: CHECKSUM MISMATCH — refusing to install"); return 4; }

    string tmpDir = Path.Combine(Path.GetTempPath(), $"bell-update-{Guid.NewGuid():N}");
    Directory.CreateDirectory(tmpDir);
    try
    {
        string binName = rid.StartsWith("win") ? "bell.exe" : "bell";
        string packed = Path.Combine(tmpDir, $"pack.{ext}");
        File.WriteAllBytes(packed, pack);
        if (ext == "zip")
            ZipFile.ExtractToDirectory(packed, tmpDir);
        else
        {
            using var gz = new GZipStream(File.OpenRead(packed), CompressionMode.Decompress);
            TarFile.ExtractToDirectory(gz, tmpDir, true); // Stream overload, positional: name varies across versions
        }
        string newBin = Path.Combine(tmpDir, binName);
        if (!File.Exists(newBin))
        { Console.Error.WriteLine($"bell update: archive did not contain {binName}"); return 2; }

        string dir = Path.GetDirectoryName(self) ?? ".";
        if (rid.StartsWith("win"))
        {
            // a running exe cannot replace itself on Windows: land next to it, swap on next boot-step
            string staged = self + ".new";
            File.Copy(newBin, staged, overwrite: true);
            Console.WriteLine($"bell update: staged {staged} — close bell, then: move /y \"{staged}\" \"{self}\"");
            return 0;
        }
        string stagedUnix = Path.Combine(dir, binName + ".new");
        File.Copy(newBin, stagedUnix, overwrite: true);
        if (!OperatingSystem.IsWindows()) // analyzer-legible guard for the platform API (CA1416)
            File.SetUnixFileMode(stagedUnix, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute
                | UnixFileMode.GroupRead | UnixFileMode.GroupExecute | UnixFileMode.OtherRead | UnixFileMode.OtherExecute);
        File.Move(stagedUnix, self, overwrite: true); // same-fs rename: atomic; the running image keeps its inode
        Console.WriteLine($"bell update: installed {version} at {self} — verify with: bell --version");
        return 0;
    }
    catch (UnauthorizedAccessException)
    {
        Console.Error.WriteLine($"bell update: no write permission for {self} — re-run with sudo, or install per-user via scripts/install.sh (~/.local/bin)");
        return 3;
    }
    finally
    {
        try { Directory.Delete(tmpDir, recursive: true); } catch { /* temp hygiene */ }
    }
}

static bool VerifySha256(byte[] data, string assetName, string checksumsTxt)
{
    // sha256sum format: "<hex>  [<space|*><name-or-path>]" — tolerate absolute paths (win leg).
    foreach (string line in checksumsTxt.Split('\n'))
    {
        string[] f = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (f.Length < 2) continue;
        string name = f[1].TrimStart('*').Replace('\\', '/');
        name = name[(name.LastIndexOf('/') + 1)..];
        if (name != assetName) continue;
        byte[] want;
        try { want = Convert.FromHexString(f[0]); } catch { return false; }
        return CryptographicOperations.FixedTimeEquals(want, SHA256.HashData(data));
    }
    return false;
}

internal sealed partial record GhRelease
{
    [JsonPropertyName("tag_name")] public string? TagName { get; set; }
    [JsonPropertyName("assets")] public GhAsset[]? Assets { get; set; }
}

internal sealed partial record GhAsset
{
    [JsonPropertyName("name")] public string? Name { get; set; }
    [JsonPropertyName("browser_download_url")] public string? Url { get; set; }
}

[JsonSerializable(typeof(GhRelease))]
internal partial class GhJson : JsonSerializerContext { }

// POSIX signal delivery to the lock holder. LibraryImport (source-gen) because the repo runs with
// DisableRuntimeMarshalling — classic DllImport+SetLastError is illegal there (CA1420); no reflection.
static partial class Posix
{
    [System.Runtime.InteropServices.LibraryImport("libc", EntryPoint = "kill", SetLastError = true)]
    internal static partial int Kill(int pid, int sig);
}
