using System.Net;
using System.Net.Sockets;
using Bellows.Protocol.Wire;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>Server configuration (CLI/config-file story lands at M5; these are the v0 knobs).</summary>
public enum ServerEngine
{
    /// <summary>Phase (a): BCL async sockets, threadpool-per-conn tasks (DESIGN.md B5).</summary>
    BclAsync = 0,
    /// <summary>Phase (b): epoll/eventfd reactor, writev gather, no staging copies (M4 spike).</summary>
    EpollReactor = 1,
}

public sealed record ServerConfig
{
    public ServerEngine Engine { get; init; } = ServerEngine.BclAsync;
    /// <summary>Reactor workers; 0 = auto (min(8, cores)).</summary>
    public int WorkerCount { get; init; }
    public bool PinWorkers { get; init; }
    public int Port { get; init; } = 4222;
    public string ServerId { get; init; } = "bellows-01";
    public int MaxPayload { get; init; } = Bwp.DefaultMaxPayload;
    public int AuthTimeoutMs { get; init; } = 1_000;
    public uint PingIntervalMs { get; init; } = 5_000;
    public byte PingMax { get; init; } = 3;
    public string? AuthToken { get; init; }
    public uint AliasMax { get; init; } = 1 << 20;
    public int MaxSubscriptions { get; init; } = 1_024;
    /// <summary>Delivery ring capacity per connection (rounded up to a power of two).</summary>
    public int MaxPendingMsgs { get; init; } = 4_096;
    /// <summary>Byte budget for in-flight deliveries before the connection is declared slow (B10).</summary>
    public long MaxPendingBytes { get; init; } = 8L << 20;
    public Caps Caps { get; init; } = Caps.None;

    /// <summary>post-1.0 NATS ingest bridge: -1 = off, 0 = ephemeral (tests), ≥1 = listen there.
    /// A separate port rather than a detection mode, so the BWP rule "HELLO is the first bytes the
    /// server sends" (PROTOCOL §4) never has to become "wait and guess" (docs/CLUSTERING.md's route-port
    /// reasoning applies verbatim).</summary>
    public int NatsPort { get; init; } = -1;
    /// <summary>post-1.0 WebSocket lane (RFC 6455 transport for BWP): -1 = off, 0 = ephemeral (tests),
    /// ≥1 = listen there. Separate port like <see cref="NatsPort"/>: HTTP Upgrade happens on its own
    /// socket so "HELLO is the first BWP frame" never becomes port-sniffing. Browsers and clients speak
    /// identical BWP frames over WebSocket Binary messages (docs/PROTOCOL.md §13).</summary>
    public int WsPort { get; init; } = -1;
    /// <summary>HTTP request path accepted by the WebSocket listener (query strings ignored).</summary>
    public string WsPath { get; init; } = "/bwp";
    /// <summary>Optional Origin allowlist for browser CSWSH defence (empty = accept any Origin, same
    /// posture as the NATS bridge). When non-empty, a missing or mismatched Origin is refused with 403.</summary>
    public IReadOnlyList<string> WsAllowedOrigins { get; init; } = [];
    /// <summary>Per-send budget on a WebSocket connection before aborting a stalled peer (ms).</summary>
    public int WsSendTimeoutMs { get; init; } = 5_000;
    /// <summary>Ops HTTP port (/varz + /healthz, DESIGN §1 M5): -1 = disabled, 0 = ephemeral.</summary>
    public int OpsPort { get; init; } = -1;

    // ---- M9 route mesh ----------------------------------------------------------------------------

    /// <summary>Peers to DIAL as routes, "host:port" (DESIGN §7: static mesh, no discovery). A node
    /// only needs its own list; the link owner is decided by serverId, not by who listed whom, so
    /// listing each other on both sides is the normal configuration and does not create a duplicate
    /// link (Route.AdoptOwnership).</summary>
    public IReadOnlyList<string> Routes { get; init; } = [];
    /// <summary>Route listener port: -1 = derive <c>Port + 1</c> when <see cref="Routes"/> is set
    /// (no magic 6222), 0 = ephemeral (tests), ≥1 = explicit. Any value ≥ 0 always listens, which is
    /// how a node that is only dialed (never dials) joins a mesh.</summary>
    public int RoutePort { get; init; } = -1;
    /// <summary>The mesh credential (CLUSTERING D3, the user's decision): presented in START and
    /// required of incoming routes. Unset means NO routes — an unauthenticated route lane would hand
    /// a stranger the whole subject universe, so absence is a refusal rather than an open door.</summary>
    public string? RouteToken { get; init; }
    /// <summary>Route redial backoff floor / cap (the M5 client shape, lifted: ×2 per attempt,
    /// capped). Small floor so a mesh converges in milliseconds when nodes start together.</summary>
    public int RouteBackoffMs { get; init; } = 50;
    public int RouteMaxBackoffMs { get; init; } = 2_000;
    /// <summary>B15 hot-path latency histogram (EnqueueRemote fan-out cost). Costs ~2 clock
    /// reads + 2 interlocked adds per delivery; disable only to measure its own overhead.</summary>
    public bool RecordLatency { get; init; } = true;
}


/// <summary>
/// The Bellows server (M2 skeleton, DESIGN.md §7): TCP listener → per-connection <see cref="Conn"/>
/// pair (reader + writer) over native rings and the <see cref="MsgBufPool"/>. M2 routes within a
/// connection (echo); M3 drops the shared registry in and RouteEcho becomes cross-connection fan-out.
/// </summary>
public sealed class Server : IAsyncDisposable
{
    private readonly CancellationTokenSource _cts = new();
    private readonly List<Conn> _conns = [];
    private readonly Lock _connsLock = new();
    private readonly bool _ownsPool;
    private Socket? _listener;
    private Task? _acceptLoop;

    // M9 route mesh: live links (dialed + accepted) and the loops that keep them up.
    private readonly List<Route> _routes = [];
    private readonly Lock _routesLock = new();
    private readonly List<Task> _routeSessions = [];
    private ulong _meshSlots;
    // post-1.0 NATS bridge: text-protocol clients on their own listener.
    private readonly List<NatsConn> _nats = [];
    private readonly Lock _natsLock = new();
    private readonly List<Task> _natsSessions = [];
    private Socket? _natsListener;
    private Task? _natsAcceptLoop;
    private Task? _natsPingLoop;

    // post-1.0 WebSocket lane: RFC 6455 transport into the same Conn session class (engine-independent
    // BCL lane, like the route and NATS-bridge lanes). Conns are NOT in _conns so active_connections and
    // ReactorDump keep their exact historical meanings; ws_clients reports this lane in /varz.
    private sealed class WsClient
    {
        public required Conn Conn { get; init; }
        public required WebSocketTransport Transport { get; init; }
        public Task Session { get; set; } = Task.CompletedTask;
        public int RouterRemoved;
        public int NativeDisposed;
    }
    private readonly List<WsClient> _ws = [];
    private readonly List<Socket> _wsUpgrading = [];
    private readonly Lock _wsLock = new();
    private Socket? _wsListener;
    private Task? _wsAcceptLoop;
    private CancellationTokenSource? _wsCts;
    private Task? _wsSweeper;
    private int _wsActiveCount;

    /// <summary>Bound WebSocket listener port, 0 when the WS lane is off.</summary>
    public int WsEndpoint { get; private set; }
    /// <summary>WebSocket clients attached (including ones mid-BWP-handshake).</summary>
    public int WsConnections
    {
        get { lock (_wsLock) { int n = 0; foreach (WsClient w in _ws) if (!w.Conn.IsClosed) n++; return n; } }
    }

    /// <summary>Bound bridge port, 0 when the bridge is off.</summary>
    public int NatsEndpoint { get; private set; }
    /// <summary>Bridge clients that completed CONNECT.</summary>
    public int NatsConnections
    {
        get { lock (_natsLock) { int n = 0; foreach (var c in _nats) if (!c.IsClosed) n++; return n; } }
    }
    private Socket? _routeListener;
    private Task? _routeAcceptLoop;
    private Task? _meshPingLoop;
    private readonly List<Task> _routeDialers = [];

    public ServerConfig Config { get; }
    public ServerStats Stats { get; } = new();
    public int LiveSubscriptions => Router?.ActiveSubscriptions ?? 0;

    /// <summary>Bound route listener port, 0 when the mesh lane is off (P1; peers dial this).</summary>
    public int RouteEndpoint { get; private set; }
    /// <summary>Links that finished the handshake and were not superseded by the ownership rule.</summary>
    public int RouteCount
    {
        get { lock (_routesLock) { int n = 0; foreach (var r in _routes) if (r.Established) n++; return n; } }
    }

    // M9 mesh observability. These are deliberately tiny wrappers over internal state: the Router and
    // Route types are internal (the library's public surface is Server/client/protocol), and "is my
    // mesh converging" is a question that must be answerable from outside the assembly — by tests now,
    // and by /varz in P5.
    /// <summary>Snapshot rebuilds so far — the DESIGN §13.1 announce-storm risk made measurable.</summary>
    public long MeshRebuilds => Router?.SnapshotRebuilds ?? 0;
    /// <summary>Interest rows this node holds on behalf of peers (what it will forward).</summary>
    public int MeshInterestRows
    {
        get { lock (_routesLock) { int n = 0; foreach (var r in _routes) n += r.InterestRows; return n; } }
    }
    /// <summary>Rows held for ONE subject across every link — the precise "did a peer tell me about x"
    /// probe. HasMatchingSubscriptions cannot answer it: a local subscriber on the same subject makes
    /// that true regardless of the mesh, which is how one of my own tests asserted a tautology and then
    /// reported an unexplained delivery miss.</summary>
    public int MeshRowsFor(string subject)
    {
        lock (_routesLock)
        {
            int n = 0;
            foreach (Route r in _routes)
                n += r.CountInterestFor(subject);
            return n;
        }
    }
    /// <summary>(subject, queue) pairs this node has announced outward, summed over live links.</summary>
    public int MeshAnnouncedRows
    {
        get { lock (_routesLock) { int n = 0; foreach (var r in _routes) n += r.AnnouncedRows; return n; } }
    }

    /// <summary>Drain mode (M5): accepting no new connections, every conn gets CLOSE(Shutdown)
    /// after its delivery backlog; /healthz answers 503. Readers KEEP parsing until the conn
    /// closes — hard-stopping them is StopAsync's job, not drain's (a stopped parse loop
    /// silently drops the very backlog drain promises to deliver).</summary>
    public volatile bool DrainRequested;

    /// <summary>B15: delivery fan-out latency histogram (EnqueueRemote gate→return, µs buckets).</summary>
    internal readonly FixedHistogram HistEnqueue = new();
    private OpsServer? _ops;

    /// <summary>Bound ops port (0 when disabled).</summary>
    public int OpsHttpPort => _ops?.Port ?? 0;

    /// <summary>Reactor introspection for the bake-off; empty for BCL engine.</summary>
    public string ReactorDump()
    {
        if (_reactor is not null)
            return _reactor.DumpStates();
        Conn[] conns;
        lock (_connsLock)
            conns = [.. _conns];
        return string.Join('\n', conns.Select(c => "  " + c.DebugState()));
    }

    /// <summary>Ops/test probe: true when a publish on this subject would currently deliver.
    /// Lets clients/tests confirm subscription registration without a wire-level SUB ack.</summary>
    public bool HasMatchingSubscriptions(string subject) =>
        Router is not null && Router.HasMatchingSubscriptions(System.Text.Encoding.UTF8.GetBytes(subject));
    /// <summary>Native message pool; exposed for leak-canary tests + ops stats (B15).</summary>
    public MsgBufPool Pool { get; }
    internal FrameLimits Limits { get; }
    internal Routing.Router Router { get; private set; } = null!;
    private Task? _sweeper;
    private Bellows.Transport.ReactorServer? _reactor;
    internal volatile bool StoppingRequested;

    public int Port { get; private set; }

    public Server(ServerConfig? config = null, MsgBufPool? pool = null)
    {
        Config = config ?? new ServerConfig();
        _ownsPool = pool is null;
        Pool = pool ?? new MsgBufPool();
        Limits = FrameLimits.ForPayload(Config.MaxPayload);
    }

    public Task StartAsync(IPEndPoint? bind = null)
    {
        Router = new Routing.Router(this);
        if (Config.OpsPort >= 0)
            _ops = new OpsServer(this, new IPEndPoint(IPAddress.Loopback, Config.OpsPort));
        // Mesh lane first: it is engine-independent (BCL on both) and must be listening before a peer
        // dial is likely to arrive, otherwise the first join attempt races our own startup.
        StartRouting();
        // Bridge lane alongside it: same engine independence. NATS clients connect unprompted, so the
        // only ordering that matters is being listening before the first CONNECT arrives.
        StartNatsBridge();
        // WebSocket lane: also engine-independent BCL, for the same reason as the bridge lane.
        StartWebSockets();
        if (Config.Engine == ServerEngine.EpollReactor)
        {
            if (!Anvil.Interop.Os.IsLinux)
                throw new PlatformNotSupportedException("EpollReactor engine is Linux-only (B5b spike)");
            int workers = Config.WorkerCount > 0 ? Config.WorkerCount : Math.Min(8, Environment.ProcessorCount);
            _reactor = new Bellows.Transport.ReactorServer(this, workers);
            _reactor.Start(bind ?? new IPEndPoint(IPAddress.Loopback, Config.Port));
            Port = _reactor.Port;
            return Task.CompletedTask;
        }
        _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _listener.Bind(bind ?? new IPEndPoint(IPAddress.Loopback, Config.Port));
        _listener.Listen(512);
        Port = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        _acceptLoop = AcceptLoopAsync(_cts.Token);
        _sweeper = SweepLoopAsync(_cts.Token);
        return Task.CompletedTask;
    }

    private async Task SweepLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try { await Task.Delay(1000, ct); } catch (OperationCanceledException) { return; }
            Router.SweepRetired();
        }
    }

    /// <summary>M9 P4 — route liveness. DESIGN §15 makes the heartbeat a first-class requirement, and
    /// §24/OPS record that NO interval sender existed anywhere before this (the server answered PING
    /// and discarded PONG behind a stale "lands with M5" comment), so the sender is new; what was
    /// "lifted from M5" is the reconnect/redial loop shape around it.
    ///
    /// One supervisor task per server rather than a timer per link: the mesh is small, the tick is
    /// coarse, and a per-link timer is a allocation + threadpool churn multiplied by flap count.
    /// Semantics per §7: age since last PONG beyond interval × pingMax ⇒ the link is dead → CLOSE
    /// (HEARTBEAT_MISSED) + force the socket down; the dial loop redials and RouteEstablished replays
    /// the full interest set. Pings ride the link's own delivery lane, so a PONG behind a backlog is
    /// proof of draining rather than of a live process.</summary>
    private async Task MeshPingLoopAsync(CancellationToken ct)
    {
        const int tickMs = 200;
        while (!ct.IsCancellationRequested)
        {
            try { await Task.Delay(tickMs, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            long now = Environment.TickCount64;
            Route[] routes;
            lock (_routesLock)
                routes = [.. _routes];
            foreach (Route r in routes)
            {
                if (!r.Established)
                    continue;
                uint iv = r.PingIntervalMs;
                if (iv == 0)
                    continue;
                long age = now - r.LastPongMs;
                long budget = (long)iv * Math.Max(1, (int)r.PingMax);
                if (age > budget)
                {
                    r.TearHeartbeatMissed();
                    continue;
                }
                if (age >= iv)
                    r.SendPing();
            }
        }
    }

    /// <summary>Drop every live mesh link on purpose (operator bounce, and the 100× flap gate's lever).
    /// Ownership is unchanged, so the dialing side re-dials and both sides replay interest — the same
    /// path a real partition/heal takes.</summary>
    public int DropMeshLinks(string reason = "operator")
    {
        Route[] routes;
        lock (_routesLock)
            routes = [.. _routes];
        int dropped = 0;
        foreach (Route r in routes)
        {
            if (!r.Established)
                continue;
            r.BuildMeshTear(reason);
            dropped++;
        }
        return dropped;
    }

    // ---- M9 route mesh supervisor -------------------------------------------------------------------

    /// <summary>Starts the route listener and one redial loop per configured peer. Called from
    /// StartAsync BEFORE the engine branch, because the mesh lane is BCL on BOTH engines: routes are
    /// few, long-lived and server-owned, while the engine decision (B16) is about client fan-out.
    /// A route is an IDeliveryTarget, so a reactor server fans out into these lanes unchanged.</summary>
    /// <summary>Start the NATS bridge listener + prober. Called from StartAsync like StartRouting, for
    /// the same reason: the bridge lane is engine-independent BCL, so a reactor server can still serve
    /// nats.go clients while its own client fan-out stays on the reactor.</summary>
    private void StartNatsBridge()
    {
        if (Config.NatsPort < 0)
            return;
        _natsListener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _natsListener.Bind(new IPEndPoint(IPAddress.Any, Config.NatsPort));
        _natsListener.Listen(512);
        NatsEndpoint = ((IPEndPoint)_natsListener.LocalEndPoint!).Port;
        _natsAcceptLoop = NatsAcceptLoopAsync(_cts.Token);
        _natsPingLoop = NatsPingLoopAsync(_cts.Token);
    }

    private async Task NatsAcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            Socket sock;
            try { sock = await _natsListener!.AcceptAsync(ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { break; }
            sock.NoDelay = true;
            var conn = new NatsConn(this, new Bellows.Transport.SocketTransport(sock));
            Task session = FinishNatsAsync(conn);
            lock (_natsLock)
            {
                _nats.Add(conn);
                _natsSessions.Add(session);
            }
        }
    }

    private async Task FinishNatsAsync(NatsConn conn)
    {
        await conn.RunAsync(_cts.Token).ConfigureAwait(false);
        lock (_natsLock)
        {
            _nats.Remove(conn);
            _natsSessions.RemoveAll(t => t.IsCompleted);
        }
        // Rows leave the router before anything else is released: they are the only thing that still
        // treats this lane as a delivery target. M9 learned the inverse ordering the hard way.
        Router.RemoveConn(conn);
    }

    /// <summary>NATS servers PING their clients; a client that stops answering is gone, and its
    /// subscriptions must be released rather than kept as a zombie quietly absorbing fan-out. One
    /// missed PING is a hiccup, so the budget is deliberately generous.</summary>
    private async Task NatsPingLoopAsync(CancellationToken ct)
    {
        int interval = (int)Math.Max(1000u, Config.PingIntervalMs);
        long budget = interval * 4L;
        while (!ct.IsCancellationRequested)
        {
            try { await Task.Delay(interval, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
            NatsConn[] conns;
            lock (_natsLock)
                conns = [.. _nats];
            long now = Environment.TickCount64;
            foreach (NatsConn c in conns)
            {
                if (c.IsClosed)
                    continue;
                if (now - c.LastPongMs > budget)
                {
                    c.TearStale();
                    continue;
                }
                c.SendPing();
            }
        }
    }

    internal void NatsClientJoined(NatsConn conn) => _ = conn;  // hook kept for $SYS telemetry (post-1.0 #4)

    /// <summary>Bridge introspection, mirroring RoutesDump: "why is this client not getting traffic"
    /// must be answerable without attaching a debugger to a container.</summary>
    public string NatsDump()
    {
        NatsConn[] conns;
        lock (_natsLock)
            conns = [.. _nats];
        return string.Join('\n', conns.Select(c => "  " + c.DebugState()));
    }

    // ---- post-1.0 WebSocket lane ----------------------------------------------------------------

    private void StartWebSockets()
    {
        if (Config.WsPort < 0)
            return;
        if (string.IsNullOrEmpty(Config.WsPath) || Config.WsPath[0] != '/' ||
            Config.WsPath.Any(c => char.IsWhiteSpace(c) || char.IsControl(c)))
        {
            throw new InvalidOperationException(
                $"invalid WsPath '{Config.WsPath}': must start with '/' and contain no whitespace or control characters");
        }

        _wsCts = new CancellationTokenSource();
        _wsListener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _wsListener.Bind(new IPEndPoint(IPAddress.Any, Config.WsPort));
        _wsListener.Listen(512);
        WsEndpoint = ((IPEndPoint)_wsListener.LocalEndPoint!).Port;
        _wsAcceptLoop = WsAcceptLoopAsync(_wsCts.Token);
        // BCL StartAsync starts _sweeper on the BCL engine branch only. On EpollReactor this lane's
        // Conn delivery rings still retire through Router.SweepRetired, so run the same sweeper loop
        // (idempotent under Router's lock) on this lane's own token and join it in StopWebSocketsAsync.
        if (Config.Engine == ServerEngine.EpollReactor)
            _wsSweeper = SweepLoopAsync(_wsCts.Token);
    }

    private async Task WsAcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            Socket sock;
            try { sock = await _wsListener!.AcceptAsync(ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { break; }
            catch (ObjectDisposedException) { break; }

            sock.NoDelay = true;
            lock (_wsLock)
            {
                if (ct.IsCancellationRequested || StoppingRequested || DrainRequested)
                {
                    try { sock.Close(0); } catch { }
                    if (ct.IsCancellationRequested) return;
                    continue;
                }
                _wsUpgrading.Add(sock);
            }
            // Never await HTTP upgrade inline on the accept loop: a slow-loris header trickle must
            // not block other WebSocket clients from being accepted.
            _ = HandleWsUpgradeAsync(sock, ct);
        }
    }

    private async Task HandleWsUpgradeAsync(Socket sock, CancellationToken ct)
    {
        WebSocketTransport? transport = null;
        try
        {
            transport = await WebSocketUpgrade.TryUpgradeAsync(
                sock, Config.WsPath, Config.WsAllowedOrigins, 8192,
                Math.Max(2_000, Config.AuthTimeoutMs * 4), Config.WsSendTimeoutMs, ct).ConfigureAwait(false);
        }
        catch
        {
            transport = null;
        }
        finally
        {
            lock (_wsLock) _wsUpgrading.Remove(sock);
        }

        if (transport is null)
        {
            try { sock.Dispose(); } catch { }
            return;
        }

        var conn = new Conn(this, transport, Pool);
        var entry = new WsClient { Conn = conn, Transport = transport };
        var (reader, writer) = conn.Start();
        Task session = Task.WhenAll(reader, writer);
        entry.Session = session;

        bool rejectedByDrain = false;
        lock (_wsLock)
        {
            if (ct.IsCancellationRequested || StoppingRequested)
            {
                rejectedByDrain = true;
            }
            else
            {
                _ws.Add(entry);
                Interlocked.Increment(ref _wsActiveCount);
            }
        }
        if (rejectedByDrain)
        {
            conn.Abort();
            await CompleteWsCoreAsync(entry, session).ConfigureAwait(false);
            return;
        }
        if (DrainRequested)
            conn.DrainClose();

        _ = CompleteWsCoreAsync(entry, session);
    }

    private async Task CompleteWsCoreAsync(WsClient entry, Task session)
    {
        try { await session.ConfigureAwait(false); }
        catch { /* Conn loops handle their own faults; never fault this continuation */ }

        RemoveWsFromList(entry);
        RetireWsRouterOnce(entry);
        if (session.IsCompleted && Interlocked.CompareExchange(ref entry.NativeDisposed, 1, 0) == 0)
            entry.Conn.DisposeNative();
        await entry.Transport.DisposeAsync().ConfigureAwait(false);
    }

    private void RemoveWsFromList(WsClient entry)
    {
        lock (_wsLock)
        {
            if (_ws.Remove(entry))
                Interlocked.Decrement(ref _wsActiveCount);
        }
    }

    private void RetireWsRouterOnce(WsClient entry)
    {
        if (Interlocked.CompareExchange(ref entry.RouterRemoved, 1, 0) != 0)
            return;
        // Rows leave the router before any native teardown or Router disposal: identical rule to
        // BCL Finish and Nats finish. Delivery-ring disposal stays with Router's sweeper protocol.
        Router.RemoveConn(entry.Conn);
    }

    private async Task StopWebSocketsAsync()
    {
        Socket? listener;
        CancellationTokenSource? cts;
        lock (_wsLock)
        {
            listener = _wsListener;
            cts = _wsCts;
            _wsListener = null;
            _wsCts = null;
        }
        if (listener is null && cts is null && _wsAcceptLoop is null)
            return; // WS lane never enabled — zero touch on legacy StopAsync

        try { listener?.Close(); } catch { }
        try { cts?.Cancel(); } catch { }

        Task? acceptTask = _wsAcceptLoop;
        Task? sweeperTask = _wsSweeper;
        WsClient[] conns;
        Socket[] upgrading;
        lock (_wsLock)
        {
            conns = [.. _ws];
            upgrading = [.. _wsUpgrading];
        }
        foreach (Socket s in upgrading)
            try { s.Close(0); } catch { }

        foreach (WsClient w in conns)
            w.Conn.Abort();

        var tasks = new List<Task>();
        if (acceptTask is not null) tasks.Add(acceptTask);
        tasks.AddRange(conns.Select(w => w.Session));
        if (tasks.Count > 0)
        {
            try { await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false); }
            catch (Exception) { }
        }

        // Ensure every session had Router.RemoveConn called (once!) while Router is still fully alive,
        // before StopAsync reaches Router.DisposeRetired()/Router.Dispose()/Pool.Dispose().
        foreach (WsClient w in conns)
        {
            RemoveWsFromList(w);
            RetireWsRouterOnce(w);
            w.Transport.Abort();
            if (w.Session.IsCompleted && Interlocked.CompareExchange(ref w.NativeDisposed, 1, 0) == 0)
                w.Conn.DisposeNative();
        }

        if (sweeperTask is not null)
        {
            try { await sweeperTask.ConfigureAwait(false); }
            catch (Exception) { }
        }
        cts?.Dispose();
    }

    private void StartRouting()
    {
        int? port = Config.RoutePort switch
        {
            >= 0 => Config.RoutePort,
            _ => Config.Routes.Count > 0 ? Config.Port + 1 : null,
        };
        if (port is null)
            return;
        if (string.IsNullOrEmpty(Config.RouteToken))
        {
            // Loud refusal, not a silent open lane: dialing or listening without a credential means
            // any TCP peer could join the mesh and learn every subject in it (CLUSTERING D3).
            throw new InvalidOperationException(
                "routing needs a route credential: set RouteToken (--route-token / BELLOWS_ROUTE_TOKEN)");
        }
        _routeListener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _routeListener.Bind(new IPEndPoint(IPAddress.Any, port.Value));
        _routeListener.Listen(64); // mesh-sized: one slot per peer, backlog is never deep
        RouteEndpoint = ((IPEndPoint)_routeListener.LocalEndPoint!).Port;
        _routeAcceptLoop = RouteAcceptLoopAsync(_cts.Token);
        _meshPingLoop = MeshPingLoopAsync(_cts.Token);
        foreach (string peer in Config.Routes)
            _routeDialers.Add(DialLoopAsync(peer, _cts.Token));
    }

    private async Task RouteAcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            Socket sock;
            try { sock = await _routeListener!.AcceptAsync(ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { break; }
            sock.NoDelay = true;
            var route = new Route(this, new SocketTransport(sock), outgoing: false);
            AddRoute(route);
            StartRouteSession(route);
        }
    }

    /// <summary>Dial-and-keep loop, same shape as the M5 client reconnect machine it was lifted from
    /// (docs/CLUSTERING.md §2): exponential backoff capped at RouteMaxBackoffMs, and — the part the
    /// client has no equivalent of — a link that was SUPERSEDED by the ownership rule waits the full
    /// cap, because this side must not win a link the peer owns; it only takes over if the peer dies.</summary>
    private async Task DialLoopAsync(string peer, CancellationToken ct)
    {
        var backoff = TimeSpan.FromMilliseconds(Config.RouteBackoffMs);
        while (!ct.IsCancellationRequested)
        {
            Route? route = null;
            try
            {
                string[] parts = peer.Split(':', 2);
                string host = parts.Length > 1 ? parts[0] : peer;
                int port = parts.Length > 1 ? int.Parse(parts[1]) : Config.Port + 1;
                var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
                using (var connectCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
                {
                    connectCts.CancelAfter(TimeSpan.FromMilliseconds(Math.Max(200, Config.AuthTimeoutMs)));
                    await sock.ConnectAsync(host, port, connectCts.Token).ConfigureAwait(false);
                }
                route = new Route(this, new SocketTransport(sock), outgoing: true);
                AddRoute(route);
                string why = await RouteTaskAsync(route).ConfigureAwait(false);
                // Superseded/refused links are not faults: they mean the other side owns the pair.
                backoff = why.StartsWith("route superseded", StringComparison.Ordinal)
                    ? TimeSpan.FromMilliseconds(Config.RouteMaxBackoffMs)
                    : TimeSpan.FromMilliseconds(Config.RouteBackoffMs);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception)
            {
                route?.RequestClose("dial failed");
                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, Config.RouteMaxBackoffMs * TimeSpan.TicksPerMillisecond));
            }
            try { await Task.Delay(backoff, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }
        }
    }

    /// <summary>Runs one route session and retires it. Join-before-teardown is the memory-model §1
    /// rule the client path uses: the writer lane must be gone before the delivery ring is disposed,
    /// otherwise an in-flight EnqueueRemote can publish into a disposed ring.</summary>
    private async Task<string> RouteTaskAsync(Route route)
    {
        string why = await route.RunAsync(_cts.Token).ConfigureAwait(false);
        FinishRoute(route);
        return why;
    }

    /// <summary>Every session task is TRACKED. The accept path used to fire-and-forget, which meant
    /// StopAsync could reach Pool.Dispose() while an accepted route was still parked on its socket —
    /// that task then released a handle whose chunk had just been freed, i.e. an AccessViolation in
    /// MsgBufPool.Release that only showed up at process shutdown (and only sometimes).</summary>
    private void StartRouteSession(Route route)
    {
        var t = RouteTaskAsync(route);
        lock (_routesLock)
            _routeSessions.Add(t);
    }

    private void AddRoute(Route route)
    {
        route.MeshSlot = AcquireMeshSlot();
        lock (_routesLock)
            _routes.Add(route);
    }

    /// <summary>Per-publish mesh mask needs one distinct bit per live link (§13.1 dedupe + the loop
    /// filter are the same mask). 64 concurrent links is the coverage; beyond that a link gets -1 and
    /// simply always forwards — duplicated bytes rather than a lost message, and past the scale a
    /// static full mesh is meant for anyway (mesh size n ⇒ n×(n-1)/2 links).</summary>
    private int AcquireMeshSlot()
    {
        lock (_routesLock)
        {
            ulong free = ~_meshSlots;
            if (free == 0)
                return -1;
            int bit = System.Numerics.BitOperations.TrailingZeroCount(free);
            _meshSlots |= 1UL << bit;
            return bit;
        }
    }

    private void FinishRoute(Route route)
    {
        int slot = route.MeshSlot;
        route.MeshSlot = -1;
        lock (_routesLock)
            _routes.Remove(route);
        // Interest rows this peer announced retire with the link; the sweeper settles the ring
        // (RetireDelivery waits the mini-epoch gate out) exactly as it does for client conns.
        Router.RemoveConn(route);
        // Slot released LAST, and only after RemoveConn: a publisher that captured the previous
        // snapshot may still be consulting this bit, so handing the bit to a fresh link before those
        // rows left every reachable snapshot could suppress a leg. The residual window (one in-flight
        // publish during a flap) sits inside the documented loss bound — DESIGN §7's kill -9 gate is
        // "loss <= in-flight window", and at-most-once promises nothing to a peer that is leaving.
        if (slot >= 0)
        {
            lock (_routesLock)
                _meshSlots &= ~(1UL << slot);
        }
        // NB: deliberately NOT Stats.ActiveConnections — that counter is the client lane's, /varz
        // publishes it as `active_connections`, and StopAsync waits on it to drain client backlogs.
        // Counting mesh links there made every shutdown burn the full 5 s client deadline waiting on
        // a peer that has nothing to drain, and reported routes as clients. Mesh size is RouteCount.
    }

    /// <summary>M9 P2 hook: local interest changed → tell every live route. Called outside the router's
    /// writer lock (see Router.FlushMesh) and must never block: Route.Announce only encodes and
    /// enqueues onto that peer's own delivery lane.</summary>
    internal void AnnounceMesh(bool present, string subject, string? queue, int count)
    {
        lock (_routesLock)
        {
            foreach (Route r in _routes)
                if (r.Established)
                    r.Announce(subject, queue, present, count);
        }
    }

    /// <summary>M9 P2: a route that just completed the handshake (first join, or a re-dial after a
    /// flap) replays the CURRENT local interest set. Without this, a subscription that predates the
    /// link is invisible mesh-wide forever — the exact failure M5's replay-on-reconnect exists to
    /// prevent, promoted to server↔server (docs/CLUSTERING.md D6).</summary>
    internal void RouteEstablished(Route route)
    {
        // Full replay on join/reconnect (D6): absolute counts, so a group of 4 members is announced as
        // a weight of 4 rather than as presence — the peer's leg must carry the real membership.
        foreach ((string subject, string? queue) in Router.LocalInterest())
            route.Announce(subject, queue, present: true, Router.LocalInterestCount(subject, queue));
    }

    /// <summary>Mesh introspection (also the P1 test handle): one line per link.</summary>
    public string RoutesDump()
    {
        Route[] routes;
        lock (_routesLock)
            routes = [.. _routes];
        return string.Join('\n', routes.Select(r => "  " + r.DebugState()));
    }

    /// <summary>M9 ops surface: the route table as JSON, hand-rolled like the rest of /varz (no
    /// reflection, B10 trim discipline). Includes links that never completed the handshake — "why is
    /// my mesh missing a peer" is exactly the question that needs to see a peer stuck in the handshake
    /// or a superseded dial, and a table of only healthy links would answer it wrongly.</summary>
    internal string RouteTableJson()
    {
        Route[] routes;
        lock (_routesLock)
            routes = [.. _routes];
        long now = Environment.TickCount64;
        var sb = new System.Text.StringBuilder(256);
        sb.Append('[');
        for (int i = 0; i < routes.Length; i++)
        {
            Route r = routes[i];
            bool up = r.Established;
            sb.Append("{\"id\":\"").Append(Esc(r.PeerId ?? "-")).Append('"')
              .Append(",\"dir\":\"").Append(r.Outgoing ? "out" : "in").Append('"')
              .Append(",\"up\":").Append(up ? "true" : "false")
              .Append(",\"up_ms\":").Append(up ? (now - r.SinceMs).ToString() : "0")
              .Append(",\"heartbeat_age_ms\":").Append(up ? (now - r.LastPongMs).ToString() : "-1")
              .Append(",\"interest\":").Append(r.InterestRows.ToString())
              .Append(",\"peer_aliases\":").Append(r.PeerAliasRows.ToString())
              .Append('}');
            if (i + 1 < routes.Length)
                sb.Append(',');
        }
        sb.Append(']');
        return sb.ToString();

        static string Esc(string v) => v.Replace("\\", "\\\\").Replace("\"", "\\\"");
    }

    /// <summary>Stop the bridge: close the listener, ask each client to unwind, join with a bounded
    /// wait — and never reach Pool.Dispose() before those sessions are gone.</summary>
    private async Task StopNatsBridgeAsync()
    {
        if (_natsListener is null && _natsAcceptLoop is null)
            return;
        _natsListener?.Close();
        _natsListener = null;
        NatsConn[] conns;
        Task[] sessions;
        lock (_natsLock)
        {
            conns = [.. _nats];
            sessions = [.. _natsSessions];
            _natsSessions.Clear();
        }
        foreach (NatsConn c in conns)
            c.RequestClose("server shutting down");
        try { await Task.WhenAll(sessions).WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false); }
        catch (Exception) { }
    }

    /// <summary>Tear the mesh lane: stop accepting, CLOSE every link, join the supervisor loops with a
    /// bounded wait. Idempotent — StopAsync can be reached from DisposeAsync after DrainAsync.</summary>
    private async Task StopRoutingAsync()
    {
        if (_routeListener is null && _routeAcceptLoop is null && _routeDialers.Count == 0)
            return;
        _cts.Cancel();
        _routeListener?.Close();   // Close (not Dispose): unblocks the pending accept without racing it
        _routeListener = null;

        Route[] routes;
        Task[] sessions;
        lock (_routesLock)
        {
            routes = [.. _routes];
            sessions = [.. _routeSessions];
        }
        foreach (Route r in routes)
            r.RequestClose("server shutting down");
        // Then FORCE the sockets down. A polite CLOSE is not enough for a clean shutdown: RunAsync parks
        // on ReceiveAsync/SendAsync, and if StopAsync reaches Pool.Dispose() with a session still alive
        // its writer releases handles whose chunks are about to be freed — the AccessViolation this
        // prevents. Abort makes every parked await fault, so each session unwinds on its own thread.
        foreach (Route r in routes)
            r.Abort();

        var tasks = new List<Task>(sessions.Length + _routeDialers.Count + 2);
        tasks.AddRange(sessions);
        if (_routeAcceptLoop is not null) tasks.Add(_routeAcceptLoop);
        if (_meshPingLoop is not null) tasks.Add(_meshPingLoop);
        tasks.AddRange(_routeDialers);
        lock (_routesLock)
            _routeSessions.Clear();
        _routeDialers.Clear();
        try { await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false); }
        catch (OperationCanceledException) { }
        catch (TimeoutException)
        {
            // A supervisor loop that will not join is a bug worth seeing, but never one that hangs a
            // shutdown (the drain-rc=0 gate is the contract here, not a parked dialer).
            Console.Error.WriteLine("bellows: route supervisor loops did not join within 3 s");
        }
        catch (Exception) { }
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            Socket sock;
            try
            {
                sock = await _listener!.AcceptAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch (SocketException) { break; }
            sock.NoDelay = true;

            Interlocked.Increment(ref Stats.ConnectionsAccepted);
            Interlocked.Increment(ref Stats.ActiveConnections);
            var conn = new Conn(this, new SocketTransport(sock), Pool);
            var (reader, writer) = conn.Start();
            lock (_connsLock)
                _conns.Add(conn);
            _ = Task.WhenAll(reader, writer).ContinueWith(_ => Finish(conn), TaskScheduler.Default);
        }
    }

    private void Finish(Conn conn)
    {
        // join-before-dispose (memory-model §1): both tasks completed → native teardown is safe
        lock (_connsLock)
            _conns.Remove(conn);
        Router.RemoveConn(conn); // retire + snapshot update before any native teardown
        conn.DisposeNative();
        Interlocked.Decrement(ref Stats.ActiveConnections);
    }

    /// <summary>Graceful-ish stop for M2 (drain discipline per DESIGN §1 product list): close all
    /// conns with SHUTDOWN, bounded join, then release the pool.</summary>
    public async Task StopAsync()
    {
        StoppingRequested = true;
        if (_ops is not null)
        {
            await _ops.DisposeAsync().ConfigureAwait(false);
            _ops = null;
        }
        await StopNatsBridgeAsync().ConfigureAwait(false);
        await StopRoutingAsync().ConfigureAwait(false);
        await StopWebSocketsAsync().ConfigureAwait(false);
        if (_reactor is not null)
        {
            _reactor.Stop();
            _reactor.Dispose();
            _reactor = null;
            Router.DisposeRetired();
            Router.Dispose();
            if (_ownsPool)
                Pool.Dispose();
            return;
        }
        _cts.Cancel();
        _listener?.Dispose();
        try
        {
            if (_acceptLoop is not null)
                await _acceptLoop.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }

        Conn[] conns;
        lock (_connsLock)
            conns = [.. _conns];
        foreach (var c in conns)
            c.Abort();

        var deadline = Task.Delay(TimeSpan.FromSeconds(5));
        while (Volatile.Read(ref Stats.ActiveConnections) > 0 && !deadline.IsCompleted)
            await Task.WhenAny(Task.Delay(25), deadline).ConfigureAwait(false);

        // flush retired rings (both reader+writer joined, so gate drains are trivially complete)
        Router.DisposeRetired();
        try
        {
            if (_sweeper is not null)
                await _sweeper;
        }
        catch (OperationCanceledException)
        {
        }
        Router.Dispose();
        if (_ownsPool)
            Pool.Dispose();
    }

    /// <summary>Graceful drain (M5): stop accepting, CLOSE(Shutdown) every conn AFTER its
    /// delivery backlog drains, join within <paramref name="budget"/>, then full stop. Clients
    /// with AutoReconnect re-establish elsewhere; the wire carries the reason (§7 table).</summary>
    public async Task DrainAsync(TimeSpan budget)
    {
        DrainRequested = true;
        // WS lane is BCL on both engines: stop new WS accepts and drain live WS conns here so both
        // BCL and EpollReactor servers drain WebSocket clients before StopAsync force-aborts stragglers.
        try { _wsListener?.Close(); } catch { }
        WsClient[] wsConns;
        lock (_wsLock) wsConns = [.. _ws];
        foreach (WsClient w in wsConns) w.Conn.DrainClose();

        if (Config.Engine == ServerEngine.EpollReactor)
        {
            _reactor?.StopAccept();
            _reactor?.DrainAll();
        }
        else
        {
            _cts.Cancel(); // stop accepting
            Conn[] conns;
            lock (_connsLock)
                conns = [.. _conns];
            foreach (var c in conns)
                c.DrainClose();
        }
        var deadline = Environment.TickCount64 + Math.Max(1, (long)budget.TotalMilliseconds);
        // When WS is off _wsActiveCount is 0 — this reduces to the exact historical loop condition.
        while ((Volatile.Read(ref Stats.ActiveConnections) > 0 || Volatile.Read(ref _wsActiveCount) > 0) &&
               Environment.TickCount64 < deadline)
            await Task.Delay(25).ConfigureAwait(false);
        await StopAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);

    // counter helpers (keeps Interlocked call-sites tidy in Conn)
    internal void CountProtocolError() => Interlocked.Add(ref Stats.ProtocolErrorCloses, 1);
    internal void CountSlowConsumer() => Interlocked.Add(ref Stats.SlowConsumerCloses, 1);
    internal void CountControlDrop() => Interlocked.Add(ref Stats.ControlFrameDrops, 1);
}
