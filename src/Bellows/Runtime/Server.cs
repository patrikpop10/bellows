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
    /// <summary>Ops HTTP port (/varz + /healthz, DESIGN §1 M5): -1 = disabled, 0 = ephemeral.</summary>
    public int OpsPort { get; init; } = -1;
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
    private readonly object _connsLock = new();
    private readonly bool _ownsPool;
    private Socket? _listener;
    private Task? _acceptLoop;

    public ServerConfig Config { get; }
    public ServerStats Stats { get; } = new();
    public int LiveSubscriptions => Router?.ActiveSubscriptions ?? 0;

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
        while (Volatile.Read(ref Stats.ActiveConnections) > 0 && Environment.TickCount64 < deadline)
            await Task.Delay(25).ConfigureAwait(false);
        await StopAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);

    // counter helpers (keeps Interlocked call-sites tidy in Conn)
    internal void CountProtocolError() => Interlocked.Add(ref Stats.ProtocolErrorCloses, 1);
    internal void CountSlowConsumer() => Interlocked.Add(ref Stats.SlowConsumerCloses, 1);
    internal void CountControlDrop() => Interlocked.Add(ref Stats.ControlFrameDrops, 1);
}
