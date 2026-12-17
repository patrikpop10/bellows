using System.Net;
using System.Net.Sockets;
using Bellows.Protocol.Wire;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>Server configuration (CLI/config-file story lands at M5; these are the v0 knobs).</summary>
public sealed record ServerConfig
{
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
}

/// <summary>Interlocked counters (DESIGN.md B15) — read with Volatile/`Snapshot`, never torn.</summary>
public sealed class ServerStats
{
    public long ConnectionsAccepted;
    public long ActiveConnections;
    public long Publishes;
    public long Delivered;
    public long Subscriptions;
    public long BytesIn;
    public long BytesOut;
    public long SlowConsumerCloses;
    public long ProtocolErrorCloses;
    public long AuthTimeouts;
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

    /// <summary>Ops/test probe: true when a publish on this subject would currently deliver.
    /// Lets clients/tests confirm subscription registration without a wire-level SUB ack.</summary>
    public bool HasMatchingSubscriptions(string subject) =>
        Router is not null && Router.HasMatchingSubscriptions(System.Text.Encoding.UTF8.GetBytes(subject));
    /// <summary>Native message pool; exposed for leak-canary tests + ops stats (B15).</summary>
    public MsgBufPool Pool { get; }
    internal FrameLimits Limits { get; }
    internal Routing.Router Router { get; private set; } = null!;
    private Task? _sweeper;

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
        _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _listener.Bind(bind ?? new IPEndPoint(IPAddress.Loopback, Config.Port));
        _listener.Listen(512);
        Router = new Routing.Router(this);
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

    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);

    // counter helpers (keeps Interlocked call-sites tidy in Conn)
    internal void CountProtocolError() => Interlocked.Add(ref Stats.ProtocolErrorCloses, 1);
    internal void CountSlowConsumer() => Interlocked.Add(ref Stats.SlowConsumerCloses, 1);
}
