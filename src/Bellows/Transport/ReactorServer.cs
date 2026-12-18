using System.Net;
using Anvil.Interop;
using Bellows.Runtime;

namespace Bellows.Transport;

/// <summary>
/// M4 B5b bake-off engine host: N <see cref="ReactorWorker"/> threads, one SO_REUSEPORT listener
/// each (kernel load-balances accepts), all sharing the server's Router/Pool/Stats. Linux-only
/// spike kept protocol-identical to the BCL engine; DESIGN §20 records which engine survives.
/// </summary>
internal sealed unsafe class ReactorServer : IDisposable
{
    public const int EpollEventKind = 0;
    public const int ListenerKind = 1;
    public const int EventfdKind = 2;

    private readonly Server _server;
    private readonly ReactorWorker[] _workers;
    private int _nextWorker;
    private int _connSeq;

    public int Port { get; private set; }
    public IPEndPoint? Bind { get; private set; }

    public ReactorServer(Server server, int workerCount)
    {
        _server = server;
        _workers = new ReactorWorker[Math.Max(1, workerCount)];
    }

    public void Start(IPEndPoint bind)
    {
        int port = bind.Port == 0 ? ProbeFreePort(bind) : bind.Port;
        Port = port;
        Bind = new IPEndPoint(bind.Address, port);
        for (int i = 0; i < _workers.Length; i++)
        {
            var worker = new ReactorWorker(this, i);
            _workers[i] = worker;
            worker.Start(Bind);
        }
    }

    internal Server Server => _server;
    internal ReactorWorker PickWorker() => _workers[(_nextWorker = (_nextWorker + 1) % _workers.Length)];
    internal int NextConnId() => Interlocked.Increment(ref _connSeq);

    /// <summary>Optional worker pinning (B5b knob, ServerConfig.PinWorkers).</summary>
    internal bool TryPin(int workerIndex)
    {
        if (!_server.Config.PinWorkers || !Os.IsLinux)
            return false;
        int cpu = workerIndex % Environment.ProcessorCount;
        ulong* set = stackalloc ulong[16]; // cpu_set_t: 1024 bits
        set[cpu / 64] = 1UL << (cpu % 64);
        return Native.PthreadSetaffinity(Native.PthreadSelf(), 128, set) == 0;
    }

    private static int ProbeFreePort(IPEndPoint bind)
    {
        int fd = Native.socket(Native.AF_INET, Native.SOCK_STREAM, 0);
        if (fd < 0)
            throw new InvalidOperationException("probe socket() failed");
        int one = 1;
        Native.setsockopt(fd, Native.SolSocket, 2, (byte*)&one, 4); // SO_REUSEADDR
        var addr = new Native.SockAddrIn
        {
            SinFamily = Native.AF_INET,
            SinPort = 0,
            SinAddr = bind.Address.Equals(IPAddress.Any) ? 0u : ToU32Loopback(),
        };
        int len = sizeof(Native.SockAddrIn);
        if (Native.bind(fd, &addr, len) != 0)
        {
            Native.close(fd);
            throw new InvalidOperationException($"probe bind() failed: {Native.LastErr}");
        }
        var bound = new Native.SockAddrIn();
        int bl = sizeof(Native.SockAddrIn);
        if (Native.GetSockName(fd, &bound, &bl) != 0)
        {
            Native.close(fd);
            throw new InvalidOperationException("getsockname failed");
        }
        Native.close(fd);
        return Native.HostToNetworkShort(bound.SinPort);
    }

    private static uint ToU32Loopback() => 0x0100007F; // 127.0.0.1 in host byte order on LE

    public string DumpStates()
    {
        var sb = new System.Text.StringBuilder();
        for (int i = 0; i < _workers.Length; i++)
            sb.Append($"[worker {i}] tick={_workers[i]?.Tick}\n");
        foreach (var w in _workers)
            w?.DumpStates(sb);
        return sb.ToString();
    }

    /// <summary>M5 drain: workers keep serving existing conns but accept no new ones (the
    /// listener fds leave the picture entirely — closing them unregisters from epoll).</summary>
    public void StopAccept()
    {
        foreach (var w in _workers)
            w?.CloseListener();
    }

    /// <summary>M5 drain: CLOSE(Shutdown) intent on every conn — each owner flushes its backlog
    /// first, then tears down (the existing policy-close ordering, invoked deliberately).</summary>
    public void DrainAll()
    {
        foreach (var w in _workers)
            w?.DrainConns();
    }

    public void Stop()
    {
        foreach (var w in _workers)
            w?.SignalStop();
        foreach (var w in _workers)
            w?.Join();
        foreach (var w in _workers)
            w?.Dispose();
    }

    public void Dispose()
    {
        foreach (var w in _workers)
            w?.Dispose();
    }
}
