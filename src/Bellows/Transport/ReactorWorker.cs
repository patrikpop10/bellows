using System.Net;
using System.Runtime.InteropServices;
using Anvil.Collections;
using System.Runtime.CompilerServices;
using Bellows.Protocol.Wire;
using Anvil.Interop;
using Anvil.Memory;
using Bellows.Runtime;

namespace Bellows.Transport;

/// <summary>
/// One epoll worker loop (M4 B5b spike). Owns: its epoll set, one eventfd (cross-thread wake),
/// one SO_REUSEPORT listener (kernel load-balances accepts across workers), and every connection
/// accepted on it. Connection state (ReactorConn) is single-threaded per worker; the ONLY
/// cross-thread entry points are <see cref="Notify"/> (from a publisher on any worker) and
/// <see cref="SignalStop"/>.
/// </summary>
internal sealed unsafe class ReactorWorker : IDisposable
{
    private const int MaxEvents = 512;
    private const int NotifyCapacity = 1 << 14;
    private const int SoReusePort = 15;
    private const int SoReuseAddr = 2;

    private readonly ReactorServer _server;
    private readonly int _index;
    private readonly Dictionary<int, ReactorConn> _conns = [];
    // deduped via the conn's _notified flag: at most one entry per conn; a full stack can only
    // mean 64k un-woken conns (impossible at this scale) — spin rather than ever lose a wake
    private readonly LockFreeStack<int> _notify = new((uint)NotifyCapacity);
    private readonly NativeBlock _eventBuf;
    private readonly byte* _eventBytes; // EpollAbi.Stride-sized slots (per-arch epoll_event ABI)
    private Thread? _thread;
    private int _epfd = -1, _eventfd = -1, _listener = -1;
    public int Epfd => _epfd;
    private volatile bool _stop;
    public long Tick; // incremented each loop iteration (heartbeat)

    public Thread? OwnThread => _thread;
    internal Server Server => _server.Server;

    public ReactorWorker(ReactorServer server, int index)
    {
        _server = server;
        _index = index;
        _eventBuf = NativeBlock.Alloc((nuint)(MaxEvents * Native.EpollAbi.Stride));
        _eventBytes = (byte*)_eventBuf.Pointer;
    }

    public void Start(IPEndPoint bind)
    {
        _epfd = Native.epoll_create1(0);
        if (_epfd < 0) throw new InvalidOperationException("epoll_create1 failed");
        _eventfd = Native.eventfd(0, 0);
        Register(_eventfd, Native.EpollIn | Native.EpollEt, (ulong)ReactorServer.EventfdKind);

        _listener = Listen(bind);
        Register(_listener, Native.EpollIn, (ulong)ReactorServer.ListenerKind);

        _thread = new Thread(Run) { IsBackground = true, Name = $"bellows-reactor-{_index}" };
        _thread.Start();
    }

    private static int Listen(IPEndPoint bind)
    {
        int fd = Native.socket(Native.AF_INET, Native.SOCK_STREAM | Native.SOCK_NONBLOCK, 0);
        if (fd < 0) throw new InvalidOperationException("socket() failed");
        int one = 1;
        Native.setsockopt(fd, Native.SolSocket, Native.TcpNoDelay, (byte*)&one, 4);
        Native.setsockopt(fd, Native.SolSocket, SoReuseAddr, (byte*)&one, 4);
        Native.setsockopt(fd, Native.SolSocket, SoReusePort, (byte*)&one, 4); // per-worker listeners, kernel LB

        var addr = new Native.SockAddrIn
        {
            SinFamily = Native.AF_INET,
            SinPort = Native.HostToNetworkShort((ushort)bind.Port),
            SinAddr = ToU32(bind.Address),
        };
        int len = sizeof(Native.SockAddrIn);
        if (Native.bind(fd, &addr, len) != 0)
            throw new InvalidOperationException($"bind() failed: {Native.LastErr}");
        if (Native.listen(fd, Native.Backlog) != 0)
            throw new InvalidOperationException($"listen() failed: {Native.LastErr}");
        return fd;
    }

    private static uint ToU32(IPAddress ip)
    {
        Span<byte> b = stackalloc byte[4];
        if (!ip.TryWriteBytes(b, out _))
            return 0; // reactor spike targets IPv4 loopback
        return Unsafe.ReadUnaligned<uint>(ref b[0]);
    }

    private void Register(int fd, uint events, ulong kind)
    {
        var ev = stackalloc byte[Native.EpollAbi.Stride];
        Native.EpollAbi.Set(ev, events, (kind << 32) | (uint)fd);
        if (Native.EpollCtl(_epfd, Native.EpollCtlAdd, fd, ev) != 0)
            throw new InvalidOperationException($"epoll_ctl ADD failed: {Native.LastErr}");
    }

    public void Modify(int fd, uint events)
    {
        var ev = stackalloc byte[Native.EpollAbi.Stride]; // conn kind = 0
        Native.EpollAbi.Set(ev, events, (ulong)(uint)fd);
        Native.EpollCtl(_epfd, Native.EpollCtlMod, fd, ev);
    }

    /// <summary>Any thread: a delivery landed for a conn owned by THIS worker.</summary>
    public void Notify(int fd)
    {
#if BELL_TRACE_NOTIFY
        Console.Error.WriteLine($"[notify] ->worker {_index} fd={fd} tid={Environment.CurrentManagedThreadId} alive={_thread?.IsAlive}");
#endif
        // NEVER spin: if the stack is full (owner busy in teardown), flag a full scan instead —
        // spinning here deadlocked every producer worker against a dying owner (DESIGN §20).
        if (!_notify.TryPush(fd))
            Volatile.Write(ref _overflowScan, 1);
        ulong one = 1;
        _ = Native.Write(_eventfd, (byte*)&one, 8);
    }

    private int _overflowScan;

    private void Run()
    {
        try
        {
            RunCore();
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[worker {_index}] FATAL {e}");
        }
    }

    private void RunCore()
    {
        if (_server.TryPin(_index))
        {
            // pinned (B5b knob)
        }
        while (!_stop)
        {
            Interlocked.Increment(ref Tick);
            int timeout = HasPendingAuth() ? 100 : 1000;
            int n = Native.EpollWait(_epfd, _eventBytes, MaxEvents, timeout);
            if (n < 0)
            {
                if (Native.LastErr == Native.EINTR)
                    continue;
                Console.Error.WriteLine($"[worker {_index}] epoll_wait failed errno={Native.LastErr} — loop exits");
                break;
            }
            for (int i = 0; i < n; i++)
            {
              try
              {
                void* slot = _eventBytes + (nint)i * Native.EpollAbi.Stride;
                ulong data = Native.EpollAbi.GetData(slot);
                uint events = Native.EpollAbi.GetEvents(slot);
                int kind = (int)(data >> 32);
                int fd = (int)(uint)data;

                switch (kind)
                {
                    case ReactorServer.EventfdKind:
                        DrainEventfd();
                        DrainNotify();
                        break;
                    case ReactorServer.ListenerKind:
                        AcceptLoop();
                        break;
                    default:
                        if (_conns.TryGetValue(fd, out ReactorConn? conn))
                        {
                            if ((events & (Native.EpollErr | Native.EpollHup)) != 0)
                            {
                                conn.Close();
                                _conns.Remove(fd);
                            }
                            else
                            {
                                if ((events & Native.EpollIn) != 0)
                                    conn.OnReadable();
                                if ((events & Native.EpollOut) != 0)
                                    conn.OnWritable();
                            }
                        }
                        break;
                }
              }
              catch (Exception ex)
              {
                  Console.Error.WriteLine($"[worker {_index}] EVENT FAULT: {ex.GetType().Name}: {ex.Message}\n{ex.StackTrace?.Split('\n')[0..4]}");
                  Interlocked.Add(ref _server.Server.Stats.ProtocolErrorCloses, 1);
              }
            }
            try
            {
                AuthSweep();
            }
            catch (Exception)
            {
                // a sweep fault must never take the worker down (connections are not disposable-by-accident)
            }
            if (_stop && _conns.Count == 0)
                break;
        }
#if BELL_TRACE_WORKER
        Console.Error.WriteLine($"[worker {_index}] Run loop exited stop={_stop} conns={_conns.Count}");
#endif
        // teardown: force-close stragglers
        foreach (var conn in _conns.Values)
            conn.Close();
        _conns.Clear();
    }

    private void AcceptLoop()
    {
        var evBuf = stackalloc byte[Native.EpollAbi.Stride]; // loop-invariant: reused per accept
        while (!_stop)
        {
            int fd = Native.accept4(_listener, null, null, Native.SOCK_NONBLOCK);
            if (fd < 0)
                return; // EAGAIN (or error — spike: stop accepting on error)
            int one = 1;
            Native.setsockopt(fd, Native.SolSocket, Native.TcpNoDelay, (byte*)&one, 4);
            Native.EpollAbi.Set(evBuf, Native.EpollIn, (ulong)(uint)fd);
            if (Native.EpollCtl(_epfd, Native.EpollCtlAdd, fd, evBuf) != 0)
            {
                Native.close(fd);
                continue;
            }
            var conn = new ReactorConn(_server.Server, this, fd, _server.NextConnId());
            _conns[fd] = conn;
            Interlocked.Increment(ref _server.Server.Stats.ConnectionsAccepted);
            Interlocked.Increment(ref _server.Server.Stats.ActiveConnections);
            conn.SendHelloControl();
            conn.FlushDeliveries();
        }
    }

    private void DrainNotify()
    {
        int popped = 0;
        while (_notify.TryPop(out int fd))
        {
            popped++;
            if (popped > NotifyCapacity) break; // paranoia: bounded pop
#if BELL_TRACE_NOTIFY
            Console.Error.WriteLine($"[drain] worker={_index} fd={fd} hit={_conns.ContainsKey(fd)}");
#endif
            if (_conns.TryGetValue(fd, out ReactorConn? conn))
                conn.FlushDeliveries();
#if BELL_TRACE_NOTIFY
            else Console.Error.WriteLine($"[drain-miss] worker={_index} fd={fd}");
#endif
        }
#if BELL_TRACE_NOTIFY
        if (popped > 0) Console.Error.WriteLine($"[drain] worker={_index} popped={popped} conns={_conns.Count}");
#endif
        if (Interlocked.Exchange(ref _overflowScan, 0) != 0)
        {
            // notify stack overflowed: flush every conn with pending deliveries directly
            foreach (int key in _conns.Keys.ToArray())
                if (_conns.TryGetValue(key, out ReactorConn? c))
                    c.FlushDeliveries();
        }
    }

    private void DrainEventfd()
    {
        ulong counter;
        _ = Native.Read(_eventfd, (byte*)&counter, 8); // must consume or the fd stays hot
    }

    private bool HasPendingAuth()
    {
        foreach (var c in _conns.Values)
            if (!c.Welcomed)
                return true;
        return false;
    }

    private void AuthSweep()
    {
        if (!HasPendingAuth())
            return;
        long now = Environment.TickCount64;
        List<int>? dead = null;
        // snapshot keys: QueueClose/Flush can synchronously Die() → Unregister → dict mutation
        foreach (int fd in _conns.Keys.ToArray())
        {
            if (_conns.TryGetValue(fd, out ReactorConn? conn) && !conn.Welcomed && now > conn.AuthDeadlineMs)
            {
                Interlocked.Increment(ref _server.Server.Stats.AuthTimeouts);
                conn.QueueClose(CloseReason.AuthTimeout, "no START");
                conn.FlushDeliveries();
                (dead ??= []).Add(fd);
            }
        }
        if (dead is not null)
        {
            foreach (int fd in dead)
                if (_conns.TryGetValue(fd, out var c))
                    c.Close(); // Die() unregisters
        }
    }

    internal void Unregister(int fd) => _conns.Remove(fd);

    /// <summary>M5 drain: stop accepting (epoll auto-removes closed fds; SO_REUSEPORT peers
    /// keep their own listeners, the kernel moves on without us).</summary>
    public void CloseListener()
    {
        int fd = Interlocked.Exchange(ref _listener, -1);
        if (fd >= 0)
            Native.close(fd);
    }

    public void DrainConns()
    {
        foreach (int fd in _conns.Keys.ToArray())
            if (_conns.TryGetValue(fd, out ReactorConn? conn))
                conn.DrainClose();
    }

    public void DumpStates(System.Text.StringBuilder sb)
    {
        foreach (var (fd, c) in _conns)
            sb.Append("  ").Append(c.DebugState()).Append('\n');
    }

    public void SignalStop()
    {
        _stop = true;
        ulong one = 1;
        _ = Native.Write(_eventfd, (byte*)&one, 8);
    }

    public void Join()
    {
        try { _thread?.Join(TimeSpan.FromSeconds(5)); }
        catch { /* spike */ }
    }

    public void Dispose()
    {
        if (_listener >= 0) Native.close(_listener);
        if (_eventfd >= 0) Native.close(_eventfd);
        if (_epfd >= 0) Native.close(_epfd);
        _notify.Dispose();
        _eventBuf.Dispose();
    }
}
