using System.Buffers;
using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Anvil.Collections;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Routing;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>Anything the router can hand a ready DELIVER frame to (BCL conn or reactor conn).</summary>
internal interface IDeliveryTarget
{
    bool IsClosed { get; }
    /// <summary>Take ownership of one refs=1 MsgBuf; false = not enqueued (caller releases).</summary>
    bool EnqueueRemote(long buf);
    /// <summary>Post-RemoveConn retire (mini-epoch gate drain + ring dispose).</summary>
    void RetireDelivery();
}

/// <summary>
/// One BWP connection (DESIGN.md §3/§5): reader task parses frames off a native
/// <see cref="ByteRing"/> and routes through the shared <see cref="Router"/> (M3); deliveries —
/// including this connection's own — arrive as refcounted <see cref="MsgBuf"/> handles in the
/// bounded <see cref="MpMcRing{T}"/>, and the writer task coalesces bursts into single sends.
///
/// Stable-C# discipline (DESIGN §18): native handles cross threads only as <c>long</c>; pointer
/// math lives in SYNC helpers; ref-struct views never cross an await.
/// </summary>
internal sealed class Conn : IDeliveryTarget
{
    /// <summary>Cached per-alias subject facts: bytes + interned id + token plan (B8: the wire
    /// pays interning once per (connection, subject); publishes are pure integer work).</summary>
    private sealed class AliasInfo
    {
        public byte[] Bytes = [];
        public ulong Id;
        public long[] Tokens = [];
    }

    private readonly Server _server;
    private readonly IConnTransport _io;
    private readonly MsgBufPool _pool;
    private readonly ByteRing _rx;
    private readonly MpMcRing<nuint> _delivery;
    private readonly Dictionary<uint, AliasInfo> _aliases = [];       // client REG space (reader-only)
    private readonly HashSet<uint> _sids = [];                        // active sids (reader-only)
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly byte[] _readBuf = new byte[8 * 1024];   // per-conn but small: the rx ByteRing is the real buffer (M6: 10k-conn sizing)
    private byte[] _ctrlBuf = new byte[1024];
    private byte[] _partial = [];                            // defrag scratch: grown on demand, rare path
    private TaskCompletionSource? _wake;                              // writer park slot (B11)
    private int _closed;                                              // 0 live, 1 closing
    private int _ringDead;
    private volatile bool _drain;                                     // M5: close AFTER the backlog drains
    private long _enqueueGate;                                        // mini-epoch: in-flight remote enqueues
    private long _pendingBytes;
    private volatile bool _welcomed;
    private int _ctrlLen;

    public Conn(Server server, IConnTransport io, MsgBufPool pool)
    {
        _server = server;
        _io = io;
        _pool = pool;
        var cfg = server.Config;
        // ring sized so a frame can never outrun its buffer: 2× max frame
        long minRing = 2L * (cfg.MaxPayload + Bwp.FrameOverhead + Bwp.FrameHeaderSize);
        int bits = 12;
        while ((1L << bits) < minRing && bits < 26) bits++;
        _rx = new ByteRing((nuint)(1 << bits));
        int ringCap = 16;
        while (ringCap < cfg.MaxPendingMsgs) ringCap <<= 1;
        _delivery = new MpMcRing<nuint>((nuint)ringCap);
    }

    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    internal long WriterLaps;
    internal string DebugState() =>
        $"bcl-conn pending={Volatile.Read(ref _pendingBytes)} laps={Interlocked.CompareExchange(ref WriterLaps, 0, 0)} wakeNotNull={Volatile.Read(ref _wake) is not null} welcomed={_welcomed} closed={IsClosed}";

    public (Task Reader, Task Writer) Start() => (ReadLoopAsync(), WriteLoopAsync());

    // ---- reader ---------------------------------------------------------------------------------

    private async Task ReadLoopAsync()
    {
        var cfg = _server.Config;
        string closeReason = "";
        CloseReason closeType = CloseReason.ProtocolViolation;
        try
        {
            BuildHello(cfg);
            await SendBytesAsync(_ctrlBuf, 0, _ctrlLen);

            var authDeadlineMs = Environment.TickCount64 + cfg.AuthTimeoutMs;
            var eof = false;

            while (!eof && !IsClosed)
            {
                DefragRing();
                int want = ContiguousFreeBytes();
                if (want == 0)
                {
                    closeReason = "stalled read ring";
                    break;
                }
                if (want > _readBuf.Length)
                    want = _readBuf.Length;

                int n;
                if (!_welcomed)
                {
                    using var authCts = new CancellationTokenSource(
                        TimeSpan.FromMilliseconds(Math.Max(1, authDeadlineMs - Environment.TickCount64)));
                    try
                    {
                        n = await _io.ReceiveAsync(_readBuf.AsMemory(0, want), authCts.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        Interlocked.Add(ref _server.Stats.AuthTimeouts, 1);
                        SendCloseSync(CloseReason.AuthTimeout, "no START");
                        return;
                    }
                }
                else
                {
                    n = await _io.ReceiveAsync(_readBuf.AsMemory(0, want));
                }

                if (n == 0)
                {
                    eof = true; // peer closed; drain staged frames below
                }
                else
                {
                    StageIntoRing(_readBuf, n);
                    Interlocked.Add(ref _server.Stats.BytesIn, n);
                }

                while (ParseOne(ref closeType, ref closeReason) == ParseStep.Parsed)
                {
                }
                if (closeReason.Length != 0)
                    break;
            }

            if (closeReason.Length != 0)
                SendCloseSync(closeType, closeReason);
        }
        catch (SocketException)
        {
            // peer reset — clean teardown path
        }
        catch (Exception e)
        {
            Interlocked.Add(ref _server.Stats.ProtocolErrorCloses, 1);
            SendCloseSync(CloseReason.ProtocolViolation, e.Message);
        }
        finally
        {
            RequestClose();
        }
    }

    private enum ParseStep { Parsed, NeedBytes, Failed }

    private ParseStep ParseOne(ref CloseReason closeType, ref string closeReason)
    {
        _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
        var outcome = FrameReader.TryParse(a, _server.Limits, out RawFrame f,
            out int consumed, out FrameError ferr);
        switch (outcome)
        {
            case FrameOutcome.Ok:
                _rx.CommitRead((nuint)consumed);
                if (HandleFrame(f))
                    return ParseStep.Parsed;
                closeType = CloseReason.ProtocolViolation;
                closeReason = "closing";
                return ParseStep.Failed;
            case FrameOutcome.Skipped:
                _rx.CommitRead((nuint)consumed);
                return ParseStep.Parsed;
            case FrameOutcome.Error:
                _server.CountProtocolError();
                closeType = MapFrameError(ferr);
                closeReason = ferr.ToString();
                return ParseStep.Failed;
            default: // NeedMore
                if (!b.IsEmpty && DefragRing())
                    return ParseStep.Parsed; // retry with a contiguous window
                return ParseStep.NeedBytes;
        }
    }

    private void StageIntoRing(byte[] src, int count)
    {
        Span<byte> window = _rx.ReserveContiguous((nuint)count);
        if (window.Length < count)
            throw new WireException(CloseReason.ProtocolViolation, "ring staging overrun"); // fail loud, never overrun
        src.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
    }

    /// <summary>Read size MUST come from the contiguous window (ReserveContiguous clamps at the
    /// buffer end — DESIGN §18).</summary>
    private int ContiguousFreeBytes() => (int)_rx.ReserveContiguous(_rx.Free).Length;

    /// <summary>Re-linearize a wrapped readable region via scratch snapshot + Clear()
    /// (in-place moves reorder the stream — DESIGN §18; readable here ≤ one partial frame).</summary>
    private bool DefragRing()
    {
        _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
        if (a.IsEmpty || b.IsEmpty)
            return false;
        int count = a.Length + b.Length;
        if (_partial.Length < count)
            Array.Resize(ref _partial, Math.Max(count, 8 * 1024));
        a.CopyTo(_partial);
        b.CopyTo(_partial.AsSpan(a.Length));
        _rx.Clear();
        Span<byte> window = _rx.ReserveContiguous((nuint)count);
        DebugAssert(window.Length == count);
        _partial.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
        return true;
    }

    private static CloseReason MapFrameError(FrameError ferr) => ferr switch
    {
        FrameError.FrameTooBig => CloseReason.PayloadTooBig,
        FrameError.UnknownKind => CloseReason.UnknownKind,
        _ => CloseReason.ProtocolViolation,
    };

    private bool HandleFrame(RawFrame f)
    {
        var cfg = _server.Config;
        try
        {
            switch (f.Kind)
            {
                case FrameKind.Start when !_welcomed:
                {
                    StartView s = Frames.ReadStart(f.Body);
                    if (s.ProtocolVersion > Bwp.ProtocolVersion)
                    {
                        SendCloseSync(CloseReason.VersionMismatch, "unsupported protocol");
                        return false;
                    }
                    if (cfg.AuthToken is string want)
                    {
                        byte[] wantBytes = Encoding.UTF8.GetBytes(want);
                        if (!ConstantTimeEquals(s.Token, wantBytes))
                        {
                            SendCloseSync(CloseReason.AuthFailed, "bad token");
                            return false;
                        }
                    }
                    _welcomed = true;
                    BuildWelcome(cfg, cfg.Caps & s.Caps);
                    _ = SendCtrlAsync();
                    return true;
                }

                case FrameKind.Reg:
                {
                    RegView r = Frames.ReadReg(f.Body);
                    if (_aliases.Count >= cfg.AliasMax)
                    {
                        SendCloseSync(CloseReason.MaxAliases, "alias budget spent");
                        return false;
                    }
                    byte[] bytes = r.Subject.ToArray();
                    _aliases[r.Alias] = new AliasInfo
                    {
                        Bytes = bytes,
                        Id = _server.Router.InternSubject(bytes),
                        Tokens = _server.Router.Tokenize(bytes),
                    };
                    return true;
                }

                case FrameKind.Sub:
                {
                    SubView sub = Frames.ReadSub(f.Body);
                    if (_sids.Count >= cfg.MaxSubscriptions)
                    {
                        SendCloseSync(CloseReason.MaxSubscriptions, "subscription cap");
                        return false;
                    }
                    if (!_sids.Add(sub.Sid))
                    {
                        SendCloseSync(CloseReason.DuplicateSid, $"sid {sub.Sid} active");
                        return false;
                    }
                    AliasInfo subject = Resolve(sub.SubjMode, sub.SubjAlias, sub.SubjInline, "SUB subject");
                    if (HasInternalGt(subject.Tokens))
                    {
                        SendCloseSync(CloseReason.ProtocolViolation, "'>' must be the last token");
                        return false;
                    }
                    ulong queueId = 0;
                    byte[]? queueBytes = null;
                    if (sub.QueueMode != RefMode.None)
                    {
                        AliasInfo queue = Resolve(sub.QueueMode, sub.QueueAlias, sub.QueueInline, "SUB queue");
                        queueId = queue.Id;
                        queueBytes = queue.Bytes;
                    }
                    // subject key + tokens: wildcards route through the trie, exact through the map
                    long[]? tokens = InternTable.HasWildcard(subject.Tokens) ? subject.Tokens : null;
                    string key = Encoding.UTF8.GetString(subject.Bytes);
                    _server.Router.Subscribe(this, sub.Sid, subject.Id, tokens, key, queueId, queueBytes, 0);
                    Interlocked.Add(ref _server.Stats.Subscriptions, 1);
                    return true;
                }

                case FrameKind.Unsub:
                {
                    (uint sid, uint max) = Frames.ReadUnsub(f.Body);
                    _server.Router.Unsubscribe(this, sid, max);
                    if (max == 0)
                        _sids.Remove(sid); // tail-unsub keeps the sid until the flush completes
                    return true;
                }

                case FrameKind.Pub:
                {
                    PubView pub = Frames.ReadPub(f.Body);
                    Interlocked.Add(ref _server.Stats.Publishes, 1);
                    if (pub.Payload.Length > cfg.MaxPayload)
                    {
                        SendCloseSync(CloseReason.PayloadTooBig, "payload over negotiated max");
                        return false;
                    }
                    AliasInfo subject = Resolve(pub.SubjMode, pub.SubjAlias, pub.SubjInline, "PUB subject");
                    ReadOnlySpan<byte> replyBytes = pub.ReplyMode switch
                    {
                        RefMode.Alias => Resolve(pub.ReplyMode, pub.ReplyAlias, default, "PUB reply").Bytes,
                        RefMode.Inline => pub.ReplyInline,
                        _ => default,
                    };
                    // §5 echo rule, M3 form: refs travel inline to targets (server never borrows
                    // the publisher's alias space on foreign connections)
                    _server.Router.Publish(subject.Id, subject.Tokens, subject.Bytes, replyBytes, pub.Payload);
                    return true;
                }

                case FrameKind.Ping:
                {
                    ulong op = Frames.ReadPing(f.Body);
                    BuildPingPong(op);
                    _ = SendCtrlAsync();
                    return true;
                }

                case FrameKind.Pong:
                    return true; // server-side heartbeat accounting lands with M5

                // M9: route interest frames are legal only on a CAP_ROUTE session. Reaching here
                // means a non-route peer announced interest at us — there is no safe reading of that
                // (it would let any client inject mesh-wide subscriptions or retract someone else's),
                // so it is a violation, not an ignore.
                case FrameKind.Rsub:
                case FrameKind.Runsub:
                    SendCloseSync(CloseReason.ProtocolViolation, $"{f.Kind} on a client session");
                    return false;

                case FrameKind.Close:
                    return false;

                default:
                    SendCloseSync(CloseReason.ProtocolViolation, $"unexpected frame {f.Kind}");
                    return false;
            }
        }
        catch (WireException we)
        {
            Interlocked.Add(ref _server.Stats.ProtocolErrorCloses, 1);
            SendCloseSync(we.Reason, we.Message);
            return false;
        }
        catch (Exception)
        {
            Interlocked.Add(ref _server.Stats.ProtocolErrorCloses, 1);
            SendCloseSync(CloseReason.ProtocolViolation, "decode failure");
            return false;
        }
    }

    private static bool HasInternalGt(long[] tokens)
    {
        for (int i = 0; i < tokens.Length - 1; i++)
            if (tokens[i] == InternTable.TokenGt)
                return true;
        return false;
    }

    private AliasInfo Resolve(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes, string what)
    {
        if (mode == RefMode.Inline)
        {
            byte[] bytes = inlineBytes.ToArray();
            return new AliasInfo
            {
                Bytes = bytes,
                Id = _server.Router.InternSubject(bytes),
                Tokens = _server.Router.Tokenize(bytes),
            };
        }
        if (!_aliases.TryGetValue(alias, out AliasInfo? bound))
            throw new WireException(CloseReason.BadAlias, $"{what}: alias {alias} not bound");
        return bound;
    }

    // ---- cross-thread delivery handoff (M3 router entry) -----------------------------------------

    /// <summary>Thread-safe delivery enqueue with a mini-epoch gate: publishers increment
    /// <c>_enqueueGate</c>, recheck <c>_ringDead</c>, then publish to the ring; the sweeper flips
    /// dead and waits for the gate to drain before disposal (DESIGN §18 reclamation note).</summary>
    public bool EnqueueRemote(long buf)
    {
        long t0 = _server.Config.RecordLatency ? Stopwatch.GetTimestamp() : 0;
        try
        {
        if (Volatile.Read(ref _ringDead) != 0 || IsClosed)
            return false;
        Interlocked.Increment(ref _enqueueGate);
        try
        {
            if (Volatile.Read(ref _ringDead) != 0 || IsClosed)
                return false;
            if (!_delivery.TryEnqueue((nuint)buf))
            {
                // §8/B10: a full ring is a slow-consumer CLOSE, not a silent drop
                _server.CountSlowConsumer();
                SendCloseAsync(CloseReason.SlowConsumer, "delivery buffer saturated");
                return false;
            }

            int len = MsgBuf.GetLength(buf);
            long pending = Interlocked.Add(ref _pendingBytes, len);
            Volatile.Read(ref _wake)?.TrySetResult();
            if (pending > _server.Config.MaxPendingBytes)
            {
                _server.CountSlowConsumer();
                SendCloseAsync(CloseReason.SlowConsumer, "delivery bytes budget spent"); // remote thread: async close
            }
            return true;
        }
        finally
        {
            Interlocked.Decrement(ref _enqueueGate);
        }
        }
        finally
        {
            if (t0 != 0)
                _server.HistEnqueue.RecordTick(t0);
        }
    }

    /// <summary>Router/sweeper teardown: dead-flag, drain stragglers, dispose the delivery ring.
    /// Only called after <see cref="Router.RemoveConn"/> + settle (gate drain makes it exact).</summary>
    public void RetireDelivery()
    {
        Volatile.Write(ref _ringDead, 1);
        var spin = default(SpinWait);
        while (Volatile.Read(ref _enqueueGate) != 0)
            spin.SpinOnce();
        while (_delivery.TryDequeue(out nuint leftover))
            _pool.Release((long)leftover);
        _delivery.Dispose();
    }

    // ---- writer ---------------------------------------------------------------------------------

    private async Task WriteLoopAsync()
    {
        try
        {
            while (true)
            {
                Interlocked.Increment(ref WriterLaps);
                // M6 10k-conn sizing: the coalescing buffer is RENTED PER BURST, not owned per
                // conn — peak staging is bounded by concurrent writers (~cores), not connection
                // count. A per-conn 256 KiB _wbuf made 10k idle conns cost 2.5 GiB heap.
                int produced = await DrainBurstAsync();
                if (produced != 0)
                    continue; // burst shipped (DrainBurstAsync sends mid-burst too)

                // park protocol (B11): publish intent THEN recheck. The store MUST be a full
                // fence (lock xchg): on x86 a plain volatile store followed by the ring load is
                // the classic un-fenced Dekker — the load can complete while our store still
                // sits in the store buffer, and the producer's _wake read (after ITS publish)
                // sees null. Both sides then sleep with work queued: the M4 freeze (probe4
                // repro, 65 536 = ringCap × subs; reproduces on BCL, engine-independent layer).
                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Interlocked.Exchange(ref _wake, tcs);
                if (DequeueDelivery(out long recheck))
                {
                    Volatile.Write(ref _wake, null);
                    await SendSingleAsync(recheck);
                    continue;
                }
                if (IsClosed)
                {
                    Volatile.Write(ref _wake, null);
                    break;
                }
                if (_drain)
                {
                    // M5 drain: ring is empty, backlog is on the wire — CLOSE(Shutdown) then go.
                    // The reader keeps draining inbound bytes until EOF (NATS drain semantics).
                    Volatile.Write(ref _wake, null);
                    SendCloseSync(CloseReason.Shutdown, "server draining");
                    break;
                }
                await Task.WhenAny(tcs.Task, _stopped.Task);
                Volatile.Write(ref _wake, null);
            }
        }
        catch (SocketException)
        {
        }
        catch (Exception)
        {
            // writer faults: cleanup below releases everything still queued
        }

        while (DequeueDelivery(out long leftover))
            _pool.Release(leftover);
    }

    /// <summary>Drain ≤512 frames into a POOLED burst buffer, shipping mid-burst on overflow.
    /// Rents lazily (empty ring = zero pool traffic) and always returns. Oversized single frames
    /// re-rent exactly once — "grow, never drop" semantics preserved from M3.</summary>
    private async Task<int> DrainBurstAsync()
    {
        byte[]? buf = null;
        int used = 0, taken = 0, total = 0;
        try
        {
            while (taken < 512 && DequeueDelivery(out long ptr))
            {
                // Own the dequeued handle from ring dequeue to release: SendBatchAsync on
                // mid-burst rollover can throw when the peer closes/aborts mid-flush. Once
                // dequeued, neither writer cleanup nor RetireDelivery can find this handle.
                try
                {
                    int len = MsgBuf.GetLength(ptr);
                    if (buf is null)
                        buf = ArrayPool<byte>.Shared.Rent(Math.Max(256 * 1024, len));
                    else if (used + len > buf.Length)
                    {
                        await SendBatchAsync(buf, used);
                        total += used;
                        used = 0;
                        taken = 0;
                        if (len > buf.Length)
                        {
                            ArrayPool<byte>.Shared.Return(buf);
                            buf = ArrayPool<byte>.Shared.Rent(len);
                        }
                    }
                    MsgBuf.AsWrittenSpan(ptr).CopyTo(buf.AsSpan(used)); // copied → safe to release
                    used += len;
                    taken++;
                    Interlocked.Add(ref _pendingBytes, -len);
                    Interlocked.Add(ref _server.Stats.BytesOut, len);
                }
                finally
                {
                    _pool.Release(ptr);
                }
            }
            if (used > 0)
            {
                await SendBatchAsync(buf!, used);
                total += used;
            }
        }
        finally
        {
            if (buf is not null)
                ArrayPool<byte>.Shared.Return(buf);
        }
        return total;
    }

    private async Task SendBatchAsync(byte[] buf, int used)
    {
        await _sendLock.WaitAsync();
        try
        {
            await _io.SendAsync(buf.AsMemory(0, used));
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private async Task SendSingleAsync(long ptr)
    {
        byte[] copy = MsgBuf.ToPooledArray(ptr);
        int len = MsgBuf.GetLength(ptr);
        try
        {
            await _sendLock.WaitAsync();
            try
            {
                await _io.SendAsync(copy.AsMemory(0, len));
            }
            finally
            {
                _sendLock.Release();
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(copy);
            _pool.Release(ptr);
            Interlocked.Add(ref _pendingBytes, -len);
            Interlocked.Add(ref _server.Stats.BytesOut, len);
        }
    }

    private bool DequeueDelivery(out long handle)
    {
        bool got = _delivery.TryDequeue(out nuint ptr);
        handle = (long)ptr;
        return got;
    }

    // ---- control sends & lifecycle ----------------------------------------------------------------

    private void BuildHello(ServerConfig c)
    {
        var w = new BinWriter(_ctrlBuf);
        byte[] id = Encoding.UTF8.GetBytes(c.ServerId);
        Frames.WriteHello(ref w, c.PingMax, c.Caps, (uint)c.MaxPayload, c.PingIntervalMs,
            (ushort)Math.Min(c.AuthTimeoutMs, ushort.MaxValue), id);
        _ctrlLen = (int)w.Position;
    }

    private void BuildWelcome(ServerConfig c, Caps granted)
    {
        var w = new BinWriter(_ctrlBuf);
        byte[] id = Encoding.UTF8.GetBytes(c.ServerId);
        Frames.WriteWelcome(ref w, granted, c.AliasMax,
            (ulong)Environment.TickCount64, (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), id);
        _ctrlLen = (int)w.Position;
    }

    private void BuildPingPong(ulong opaque)
    {
        var w = new BinWriter(_ctrlBuf);
        Frames.WritePingPong(ref w, FrameKind.Pong, opaque);
        _ctrlLen = (int)w.Position;
    }

    private async ValueTask SendCtrlAsync()
    {
        await SendBytesAsync(_ctrlBuf, 0, _ctrlLen);
    }

    private async ValueTask SendBytesAsync(byte[] buf, int offset, int length)
    {
        try
        {
            await _sendLock.WaitAsync();
            try
            {
                await _io.SendAsync(buf.AsMemory(offset, length));
            }
            finally
            {
                _sendLock.Release();
            }
        }
        catch (Exception)
        {
            // dead peer surfaces through the loops; control frames are best-effort
        }
    }

    /// <summary>Terminal: flush CLOSE (bounded), then half-close.</summary>
    private void SendCloseSync(CloseReason reason, string message)
    {
        byte[] frame = BuildCloseFrame(reason, message);
        try
        {
            _io.SendAsync(frame).AsTask().Wait(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
        }
        RequestClose();
    }

    /// <summary>Remote-thread close (slow consumer): dedicated buffer, no shared scratch.</summary>
    private void SendCloseAsync(CloseReason reason, string message)
    {
        byte[] frame = BuildCloseFrame(reason, message);
        _ = Task.Run(async () =>
        {
            try { await SendBytesAsync(frame, 0, frame.Length); }
            finally { RequestClose(); }
        });
    }

    private byte[] BuildCloseFrame(CloseReason reason, string message)
    {
        byte[] msg = Encoding.UTF8.GetBytes(message);
        int size = Bwp.FrameHeaderSize + CloseFixed.WireSize + 2 + msg.Length;
        byte[] buf = new byte[size];
        var w = new BinWriter(buf);
        Frames.WriteClose(ref w, reason, msg);
        return buf[..(int)w.Position];
    }

    public void RequestClose()
    {
        if (Interlocked.Exchange(ref _closed, 1) == 0)
        {
            _stopped.TrySetResult();
            Volatile.Read(ref _wake)?.TrySetResult();
            _io.ShutdownSend();
        }
    }

    /// <summary>M5 drain: finish the backlog, then CLOSE(Shutdown) at the writer's next park
    /// point. A parked writer is woken through the same B11 wake slot the router uses.</summary>
    public void DrainClose()
    {
        _drain = true;
        Volatile.Read(ref _wake)?.TrySetResult();
    }

    public void Abort()
    {
        RequestClose();
        _io.Abort();
    }

    /// <summary>Post-join teardown. The delivery ring is NOT disposed here — the router's
    /// retire/sweep protocol owns it (remote publishers may still hold the snapshot).</summary>
    internal void DisposeNative()
    {
        _rx.Dispose();
        _sendLock.Dispose();
    }

    [System.Diagnostics.Conditional("DEBUG")]
    private static void DebugAssert(bool cond)
    {
        if (!cond)
            throw new InvalidOperationException("Conn: defrag window mismatch");
    }

    private static bool ConstantTimeEquals(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
    {
        if (a.Length != b.Length)
            return false;
        int diff = 0;
        for (int i = 0; i < a.Length; i++)
            diff |= a[i] ^ b[i];
        return diff == 0;
    }
}
