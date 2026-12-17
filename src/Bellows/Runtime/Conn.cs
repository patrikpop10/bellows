using System.Buffers;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Anvil.Collections;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>
/// One BWP connection (DESIGN.md §3/§5): reader task parses frames off a native
/// <see cref="ByteRing"/>, routes (M2: exact-match echo on this connection — M3 replaces the match
/// step), encodes DELIVER frames into refcounted <see cref="MsgBuf"/> blocks, and hands them to
/// the writer task through a bounded <see cref="MpMcRing{T}"/>.
///
/// Stable-C# discipline (DESIGN §17): pointer/nuint work lives exclusively in SYNC unsafe helpers
/// (<see cref="MsgBuf"/>, staging copies); async methods only move around <see cref="Memory{T}"/>
/// over pooled arrays — C# 15 "updated memory safety rules" would be needed to keep native
/// pointers live across awaits, and we stay on stable LangVersion. The M4 engine removes the
/// staging copy by writing native buffers straight through writev.
/// </summary>
internal sealed class Conn
{
    private readonly Server _server;
    private readonly IConnTransport _io;
    private readonly MsgBufPool _pool;
    private readonly ByteRing _rx;
    private readonly MpMcRing<nuint> _delivery;
    private readonly Dictionary<uint, byte[]> _aliases = [];       // client REG space (reader-only)
    private readonly List<(uint Sid, byte[] Subject, uint Tail)> _subs = [];
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly byte[] _readBuf;
    private byte[] _ctrlBuf = new byte[1024];
    private byte[] _partial = new byte[8192]; // defrag scratch (partial frames only)
    private TaskCompletionSource? _wake;                           // writer park slot (B11)
    private int _closed;                                           // 0 live, 1 closing
    private long _pendingBytes;
    private volatile bool _welcomed;

    public Conn(Server server, IConnTransport io, MsgBufPool pool)
    {
        _server = server;
        _io = io;
        _pool = pool;
        var cfg = server.Config;
        // ring sized so a frame can never outrun its buffer (defrag needs readable ≤ free): 2× max frame
        long minRing = 2L * (cfg.MaxPayload + Bwp.FrameOverhead + Bwp.FrameHeaderSize);
        int bits = 12;
        while ((1L << bits) < minRing && bits < 26) bits++;
        _rx = new ByteRing((nuint)(1 << bits));
        int ringCap = 16;
        while (ringCap < cfg.MaxPendingMsgs) ringCap <<= 1;
        _delivery = new MpMcRing<nuint>((nuint)ringCap);
        _readBuf = new byte[64 * 1024];
    }

    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    public (Task Reader, Task Writer) Start() => (ReadLoopAsync(), WriteLoopAsync());

    // ---- reader ---------------------------------------------------------------------------------

    private async Task ReadLoopAsync()
    {
        var cfg = _server.Config;
        string closeReason = "";
        CloseReason closeType = CloseReason.ProtocolViolation;
        try
        {
            // HELLO is the first thing out (PROTOCOL.md §4)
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
                    closeReason = "stalled read ring"; // unreadable backlog: nothing short of closing helps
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

    /// <summary>One parse step off the ring; frame dispatch runs synchronously (views are ref
    /// structs — they never cross an await). Consume/commit discipline lives here.</summary>
    private ParseStep ParseOne(ref CloseReason closeType, ref string closeReason)
    {
        _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
        var outcome = FrameReader.TryParse(a, _server.Limits, out RawFrame f,
            out int consumed, out FrameError ferr);
        switch (outcome)
        {
            case FrameOutcome.Ok:
                _rx.CommitRead((nuint)consumed);
                return HandleFrame(f) ? ParseStep.Parsed : MarkClose(ref closeType, ref closeReason, CloseReason.ProtocolViolation, "closing");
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

        static ParseStep MarkClose(ref CloseReason t, ref string r, CloseReason cr, string msg)
        {
            t = cr;
            r = msg;
            return ParseStep.Failed;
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

    /// <summary>
    /// Re-linearize a WRAPPED readable region. In-place moves are impossible without reordering
    /// the stream ([a][b] → [b][a] silently corrupts framing — caught by the 200 k bench at the
    /// first ring wrap, DESIGN §18). Instead: snapshot readable into the partial scratch,
    /// Clear() the ring (readable ≤ maxFrame ≪ capacity here), re-stage contiguously at offset 0.
    /// Only invoked when a parse hit NeedMore across the wrap, so steady-state cost is zero.
    /// </summary>
    private bool DefragRing()
    {
        _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
        if (a.IsEmpty || b.IsEmpty)
            return false; // already contiguous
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

    /// <summary>Read size MUST come from the contiguous window (ReserveContiguous clamps at the
    /// buffer end) — sizing by total Free overruns StageIntoRing's CopyTo. (Caught by the 200 k
    /// bench stall: an ArgumentException surfacing as one ProtocolErrorClose.)</summary>
    private int ContiguousFreeBytes() => (int)_rx.ReserveContiguous(_rx.Free).Length;

    private bool EnqueueDelivery(long handle) => _delivery.TryEnqueue((nuint)handle);
    private bool DequeueDelivery(out long handle)
    {
        bool got = _delivery.TryDequeue(out nuint ptr);
        handle = (long)ptr;
        return got;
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
                    _aliases[r.Alias] = r.Subject.ToArray();
                    return true;
                }

                case FrameKind.Sub:
                {
                    SubView sub = Frames.ReadSub(f.Body);
                    if (_subs.Count >= cfg.MaxSubscriptions)
                    {
                        SendCloseSync(CloseReason.MaxSubscriptions, "subscription cap");
                        return false;
                    }
                    byte[] subject = ResolveSubject(sub.SubjMode, sub.SubjAlias, sub.SubjInline);
                    uint sid = sub.Sid; // hoist: ref-struct locals must not be captured in lambdas
                    _subs.RemoveAll(e => e.Sid == sid);
                    _subs.Add((sid, subject, 0));
                    Interlocked.Add(ref _server.Stats.Subscriptions, 1);
                    return true;
                }

                case FrameKind.Unsub:
                {
                    (uint sid, uint max) = Frames.ReadUnsub(f.Body);
                    if (max == 0)
                        _subs.RemoveAll(e => e.Sid == sid);
                    else
                        for (int i = 0; i < _subs.Count; i++)
                            if (_subs[i].Sid == sid)
                                _subs[i] = (_subs[i].Sid, _subs[i].Subject, max);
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
                    if (!RouteEcho(pub))
                        return false;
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
                    return true; // server-side heartbeat bookkeeping lands with M5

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

    /// <summary>M2 echo routing: exact subject match on this connection. M3 replaces the match
    /// step with the shared COW registry + cross-connection rings; the MsgBuf handoff below is
    /// already the final M3 shape (B6 publish rule: refs before ring enqueue).</summary>
    private bool RouteEcho(in PubView pub)
    {
        var cfg = _server.Config;
        byte[] subject = ResolveSubject(pub.SubjMode, pub.SubjAlias, pub.SubjInline);
        for (int i = _subs.Count - 1; i >= 0; i--)
        {
            (uint sid, byte[] sub, uint tail) = _subs[i];
            if (!subject.AsSpan().SequenceEqual(sub))
                continue;

            SubjectRef subjRef = pub.SubjMode == RefMode.Alias
                ? SubjectRef.OfAlias(pub.SubjAlias)
                : SubjectRef.OfInline(subject);
            SubjectRef replyRef = pub.ReplyMode switch
            {
                RefMode.Alias => SubjectRef.OfAlias(pub.ReplyAlias),
                RefMode.Inline => SubjectRef.OfInline(pub.ReplyInline),
                _ => SubjectRef.None,
            };

            long buf;
            int frameLen;
            try
            {
                int frameSize = Bwp.FrameHeaderSize + DeliverFixed.WireSize
                                + subjRef.ExtraSize + replyRef.ExtraSize + pub.Payload.Length;
                buf = _pool.Acquire(frameSize);
                EncodeDeliver(buf, frameSize, sid, subjRef, replyRef, pub.Payload);
                frameLen = MsgBuf.GetLength(buf);
            }
            catch (Exception)
            {
                _server.CountSlowConsumer();
                SendCloseSync(CloseReason.SlowConsumer, "buffer pool exhausted");
                return false;
            }

            MsgBuf.AddRef(buf); // refs = 1 BEFORE ring handoff (B6)
            if (!EnqueueDelivery(buf))
            {
                _pool.Release(buf);
                _server.CountSlowConsumer();
                SendCloseSync(CloseReason.SlowConsumer, "delivery buffer saturated");
                return false;
            }

            long pending = Interlocked.Add(ref _pendingBytes, frameLen);
            Interlocked.Add(ref _server.Stats.Delivered, 1);
            Volatile.Read(ref _wake)?.TrySetResult(); // wake parked writer

            if (pending > cfg.MaxPendingBytes)
            {
                _server.CountSlowConsumer();
                SendCloseSync(CloseReason.SlowConsumer, "delivery bytes budget spent");
                return false;
            }

            if (tail > 0)
            {
                if (--tail == 0)
                    _subs.RemoveAt(i);
                else
                    _subs[i] = (sid, sub, tail);
            }
        }
        return true;
    }

    // SYNC encode into the native block (pointer work stays out of async bodies)
    private static void EncodeDeliver(long buf, int capacity, uint sid, SubjectRef subjRef,
        SubjectRef replyRef, ReadOnlySpan<byte> payload)
    {
        var w = new BinWriter(MsgBuf.AsSpan(buf, capacity));
        Frames.WriteDeliver(ref w, sid, subjRef, replyRef, payload);
        MsgBuf.SetLength(buf, (int)w.Position);
    }

    private byte[] ResolveSubject(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes)
    {
        if (mode == RefMode.Inline)
            return inlineBytes.ToArray();
        if (!_aliases.TryGetValue(alias, out byte[]? bound))
            throw new WireException(CloseReason.BadAlias, $"alias {alias} not bound");
        return bound;
    }

    // ---- writer ---------------------------------------------------------------------------------

    private async Task WriteLoopAsync()
    {
        try
        {
            while (true)
            {
                int drained = 0;
                while (drained < 256 && DequeueDelivery(out long ptr))
                {
                    await DrainOneAsync(ptr);
                    drained++;
                }
                if (drained > 0)
                    continue;

                // park protocol (B11, Dekker): publish intent THEN recheck — producers enqueue
                // first and only then read _wake, so a wakeup can never be lost.
                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref _wake, tcs);
                if (DequeueDelivery(out long recheck))
                {
                    Volatile.Write(ref _wake, null);
                    await DrainOneAsync(recheck);
                    continue;
                }
                if (IsClosed)
                {
                    Volatile.Write(ref _wake, null);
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
            // writer faults: finally-style cleanup below releases everything still queued
        }

        while (DequeueDelivery(out long leftover))
            _pool.Release(leftover);
    }

    private async Task DrainOneAsync(long ptr)
    {
        // M2 staging copy (stable LangVersion discipline); the M4 native-gather engine removes it.
        byte[] copy = MsgBuf.ToPooledArray(ptr);
        try
        {
            await _sendLock.WaitAsync();
            try
            {
                await _io.SendAsync(copy.AsMemory(0, MsgBuf.GetLength(ptr)));
            }
            finally
            {
                _sendLock.Release();
            }
        }
        finally
        {
            int sentLen = MsgBuf.GetLength(ptr);
            ArrayPool<byte>.Shared.Return(copy);
            _pool.Release(ptr);
            Interlocked.Add(ref _pendingBytes, -sentLen);
            Interlocked.Add(ref _server.Stats.BytesOut, sentLen);
        }
    }

    // ---- control sends & lifecycle ----------------------------------------------------------------

    private int _ctrlLen;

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

    private void BuildClose(CloseReason reason, string message)
    {
        byte[] msg = Encoding.UTF8.GetBytes(message);
        int need = Bwp.FrameHeaderSize + CloseFixed.WireSize + 2 + msg.Length;
        if (need > _ctrlBuf.Length)
            Array.Resize(ref _ctrlBuf, need);
        var w = new BinWriter(_ctrlBuf);
        Frames.WriteClose(ref w, reason, msg);
        _ctrlLen = (int)w.Position;
    }

    private async ValueTask SendCtrlAsync() => await SendBytesAsync(_ctrlBuf, 0, _ctrlLen);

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

    /// <summary>Terminal: flush CLOSE (bounded), then half-close. Order matters — shutting down
    /// before the flush would eat the frame the peer is waiting for.</summary>
    private void SendCloseSync(CloseReason reason, string message)
    {
        BuildClose(reason, message);
        try
        {
            _io.SendAsync(_ctrlBuf.AsMemory(0, (int)_ctrlLen)).AsTask().Wait(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            // peer already gone — the frame was best-effort
        }
        RequestClose();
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

    public void Abort()
    {
        RequestClose();
        _io.Abort();
    }

    internal void DisposeNative()
    {
        _rx.Dispose();
        _delivery.Dispose();
        _sendLock.Dispose();
    }

    [System.Diagnostics.Conditional("DEBUG")]
    private static void DebugAssert(bool cond)
    {
        if (!cond)
            throw new InvalidOperationException("Conn: encoded frame overran MsgBuf capacity");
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
