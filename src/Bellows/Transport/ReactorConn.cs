using System.Buffers;
using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Anvil.Collections;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Bellows.Routing;

namespace Bellows.Transport;

/// <summary>
/// One connection owned by exactly one reactor worker (M4 B5b spike). The whole session is
/// synchronous: recv() straight into the native read ring, frame dispatch, and writev() gathering
/// native MsgBuf chains — no staging copies, no async machinery. Cross-worker deliveries use the
/// same mini-epoch enqueue gate as the BCL conn (IDeliveryTarget), then wake the owner worker via
/// its eventfd — or flush inline when the publisher happens to BE the owner.
/// </summary>
internal sealed unsafe class ReactorConn : IDeliveryTarget
{
    private readonly Server _server;
    private readonly ReactorWorker _worker;
    private readonly int _fd;
    private readonly ByteRing _rx;
    private readonly MpMcRing<nuint> _delivery;
    private readonly Dictionary<uint, AliasEntry> _aliases = [];
    private readonly HashSet<uint> _sids = [];
    private readonly List<long> _outq = []; // worker-local: ring -> socket staging (handles)
    private long _heldPtr;                  // partially written MsgBuf (worker-local)
    private int _heldLen;
    private int _heldOff;
    private long _pendingBytes;
    private int _notified;
#if BELL_TRACE_NOTIFY
    private int _pubTrace;
#endif                  // coalesced wake flag (reset after full drain)
    private int _closed;
    private int _ringDead;
    private long _gate;                     // in-flight remote enqueues (mini-epoch)
    private bool _wantsOut;
    private volatile bool _policyDead;        // set by ANY thread; only the OWNER acts on it
    private volatile int _pendingCloseReason = -1;

    public readonly int ConnId;
    public bool Welcomed { get; private set; }
    public long AuthDeadlineMs { get; }

    private readonly record struct AliasEntry(byte[] Bytes, ulong Id, long[] Tokens);

    public ReactorConn(Server server, ReactorWorker worker, int fd, int connId)
    {
        _server = server;
        _worker = worker;
        _fd = fd;
        ConnId = connId;
        var cfg = server.Config;
        long minRing = 2L * (cfg.MaxPayload + Bwp.FrameOverhead + Bwp.FrameHeaderSize);
        int bits = 12;
        while ((1L << bits) < minRing && bits < 26) bits++;
        _rx = new ByteRing((nuint)(1 << bits));
        int ringCap = 16;
        while (ringCap < cfg.MaxPendingMsgs) ringCap <<= 1;
        _delivery = new MpMcRing<nuint>((nuint)ringCap);
        AuthDeadlineMs = Environment.TickCount64 + cfg.AuthTimeoutMs;
    }

    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    // ---- read path ------------------------------------------------------------------------------

    public void OnReadable()
    {
        if (IsClosed)
            return;
        try
        {
            ReadBurst();
        }
        finally
        {
            if (!IsClosed)
                FlushDeliveries(); // control frames (WELCOME/PONG/CLOSE) queued during parse go out now
        }
    }

    private void ReadBurst()
    {
        for (int guard = 0; guard < 64 && !IsClosed; guard++)
        {
            Span<byte> window = ReadWindow();
            if (window.IsEmpty)
                return; // stalled: handled via close flag
            int r;
            fixed (byte* p = window)
                r = (int)Native.Recv(_fd, p, (nuint)window.Length, 0);
            if (r > 0)
            {
                _rx.CommitWrite((nuint)r);
                Interlocked.Add(ref _server.Stats.BytesIn, r);
                if (!ParseFrames())
                    return;
                continue;
            }
            if (r == 0)
            {
                Die();
                return;
            }
            int err = Native.LastErr;
            if (err == Native.EINTR)
                continue;
            return; // EAGAIN/EOF-pending: back to epoll
        }
    }

    private Span<byte> ReadWindow()
    {
        Span<byte> window = _rx.ReserveContiguous(Math.Min((nuint)_rx.Free, 64 * 1024));
        if (window.Length == 0)
        {
            DefragRing();
            window = _rx.ReserveContiguous(Math.Min((nuint)_rx.Free, 64 * 1024));
            if (window.Length == 0)
            {
                QueueClose(CloseReason.ProtocolViolation, "stalled read ring");
                FlushDeliveries();
                Die();
            }
        }
        return window;
    }

    private bool ParseFrames()
    {
        while (!_server.StoppingRequested)
        {
            _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
            var outcome = FrameReader.TryParse(a, _server.Limits, out RawFrame f, out int consumed, out FrameError ferr);
            switch (outcome)
            {
                case FrameOutcome.Ok:
                    _rx.CommitRead((nuint)consumed);
                    if (!HandleFrame(f))
                        return false;
                    continue;
                case FrameOutcome.Skipped:
                    _rx.CommitRead((nuint)consumed);
                    continue;
                case FrameOutcome.Error:
                    _server.CountProtocolError();
                    QueueClose(MapFrameError(ferr), ferr.ToString());
                    FlushDeliveries();
                    return false; // die after flushing the CLOSE
                default:
                    if (!b.IsEmpty && DefragRing())
                        continue;
                    return true; // need more bytes
            }
        }
        return false;
    }

    private static CloseReason MapFrameError(FrameError ferr) => ferr switch
    {
        FrameError.FrameTooBig => CloseReason.PayloadTooBig,
        FrameError.UnknownKind => CloseReason.UnknownKind,
        _ => CloseReason.ProtocolViolation,
    };

    private bool DefragRing()
    {
        _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
        if (a.IsEmpty || b.IsEmpty)
            return false;
        int count = a.Length + b.Length;
        if (_partial.Length < count)
            Array.Resize(ref _partial, Math.Max(count, 8 * 1024));
        byte[] scratch = _partial;
        a.CopyTo(scratch);
        b.CopyTo(scratch.AsSpan(a.Length));
        _rx.Clear();
        Span<byte> window = _rx.ReserveContiguous((nuint)count);
        if (window.Length < count)
            return false;
        scratch.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
        return true;
    }

    private byte[] _partial = new byte[8192];

    // ---- session (protocol mirror of Conn.HandleFrame, control frames as ring items) --------------

    private bool HandleFrame(RawFrame f)
    {
        var cfg = _server.Config;
        try
        {
            switch (f.Kind)
            {
                case FrameKind.Start when !Welcomed:
                {
                    StartView s = Frames.ReadStart(f.Body);
                    if (s.ProtocolVersion > Bwp.ProtocolVersion)
                    {
                        QueueClose(CloseReason.VersionMismatch, "unsupported protocol");
                        return false;
                    }
                    if (cfg.AuthToken is string want)
                    {
                        byte[] wantBytes = Encoding.UTF8.GetBytes(want);
                        if (!ConstantTimeEquals(s.Token, wantBytes))
                        {
                            QueueClose(CloseReason.AuthFailed, "bad token");
                            return false;
                        }
                    }
                    Welcomed = true;
                    QueueControl(static (ref BinWriter w, (ServerConfig c, Caps g) p) =>
                    {
                        byte[] id = Encoding.UTF8.GetBytes(p.c.ServerId);
                        Frames.WriteWelcome(ref w, p.g, p.c.AliasMax, (ulong)Environment.TickCount64,
                            (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), id);
                    }, (cfg, cfg.Caps & s.Caps));
                    return true;
                }

                case FrameKind.Reg:
                {
                    RegView r = Frames.ReadReg(f.Body);
                    if (_aliases.Count >= cfg.AliasMax)
                    {
                        QueueClose(CloseReason.MaxAliases, "alias budget spent");
                        return false;
                    }
                    byte[] bytes = r.Subject.ToArray();
                    _aliases[r.Alias] = new AliasEntry(bytes, _server.Router.InternSubject(bytes), _server.Router.Tokenize(bytes));
                    return true;
                }

                case FrameKind.Sub:
                {
                    SubView sub = Frames.ReadSub(f.Body);
                    if (_sids.Count >= cfg.MaxSubscriptions)
                    {
                        QueueClose(CloseReason.MaxSubscriptions, "subscription cap");
                        return false;
                    }
                    if (!_sids.Add(sub.Sid))
                    {
                        QueueClose(CloseReason.DuplicateSid, $"sid {sub.Sid} active");
                        return false;
                    }
                    AliasEntry subject = Resolve(sub.SubjMode, sub.SubjAlias, sub.SubjInline, "SUB subject");
                    if (HasInternalGt(subject.Tokens))
                    {
                        QueueClose(CloseReason.ProtocolViolation, "'>' must be the last token");
                        return false;
                    }
                    ulong queueId = 0;
                    byte[]? queueBytes = null;
                    if (sub.QueueMode != RefMode.None)
                    {
                        AliasEntry queue = Resolve(sub.QueueMode, sub.QueueAlias, sub.QueueInline, "SUB queue");
                        queueId = queue.Id;
                        queueBytes = queue.Bytes;
                    }
                    long[]? tokens = InternTable.HasWildcard(subject.Tokens) ? subject.Tokens : null;
#if BELL_TRACE_NOTIFY
                    Console.Error.WriteLine($"[sub] fd={_fd} sid={sub.Sid} subjectId={subject.Id} wild={tokens is not null}");
#endif
                    _server.Router.Subscribe(this, sub.Sid, subject.Id, tokens,
                        Encoding.UTF8.GetString(subject.Bytes), queueId, queueBytes, 0);
                    Interlocked.Add(ref _server.Stats.Subscriptions, 1);
                    return true;
                }

                case FrameKind.Unsub:
                {
                    (uint sid, uint max) = Frames.ReadUnsub(f.Body);
                    _server.Router.Unsubscribe(this, sid, max);
                    if (max == 0)
                        _sids.Remove(sid);
                    return true;
                }

                case FrameKind.Pub:
                {
                    PubView pub = Frames.ReadPub(f.Body);
                    Interlocked.Add(ref _server.Stats.Publishes, 1);
                    if (pub.Payload.Length > cfg.MaxPayload)
                    {
                        QueueClose(CloseReason.PayloadTooBig, "payload over negotiated max");
                        return false;
                    }
                    AliasEntry subject = Resolve(pub.SubjMode, pub.SubjAlias, pub.SubjInline, "PUB subject");
                    ReadOnlySpan<byte> replyBytes = pub.ReplyMode switch
                    {
                        RefMode.Alias => Resolve(pub.ReplyMode, pub.ReplyAlias, default, "PUB reply").Bytes,
                        RefMode.Inline => pub.ReplyInline,
                        _ => default,
                    };
#if BELL_TRACE_NOTIFY
                    if (Interlocked.Increment(ref _pubTrace) % 2000 == 1)
                        Console.Error.WriteLine($"[pub] fd={_fd} id={subject.Id} bytes={subject.Bytes.Length}");
#endif
                    _server.Router.Publish(subject.Id, subject.Tokens, subject.Bytes, replyBytes, pub.Payload);
                    return true;
                }

                case FrameKind.Ping:
                {
                    ulong op = Frames.ReadPing(f.Body);
                    QueueControl(static (ref BinWriter w, ulong o) => Frames.WritePingPong(ref w, FrameKind.Pong, o), op);
                    return true;
                }

                case FrameKind.Pong:
                    return true;

                // M9: same rule as the BCL lane (Conn.HandleFrame) — route interest on a client
                // session is a violation. Both engines must agree, or the protocol depends on --engine.
                case FrameKind.Rsub:
                case FrameKind.Runsub:
                    QueueClose(CloseReason.ProtocolViolation, $"{f.Kind} on a client session");
                    return false;

                case FrameKind.Close:
                    return false;

                default:
                    QueueClose(CloseReason.ProtocolViolation, $"unexpected frame {f.Kind}");
                    return false;
            }
        }
        catch (WireException we)
        {
            Interlocked.Add(ref _server.Stats.ProtocolErrorCloses, 1);
            QueueClose(we.Reason, we.Message);
            return false;
        }
        catch (Exception)
        {
            Interlocked.Add(ref _server.Stats.ProtocolErrorCloses, 1);
            QueueClose(CloseReason.ProtocolViolation, "decode failure");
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

    private AliasEntry Resolve(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes, string what)
    {
        if (mode == RefMode.Inline)
        {
            byte[] bytes = inlineBytes.ToArray();
            return new AliasEntry(bytes, _server.Router.InternSubject(bytes), _server.Router.Tokenize(bytes));
        }
        if (!_aliases.TryGetValue(alias, out AliasEntry bound))
            throw new WireException(CloseReason.BadAlias, $"{what}: alias {alias} not bound");
        return bound;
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

    // ---- delivery: ring -> _outq -> writev --------------------------------------------------------

    public bool EnqueueRemote(long buf)
    {
        long t0 = _server.Config.RecordLatency ? Stopwatch.GetTimestamp() : 0;
        try
        {
        if (Volatile.Read(ref _ringDead) != 0 || IsClosed)
            return false;
        // gate fences REMOTE enqueuers against Die()'s drain; owner-thread calls are already
        // serialized with the owner-only Die, and must not wait on their own counter (the inline
        // WakeOwner flush below can reach Die through the policy/degenerate-socket branches)
        bool foreign = !IsOwnerThread();
        if (foreign) Interlocked.Increment(ref _gate);
        try
        {
            // policy-dead = closing: refuse new deliveries WITHOUT touching the rings, or every
            // further publish re-pays the QueueClose spin against a conn nobody drains (M4 trickle)
            if (Volatile.Read(ref _ringDead) != 0 || IsClosed || _policyDead)
                return false;
            if (!_delivery.TryEnqueue((nuint)buf))
            {
                _server.CountSlowConsumer();
                // intent only: the OWNER frames and sends the CLOSE inside its flush loop.
                // (Calling QueueClose here ran QueueControl -> unconditional Notify from a
                // foreign thread; under saturation these duplicate pushes filled the owner's
                // notify stack while it sat in Die() gate-wait -> systemic freeze, DESIGN §20)
                Interlocked.CompareExchange(ref _pendingCloseReason, (int)CloseReason.SlowConsumer, -1);
                _policyDead = true;
                WakeOwnerNotifyOnly();
                return false;
            }
            Interlocked.Increment(ref _deliveryDepth);
            int len = MsgBuf.GetLength(buf);
            long pending = Interlocked.Add(ref _pendingBytes, len);
            if (pending > _server.Config.MaxPendingBytes)
            {
                // frame IS enqueued (delivered best-effort before shutdown): the budget close is
                // policy, not a refusal — returning true here would double-release the buffer
                _server.CountSlowConsumer();
                Interlocked.CompareExchange(ref _pendingCloseReason, (int)CloseReason.SlowConsumer, -1);
                _policyDead = true;
            }
            WakeOwner();
            return true;
        }
        finally
        {
            if (foreign) Interlocked.Decrement(ref _gate);
        }
        }
        finally
        {
            if (t0 != 0)
                _server.HistEnqueue.RecordTick(t0);
        }
    }

    private bool IsOwnerThread() => Thread.CurrentThread == _worker.OwnThread;

    /// <summary>Wake without frame state mutations (policy paths).</summary>
    private void WakeOwnerNotifyOnly()
    {
        if (IsOwnerThread())
            FlushDeliveries();
        else if (Interlocked.Exchange(ref _notified, 1) == 0)
            _worker.Notify(_fd);
    }

    private void WakeOwner()
    {
        if (IsOwnerThread())
        {
            FlushDeliveries();
            return;
        }
        if (Interlocked.Exchange(ref _notified, 1) == 0)
            _worker.Notify(_fd);
    }

    public void FlushDeliveries()
    {
        if (IsClosed)
            return;
        while (true) // drain-until-empty-or-EAGAIN: returning with work pending MUST keep _notified armed
        {
            Refill();
            if (_outq.Count == 0 && _heldPtr == 0)
            {
                // Exchange (not plain write): we must OBSERVE any concurrent claim when clearing.
                // A plain Write(0) after a producer's Exchange saw our stale 1 loses the wake —
                // the producer skipped Notify believing the wake was pending, while we were about
                // to disarm (M4 stall postmortem, DESIGN §20).
                Interlocked.Exchange(ref _notified, 0);
                // lost-wake guard: something may have landed between refill and clear
                if (_delivery.TryDequeue(out nuint extra))
                {
                    _outq.Add((long)extra);
                    Interlocked.Decrement(ref _deliveryDepth); // it LEFT the ring (was counted at enqueue)
                    Volatile.Write(ref _notified, 1);
                    Refill();
                }
                else
                {
                    // owner-thread policy execution (set by any thread via _pendingCloseReason)
                    int pending = Interlocked.Exchange(ref _pendingCloseReason, -1);
                    if (pending >= 0)
                    {
                        QueueControlNow((CloseReason)pending); // frame goes into the now-empty ring
                        continue;
                    }
                    if (_wantsOut)
                    {
                        _worker.Modify(_fd, Native.EpollIn);
                        _wantsOut = false;
                    }
                    if (_policyDead)
                    {
                        Die(); // CLOSE and backlog are on the wire; tear down now
                        return;
                    }
                    return;
                }
            }

            Native.IOVec* iov = stackalloc Native.IOVec[257];
            int cnt = 0;
            long bytesOffered = 0;
            if (_heldPtr != 0)
            {
                iov[cnt++] = new Native.IOVec { Base = (nint)(_heldPtr + _heldOff), Len = (nuint)(_heldLen - _heldOff) };
                bytesOffered += _heldLen - _heldOff;
            }
            for (int i = 0; i < _outq.Count && cnt < 256; i++)
            {
                int len = MsgBuf.GetLength(_outq[i]);
                iov[cnt++] = new Native.IOVec { Base = (nint)_outq[i], Len = (nuint)len };
                bytesOffered += len;
            }

            long w;
            do
            {
                w = Native.Writev(_fd, iov, cnt);
            }
            while (w < 0 && Native.LastErr == Native.EINTR);

            if (w > 0)
            {
                ConsumeWritten(w);
                continue;
            }
            if (w == 0)
            {
                Die(); // writev(2)==0 with data pending: degenerate socket state, close
                return;
            }
            int err = Native.LastErr;
            if (err is Native.EAGAIN or Native.EWOULDBLOCK)
            {
                if (!_wantsOut)
                {
#if BELL_TRACE_WRITER
                    Console.Error.WriteLine($"[w] conn#{ConnId} fd={_fd} arm OUT outq={_outq.Count} held={_heldPtr != 0} pending={_pendingBytes}");
#endif
                    var ev = stackalloc byte[Native.EpollAbi.Stride];
                    Native.EpollAbi.Set(ev, Native.EpollIn | Native.EpollOut, (ulong)(uint)_fd);
                    int rc = Native.EpollCtl(_worker.Epfd, Native.EpollCtlMod, _fd, ev);
                    _wantsOut = true;
#if BELL_TRACE_WRITER
                    Console.Error.WriteLine($"[w] conn#{ConnId} arm OUT rc={rc} err={Native.LastErr} outq={_outq.Count}");
#endif
                }
                return;
            }
            Die();
            return;
        }
    }

    private void Refill()
    {
        while (_outq.Count < 512 && _delivery.TryDequeue(out nuint ptr))
        {
            _outq.Add((long)ptr);
            Interlocked.Decrement(ref _deliveryDepth);
        }
    }

    private void ConsumeWritten(long written)
    {
        long rem = written;
        while (rem > 0)
        {
            if (_heldPtr != 0)
            {
                int avail = _heldLen - _heldOff;
                if (avail <= rem)
                {
                    ReleaseBuf(_heldPtr, _heldLen);
                    _heldPtr = 0;
                    _heldLen = 0;
                    _heldOff = 0;
                    rem -= avail;
                    continue;
                }
                _heldOff += (int)rem;
                return;
            }
            long handle = _outq[0];
            int len = MsgBuf.GetLength(handle);
            if (len <= rem)
            {
                _outq.RemoveAt(0);
                ReleaseBuf(handle, len);
                rem -= len;
            }
            else
            {
                _outq.RemoveAt(0);
                _heldPtr = handle;
                _heldLen = len;
                _heldOff = (int)rem;
                return;
            }
        }
    }

    private void ReleaseBuf(long handle, int len)
    {
        _server.Pool.Release(handle);
        Interlocked.Add(ref _pendingBytes, -len);
        Interlocked.Add(ref _server.Stats.BytesOut, len);
    }

    public void OnWritable()
    {
#if BELL_TRACE_WRITER
        Console.Error.WriteLine($"[w] conn#{ConnId} fd={_fd} WRITABLE outq={_outq.Count} held={_heldPtr != 0}");
#endif
        FlushDeliveries();
    }

    // ---- control frames & teardown ---------------------------------------------------------------

    public void SendHelloControl()
    {
        var cfg = _server.Config;
        QueueControl(static (ref BinWriter w, ServerConfig c) =>
        {
            byte[] id = Encoding.UTF8.GetBytes(c.ServerId);
            Frames.WriteHello(ref w, c.PingMax, c.Caps, (uint)c.MaxPayload, c.PingIntervalMs,
                (ushort)Math.Min(c.AuthTimeoutMs, ushort.MaxValue), id);
        }, cfg);
    }

    private delegate void ControlEncode<T>(ref BinWriter w, T state);

    private void QueueControl<T>(ControlEncode<T> encode, T state)
    {
        // size generously then encode; control frames are tiny and rare (conn-rate).
        // NEVER block the worker: enqueue attempts are bounded on both lanes; a dropped frame
        // still tears down via _policyDead → Die → FIN, which the peer observes. (The original
        // unbounded inline-drain loop here was the M4 freeze's primary mechanism — DESIGN §20.)
        byte[] tmp = ArrayPool<byte>.Shared.Rent(2048);
        try
        {
            var w = new BinWriter(tmp);
            encode(ref w, state);
            int len = (int)w.Position;
            long buf = _server.Pool.Acquire(len);
            var bw = new BinWriter(MsgBuf.AsSpan(buf, len));
            encode(ref bw, state);
            MsgBuf.SetLength(buf, (int)bw.Position);
            MsgBuf.AddRef(buf);
            // gate = remote-holder epoch (see EnqueueRemote): only foreign threads take it, so an
            // owner-thread chain (EnqueueRemote → QueueClose → here → flush → Die) never waits on
            // its own counter. Foreign enqueue is fenced against Die()'s drain by gate-zero.
            bool foreign = !IsOwnerThread();
            if (foreign) Interlocked.Increment(ref _gate);
            try
            {
                if (Volatile.Read(ref _ringDead) != 0 || IsClosed)
                {
                    _server.Pool.Release(buf);
                    return;
                }
                int spins = 0;
                // OWNER: one attempt, no inline flush (no nested flush state, no self-gate wait).
                // On failure the frame is dropped — a CLOSE still tears down via _policyDead → Die
                // → FIN, and _pendingCloseReason re-queues it via QueueControlNow once drained.
                // FOREIGN: bounded spin outlasts a transient full-ring moment; drop is the same
                // policy fallback.
                bool enqueued = _delivery.TryEnqueue((nuint)buf);
                while (!enqueued && foreign)
                {
                    if (++spins > 20_000)
                        break;
                    Thread.SpinWait(32);
                    enqueued = _delivery.TryEnqueue((nuint)buf);
                }
                if (enqueued)
                {
                    Interlocked.Increment(ref _deliveryDepth);
                    Interlocked.Add(ref _pendingBytes, len);
                }
                else
                {
                    _server.CountControlDrop();
                    _server.Pool.Release(buf);
                }
            }
            finally
            {
                if (foreign) Interlocked.Decrement(ref _gate);
            }
            if (IsOwnerThread())
                FlushDeliveries(); // owner: residual backlog is covered by the EPOLLOUT arm
            else
                _worker.Notify(_fd); // unconditional wake: bypasses the _notified dedup
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(tmp);
        }
    }

    private void QueueControlNow(CloseReason reason)
    {
        byte[] msg = "policy close"u8.ToArray();
        int size = Bwp.FrameHeaderSize + CloseFixed.WireSize + 2 + msg.Length;
        long buf = _server.Pool.Acquire(size);
        var w = new BinWriter(MsgBuf.AsSpan(buf, size));
        Frames.WriteClose(ref w, reason, msg);
        MsgBuf.SetLength(buf, (int)w.Position);
        MsgBuf.AddRef(buf);
        if (_delivery.TryEnqueue((nuint)buf))
        {
            Interlocked.Increment(ref _deliveryDepth);
            Interlocked.Add(ref _pendingBytes, (int)w.Position);
        }
        else
            _server.Pool.Release(buf);
    }

    internal void QueueClose(CloseReason reason, string message)
    {
        Interlocked.CompareExchange(ref _pendingCloseReason, (int)reason, -1);
        _policyDead = true;
        QueueControl(static (ref BinWriter w, (CloseReason r, string m) p) =>
        {
            byte[] msg = Encoding.UTF8.GetBytes(p.m);
            Frames.WriteClose(ref w, p.r, msg);
        }, (reason, message));
    }

    /// <summary>M5 drain: deliberate policy close — backlog first, CLOSE(Shutdown), FIN.</summary>
    public void DrainClose() => QueueClose(CloseReason.Shutdown, "server draining");

    public void Close() => Die();

    private void Die()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0)
            return;
        _worker.Unregister(_fd);
        Native.close(_fd);
        _rx.Dispose();
        // retire delivery: drain + dispose under the same mini-epoch gate as the BCL conn
        Volatile.Write(ref _ringDead, 1);
        var spin = default(SpinWait);
        while (Volatile.Read(ref _gate) != 0)
            spin.SpinOnce();
        while (_delivery.TryDequeue(out nuint leftover))
            _server.Pool.Release((long)leftover);
        foreach (long handle in _outq)
            _server.Pool.Release(handle);
        _outq.Clear();
        if (_heldPtr != 0)
            _server.Pool.Release(_heldPtr);
        _delivery.Dispose();
        _worker.Server.Router.RemoveConn(this);
        Interlocked.Decrement(ref _server.Stats.ActiveConnections);
    }

    internal string DebugState()
    {
        return $"fd={_fd} welcomed={Welcomed} outq={_outq.Count} held={_heldPtr != 0} notified={Volatile.Read(ref _notified)} wantsOut={_wantsOut} pending={Volatile.Read(ref _pendingBytes)} dead={IsClosed} depth={_deliveryDepth}";
    }

    private long _deliveryDepth; // approximate ring occupancy (enqueue++, dequeue--)

    public void RetireDelivery()
    {
        // reactor conns retire inside Die() (single-threaded ownership makes the gate local)
    }
}
