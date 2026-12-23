using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.IO;
using Bellows.Protocol.Wire;

namespace Bellows.Client;

/// <summary>
/// BWP client: TCP connect → pump reads HELLO → replies START → resolves on WELCOME.
/// All socket writes happen under one lock (frame ordering: REG before its PUB); reads and
/// handler dispatch run on the single pump task. This is the M1 core — reconnect policy,
/// async write queueing and cancellation plumbing land with M2 (DESIGN.md §7).
/// </summary>
public sealed class BellowsClient : IAsyncDisposable
{
    private Socket _sock;
    private readonly ClientOptions _opts;
    private readonly object _lock = new();
    private WireBuffer _rx = new();
    private readonly byte[] _readBuf = new byte[16 * 1024];
    private byte[] _pend = new byte[64 * 1024];   // publish staging: coalesces frames per Send
    private int _pendLen;
    private readonly Dictionary<string, uint> _subjectAliases = [];          // client-side REG space
    private readonly Dictionary<uint, string> _serverAliases = [];           // server-side REG space
    private readonly Dictionary<uint, (Action<BellowsMessage> Handler, string Subject, string? Queue, bool Raw)> _subs = [];
    private readonly HashSet<uint> _rawSids = [];
    private IPEndPoint? _endpoint;                 // remembered for AutoReconnect (M5)
    private int _reconnecting;                     // 0/1: single reconnect loop guard

    /// <summary>Sink for SubscribeRaw deliveries.</summary>
    public Action<ReadOnlySpan<byte>>? OnRawDelivery { get; set; }
    private readonly Dictionary<ulong, TaskCompletionSource<bool>> _pongs = [];
    private TaskCompletionSource<ServerInfo> _welcomeTcs =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _lifetime = new();
    private FrameLimits _limits = FrameLimits.Default;
    private uint _nextSid = 1;
    private uint _nextAlias = 1;
    private uint _aliasMax = 1 << 20;
    private uint _serverMaxPayload = Bwp.DefaultMaxPayload;
    private uint _pingIntervalMs = 5_000;
    private byte _pingMax = 3;
    private ulong _pingCounter;
    private int _state; // 0 open, 1 closing/reconnecting, 2 closed
    private bool _handshaking; // reconnect socket attached, WELCOME + replay not finished yet (guarded by _lock)
    private int _disposeGuard;
    private string? _closeDetail;
    private Task? _pump;
    // Close observation (bell sub, hosting watchers): completes with the reason when the session
    // ends — server CLOSE/EOF/fault/dispose. Result carries the exception (not a faulted Task:
    // waiting observers must never surface unobserved-exception noise).
    private readonly TaskCompletionSource<Exception?> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Completes with the close reason (null = clean peer FIN with no detail) when this
    /// session ends. Consumers that must not hang on a dead broker await this alongside their
    /// work (bell sub since the M8 guard; exit semantics belong to the caller).</summary>
    public Task<Exception?> Closed => _closed.Task;

    public ServerInfo? Server { get; private set; }


    private BellowsClient(Socket sock, ClientOptions opts)
    {
        _sock = sock;
        _opts = opts;
    }

    public static async ValueTask<BellowsClient> ConnectAsync(IPEndPoint endpoint, ClientOptions? options = null)
    {
        options ??= new ClientOptions();
        var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        var client = new BellowsClient(sock, options);
        client._endpoint = endpoint;
        try
        {
            using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(client._lifetime.Token);
            connectCts.CancelAfter(options.ConnectTimeout);
            await sock.ConnectAsync(endpoint, connectCts.Token).ConfigureAwait(false);
            client._pump = Task.Run(client.PumpAsync);
            // handshake budget = connect + server scheduling: a healthy TCP connect comes from
            // the accept BACKLOG while the server hasn't even run the conn yet (M6 arm64 CI:
            // WELCOME arrives minutes late under pool starvation, connect() is instant)
            using var handshakeCts = CancellationTokenSource.CreateLinkedTokenSource(client._lifetime.Token);
            handshakeCts.CancelAfter(options.ConnectTimeout + options.ReadTimeout);
            await client._welcomeTcs.Task.WaitAsync(handshakeCts.Token).ConfigureAwait(false);
            return client;
        }
        catch
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    // ---- public surface -------------------------------------------------------------------------

    /// <summary>Register a subscription; handler runs on the pump thread — copy/queue inside if
    /// you must hop. Returns the sid (unique per connection while active).</summary>
    /// <summary>Zero-allocation delivery lane: callback receives the payload view directly
    /// (valid only during the call). For load tools & hot consumers.</summary>
    public uint SubscribeRaw(string subject, string? queue = null)
    {
        EnsureOpen();
        lock (_lock)
        {
            FlushPendingLocked();
            uint sid = _nextSid++;
            _subs[sid] = (_ => { }, subject, queue, Raw: true);
            _rawSids.Add(sid);
            uint subjAlias = EnsureAliasLocked(subject);
            uint queueAlias = queue is null ? 0 : EnsureAliasLocked(queue);
            byte[] buf = new byte[Bwp.FrameHeaderSize + SubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteSub(ref w, sid, SubjectRef.OfAlias(subjAlias),
                queue is null ? SubjectRef.None : SubjectRef.OfAlias(queueAlias));
            SendLocked(buf, w.Position);
            return sid;
        }
    }

    /// <summary>Live-view delivery for consumers that decode in place (Bellows.Messaging inline
    /// lane). <paramref name="payload"/> is a view into the connection's wire buffer — valid only
    /// for the duration of the call; copy out if you must keep it. The span never crosses an
    /// await or thread (ref-struct discipline makes misuse a compile error, not a corruption).</summary>
    public delegate void SpanDelivery(uint sid, string subject, string? replyTo, ReadOnlySpan<byte> payload);

    public uint SubscribeSpan(string subject, SpanDelivery handler, string? queue = null)
    {
        EnsureOpen();
        ArgumentNullException.ThrowIfNull(handler);
        lock (_lock)
        {
            FlushPendingLocked();
            uint sid = _nextSid++;
            _spanSubs[sid] = (handler, subject, queue);
            uint subjAlias = EnsureAliasLocked(subject);
            uint queueAlias = queue is null ? 0 : EnsureAliasLocked(queue);
            byte[] buf = new byte[Bwp.FrameHeaderSize + SubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteSub(ref w, sid, SubjectRef.OfAlias(subjAlias),
                queue is null ? SubjectRef.None : SubjectRef.OfAlias(queueAlias));
            SendLocked(buf, w.Position);
            return sid;
        }
    }

    private readonly Dictionary<uint, (SpanDelivery Handler, string Subject, string? Queue)> _spanSubs = [];


    public uint Subscribe(string subject, Action<BellowsMessage> handler, string? queue = null)
    {
        EnsureOpen();
        lock (_lock)
        {
            FlushPendingLocked(); // FIFO: any queued publishes precede this SUB
            uint sid = _nextSid++;
            uint subjAlias = EnsureAliasLocked(subject);
            uint queueAlias = queue is null ? 0 : EnsureAliasLocked(queue);
            _subs[sid] = (handler, subject, queue, Raw: false);
            byte[] buf = new byte[Bwp.FrameHeaderSize + SubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteSub(ref w, sid, SubjectRef.OfAlias(subjAlias),
                queue is null ? SubjectRef.None : SubjectRef.OfAlias(queueAlias));
            SendLocked(buf, w.Position);
            return sid;
        }
    }

    /// <summary>maxMsgs = 0 removes now; &gt; 0 keeps the sub alive for that many further
    /// deliveries (§6 tail flush).</summary>
    public void Unsubscribe(uint sid, uint maxMsgs = 0)
    {
        lock (_lock)
        {
            FlushPendingLocked();
            if (maxMsgs == 0)
            {
                _subs.Remove(sid);
                _spanSubs.Remove(sid);
            }
            byte[] buf = new byte[Bwp.FrameHeaderSize + UnsubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteUnsub(ref w, sid, maxMsgs);
            SendLocked(buf, w.Position);
        }
    }

    /// <summary>Alias hot path: subject goes through the per-connection REG table (cached —
    /// repeated publishes cost zero string work beyond the dictionary hit). Reply inboxes are
    /// sent inline (v0 rule: they are high-cardinality, aliasing them would burn the table).</summary>
    /// <summary>Fire-and-forget publish; reaches the socket before this call returns
    /// (NATS-style client semantics — no hidden buffering surprises).</summary>
    public void Publish(string subject, ReadOnlySpan<byte> payload = default, string? replyTo = null)
        => PublishCore(subject, payload, replyTo, flushNow: true, aliasSubject: true);

    /// <summary>Stages the frame in the connection's 64 KiB pending buffer; call Flush() to
    /// ship. For throughput loops — amortizes one Send per batch instead of per message.</summary>
    public void PublishBatched(string subject, ReadOnlySpan<byte> payload = default, string? replyTo = null)
        => PublishCore(subject, payload, replyTo, flushNow: false, aliasSubject: true);

    /// <summary>Publish with an INLINE subject instead of a connection-scoped REG alias
    /// (PROTOCOL.md §1). For replies to high-cardinality one-shot subjects — notably the
    /// `_INBOX.&lt;guid&gt;` reply subjects minted per request: aliasing those via Publish would
    /// permanently burn one REG slot each against the server's never-evicted AliasMax budget.
    /// No REG frame is written; the subject rides inline in the PUB body.</summary>
    public void PublishInline(string subject, ReadOnlySpan<byte> payload = default, string? replyTo = null)
        => PublishCore(subject, payload, replyTo, flushNow: true, aliasSubject: false);

    private void PublishCore(string subject, ReadOnlySpan<byte> payload, string? replyTo, bool flushNow, bool aliasSubject)
    {
        EnsureOpen();
        byte[]? subjectBytes = aliasSubject ? null : Encoding.UTF8.GetBytes(subject);
        byte[]? replyBytes = replyTo is null ? null : Encoding.UTF8.GetBytes(replyTo);
        lock (_lock)
        {
            SubjectRef subjRef = aliasSubject
                ? SubjectRef.OfAlias(EnsureAliasLocked(subject))
                : SubjectRef.OfInline(subjectBytes!);
            SubjectRef replyRef = replyBytes is null ? SubjectRef.None : SubjectRef.OfInline(replyBytes);
            int size = Bwp.FrameHeaderSize + PubFixed.WireSize
                       + subjRef.ExtraSize + replyRef.ExtraSize + payload.Length;
            if (_pendLen + size > _pend.Length)
                FlushPendingLocked();
            if (size > _pend.Length)
            {
                // single frame larger than the staging buffer: direct send (still ordered)
                byte[] big = ArrayPool<byte>.Shared.Rent(size);
                try
                {
                    var bw = new BinWriter(big.AsSpan(0, size));
                    Frames.WritePub(ref bw, subjRef, replyRef, payload);
                    SendRawLocked(big, (int)bw.Position);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(big, clearArray: false);
                }
                return;
            }
            var w = new BinWriter(_pend.AsSpan(_pendLen, size));
            Frames.WritePub(ref w, subjRef, replyRef, payload);
            _pendLen += (int)w.Position;
            if (flushNow)
                FlushPendingLocked();
        }
    }

    /// <summary>Ship staged publishes to the socket. Ordering: everything previously published
    /// (and any earlier control frame) is already flushed by then.</summary>
    public void Flush()
    {
        lock (_lock)
            FlushPendingLocked();
    }

    private void FlushPendingLocked()
    {
        if (_pendLen == 0)
            return;
        int len = _pendLen;
        _pendLen = 0; // reset first: SendRaw may throw; frames are dropped on a dead connection anyway
        SendRawLocked(_pend, len);
    }

    private void SendRawLocked(byte[] buf, int length)
    {
        if (_state != 0)
            return;
        try
        {
            _sock.Send(buf.AsSpan(0, length), SocketFlags.None);
        }
        catch (SocketException)
        {
            _state = 1; // pump surfaces the close
        }
    }

    /// <summary>Request/reply via an inbox subscription — the same DELIVER path, no wire extras (§6).
    /// The span overload copies once; async signatures cannot carry ref structs.</summary>
    public ValueTask<BellowsMessage> RequestAsync(string subject, ReadOnlySpan<byte> payload, CancellationToken ct = default)
        => RequestAsyncCore(subject, payload.ToArray(), ct);

    private async ValueTask<BellowsMessage> RequestAsyncCore(string subject, byte[] payload, CancellationToken ct)
    {
        string inbox = $"_INBOX.{Guid.NewGuid():N}";
        var tcs = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        uint sid = Subscribe(inbox, m => tcs.TrySetResult(m));
        byte[] copy = payload;
        try
        {
            // P2-integration bug-fix: the inbox must ride the PUB as replyTo — without it the
            // DELIVER echoes no reply ref and every request dies on its timeout. (bell req was
            // on this path all along; no CI leg ever awaited a responder, so it stayed latent.)
            Publish(subject, copy, replyTo: inbox);
            Flush();
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(_opts.RequestTimeout);
            return await tcs.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        finally
        {
            Unsubscribe(sid);
        }
    }

    public async ValueTask<bool> PingAsync(CancellationToken ct = default)
    {
        ulong opaque;
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_lock)
        {
            opaque = ++_pingCounter;
            _pongs[opaque] = tcs;
            byte[] buf = new byte[Bwp.FrameHeaderSize + PingFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WritePingPong(ref w, FrameKind.Ping, opaque);
            SendLocked(buf, w.Position);
        }
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_opts.RequestTimeout);
        try
        {
            return await tcs.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            lock (_lock) _pongs.Remove(opaque);
            return false;
        }
    }

    public void Close(string message = "")
    {
        lock (_lock)
        {
            if (_state != 0)
                return;
            FlushPendingLocked(); // staged publishes must precede the CLOSE frame
            _state = 1;
            byte[] msg = Encoding.UTF8.GetBytes(message);
            byte[] buf = new byte[Bwp.FrameHeaderSize + CloseFixed.WireSize + 2 + msg.Length];
            var w = new BinWriter(buf);
            Frames.WriteClose(ref w, CloseReason.Normal, msg);
            SendLocked(buf, w.Position);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeGuard, 1) != 0)
            return; // idempotent: await using + explicit calls both safe
        Close();
        _lifetime.Cancel();
        _sock.Dispose();
        try
        {
            if (_pump is not null)
                await _pump.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (SocketException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        _state = 2;
        _closed.TrySetResult(new ConnectionClosedException(_closeDetail ?? "disposed")); // pump-less paths (connect-failure dispose); real reason wins the race to TrySetResult
        _lifetime.Dispose();
    }

    // ---- pump + dispatch -------------------------------------------------------------------------

    private async Task PumpAsync()
    {
        var sock = _sock; // THIS pump's socket: a later AutoReconnect swaps _sock; we own ours
        try
        {
            while (true)
            {
                int n = await sock.ReceiveAsync(_readBuf, SocketFlags.None, _lifetime.Token).ConfigureAwait(false);
                if (n == 0)
                    break; // server closed

                _readBuf.AsSpan(0, n).CopyTo(_rx.Writable(n));
                _rx.CommitRead(n);

                FrameOutcome outcome = FrameOutcome.NeedMore;
                FrameError ferr = FrameError.None;
                while (_rx.TryNextFrame(_limits, out RawFrame f, out outcome, out ferr))
                    HandleFrame(f);
                if (outcome == FrameOutcome.Error)
                {
                    Fault(new WireException(CloseReason.ProtocolViolation, $"framing error: {ferr}"));
                    return;
                }
            }
            Fault(new ConnectionClosedException(_closeDetail ?? "connection closed by peer"));
        }
        catch (OperationCanceledException)
        {
            Fault(new ConnectionClosedException("disposed"));
        }
        catch (SocketException se)
        {
            Fault(new ConnectionClosedException($"socket: {se.Message}"));
        }
        catch (WireException we)
        {
            Fault(we);
        }
        catch (Exception e)
        {
            // PRODUCT FIX (M6): unexpected pump exceptions previously faulted the pump task
            // SILENTLY (unobserved, only surfaced in trace builds): the connection stopped
            // reading while publishes still "succeeded" into a dead socket — the M6
            // RingSaturation debt's true mechanism. Record + fault loudly.
            _closeDetail ??= $"pump fault: {e.GetType().Name}: {e.Message}";
#if BELL_TRACE_NOTIFY
            Console.Error.WriteLine($"[pump] FAULT: {e.GetType().Name}: {e.Message}");
#endif
            Fault(e);
        }
        finally
        {
            // close OUR socket on exit (EOF or fault): the server's reader must see FIN promptly
            // after a drain — a lingering half-open client socket would hold the conn past its
            // budget until Abort() turned the shutdown into an RST (M5: that ate the backlog)
            try { sock.Dispose(); }
            catch (SocketException)
            {
            }
        }
    }

    private void HandleFrame(RawFrame f)
    {
        switch (f.Kind)
        {
            case FrameKind.Hello:
            {
                HelloView h = Frames.ReadHello(f.Body);
                _serverMaxPayload = h.MaxPayload;
                _pingIntervalMs = h.PingIntervalMs;
                _pingMax = h.PingMax;
                _limits = FrameLimits.ForPayload((int)Math.Min(h.MaxPayload, Bwp.DefaultMaxPayload));
                SendStart(h);
                return;
            }
            case FrameKind.Welcome:
            {
                WelcomeView wv = Frames.ReadWelcome(f.Body);
                _aliasMax = wv.AliasMax;
                Server = new ServerInfo(Encoding.UTF8.GetString(wv.ServerId), _serverMaxPayload,
                    _pingIntervalMs, _pingMax, wv.AliasMax);
                _welcomeTcs.TrySetResult(Server);
                return;
            }
            case FrameKind.Reg:
            {
                RegView r = Frames.ReadReg(f.Body);
                lock (_lock)
                    _serverAliases[r.Alias] = Encoding.UTF8.GetString(r.Subject);
                return;
            }
            case FrameKind.Deliver:
            {
                DeliverView d = Frames.ReadDeliver(f.Body);
                if (_rawSids.Contains(d.Sid))
                {
                    try { OnRawDelivery?.Invoke(d.Payload); } catch { }
                    return; // raw lane: no allocations
                }
                // Span lane (SubscribeSpan): live payload view, no BellowsMessage, no copy (§5).
                // Subject/reply resolve exactly like the copied lane — alias hits are cached
                // strings (alloc-free), inline strings decode (rare, request replies).
                SpanDelivery? spanHandler;
                string spanSubjectFallback;
                string? spanBound = null;
                lock (_lock)
                {
                    if (_spanSubs.TryGetValue(d.Sid, out var srec))
                    {
                        spanHandler = srec.Handler;
                        spanSubjectFallback = srec.Subject;
                        if (d.SubjMode != RefMode.Inline)
                            _serverAliases.TryGetValue(d.SubjAlias, out spanBound);
                    }
                    else
                    {
                        spanHandler = null;
                        spanSubjectFallback = "";
                    }
                }
                if (spanHandler is not null)
                {
                    string spanSubject = d.SubjMode switch
                    {
                        RefMode.Inline => Encoding.UTF8.GetString(d.SubjInline),
                        _ => spanBound ?? spanSubjectFallback,
                    };
                    string? spanReply = d.ReplyMode == RefMode.Inline && !d.ReplyInline.IsEmpty
                        ? Encoding.UTF8.GetString(d.ReplyInline)
                        : null;
                    try
                    {
                        spanHandler(d.Sid, spanSubject, spanReply, d.Payload); // never holds the lock: re-entrancy is legal
                    }
                    catch
                    {
                        // user handlers must never take down the pump (same rule as the copied lane)
                    }
                    return;
                }
                Action<BellowsMessage> handler;
                string recSubject;
                string? bound = null;
                lock (_lock)
                {
                    if (!_subs.TryGetValue(d.Sid, out var rec))
                        return; // §6: stale sid = silent drop
                    handler = rec.Handler;
                    recSubject = rec.Subject;
                    if (d.SubjMode != RefMode.Inline)
                        _serverAliases.TryGetValue(d.SubjAlias, out bound);
                }
                // handler invoked OUTSIDE the lock — user callbacks may re-enter client APIs
                string subject = d.SubjMode switch
                {
                    RefMode.Inline => Encoding.UTF8.GetString(d.SubjInline),
                    _ => bound ?? recSubject, // same-connection echo of our own alias space (§5)
                };
                string? replyTo = d.ReplyMode == RefMode.Inline && !d.ReplyInline.IsEmpty
                    ? Encoding.UTF8.GetString(d.ReplyInline)
                    : null;
                var msg = new BellowsMessage
                {
                    Sid = d.Sid,
                    Subject = subject,
                    ReplyTo = replyTo,
                    Payload = d.Payload.ToArray(), // one copy at the client boundary (wire view dies with the buffer)
                };
                try
                {
                    handler(msg);
                }
                catch
                {
                    // user handlers must never take down the pump (M2 counts these)
                }
                return;
            }
            case FrameKind.Ping:
            {
                ulong op = Frames.ReadPing(f.Body);
                lock (_lock)
                {
                    byte[] buf = new byte[Bwp.FrameHeaderSize + PingFixed.WireSize];
                    var w = new BinWriter(buf);
                    Frames.WritePingPong(ref w, FrameKind.Pong, op);
                    SendInternalLocked(buf, w.Position);
                }
                return;
            }
            case FrameKind.Pong:
            {
                ulong op = Frames.ReadPing(f.Body);
                TaskCompletionSource<bool>? tcs;
                lock (_lock)
                {
                    _pongs.TryGetValue(op, out tcs);
                    _pongs.Remove(op);
                }
                tcs?.TrySetResult(true);
                return;
            }
            case FrameKind.Close:
            {
                CloseView c = Frames.ReadClose(f.Body);
                _closeDetail = $"server CLOSE({c.Reason}): {Encoding.UTF8.GetString(c.Message)}";
                return; // EOF follows
            }
            default:
                return; // non-OPTIONAL unknown kinds are rejected by FrameReader upstream
        }
    }

    private void SendStart(HelloView h)
    {
        _ = h; // START's own version/caps come from options; HELLO fields already applied
        byte[] clientId = Encoding.UTF8.GetBytes(_opts.ClientId);
        byte[] token = Encoding.UTF8.GetBytes(_opts.Token ?? "");
        byte[] user = Encoding.UTF8.GetBytes(_opts.User ?? "");
        byte[] pass = Encoding.UTF8.GetBytes(_opts.Password ?? "");
        int size = Bwp.FrameHeaderSize + StartFixed.WireSize + 8
                   + clientId.Length + token.Length + user.Length + pass.Length;
        byte[] buf = new byte[size];
        var w = new BinWriter(buf);
        Frames.WriteStart(ref w, Caps.None, clientId, token, user, pass);
        lock (_lock)
            SendInternalLocked(buf, w.Position);
    }

    /// <summary>Bind-or-reuse a client alias; REG is written inside the caller's lock so it can
    /// never reorder behind its first PUB/SUB (ordering rule §5). Caller holds <c>_lock</c>.
    /// <paramref name="internalSend"/> is for subscription replay on a reconnecting session,
    /// which writes REG while <c>_state</c> is still non-open (handshake window).</summary>
    private uint EnsureAliasLocked(string subject, bool internalSend = false)
    {
        if (_subjectAliases.TryGetValue(subject, out uint existing))
            return existing;
        if (_nextAlias > _aliasMax)
            throw new WireException(CloseReason.MaxAliases, "alias budget exhausted");
        uint alias = _nextAlias++;
        byte[] bytes = Encoding.UTF8.GetBytes(subject);
        int size = Bwp.FrameHeaderSize + RegFixed.WireSize + 2 + bytes.Length;
        byte[] buf = new byte[size];
        var w = new BinWriter(buf);
        Frames.WriteReg(ref w, alias, bytes);
        if (internalSend)
            SendInternalLocked(buf, w.Position);
        else
            SendLocked(buf, w.Position);
        _subjectAliases[subject] = alias;
        return alias;
    }

    private void SendLocked(byte[] frame, nuint written)
    {
        if (_state != 0)
            return;
        if (_pendLen != 0)
        {
            int len = _pendLen;
            _pendLen = 0;
            try { _sock.Send(_pend.AsSpan(0, len), SocketFlags.None); } catch (SocketException) { _state = 1; return; }
        }
        try
        {
            _sock.Send(frame.AsSpan(0, (int)written), SocketFlags.None);
        }
        catch (SocketException)
        {
            _state = 1; // pump surfaces the close
        }
    }

    /// <summary>Internal control write (START, PONG, replayed REG/SUB). Unlike SendLocked this
    /// is allowed during the reconnect handshake window (<c>_handshaking</c>) where the public
    /// surface is deliberately still non-open until WELCOME + subscription replay complete.
    /// Caller holds <c>_lock</c>.</summary>
    private void SendInternalLocked(byte[] frame, nuint written)
    {
        if (Volatile.Read(ref _state) != 0 && !_handshaking)
            return;
        if (_pendLen != 0)
        {
            int len = _pendLen;
            _pendLen = 0;
            try { _sock.Send(_pend.AsSpan(0, len), SocketFlags.None); } catch (SocketException) { Volatile.Write(ref _state, 1); return; }
        }
        try
        {
            _sock.Send(frame.AsSpan(0, (int)written), SocketFlags.None);
        }
        catch (SocketException)
        {
            Volatile.Write(ref _state, 1);
        }
    }

    private void EnsureOpen()
    {
        if (Volatile.Read(ref _state) != 0)
            throw new ConnectionClosedException(_closeDetail ?? "connection closed");
    }

    private void Fault(Exception e)
    {
        Volatile.Write(ref _state, 1); // publishes after a dead pump fail fast instead of vanishing
        _closed.TrySetResult(e); // observers waiting on Closed (sub liveness) — reason is the payload, never a faulted Task
        _welcomeTcs.TrySetException(e);
        TaskCompletionSource<bool>[] pending;
        lock (_lock)
        {
            _handshaking = false;
            pending = [.. _pongs.Values];
            _pongs.Clear();
        }
        foreach (var tcs in pending)
            tcs.TrySetException(e);
        // M5 AutoReconnect: exactly one loop per unplanned loss; dispose (guard set) never retries
        if (_opts.AutoReconnect && Volatile.Read(ref _disposeGuard) == 0
            && Volatile.Read(ref _state) == 1
            && Interlocked.CompareExchange(ref _reconnecting, 1, 0) == 0)
            _ = Task.Run(ReconnectLoopAsync);
    }

    private async Task ReconnectLoopAsync()
    {
        var backoff = _opts.ReconnectBackoff;
        try
        {
            for (int attempt = 0; ; attempt++)
            {
                if (_lifetime.IsCancellationRequested || Volatile.Read(ref _disposeGuard) != 0)
                    return;
                if (_opts.ReconnectAttempts > 0 && attempt >= _opts.ReconnectAttempts)
                {
                    Volatile.Write(ref _state, 2); // exhausted: permanent ConnectionClosed on use
                    return;
                }
                await Task.Delay(backoff, _lifetime.Token).ConfigureAwait(false);
                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, _opts.ReconnectMaxBackoff.Ticks));
                Socket? s = null;
                try
                {
                    s = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
                    using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
                    connectCts.CancelAfter(_opts.ConnectTimeout);
                    await s.ConnectAsync(_endpoint!, connectCts.Token).ConfigureAwait(false);
                    TaskCompletionSource<ServerInfo> welcome;
                    lock (_lock)
                    {
                        _sock = s;
                        s = null; // owned by the client now
                        _rx = new WireBuffer();
                        _pendLen = 0;
                        _subjectAliases.Clear();   // fresh REG space on the new session
                        _serverAliases.Clear();
                        _nextAlias = 1;
                        _closeDetail = null;
                        welcome = new TaskCompletionSource<ServerInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
                        _welcomeTcs = welcome;
                        _handshaking = true; // still non-open to callers: no PUB/SUB before WELCOME + replay
                        _pump = Task.Run(PumpAsync);
                    }
                    // PROTOCOL §4: only START is legal pre-WELCOME — replay strictly after it.
                    await welcome.Task.WaitAsync(_opts.ConnectTimeout + _opts.ConnectTimeout)
                                  .ConfigureAwait(false);
                    lock (_lock)
                    {
                        ReplaySubsLocked();
                        _handshaking = false;
                        Volatile.Write(ref _state, 0); // open BEFORE OnReconnected so publishing inside it works
                    }
                    _opts.OnReconnected?.Invoke();
                    return;
                }
                catch (OperationCanceledException)
                {
                    s?.Dispose();
                    lock (_lock) _handshaking = false;
                    return; // disposed mid-flight
                }
                catch (Exception)
                {
                    s?.Dispose();
                    lock (_lock) _handshaking = false;
                    Volatile.Write(ref _state, 1);
                    if (_lifetime.IsCancellationRequested)
                        return;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            lock (_lock) _handshaking = false;
            Volatile.Write(ref _reconnecting, 0);
        }
    }

    /// <summary>Re-issue REG+SUB for every live subscription on the new session (M5). Same sids —
    /// the server session is fresh, and handler/raw routing on this side never changed.</summary>
    private void ReplaySubsLocked()
    {
        foreach ((uint sid, var rec) in _subs)
        {
            uint subjAlias = EnsureAliasLocked(rec.Subject, internalSend: true);
            uint queueAlias = rec.Queue is null ? 0 : EnsureAliasLocked(rec.Queue, internalSend: true);
            byte[] buf = new byte[Bwp.FrameHeaderSize + SubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteSub(ref w, sid,
                SubjectRef.OfAlias(subjAlias),
                rec.Queue is null ? SubjectRef.None : SubjectRef.OfAlias(queueAlias));
            SendInternalLocked(buf, w.Position);
        }
        foreach ((uint sid, var rec) in _spanSubs) // P3 span lane replays sid-stable like the rest
        {
            uint subjAlias = EnsureAliasLocked(rec.Subject, internalSend: true);
            uint queueAlias = rec.Queue is null ? 0 : EnsureAliasLocked(rec.Queue, internalSend: true);
            byte[] buf = new byte[Bwp.FrameHeaderSize + SubFixed.WireSize];
            var w = new BinWriter(buf);
            Frames.WriteSub(ref w, sid,
                SubjectRef.OfAlias(subjAlias),
                rec.Queue is null ? SubjectRef.None : SubjectRef.OfAlias(queueAlias));
            SendInternalLocked(buf, w.Position);
        }
        if (_pendLen != 0)
            FlushPendingLocked();
    }
}

public sealed class ConnectionClosedException(string message) : InvalidOperationException(message);
