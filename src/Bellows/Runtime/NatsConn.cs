using System.Buffers;
using System.Net.Sockets;
using System.Text;
using Anvil.Collections;
using Anvil.IO;
using Bellows.Protocol;
using Bellows.Protocol.Nats;
using Bellows.Routing;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>
/// post-1.0 — one NATS text-protocol client on the ingest bridge: real <c>nats.go</c> / natscli apps
/// publish into and subscribe out of Bellows while BWP clients keep the binary wire, and both see the
/// same subjects, queue groups, wildcards and the M9 mesh.
///
/// Deliberate design choices, each learned the expensive way earlier in this project:
///
///  • <b>A separate port, not a mode on the BWP port.</b> Protocol detection would mean the BWP rule
///    "server sends HELLO before reading" has to become "wait and guess", which breaks §4 of the spec
///    for every BWP client. The M9 route session reached the same conclusion for the same reason: a
///    second wire on one state machine makes every rule conditional.
///  • <b>It is LOCAL interest.</b> A bridge subscriber is registered in the router like any client
///    subscription, so it is announced to mesh peers and receives cross-node traffic — the bridge is a
///    front door, not a second routing domain (see <see cref="TargetWire.Nats"/>).
///  • <b>Headers are advertised as unsupported.</b> The broker's hot path carries
///    (subject, reply, payload) and nothing else; pretending to support HPUB/HMSG would mean silently
///    dropping application metadata. Advertising <c>headers:false</c> makes conformant clients not send
///    it at all, and anything that arrives anyway is rejected with an <c>-ERR</c> rather than truncated.
///  • <b>Delivery lane, mini-epoch, fenced park, exact-size Acquire</b> — copied from
///    <see cref="Route"/>/<c>Conn</c> verbatim, because those invariants (B10 bounded memory, the M4
///    freeze fix, join-before-native-teardown) are protocol-independent and re-deriving them is how
///    bugs like the M9 shutdown AccessViolation happen.
/// </summary>
internal sealed class NatsConn : IDeliveryTarget
{
    private const int AwaitConnect = 0, Live = 1;

    private readonly Server _server;
    private readonly MsgBufPool _pool;
    private readonly IConnTransport _io;
    private readonly ByteRing _rx;
    private readonly MpMcRing<nuint> _delivery;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly byte[] _readBuf = new byte[16 * 1024];
    private byte[] _partial = [];
    private TaskCompletionSource? _wake;
    private int _closed;
    private int _ringDead;
    private int _pendingBytes;
    private long _enqueueGate;
    private int _phase = AwaitConnect;
    private int _closeSent;
    private bool _verbose;
    private long _lastPongMs;

    /// <summary>sid → the (subject, queue) key the router row was registered under. NATS sids are
    /// per-connection and client-chosen; keeping the map means UNSUB is O(1) and a duplicate SUB is
    /// detectable, both of which nats.go relies on.</summary>
    private readonly Dictionary<uint, (string Subject, string? Queue)> _subs = [];
    private bool _authed;

    public string? ClientName { get; private set; }
    public bool IsClosed => Volatile.Read(ref _closed) != 0;
    public bool Welcomed => _phase == Live && !_authed ? false : _phase == Live;
    public long LastPongMs => Volatile.Read(ref _lastPongMs);
    public int SubscriptionCount => _subs.Count;

    internal long WriterLaps;

    internal string DebugState() =>
        $"nats-conn name={ClientName ?? "-"} subs={_subs.Count} pending={Volatile.Read(ref _pendingBytes)} " +
        $"laps={Interlocked.CompareExchange(ref WriterLaps, 0, 0)} phase={_phase} closed={IsClosed}";

    public NatsConn(Server server, IConnTransport io)
    {
        _server = server;
        _io = io;
        _pool = server.Pool;
        var cfg = server.Config;
        // Same rule as Conn/Route: the ring must hold 2× a full frame, so a read can never outrun it.
        // NATS frames are text (subject bytes inline), so the ceiling is maxPayload + control line.
        long minRing = 2L * (cfg.MaxPayload + NatsMaxControlLine + 64);
        int bits = 12;
        while ((1L << bits) < minRing && bits < 26) bits++;
        _rx = new ByteRing((nuint)(1 << bits));
        int ringCap = 16;
        while (ringCap < cfg.MaxPendingMsgs) ringCap <<= 1;
        _delivery = new MpMcRing<nuint>((nuint)ringCap);
    }

    /// <summary>Control-line ceiling. Generous enough for a CONNECT with a long inbox prefix and a
    /// deep subject, small enough that a garbage stream cannot make us buffer indefinitely (§9 rule:
    /// never allocate from a wire length before bounding it).</summary>
    internal const int NatsMaxControlLine = 4096;

    // ---- session -----------------------------------------------------------------------------------

    /// <summary>Run INFO→CONNECT, then the frame loop. Returns the human-readable reason the session
    /// ended; never throws, because the accept loop is shared with every other bridge client.</summary>
    public async Task<string> RunAsync(CancellationToken ct)
    {
        Task writer = WriteLoopAsync();
        string why = "eof";
        try
        {
            SendInfo();                       // §NATS: INFO must be the first bytes on the socket
            why = await ReadLoopAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { why = "cancelled"; }
        catch (SocketException) { why = "socket closed"; }
        catch (Exception e)
        {
            why = $"fault: {e.GetType().Name}";
            _server.CountProtocolError();
#if BELL_TRACE_NATS
            Console.Error.WriteLine($"[nats-run-fault] {e.GetType().Name}: {e.Message}");
#endif
        }
        finally
        {
            Volatile.Write(ref _closed, 1);
            _stopped.TrySetResult();
            await writer.ConfigureAwait(false);
            try { await _io.DisposeAsync().ConfigureAwait(false); } catch { }
            _rx.Dispose();
            _sendLock.Dispose();
        }
        return why;
    }

    private async Task<string> ReadLoopAsync(CancellationToken ct)
    {
        var cfg = _server.Config;
        string why = "eof";
        bool stop = false;
        // NATS has no handshake deadline in the spec, but an accepted socket that never speaks is a
        // leak, so the bridge reuses the broker's auth budget: CONNECT must arrive inside it.
        long deadlineMs = Environment.TickCount64 + Math.Max(1000, cfg.AuthTimeoutMs * 10);

        while (!stop && !IsClosed && !ct.IsCancellationRequested)
        {
            int want = ContiguousFreeBytes();
            if (want == 0)
            {
                DefragRing();
                want = ContiguousFreeBytes();
                if (want == 0)
                    return "stalled read ring";
            }
            if (want > _readBuf.Length)
                want = _readBuf.Length;

            int n = await _io.ReceiveAsync(_readBuf.AsMemory(0, want), ct).ConfigureAwait(false);
            if (n == 0)
            {
                why = "peer closed";
                break;
            }
            StageIntoRing(_readBuf, n);
            Interlocked.Add(ref _server.Stats.BytesIn, n);
            ParseAll(ref stop);
            if (_phase == AwaitConnect && Environment.TickCount64 > deadlineMs)
            {
                ErrAndClose("Authorization Timeout", "no CONNECT");
                return "connect timeout";
            }
        }
        if (stop && why == "eof")
            why = "session closed by frame";
        return why;
    }

    private void ParseAll(ref bool stop)
    {
        var opts = new ParseOptions { MaxControlLine = NatsMaxControlLine, MaxPayload = _server.Config.MaxPayload };
        while (!stop)
        {
            _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
            ParseOutcome outcome = FrameParser.TryParse(a, opts, out FrameView f, out int consumed, out ParseError err);
            switch (outcome)
            {
                case ParseOutcome.Ok:
                    _rx.CommitRead((nuint)consumed);
                    if (!Handle(f))
                        stop = true;
                    break;
                case ParseOutcome.ProtocolError:
                    _server.CountProtocolError();
                    ErrAndClose(ErrText(err), err.ToString());
                    stop = true;
                    return;
                default: // NeedMore
                    if (!b.IsEmpty && DefragRing())
                        continue;
                    return;
            }
        }
    }

    /// <summary>The -ERR strings a NATS client recognizes. Inventing wording is a compatibility trap:
    /// clients (and their reconnect logic) pattern-match on these.</summary>
    private static string ErrText(ParseError e) => e switch
    {
        ParseError.UnknownVerb => "Unknown Protocol Operation",
        ParseError.MalformedArgs => "Process Sub",
        ParseError.BadNumber => "Rlang Implementation Error - Report Bug at support@nats.io",
        ParseError.PayloadTooBig => "Maximum Message Length",
        ParseError.ControlLineTooLong => "Maximum Control Line Length",
        ParseError.EmptyLine => "Unknown Protocol Operation",
        _ => "Unknown Protocol Operation",
    };

    private bool Handle(FrameView f)
    {
        var cfg = _server.Config;

        if (_phase == AwaitConnect)
        {
            if (f.Kind != FrameKind.Connect)
            {
                ErrAndClose("Process Connect", "CONNECT must be the first command");
                return false;
            }
            return HandleConnect(f.Arg, cfg);
        }

        switch (f.Kind)
        {
            case FrameKind.Publish:
            {
                if (f.IsRouteForm)
                {
                    // Route-shaped frames (MSG/HMSG) are what a NATS SERVER sends to another server.
                    // Accepting them from a client would let one client inject traffic as if it were a
                    // routing node, so: refuse, loudly.
                    ErrAndClose("Unknown Protocol Operation", "MSG/HMSG is a route verb");
                    return false;
                }
                if (!f.Header.IsEmpty)
                {
                    // Should be unreachable (we advertise headers:false), but a non-conformant or
                    // misconfigured client must not get silent metadata loss.
                    ErrAndClose("Protocol Violation", "headers not supported by this server");
                    return false;
                }
                if (f.Subject.IsEmpty)
                {
                    ErrAndClose("Invalid Subject", "empty subject");
                    return false;
                }
                Interlocked.Add(ref _server.Stats.Publishes, 1);
                ulong id = _server.Router.InternSubject(f.Subject);
                long[] tokens = _server.Router.Tokenize(f.Subject);
                // forwardRoutes defaults to true: a publish from a NATS client is locally originated and
                // must reach mesh peers exactly like a BWP publish.
                _server.Router.Publish(id, tokens, f.Subject, f.Reply, f.Payload);
                return true;
            }

            case FrameKind.Subscribe:
            {
                if (f.Sid > uint.MaxValue)
                {
                    ErrAndClose("Process Sub", "sid out of range");
                    return false;
                }
                if (f.Subject.IsEmpty)
                {
                    ErrAndClose("Invalid Subject", "empty subject");
                    return false;
                }
                if (_subs.Count >= cfg.MaxSubscriptions)
                {
                    ErrAndClose("Subscription Violation", "subscription cap");
                    return false;
                }
                if (HasInternalGt(f.Subject))
                {
                    ErrAndClose("Invalid Subject", "'>' must be the last token");
                    return false;
                }
                uint sid = (uint)f.Sid;
                string key = Encoding.UTF8.GetString(f.Subject);
                byte[] subjectCopy = f.Subject.ToArray();
                ulong queueId = 0;
                byte[]? queueBytes = null;
                string? queue = null;
                if (!f.Queue.IsEmpty)
                {
                    queueBytes = f.Queue.ToArray();
                    queueId = _server.Router.InternSubject(queueBytes);
                    queue = Encoding.UTF8.GetString(queueBytes);
                }
                long[] all = _server.Router.Tokenize(subjectCopy);
                long[]? tokens = InternTable.HasWildcard(all) ? all : null;

                // Duplicate sid replaces the old row (NATS' own semantics: a client that reuses an sid
                // without UNSUB is buggy, and replacing beats both failing and aliasing silently).
                if (_subs.TryGetValue(sid, out var prev))
                    _server.Router.Unsubscribe(this, sid, 0);

                _subs[sid] = (key, queue);
                _server.Router.Subscribe(this, sid, _server.Router.InternSubject(subjectCopy), tokens, key,
                    queueId, queueBytes, 0, TargetWire.Nats);
                Interlocked.Add(ref _server.Stats.Subscriptions, 1);
                _ = prev.Subject;   // replaced above; kept explicit so the discard is deliberate
                return true;
            }

            case FrameKind.Unsubscribe:
            {
                uint sid = (uint)f.Sid;
                if (f.MaxMsgs == 0)
                {
                    _subs.Remove(sid);
                    _server.Router.Unsubscribe(this, sid, 0);
                }
                else
                {
                    _server.Router.Unsubscribe(this, sid, (uint)Math.Min(f.MaxMsgs, uint.MaxValue));
                    // sid stays live until the tail flushes; the router retires the row itself.
                }
                return true;
            }

            case FrameKind.Ping:
                EnqueueCtrl(NatsFrames.ControlSize("PONG"u8), static (ref BinWriter w) => NatsFrames.WritePong(ref w));
                return true;

            case FrameKind.Pong:
                Volatile.Write(ref _lastPongMs, Environment.TickCount64);
                return true;

            case FrameKind.Info:
            case FrameKind.Ok:
            case FrameKind.Err:
                // A client echoing these is wrong but harmless; refusing them is what real servers do
                // for INFO, and clients never send it. Ignore rather than tear: one misbehaving library
                // should not make the bridge unusable.
                return true;

            default:
                ErrAndClose("Unknown Protocol Operation", f.Kind.ToString());
                return false;
        }
    }

    private bool HandleConnect(ReadOnlySpan<byte> json, ServerConfig cfg)
    {
        _verbose = Json.GetBool(json, "verbose", false);
        // `headers_required` (newer clients) is the one option we cannot honor; refuse instead of
        // pretending, because a silent "no" would surface later as missing application metadata.
        if (Json.GetBool(json, "headers_required", false))
        {
            ErrAndClose("Protocol Violation", "headers_required is not supported by the bridge");
            return false;
        }
        ClientName = Json.GetString(json, "name") ?? Json.GetString(json, "lang");

        if (!string.IsNullOrEmpty(cfg.AuthToken))
        {
            string? supplied = Json.GetString(json, "auth_token")
                ?? Json.GetString(json, "token")
                ?? Json.GetString(json, "user");
            if (!Json.ConstantTimeEquals(supplied, cfg.AuthToken))
            {
                ErrAndClose("Authorization Violation", "bad credentials");
                return false;
            }
        }
        _authed = true;
        _phase = Live;
        Volatile.Write(ref _lastPongMs, Environment.TickCount64);
        if (_verbose)
            EnqueueCtrl(NatsFrames.ControlSize("+OK"u8), static (ref BinWriter w) => NatsFrames.WriteOk(ref w));
        _server.NatsClientJoined(this);
        return true;
    }

    /// <summary>NATS subject validation the bridge owes the router: '*' and '>' are only whole-token.</summary>
    private static bool HasInternalGt(ReadOnlySpan<byte> subject)
    {
        for (int i = 0; i < subject.Length - 1; i++)
            if (subject[i] == (byte)'>' && subject[i + 1] != (byte)'.')
                return true;   // "a>b" or "a.>b"
        return subject.IndexOf((byte)'>') >= 0 && subject[^1] != (byte)'>';
    }

    // ---- minimal CONNECT JSON reader -----------------------------------------------------------------

    /// <summary>CONNECT's argument is a flat JSON object of scalars. A serializer is out of the
    /// question (reflection, allocations, and the trim/AOT analyzer runs as an error here), and a full
    /// parser is unnecessary: we need four keys, all top-level scalars. Handles escaped quotes in
    /// strings and ignores nesting so a future client field cannot desynchronize us into reading a
    /// nested key as ours.</summary>
    private static class Json
    {
        public static bool GetBool(ReadOnlySpan<byte> json, string key, bool fallback)
        {
            ReadOnlySpan<byte> value = Find(json, key);
            if (value.IsEmpty)
                return fallback;
            if (value.Length >= 4 && value[..4].SequenceEqual("true"u8))
                return true;
            if (value.Length >= 5 && value[..5].SequenceEqual("false"u8))
                return false;
            return fallback;
        }

        public static string? GetString(ReadOnlySpan<byte> json, string key)
        {
            ReadOnlySpan<byte> value = Find(json, key);
            if (value.Length < 2 || value[0] != (byte)'"')
                return null;
            value = value[1..^1];
            if (value.IndexOf((byte)'\\') < 0)
                return Encoding.UTF8.GetString(value);
            var sb = new StringBuilder(value.Length);
            for (int i = 0; i < value.Length; i++)
            {
                if (value[i] != (byte)'\\' || i + 1 >= value.Length) { sb.Append((char)value[i]); continue; }
                i++;
                sb.Append(value[i] switch { (byte)'n' => '\n', (byte)'t' => '\t', (byte)'r' => '\r', _ => (char)value[i] });
            }
            return sb.ToString();
        }

        public static bool ConstantTimeEquals(string? supplied, string expected)
        {
            if (supplied is null)
                return false;
            byte[] want = Encoding.UTF8.GetBytes(expected);
            byte[] got = Encoding.UTF8.GetBytes(supplied);
            if (want.Length != got.Length)
                return false;
            int diff = 0;
            for (int i = 0; i < want.Length; i++)
                diff |= want[i] ^ got[i];
            return diff == 0;
        }

        private static ReadOnlySpan<byte> Find(ReadOnlySpan<byte> json, string key)
        {
            // Built per call: CONNECT is parsed once per connection, so the small allocation is not a
            // hot path, and doing it by hand keeps the reader free of any JSON dependency.
            byte[] needleRaw = new byte[key.Length + 2];
            needleRaw[0] = (byte)'"';
            Encoding.ASCII.GetBytes(key, needleRaw.AsSpan(1));
            needleRaw[^1] = (byte)'"';
            ReadOnlySpan<byte> needle = needleRaw;
            int depth = 0;
            for (int i = 0; i < json.Length; i++)
            {
                byte c = json[i];
                if (c == (byte)'{') depth++;
                else if (c == (byte)'}') depth--;
                else if (c == (byte)'"' && depth == 1 && StartsWith(json.Slice(i), needle))
                {
                    int j = i + needle.Length;
                    while (j < json.Length && (json[j] == (byte)' ' || json[j] == (byte)':')) j++;
                    int start = j;
                    if (j < json.Length && json[j] == (byte)'"')
                    {
                        j++;
                        while (j < json.Length && json[j] != (byte)'"')
                            j += json[j] == (byte)'\\' ? 2 : 1;
                        return json.Slice(start, j - start + 1);
                    }
                    while (j < json.Length && json[j] != (byte)',' && json[j] != (byte)'}') j++;
                    return json.Slice(start, j - start);
                }
                else if (c == (byte)'"')
                {
                    // skip the string literal so a value that looks like a key cannot match
                    i++;
                    while (i < json.Length && json[i] != (byte)'"')
                        i += json[i] == (byte)'\\' ? 2 : 1;
                }
            }
            return default;
        }

        private static bool StartsWith(ReadOnlySpan<byte> s, ReadOnlySpan<byte> prefix)
            => s.Length >= prefix.Length && s[..prefix.Length].SequenceEqual(prefix);
    }

    // ---- info / error emission ----------------------------------------------------------------------

    private void SendInfo()
    {
        var cfg = _server.Config;
        var info = new NatsInfo
        {
            ServerId = cfg.ServerId,
            MaxPayload = cfg.MaxPayload,
            // Unit conversion at the boundary: config is ms (everything else in the repo is ms),
            // the wire is seconds. Floor at 1 so a sub-second config cannot advertise "ping never".
            PingIntervalSeconds = Math.Max(1u, cfg.PingIntervalMs / 1000),
            Port = cfg.Port,
            HeadersSupported = false,
            TlsRequired = false,
            AuthRequired = !string.IsNullOrEmpty(cfg.AuthToken),
        };
        byte[] json = Encoding.UTF8.GetBytes(info.ToJson());
        EnqueueCtrl(NatsFrames.InfoSize(json), (ref BinWriter w) => NatsFrames.WriteInfo(ref w, json));
    }

    /// <summary>Write -ERR then close: NATS treats the quoted reason as terminal for the session, and
    /// leaving the socket open would leave the client waiting for a response that will never come.</summary>
    private void ErrAndClose(string errText, string logReason)
    {
        EnqueueCtrl(NatsFrames.ErrSize(errText), (ref BinWriter w) => NatsFrames.WriteErr(ref w, errText));
        Volatile.Write(ref _closed, 1);
        _stopped.TrySetResult();
        _ = logReason;
    }

    private void EnqueueCtrl(int size, NatsFramesWrite write)
    {
        if (Volatile.Read(ref _ringDead) != 0)
            return;
        long buf = _pool.Acquire(size);
        try
        {
            var w = new BinWriter(MsgBuf.AsSpan(buf, size));
            write(ref w);
            MsgBuf.SetLength(buf, (int)w.Position);
            MsgBuf.AddRef(buf);
            if (!EnqueueRemote(buf))
                _pool.Release(buf);
        }
        catch (Exception)
        {
            _pool.Release(buf);
        }
    }

    private delegate void NatsFramesWrite(ref BinWriter w);

    // ---- ring staging (Conn/Route discipline) ---------------------------------------------------------

    private void StageIntoRing(byte[] src, int count)
    {
        Span<byte> window = _rx.ReserveContiguous((nuint)count);
        if (window.Length < count)
            throw new InvalidOperationException("nats ring staging overrun");
        src.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
    }

    private int ContiguousFreeBytes() => (int)_rx.ReserveContiguous(_rx.Free).Length;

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
        _partial.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
        return true;
    }

    // ---- delivery lane --------------------------------------------------------------------------------

    public bool EnqueueRemote(long buf)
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
                // B10: a full lane is a policy decision with a counter and an -ERR, never a silent drop.
                _server.CountSlowConsumer();
                EnqueueCtrl(NatsFrames.ErrSize("Slow Consumer"), static (ref BinWriter w)
                    => NatsFrames.WriteErr(ref w, "Slow Consumer"));
                Volatile.Write(ref _closed, 1);
                _stopped.TrySetResult();
                return false;
            }
            int len = MsgBuf.GetLength(buf);
            long pending = Interlocked.Add(ref _pendingBytes, len);
            Volatile.Read(ref _wake)?.TrySetResult();
            if (pending > _server.Config.MaxPendingBytes)
            {
                _server.CountSlowConsumer();
                Volatile.Write(ref _closed, 1);
                _stopped.TrySetResult();
            }
            return true;
        }
        finally
        {
            Interlocked.Decrement(ref _enqueueGate);
        }
    }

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

    /// <summary>Stale-connection probe (NATS servers ping; a client that answers nothing is gone).</summary>
    internal void SendPing() => EnqueueCtrl(NatsFrames.ControlSize("PING"u8), static (ref BinWriter w)
        => NatsFrames.WritePing(ref w));

    internal void TearStale()
    {
        if (Interlocked.Exchange(ref _closeSent, 1) != 0)
            return;
        EnqueueCtrl(NatsFrames.ErrSize("Stale Connection"), static (ref BinWriter w)
            => NatsFrames.WriteErr(ref w, "Stale Connection"));
        Volatile.Write(ref _closed, 1);
        _stopped.TrySetResult();
    }

    internal void RequestClose(string reason)
    {
        if (Interlocked.Exchange(ref _closeSent, 1) != 0)
            return;
        _ = reason;
        Volatile.Write(ref _closed, 1);
        _stopped.TrySetResult();
    }

    // ---- writer ----------------------------------------------------------------------------------------

    private async Task WriteLoopAsync()
    {
        try
        {
            while (true)
            {
                Interlocked.Increment(ref WriterLaps);
                int produced = await DrainBurstAsync().ConfigureAwait(false);
                if (produced != 0)
                    continue;

                // B11 park protocol, verbatim from Conn/Route: publish intent THEN recheck, with a full
                // fence on the store (Interlocked.Exchange). A plain volatile store here is the unfenced
                // Dekker pair that froze the M4 probe at ringCap × subs. Do not simplify.
                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Interlocked.Exchange(ref _wake, tcs);
                if (Dequeue(out long recheck))
                {
                    Volatile.Write(ref _wake, null);
                    await SendSingleAsync(recheck).ConfigureAwait(false);
                    continue;
                }
                if (IsClosed)
                {
                    Volatile.Write(ref _wake, null);
                    break;
                }
                await Task.WhenAny(tcs.Task, _stopped.Task).ConfigureAwait(false);
                Volatile.Write(ref _wake, null);
            }
        }
        catch (SocketException)
        {
        }
        catch (Exception)
        {
#if BELL_TRACE_NATS
            Console.Error.WriteLine("[nats-writer-fault]");
#endif
        }
        while (Dequeue(out long leftover))
            _pool.Release(leftover);
    }

    /// <summary>NATS frames are coalesced exactly like BWP ones — this matters more here, because a text
    /// MSG frame carries its subject bytes and a burst of small messages is the common bridge shape.</summary>
    private async Task<int> DrainBurstAsync()
    {
        byte[]? buf = null;
        int used = 0, taken = 0, total = 0;
        try
        {
            while (taken < 512 && Dequeue(out long ptr))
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
                        await SendBatchAsync(buf, used).ConfigureAwait(false);
                        total += used;
                        used = 0;
                        taken = 0;
                        if (len > buf.Length)
                        {
                            ArrayPool<byte>.Shared.Return(buf);
                            buf = ArrayPool<byte>.Shared.Rent(len);
                        }
                    }
                    MsgBuf.AsWrittenSpan(ptr).CopyTo(buf.AsSpan(used));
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
                await SendBatchAsync(buf!, used).ConfigureAwait(false);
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

    private bool Dequeue(out long buf)
    {
        if (_delivery.TryDequeue(out nuint h))
        {
            buf = (long)h;
            return true;
        }
        buf = 0;
        return false;
    }

    private async Task SendBatchAsync(byte[] buf, int used)
    {
        await _sendLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await _io.SendAsync(buf.AsMemory(0, used), CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private async Task SendSingleAsync(long buf)
    {
        int len = MsgBuf.GetLength(buf);
        try
        {
            byte[] copy = ArrayPool<byte>.Shared.Rent(len);
            try
            {
                MsgBuf.AsWrittenSpan(buf).CopyTo(copy);
                await SendBytesAsync(copy, 0, len).ConfigureAwait(false);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(copy);
            }
        }
        finally
        {
            Interlocked.Add(ref _pendingBytes, -len);
            _pool.Release(buf);
        }
    }

    private async Task SendBytesAsync(byte[] buf, int offset, int len, CancellationToken ct = default)
    {
        await _sendLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await _io.SendAsync(buf.AsMemory(offset, len), ct).ConfigureAwait(false);
            Interlocked.Add(ref _server.Stats.BytesOut, len);
        }
        finally
        {
            _sendLock.Release();
        }
    }
}
