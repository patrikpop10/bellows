using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.IO;
using Bellows.Protocol.Wire;

namespace Bellows.Runtime;

/// <summary>Options for the M1 handshake node (server config proper lands at M5).</summary>
public sealed record EchoNodeOptions
{
    public string ServerId { get; init; } = "bellows-echo-01";
    public uint MaxPayload { get; init; } = Bwp.DefaultMaxPayload;
    public uint PingIntervalMs { get; init; } = 5_000;
    public byte PingMax { get; init; } = 3;
    public ushort AuthTimeoutMs { get; init; } = 1_000;
    public uint AliasMax { get; init; } = 1 << 20;
    public Caps Caps { get; init; } = Caps.None;
    /// <summary>If set, START.token must match (constant-time compare).</summary>
    public string? AuthToken { get; init; }
}

/// <summary>
/// M1 BWP handshake node: real TCP listener, full HELLO/START/WELCOME/PING/PONG/CLOSE sequence,
/// plus an intentionally tiny REG/SUB/PUB echo core (exact-subject match on the same connection)
/// so client and server exercise the same codec end-to-end.
///
/// NOT the M2 server: no rings, no router, no server-initiated heartbeats, sync staging sends.
/// It exists for the M1 gate ("real loopback handshake") — replaced by Conn/Server (DESIGN.md
/// §5/§7) at M2; keep new features out of this file.
/// </summary>
public sealed class EchoNode(EchoNodeOptions? options = null) : IAsyncDisposable
{
    internal readonly EchoNodeOptions Options = options ?? new EchoNodeOptions();
    private readonly CancellationTokenSource _cts = new();
    private Socket? _listener;
    private Task? _acceptLoop;

    public int Port { get; private set; }
    private int _connections;
    public int Connections => Volatile.Read(ref _connections);

    public Task StartAsync(IPEndPoint? bind = null)
    {
        _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        _listener.Bind(bind ?? new IPEndPoint(IPAddress.Loopback, 0));
        _listener.Listen(128);
        Port = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        _acceptLoop = AcceptLoopAsync(_cts.Token);
        return Task.CompletedTask;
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
            Interlocked.Increment(ref _connections);
            _ = Task.Run(() => ServeAsync(sock, ct));
        }
    }

    private async Task ServeAsync(Socket sock, CancellationToken ct)
    {
        var conn = new Connection(this, sock);
        try
        {
            await conn.RunAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            // stub policy: any socket failure ends the connection; M2 classifies + counts
        }
        finally
        {
            Interlocked.Decrement(ref _connections);
            conn.Dispose();
        }
    }

    public async ValueTask DisposeAsync()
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
        _cts.Dispose();
    }

    /// <summary>One connection. Frame handling is synchronous (views are ref structs and must not
    /// cross an await); only the socket receive is async.</summary>
    private sealed class Connection
    {
        private readonly EchoNode _node;
        private readonly Socket _sock;
        private readonly WireBuffer _rx = new();
        private readonly Dictionary<uint, byte[]> _aliases = [];
        private readonly List<(uint Sid, byte[] Subject, uint Tail)> _subs = [];
        private byte[] _tx = new byte[16 * 1024];
        private bool _welcomed;

        public Connection(EchoNode node, Socket sock)
        {
            _node = node;
            _sock = sock;
        }

        public async Task RunAsync(CancellationToken ct)
        {
            var o = _node.Options;
            SendHello();

            var limits = FrameLimits.ForPayload((int)o.MaxPayload);
            var authDeadlineMs = Environment.TickCount64 + o.AuthTimeoutMs;
            byte[] readBuf = new byte[16 * 1024];

            while (!ct.IsCancellationRequested)
            {
                int n;
                if (!_welcomed)
                {
                    // the auth timeout must gate the READ itself — a silent client would otherwise
                    // park us in ReceiveAsync forever (M1 gate caught exactly this)
                    using var authCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    authCts.CancelAfter(TimeSpan.FromMilliseconds(Math.Max(1, authDeadlineMs - Environment.TickCount64)));
                    try
                    {
                        n = await _sock.ReceiveAsync(readBuf, SocketFlags.None, authCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                    {
                        SendClose(CloseReason.AuthTimeout, "no START");
                        return;
                    }
                }
                else
                {
                    n = await _sock.ReceiveAsync(readBuf, SocketFlags.None, ct).ConfigureAwait(false);
                }
                if (n == 0)
                    return; // peer closed

                readBuf.AsSpan(0, n).CopyTo(_rx.Writable(n));
                _rx.CommitRead(n);

                FrameOutcome outcome = FrameOutcome.NeedMore;
                FrameError ferr = FrameError.None;
                while (_rx.TryNextFrame(limits, out RawFrame f, out outcome, out ferr))
                {
                    if (!HandleFrame(f))
                        return;
                }

                if (outcome == FrameOutcome.Error)
                {
                    SendClose(CloseReason.ProtocolViolation, ferr.ToString());
                    return;
                }
            }
        }

        private bool HandleFrame(RawFrame f)
        {
            try
            {
                switch (f.Kind)
                {
                    case FrameKind.Start when !_welcomed:
                        return OnStart(f.Body);

                    case FrameKind.Reg:
                    {
                        RegView r = Frames.ReadReg(f.Body);
                        if (_aliases.Count >= _node.Options.AliasMax)
                        {
                            SendClose(CloseReason.MaxAliases, "alias budget spent");
                            return false;
                        }
                        _aliases[r.Alias] = r.Subject.ToArray();
                        return true;
                    }

                    case FrameKind.Sub:
                    {
                        SubView sub = Frames.ReadSub(f.Body);
                        byte[] subject = ResolveSubject(sub.SubjMode, sub.SubjAlias, sub.SubjInline, "SUB");
                        uint sid = sub.Sid; // hoist: ref-struct locals can't be captured in lambdas
                        _subs.RemoveAll(e => e.Sid == sid); // replace-on-resub
                        _subs.Add((sid, subject, 0));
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
                        if (!_welcomed)
                        {
                            SendClose(CloseReason.ProtocolViolation, "PUB before WELCOME");
                            return false;
                        }
                        PubView pub = Frames.ReadPub(f.Body);
                        if (pub.Payload.Length > _node.Options.MaxPayload)
                        {
                            SendClose(CloseReason.PayloadTooBig, "payload over negotiated max");
                            return false;
                        }
                        byte[] subject = ResolveSubject(pub.SubjMode, pub.SubjAlias, pub.SubjInline, "PUB");
                        // echo fan-out: exact subject match, same connection (stub router)
                        for (int i = _subs.Count - 1; i >= 0; i--)
                        {
                            (uint sid, byte[] sub, uint tail) = _subs[i];
                            if (!subject.AsSpan().SequenceEqual(sub))
                                continue;
                            // §5: subject ref goes back the way it came; reply ref is echoed verbatim
                            SubjectRef subjRef = pub.SubjMode == RefMode.Alias
                                ? SubjectRef.OfAlias(pub.SubjAlias)
                                : SubjectRef.OfInline(subject);
                            SendDeliver(sid, subjRef, pub);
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

                    case FrameKind.Ping:
                        SendPingPong(FrameKind.Pong, Frames.ReadPing(f.Body));
                        return true;

                    case FrameKind.Pong:
                        return true; // M2 wires heartbeat accounting

                    case FrameKind.Close:
                        return false;

                    default:
                        SendClose(CloseReason.ProtocolViolation, $"unexpected frame {f.Kind}");
                        return false;
                }
            }
            catch (WireException we)
            {
                SendClose(we.Reason, we.Message);
                return false;
            }
            catch (Exception)
            {
                SendClose(CloseReason.ProtocolViolation, "decode failure");
                return false;
            }
        }

        private bool OnStart(ReadOnlySpan<byte> body)
        {
            StartView s = Frames.ReadStart(body);
            var o = _node.Options;
            if (s.ProtocolVersion > Bwp.ProtocolVersion)
            {
                SendClose(CloseReason.VersionMismatch, "unsupported protocol");
                return false;
            }
            if (o.AuthToken is string want)
            {
                byte[] wantBytes = Encoding.UTF8.GetBytes(want);
                if (!ConstantTimeEquals(s.Token, wantBytes))
                {
                    SendClose(CloseReason.AuthFailed, "bad token");
                    return false;
                }
            }
            _welcomed = true;
            SendWelcome(_node.Options.Caps & s.Caps);
            return true;
        }

        private byte[] ResolveSubject(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes, string what)
        {
            if (mode == RefMode.Inline)
                return inlineBytes.ToArray();
            if (!_aliases.TryGetValue(alias, out byte[]? bound))
                throw new WireException(CloseReason.BadAlias, $"{what}: alias {alias} not bound");
            return bound;
        }

        // ---- sends (sync staging; M2 replaces with per-conn write rings) ----------------------------

        private void SendHello()
        {
            var o = _node.Options;
            byte[] id = Encoding.UTF8.GetBytes(o.ServerId);
            var w = new BinWriter(EnsureTx(HelloFixed.WireSize + 2 + id.Length));
            Frames.WriteHello(ref w, o.PingMax, o.Caps, o.MaxPayload, o.PingIntervalMs, o.AuthTimeoutMs, id);
            FlushTx(w.Position);
        }

        private void SendWelcome(Caps granted)
        {
            var o = _node.Options;
            byte[] id = Encoding.UTF8.GetBytes(o.ServerId);
            var w = new BinWriter(EnsureTx(WelcomeFixed.WireSize + 2 + id.Length));
            Frames.WriteWelcome(ref w, granted, o.AliasMax, (ulong)Environment.TickCount64,
                (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), id);
            FlushTx(w.Position);
        }

        private void SendPingPong(FrameKind kind, ulong opaque)
        {
            var w = new BinWriter(EnsureTx(Bwp.FrameHeaderSize + PingFixed.WireSize));
            Frames.WritePingPong(ref w, kind, opaque);
            FlushTx(w.Position);
        }

        private void SendDeliver(uint sid, SubjectRef subjRef, in PubView pub)
        {
            SubjectRef replyRef = pub.ReplyMode switch
            {
                RefMode.Alias => SubjectRef.OfAlias(pub.ReplyAlias),
                RefMode.Inline => SubjectRef.OfInline(pub.ReplyInline),
                _ => SubjectRef.None,
            };
            var w = new BinWriter(EnsureTx(Frames.DeliverFrameMaxSize(pub.Payload.Length)));
            Frames.WriteDeliver(ref w, sid, subjRef, replyRef, pub.Payload);
            FlushTx(w.Position);
        }

        private void SendClose(CloseReason reason, string message)
        {
            byte[] msg = Encoding.UTF8.GetBytes(message);
            var w = new BinWriter(EnsureTx(CloseFixed.WireSize + 2 + msg.Length));
            Frames.WriteClose(ref w, reason, msg);
            FlushTx(w.Position);
            try { _sock.Shutdown(SocketShutdown.Send); }
            catch (SocketException) { }
        }

        private byte[] EnsureTx(int size)
        {
            if (_tx.Length < size)
                Array.Resize(ref _tx, size);
            return _tx;
        }

        private void FlushTx(nuint written) =>
            _sock.Send(_tx.AsSpan(0, (int)written), SocketFlags.None);

        private static bool ConstantTimeEquals(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
        {
            if (a.Length != b.Length)
                return false;
            int diff = 0;
            for (int i = 0; i < a.Length; i++)
                diff |= a[i] ^ b[i];
            return diff == 0;
        }

        public void Dispose() => _sock.Dispose();
    }
}
