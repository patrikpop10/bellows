using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net.Sockets;
using System.Text;
using Anvil.Collections;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Routing;
using Bellows.Transport;

namespace Bellows.Runtime;

/// <summary>
/// M9 P1 — one mesh route: a BWP session whose negotiated caps include <see cref="Caps.Route"/>,
/// carrying interest announcements and forwarded publishes. It deliberately has NO client state
/// machine (DESIGN §11's hook): no sid space to hand out, no subscription caps, no reply inboxes.
///
/// What it DOES reuse, deliberately and verbatim, is everything the transport layer paid for at
/// M4/M6: the native <see cref="ByteRing"/> read side with <c>ReserveContiguous</c> staging and
/// snapshot-defrag (never an in-place rotate — DESIGN §18), the bounded <see cref="MpMcRing{T}"/>
/// delivery lane behind the mini-epoch gate, and the B11 fenced-park writer protocol. The park line
/// below is the same un-fenced-Dekker bug that froze the M4 probe at exactly ringCap × subs, so it is
/// copied with its reasoning rather than re-derived.
///
/// Why a dedicated listener instead of a role flag on the client port: <see cref="Conn.HandleFrame"/>
/// is an auth/sid/alias state machine, and bolting a second role onto it means every client rule
/// grows an "unless route" exception — the entanglement §11 exists to avoid. A separate port also
/// lets the mesh lane be firewalled and credentialled apart from clients (docs/CLUSTERING.md D3).
///
/// Engine parity (D10): a route is an <see cref="IDeliveryTarget"/>, so the Router treats it as just
/// another target — a BCL-owned route serves a reactor server unchanged, because the engine seam is
/// about client fan-out, not about who owns a background session.
/// </summary>
internal sealed class Route : IDeliveryTarget
{
    /// <summary>Handshake phase, read/written only on the reader task.</summary>
    private const int AwaitHello = 0, AwaitStart = 1, AwaitWelcome = 2, Live = 3;

    private readonly Server _server;
    private readonly MsgBufPool _pool;
    private readonly IConnTransport _io;
    private readonly ByteRing _rx;
    private readonly MpMcRing<nuint> _delivery;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly TaskCompletionSource _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly bool _outgoing;
    private static int _routeSeq;
    private readonly byte[] _readBuf = new byte[16 * 1024];
    private byte[] _partial = [];
    private TaskCompletionSource? _wake;
    private int _closeSent;
    private int _phase = AwaitHello;
    private int _closed;
    private int _ringDead;
    private int _pendingBytes;
    private long _enqueueGate;
    private volatile bool _welcomed;

    /// <summary>Subjects the PEER registered (peer→us, §5 per-direction alias space). Its
    /// RSUB/RUNSUB/PUB refs resolve here, never in a client's table.</summary>
    private readonly Dictionary<uint, PeerAlias> _peerAliases = [];
    /// <summary>Interest the peer has announced to us: (subject, queue) → the sid we gave that row in
    /// the router. Recorded in P1 so the mirror is inspectable end-to-end; P2 turns it into rows.</summary>
    private readonly Dictionary<(string Subject, string? Queue), (uint Sid, int Weight)> _interest = [];
    private uint _nextInterestSid = 1;
    /// <summary>Announcements drained from the ring since the last snapshot swap (§13.1 batching).</summary>
    private readonly List<(bool Present, (string Subject, string? Queue) Key, ulong SubjectId, long[]? Tokens, byte[]? QueueBytes, int Weight)> _pendingMesh = [];

    /// <summary>What we have announced to THIS peer: (subject, queue) → local member count. The
    /// refcount is the difference between "one RSUB per subscription" and "one per interest", which is
    /// what a mesh-wide queue group needs (a 40-member group is one peer row, not 40).</summary>
    private readonly Dictionary<(string Subject, string? Queue), int> _egress = [];
    /// <summary>Our egress alias space (§5: per-connection, per-direction) — subjects we REG'd so the
    /// peer's RSUBs ride 4-byte refs instead of repeating bytes per announcement.</summary>
    private readonly Dictionary<string, uint> _egressAliases = [];
    private uint _nextEgressAlias = 1;

    private long _pongTicks;
    private long _sinceMs;
    // Heartbeat budget for THIS link (D6). Set from the peer's HELLO when we dialed, from our own
    // config when we accepted (an acceptor never sees the dialer's HELLO — it sent its own).
    private uint _pingIntervalMs;
    private byte _pingMax;
    private uint _pingOpaque;

    /// <summary>Peer's advertised serverId. Doubles as the route's identity for the ownership rule.</summary>
    public string? PeerId { get; private set; }
    /// <summary>Which side of the pair we dialed. Feeds the ownership rule's symmetry check and the
    /// ops dump — an auto-property here silently mislabels every link (caught by ClusterTests).</summary>
    public bool Outgoing => _outgoing;
    /// <summary>Bit index in the per-publish mesh mask (Router.Publish), assigned by Server when the
    /// link is registered and released after its rows leave the snapshot. -1 = no slot (mesh > 64
    /// links) → this peer's legs are never deduped, which duplicates bytes rather than losing them.</summary>
    internal int MeshSlot { get; set; } = -1;
    /// <summary>Handshake completed and the link was not superseded by the other side's dial.</summary>
    public bool Established => _welcomed && Volatile.Read(ref _closed) == 0;
    /// <summary>TickCount of the last PONG — /varz heartbeat age (P4 turns staleness into a tear).</summary>
    public long LastPongMs => Volatile.Read(ref _pongTicks);
    /// <summary>When this link entered the live phase (0 before the handshake completes).</summary>
    public long SinceMs => Volatile.Read(ref _sinceMs);
    /// <summary>ms since the last PONG — the "heartbeat age" the M9 gate asks /varz to expose.</summary>
    public long HeartbeatAgeMs => Established ? Environment.TickCount64 - Volatile.Read(ref _pongTicks) : -1;
    public int InterestRows { get { lock (_interestGate) return _interest.Count; } }
    public int PeerAliasRows => _peerAliases.Count;

    internal long WriterLaps;

    internal string DebugState() =>
        $"route{(Outgoing ? "-out" : "-in")} peer={PeerId ?? "-"} pending={Volatile.Read(ref _pendingBytes)} " +
        $"aliases={_peerAliases.Count} interest={_interest.Count} laps={Interlocked.CompareExchange(ref WriterLaps, 0, 0)} " +
        $"welcomed={_welcomed} closed={IsClosed}";

    public Route(Server server, IConnTransport io, bool outgoing)
    {
        _server = server;
        _io = io;
        _pool = server.Pool;
        _outgoing = outgoing;
        var cfg = server.Config;
        // Same sizing rule as Conn: the ring must never be smaller than 2x a full frame, so a read
        // cannot outrun it. Routes start one class higher — they carry aggregated mesh traffic.
        long minRing = 2L * (cfg.MaxPayload + Bwp.FrameOverhead + Bwp.FrameHeaderSize);
        int bits = 13;
        while ((1L << bits) < minRing && bits < 26) bits++;
        _rx = new ByteRing((nuint)(1 << bits));
        int ringCap = 16;
        while (ringCap < cfg.MaxPendingMsgs) ringCap <<= 1;
        _delivery = new MpMcRing<nuint>((nuint)ringCap);
    }

    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    // ---- session lifecycle ------------------------------------------------------------------------

    /// <summary>Runs the writer lane and the reader/handshake loop, returning the human-readable
    /// reason the session ended. Never throws: the route supervisor decides retry policy from the
    /// reason, and a fault that escaped would take the broker's mesh view with it.</summary>
    public async Task<string> RunAsync(CancellationToken ct)
    {
        Task writer = WriteLoopAsync();
        string why = "eof";
        try
        {
            if (!_outgoing)
            {
                // Listener speaks first (§4: HELLO before reading anything).
                BuildHello();   // the ring carries it; the writer lane is already running
                _phase = AwaitStart;
            }
            why = await ReadLoopAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            why = "cancelled";
        }
        catch (WireException e)
        {
            why = $"{e.Reason}: {e.Message}";
            BuildClose(e.Reason, e.Message);
        }

        catch (SocketException)
        {
            why = "socket closed";
        }
        catch (Exception e)
        {
            why = $"fault: {e.GetType().Name}";
            _server.CountProtocolError();
        }
        finally
        {
            Volatile.Write(ref _closed, 1);
            _stopped.TrySetResult();
            await writer.ConfigureAwait(false);
            try { await _io.DisposeAsync().ConfigureAwait(false); } catch { }
            // Join-before-native-teardown (memory-model §1): the writer has exited, so nothing can
            // touch the read ring or the send gate afterwards. Skipping this leaks a ByteRing native
            // block per route — visible immediately at P4's 100× flap gate.
            _rx.Dispose();
            _sendLock.Dispose();
        }
        return why;
    }

    /// <summary>Reader loop: receive → stage → parse-as-many-as-fit. Mirrors Conn.ReadLoopAsync,
    /// including the rule that a partial frame defrags the ring before giving up on it (§18).</summary>
    private async Task<string> ReadLoopAsync(CancellationToken ct)
    {
        var cfg = _server.Config;
        string why = "eof";
        bool stop = false;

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
                ParseAll(ref stop);
                break;
            }
            StageIntoRing(_readBuf, n);
            Interlocked.Add(ref _server.Stats.BytesIn, n);
            ParseAll(ref stop);
            if (stop)
                why = "session closed by frame";
        }
        return why;
    }

    private void ParseAll(ref bool stop)
    {
        try
        {
            while (!stop)
            {
                _rx.AsSpans(out ReadOnlySpan<byte> a, out ReadOnlySpan<byte> b);
                var outcome = FrameReader.TryParse(a, _server.Limits, out RawFrame f, out int consumed, out FrameError ferr);
                switch (outcome)
                {
                    case FrameOutcome.Ok:
                        _rx.CommitRead((nuint)consumed);
                        if (!Handle(f, ref stop))
                            stop = true;
                        break;
                    case FrameOutcome.Skipped:
                        // §2 forward-compat: an OPTIONAL frame this build cannot use is counted, never
                        // fatal — that is the rule that lets a new node and an old node share a mesh.
                        _rx.CommitRead((nuint)consumed);
                        _server.CountControlDrop();
                        break;
                    case FrameOutcome.Error:
                        _server.CountProtocolError();
                        BuildClose(MapFrameError(ferr), $"route frame error {ferr}");
                        stop = true;
                        return;
                    default: // NeedMore
                        if (!b.IsEmpty && DefragRing())
                            continue;
                        return;
                }
            }
        }
        finally
        {
            // Exactly one snapshot swap per drained batch — including on the error path, so interest
            // that did arrive before a teardown is never silently dropped.
            ApplyMeshBatch();
        }
    }

    /// <summary>Collapse a drained batch of peer announcements into router rows: adds and retracts in
    /// ONE rebuild. A re-announce of already-known interest is a no-op rather than a replace — the row
    /// IS the peer's forwarding leg, so churning it would churn mesh traffic for nothing.</summary>
    private void ApplyMeshBatch()
    {
        if (_pendingMesh.Count == 0)
            return;
        var rows = new List<(uint Sid, ulong SubjectId, long[]? Tokens, string SubjectKey, ulong QueueId, byte[]? QueueBytes, string? QueueKey, int Weight)>();
        var retracted = new List<uint>();
        // The mirror is mutated on the reader task and read by ops/tests from elsewhere, so it needs
        // a gate; a torn enumeration would report convergence that has not happened. The Router call
        // stays OUTSIDE it — ApplyMeshRows takes the router's writer lock, and nesting the two would
        // create a second lock order to reason about for no benefit.
        lock (_interestGate)
        {
        foreach (var op in _pendingMesh)
        {
            bool known = _interest.TryGetValue(op.Key, out (uint Sid, int Weight) held);
            uint sid = held.Sid;
            int heldWeight = held.Weight;
            if (op.Present)
            {
                if (known)
                {
                    // Re-announce of interest we already hold: the leg must stay ONE leg (otherwise the
                    // peer duplicates), but its queue weight may have grown — so update, don't re-add.
                    if (op.Weight != heldWeight)
                    {
                        _interest[op.Key] = (sid, op.Weight);
                        _server.Router.UpdateMeshWeight(this, sid, op.Weight);
                    }
                    continue;
                }
                sid = _nextInterestSid++;
                _interest[op.Key] = (sid, op.Weight);
                ulong queueId = op.Key.Queue is null ? 0 : _server.Router.InternSubject(Encoding.UTF8.GetBytes(op.Key.Queue));
                rows.Add((sid, op.SubjectId, op.Tokens, op.Key.Subject, queueId, op.QueueBytes, op.Key.Queue, op.Weight));
            }
            else if (known)
            {
                _interest.Remove(op.Key);
                retracted.Add(sid);
            }
            // retract of unknown interest: the peer never announced it (or already retracted) — no-op.
        }
        _pendingMesh.Clear();
        }
        if (rows.Count > 0 || retracted.Count > 0)
            _server.Router.ApplyMeshRows(this, MeshSlot, rows, retracted);
    }

    private static CloseReason MapFrameError(FrameError e) => e switch
    {
        FrameError.UnknownKind => CloseReason.UnknownKind,
        FrameError.FrameTooBig => CloseReason.PayloadTooBig,
        FrameError.BadLen or FrameError.BadReserved or FrameError.BadFlags => CloseReason.BadFrame,
        _ => CloseReason.ProtocolViolation,
    };

    /// <summary>Handle one frame. Returns false to tear the session (reason already staged where it
    /// matters). Phase, not kind, decides legality — a HELLO after the handshake is as wrong as a
    /// REG before it.</summary>
    private bool Handle(RawFrame f, ref bool stop)
    {
        var cfg = _server.Config;
        switch (_phase)
        {
            case AwaitHello:
                if (f.Kind != FrameKind.Hello)
                {
                    BuildClose(CloseReason.ProtocolViolation, "HELLO must be the first frame on a route");
                    return false;
                }
                {
                    HelloView h = Frames.ReadHello(f.Body);
                    if (h.ProtocolVersion > Bwp.ProtocolVersion)
                    {
                        BuildClose(CloseReason.VersionMismatch, $"peer protocol {h.ProtocolVersion}");
                        return false;
                    }
                    PeerId = Encoding.UTF8.GetString(h.ServerId);
                    // D6: a route is watched with the PEER's advertised budget. The dialer learns it
                    // from HELLO; a listener never sees the dialer's HELLO (it sent its own), so the
                    // listener falls back to its own config — same fields, same meaning.
                    _pingIntervalMs = h.PingIntervalMs == 0 ? _server.Config.PingIntervalMs : h.PingIntervalMs;
                    _pingMax = h.PingMax == 0 ? _server.Config.PingMax : h.PingMax;
                    _phase = AwaitWelcome;
                    SendStart(cfg);
                    return true;
                }

            case AwaitWelcome:
                if (f.Kind == FrameKind.Close)
                {
                    CloseView c = Frames.ReadClose(f.Body);
                    BuildClose(c.Reason, Encoding.UTF8.GetString(c.Message));
                    return false;
                }
                if (f.Kind != FrameKind.Welcome)
                {
                    BuildClose(CloseReason.ProtocolViolation, "expected WELCOME on a route");
                    return false;
                }
                {
                    WelcomeView w = Frames.ReadWelcome(f.Body);
                    if ((w.GrantedCaps & Caps.Route) == 0)
                    {
                        BuildClose(CloseReason.AuthFailed, "peer did not grant CAP_ROUTE");
                        return false;
                    }
                    PeerId ??= Encoding.UTF8.GetString(w.ServerId);
                    if (!AdoptOwnership(cfg, out string reason))
                    {
                        BuildClose(CloseReason.Normal, reason);
                        return false;
                    }
                    EnterLive();
                    return true;
                }

            case AwaitStart:
                if (f.Kind != FrameKind.Start)
                {
                    BuildClose(CloseReason.ProtocolViolation, "only START is legal pre-WELCOME");
                    return false;
                }
                {
                    StartView s = Frames.ReadStart(f.Body);
                    if (s.ProtocolVersion > Bwp.ProtocolVersion)
                    {
                        BuildClose(CloseReason.VersionMismatch, "peer protocol too new");
                        return false;
                    }
                    if ((s.Caps & Caps.Route) == 0)
                    {
                        // The route port serves routes only. A client that wandered here is refused
                        // rather than silently downgraded: downgrading would advertise a mesh lane
                        // that ordinary traffic can reach.
                        BuildClose(CloseReason.AuthFailed, "route port requires CAP_ROUTE");
                        return false;
                    }
                    if (!TokenOk(s.Token, cfg.RouteToken))
                    {
                        BuildClose(CloseReason.AuthFailed, "route credential rejected");
                        return false;
                    }
                    PeerId = Encoding.UTF8.GetString(s.ClientId);
                    if (!AdoptOwnership(cfg, out string reason))
                    {
                        BuildClose(CloseReason.Normal, reason);
                        return false;
                    }
                    SendWelcome(cfg);
                    EnterLive();
                    return true;
                }

            case Live:
                return HandleLive(f);

            default:
                return false;
        }
    }

    /// <summary>Post-handshake frames. P1 validates and mirrors; P2 acts on interest, P3 forwards.</summary>
    private bool HandleLive(RawFrame f)
    {
        var cfg = _server.Config;
        switch (f.Kind)
        {
            case FrameKind.Reg:
            {
                RegView r = Frames.ReadReg(f.Body);
                if (_peerAliases.Count >= (int)cfg.AliasMax)
                {
                    BuildClose(CloseReason.MaxAliases, "route alias table cap");
                    return false;
                }
                byte[] bytes = r.Subject.ToArray();
                _peerAliases[r.Alias] = new PeerAlias
                {
                    Bytes = bytes,
                    Id = _server.Router.InternSubject(bytes),
                    Tokens = _server.Router.Tokenize(bytes),
                };
                return true;
            }

            case FrameKind.Rsub:
            case FrameKind.Runsub:
            {
                // Decoded through the same ref rules as SUB: an alias the peer never registered must
                // fail LOUD. A silently-ignored announce is a subject that starves on the far side of
                // the mesh, which is the worst possible failure mode for a broker.
                RsubView r = Frames.ReadRsub(f.Body);
                PeerAlias subject = Resolve(r.SubjMode, r.SubjAlias, r.SubjInline, "RSUB subject");
                PeerAlias? queue = r.QueueMode == RefMode.None
                    ? null
                    : Resolve(r.QueueMode, r.QueueAlias, r.QueueInline, "RSUB queue");
                string key = Encoding.UTF8.GetString(subject.Bytes);
                string? qkey = queue is null ? null : Encoding.UTF8.GetString(queue.Value.Bytes);
                // STAGED, not applied: a reconnect replays hundreds of announcements, and applying
                // each one immediately is one COW snapshot rebuild per frame — O(n²) per storm, which
                // is DESIGN §13.1's named risk. ParseAll flushes the batch after it drains the ring.
                long[]? tokens = InternTable.HasWildcard(subject.Tokens) ? subject.Tokens : null;
                _pendingMesh.Add((f.Kind == FrameKind.Rsub, (key, qkey), subject.Id, tokens,
                    queue is null ? null : queue.Value.Bytes, Math.Max(1, r.MemberCount)));
                return true;
            }

            case FrameKind.Pub:
            {
                PubView pub = Frames.ReadPub(f.Body);
                Interlocked.Add(ref _server.Stats.Publishes, 1);
                if (pub.Payload.Length > cfg.MaxPayload)
                {
                    BuildClose(CloseReason.PayloadTooBig, "forwarded payload over max");
                    return false;
                }
                PeerAlias subject = Resolve(pub.SubjMode, pub.SubjAlias, pub.SubjInline, "PUB subject");
                byte[]? reply = pub.ReplyMode switch
                {
                    RefMode.None => null,
                    RefMode.Inline => pub.ReplyInline.ToArray(),
                    _ => Resolve(pub.ReplyMode, pub.ReplyAlias, default, "PUB reply").Bytes,
                };
                // M9 loop filter in force: forwardRoutes=false means this message is delivered to this
                // node's LOCAL subscribers and is never sent back out the mesh (§5). With full-mesh
                // interest every node already knows every peer's subscriptions, so one hop suffices and
                // re-forwarding would be the duplicate-delivery bug, not a convenience.
                _server.Router.Publish(subject.Id, subject.Tokens, subject.Bytes,
                    reply is null ? default : reply, pub.Payload, forwardRoutes: false);
                return true;
            }

            case FrameKind.Ping:
            {
                ulong op = Frames.ReadPing(f.Body);
                // Through the RING, never a shared staging buffer: a PONG raced a router-thread CLOSE
                // over _ctrlBuf, so each fire-and-forget sender could transmit the other's bytes —
                // torn or duplicated frames and a peer that tears with no exception anywhere. One lane
                // gives one order: control and data can no longer interleave.
                EnqueueCtrl(Bwp.FrameHeaderSize + PingFixed.WireSize,
                    (ref BinWriter w) => Frames.WritePingPong(ref w, FrameKind.Pong, op));
                return true;
            }

            case FrameKind.Pong:
            {
                Frames.ReadPing(f.Body);
                Volatile.Write(ref _pongTicks, Environment.TickCount64);
                return true;
            }

            case FrameKind.Close:
                return false;

            default:
                // Loud, never ignored: an unexpected kind on the mesh lane means version skew, and a
                // silently-skipped frame is how missing traffic becomes unexplainable.
                _server.CountProtocolError();
                BuildClose(CloseReason.ProtocolViolation, $"unexpected frame {f.Kind} on route");
                return false;
        }
    }

    private void EnterLive()
    {
        _phase = Live;
        _welcomed = true;
        if (_pingIntervalMs == 0)
        {
            _pingIntervalMs = _server.Config.PingIntervalMs;
            _pingMax = _server.Config.PingMax;
        }
        Volatile.Write(ref _pongTicks, Environment.TickCount64);
        Volatile.Write(ref _sinceMs, Environment.TickCount64);
        _server.RouteEstablished(this);
    }

    /// <summary>Heartbeat budget the supervisor applies to this link (peer-advertised where known).</summary>
    internal uint PingIntervalMs => _pingIntervalMs;
    internal byte PingMax => _pingMax;

    /// <summary>Queue a PING on the link's own lane. Ordered with data, so a PONG behind a backlog
    /// proves the peer is draining — which is exactly what a stale-link detector should be measuring.</summary>
    internal void SendPing()
    {
        uint op = (uint)Interlocked.Increment(ref _pingOpaque);
        EnqueueCtrl(Bwp.FrameHeaderSize + PingFixed.WireSize,
            (ref BinWriter w) => Frames.WritePingPong(ref w, FrameKind.Ping, op));
    }

    /// <summary>Declare the link dead (HEARTBEAT_MISSED, §8) and force the socket down so the session
    /// unwinds now instead of when the peer notices. The supervisor's redial loop then takes over.</summary>
    internal void TearHeartbeatMissed()
    {
        BuildClose(CloseReason.HeartbeatMissed, $"no PONG for {_pingIntervalMs * Math.Max(1, (int)_pingMax)} ms");
        Abort();
    }

    /// <summary>Exactly one link per pair, or every forwarded message arrives twice. Both ends run
    /// this same test on the same two ids and reach mirror-image verdicts: the LOWER serverId owns the
    /// link and is the side that dialed. (Equal ids is operator error — two brokers that believe they
    /// are the same node cannot dedupe anything.)</summary>
    private bool AdoptOwnership(ServerConfig cfg, out string reason)
    {
        string ours = cfg.ServerId;
        string peer = PeerId ?? "";
        if (string.Equals(ours, peer, StringComparison.Ordinal))
        {
            reason = $"route refused: peer shares our serverId '{ours}' (each node needs a unique --id)";
            return false;
        }
        bool peerLower = string.CompareOrdinal(peer, ours) < 0;
        if (_outgoing == peerLower)
        {
            reason = $"route superseded: {peer} owns the link (lower serverId dials)";
            return false;
        }
        reason = "";
        return true;
    }

    private PeerAlias Resolve(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes, string what)
    {
        switch (mode)
        {
            case RefMode.Alias:
                if (!_peerAliases.TryGetValue(alias, out PeerAlias bound))
                    throw new WireException(CloseReason.BadAlias, $"{what}: peer alias {alias} not registered");
                return bound;
            case RefMode.Inline:
                return new PeerAlias
                {
                    Bytes = inlineBytes.ToArray(),
                    Id = _server.Router.InternSubject(inlineBytes),
                    Tokens = _server.Router.Tokenize(inlineBytes),
                };
            default:
                throw new WireException(CloseReason.ProtocolViolation, $"{what}: bad ref mode {mode}");
        }
    }

    /// <summary>Route credential check, constant-time like the client token path (§12). No configured
    /// token means no routes: an unauthenticated mesh lane would hand a stranger the whole subject
    /// universe, so the absence is a refusal rather than an open door.</summary>
    private static bool TokenOk(ReadOnlySpan<byte> supplied, string? expected)
    {
        if (string.IsNullOrEmpty(expected))
            return false;
        byte[] want = Encoding.UTF8.GetBytes(expected!);
        if (supplied.Length != want.Length)
            return false;
        int diff = 0;
        for (int i = 0; i < want.Length; i++)
            diff |= supplied[i] ^ want[i];
        return diff == 0;
    }

    // ---- handshake emitters -----------------------------------------------------------------------

    private void SendStart(ServerConfig cfg)
    {
        byte[] id = Encoding.UTF8.GetBytes(cfg.ServerId);
        byte[] token = Encoding.UTF8.GetBytes(cfg.RouteToken ?? "");
        // Routes name themselves with the serverId in the clientId slot: it is the identity the
        // ownership rule needs, and it keeps START's layout untouched (§3).
        EnqueueCtrl(Bwp.FrameHeaderSize + StartFixed.WireSize + 4 * 2 + id.Length + token.Length,
            (ref BinWriter w) => Frames.WriteStart(ref w, Caps.Route, id, token, [], []));
    }

    private void SendWelcome(ServerConfig cfg)
    {
        byte[] id = Encoding.UTF8.GetBytes(cfg.ServerId);
        EnqueueCtrl(Bwp.FrameHeaderSize + WelcomeFixed.WireSize + 2 + id.Length,
            (ref BinWriter w) => Frames.WriteWelcome(ref w, Caps.Route, cfg.AliasMax,
                (ulong)Interlocked.Increment(ref _routeSeq),
                (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), id));
    }

    private void BuildHello()
    {
        var cfg = _server.Config;
        byte[] id = Encoding.UTF8.GetBytes(cfg.ServerId);
        EnqueueCtrl(Bwp.FrameHeaderSize + HelloFixed.WireSize + 2 + id.Length,
            (ref BinWriter w) => Frames.WriteHello(ref w, cfg.PingMax, cfg.Caps | Caps.Route,
                (uint)cfg.MaxPayload, cfg.PingIntervalMs, (ushort)cfg.AuthTimeoutMs, id));
    }

    /// <summary>Force the transport down so a blocked receive/send completes at once. Shutdown needs
    /// this: StopAsync disposes the shared MsgBuf pool, and a route still parked on a socket would
    /// otherwise release handles into freed chunks (an AccessViolation in MsgBufPool.Release — the
    /// shutdown race this exists to close).</summary>
    internal void Abort()
    {
        Volatile.Write(ref _closed, 1);
        _stopped.TrySetResult();
        try { _io.Abort(); } catch { }
    }

    /// <summary>Exact one CLOSE per session, staged like every other frame. EnqueueRemote can reach
    /// this from a publisher thread while the reader is mid-frame, so it must not touch shared scratch;
    /// if the lane is already dead the frame is dropped and the peer sees FIN, which is honest.</summary>
    private void BuildClose(CloseReason reason, string message)
    {
        if (Interlocked.Exchange(ref _closeSent, 1) != 0)
            return;
        byte[] m = Encoding.UTF8.GetBytes(message);
        EnqueueCtrl(Bwp.FrameHeaderSize + CloseFixed.WireSize + 2 + m.Length,
            (ref BinWriter w) => Frames.WriteClose(ref w, reason, m));
        Volatile.Write(ref _closed, 1);
        _stopped.TrySetResult();
    }

    // ---- ring staging (Conn.cs discipline) ---------------------------------------------------------

    private void StageIntoRing(byte[] src, int count)
    {
        Span<byte> window = _rx.ReserveContiguous((nuint)count);
        if (window.Length < count)
            throw new WireException(CloseReason.ProtocolViolation, "route ring staging overrun");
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
        DebugAssert(window.Length == count);
        _partial.AsSpan(0, count).CopyTo(window);
        _rx.CommitWrite((nuint)count);
        return true;
    }

    [Conditional("BELL_TRACE_ROUTE")]
    private static void DebugAssert(bool ok)
    {
        if (!ok)
            throw new InvalidOperationException("route ring invariant broken");
    }

    // ---- delivery lane (IDeliveryTarget) -----------------------------------------------------------

    /// <summary>Router hands us an already-encoded frame (a PUB for route rows — see Router.Deliver).
    /// Same mini-epoch protocol as Conn: increment the gate, recheck dead, then publish; retirement
    /// flips dead and waits the gate out so no handle can be enqueued into a disposed ring.</summary>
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
                // B10 on the mesh lane: a peer that cannot drain is closed, never buffered forever.
                _server.CountSlowConsumer();
                BuildClose(CloseReason.SlowConsumer, "route delivery buffer saturated");
                return false;
            }
            int len = MsgBuf.GetLength(buf);
            long pending = Interlocked.Add(ref _pendingBytes, len);
            Volatile.Read(ref _wake)?.TrySetResult();
            if (pending > _server.Config.MaxPendingBytes)
            {
                _server.CountSlowConsumer();
                BuildClose(CloseReason.SlowConsumer, "route byte budget spent");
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

    // ---- writer ------------------------------------------------------------------------------------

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

                // B11 park protocol: publish intent THEN recheck, and the store must be a full fence
                // (Interlocked.Exchange). A plain volatile store here is the unfenced Dekker pair that
                // froze the M4 probe — both sides asleep with work queued. Do not "simplify".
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
#if BELL_TRACE_ROUTE
            // Trace build only (-p:DefineConstants=BELL_TRACE_ROUTE): a swallowed writer fault was the
            // hardest part of the shutdown-race hunt, and the release build must stay silent.
            Console.Error.WriteLine("[route-writer-fault] (trace build prints the type/message)");
#endif
            // writer fault: the tail below releases what is still queued
        }
        while (Dequeue(out long leftover))
            _pool.Release(leftover);
    }

    private async Task<int> DrainBurstAsync()
    {
        byte[]? buf = null;
        int used = 0, taken = 0, total = 0;
        try
        {
            while (taken < 256 && Dequeue(out long ptr))
            {
                // Own the dequeued handle from ring dequeue to release: SendBatchAsync on
                // mid-burst rollover can throw when the peer closes/aborts mid-flush. Once
                // dequeued, neither writer cleanup nor RetireDelivery can find this handle.
                try
                {
                    int len = MsgBuf.GetLength(ptr);
                    if (buf is null)
                        buf = ArrayPool<byte>.Shared.Rent(Math.Max(128 * 1024, len));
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

    // ---- sends --------------------------------------------------------------------------------------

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

    /// <summary>Peer-registered subject (its alias space, §5: per-connection, per-direction).</summary>
    private struct PeerAlias
    {
        public byte[] Bytes;
        public ulong Id;
        public long[] Tokens;
    }

    /// <summary>Drop this link on request (Server.DropMeshLinks): CLOSE(NORMAL) then force the socket
    /// down. The redial loop re-establishes it and RouteEstablished replays the interest set, which is
    /// the same recovery a real partition-and-heal takes — so the flap gate exercises production code.</summary>
    internal void BuildMeshTear(string reason)
    {
        BuildClose(CloseReason.Normal, $"route dropped: {reason}");
        Abort();
    }

    /// <summary>Tear the session from the server side (drain/stop): CLOSE then let RunAsync unwind,
    /// which is what releases the transport and the delivery ring exactly once.</summary>
    internal void RequestClose(string reason)
    {
        if (Volatile.Read(ref _closed) != 0)
            return;
        BuildClose(CloseReason.Normal, reason);
    }

    // ---- outbound interest (M9 P2) ------------------------------------------------------------------

    /// <summary>
    /// Announce (or retract) ONE local subscription to this peer. Idempotent by construction: the
    /// egress mirror refcounts members per (subject, queue), so a queue group with 40 members is ONE
    /// RSUB, and the last member leaving is the only RUNSUB. That matters twice over — bytes, and the
    /// peer's row count, which is what keeps a mesh-wide queue group's round-robin honest.
    ///
    /// Subjects are REG'd into our egress alias space first (same frame, same lane, so ordering is
    /// guaranteed: REG precedes the RSUB that references it, and both precede any forwarded PUB).
    /// Never blocks the caller: encoding goes onto the peer's delivery ring, and a peer that cannot
    /// drain is closed by the B10 policy inside EnqueueRemote, not slowed down by the router thread.
    /// </summary>
    /// <summary>
    /// Announce (or retract) one local subscription to this peer, carrying its ABSOLUTE member count.
    /// The count is the fairness mechanism: one peer must hold exactly ONE forwarding leg per
    /// (subject, queue) so a message cannot duplicate, but that leg has to weigh as many subscribers as
    /// the peer actually has — otherwise a 2-member node receives half of what a 2-local peer does
    /// (measured 533/267 before the count existed). Idempotent on equal counts, so a refcount change
    /// that lands twice costs nothing.
    ///
    /// Subjects are REG'd into our egress alias space first (same frame, same lane, so ordering is
    /// guaranteed: REG precedes the RSUB that references it, and both precede any forwarded PUB).
    /// Never blocks the caller: encoding goes onto the peer's delivery ring, and a peer that cannot
    /// drain is closed by the B10 policy inside EnqueueRemote, not slowed down by the router thread.
    /// </summary>
    public void Announce(string subject, string? queue, bool present, int count)
    {
        (string, string?) key = (subject, queue);
        lock (_egress)
        {
            int known = _egress.TryGetValue(key, out int n) ? n : 0;
            if (!present)
            {
                if (known == 0)
                    return;              // never announced (or already retracted) — nothing to undo
                _egress.Remove(key);
                uint alias = _egressAliases.TryGetValue(subject, out uint a) ? a : 0;
                byte[] sb = Encoding.UTF8.GetBytes(subject);
                byte[] qrb = queue is null ? [] : Encoding.UTF8.GetBytes(queue);
                // The queue MUST travel on the retraction too: interest is keyed (subject, queue), so a
                // RUNSUB without the group name retracts nothing and the peer keeps forwarding into an
                // empty group — a silent loss that looks exactly like a broker bug from the outside.
                EnqueueCtrl(Bwp.FrameHeaderSize + RsubFixed.WireSize + (qrb.Length > 0 ? 2 + qrb.Length : 0),
                    (ref BinWriter w) => Frames.WriteRsub(ref w, FrameKind.Runsub,
                        alias != 0 ? SubjectRef.OfAlias(alias) : SubjectRef.OfInline(sb),
                        qrb.Length == 0 ? SubjectRef.None : SubjectRef.OfInline(qrb), 0));
                return;
            }

            count = Math.Min(count, ushort.MaxValue);
            if (count < 1)
                count = 1;
            if (known == count)
                return;                  // same weight already announced — a duplicate frame buys nothing
            bool first = known == 0;
            _egress[key] = count;
            uint alias2 = EgressAlias(subject);
            byte[] qb = queue is null ? [] : Encoding.UTF8.GetBytes(queue);
            EnqueueCtrl(Bwp.FrameHeaderSize + RsubFixed.WireSize + (qb.Length > 0 ? 2 + qb.Length : 0),
                (ref BinWriter w) =>
                {
                    SubjectRef q = qb.Length == 0 ? SubjectRef.None : SubjectRef.OfInline(qb);
                    Frames.WriteRsub(ref w, FrameKind.Rsub, SubjectRef.OfAlias(alias2), q, count);
                });
        }
    }

    private uint EgressAlias(string subject)
    {
        if (_egressAliases.TryGetValue(subject, out uint a))
            return a;
        a = _nextEgressAlias++;
        _egressAliases[subject] = a;
        byte[] sb = Encoding.UTF8.GetBytes(subject);
        EnqueueCtrl(Bwp.FrameHeaderSize + RegFixed.WireSize + 2 + sb.Length,
            (ref BinWriter w) => Frames.WriteReg(ref w, a, sb));
        return a;
    }

    /// <summary>How many (subject, queue) pairs this peer has been told about — /varz and the flap
    /// invariant ("interest set == local set after every flap") read this.</summary>
    public int AnnouncedRows { get { lock (_egress) return _egress.Count; } }

    /// <summary>Rows this peer announced to US for one subject (queue groups count once per group).</summary>
    internal int CountInterestFor(string subject)
    {
        // Same lock the reader uses to mutate the mirror (ApplyMeshBatch runs on the reader task, but
        // Announce-side bookkeeping shares _egress) — a torn enumeration here would report phantom
        // convergence.
        lock (_interestGate)
            return _interest.Keys.Count(k => k.Subject == subject);
    }

    private readonly Lock _interestGate = new();

    /// <summary>Encode a control frame into a pooled MsgBuf and hand it to the peer's lane. Ownership
    /// rules are the delivery path's: refs before handoff, release if not enqueued, release on fault.</summary>
    private void EnqueueCtrl(int size, CtrlWrite write)
    {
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
#if BELL_TRACE_ROUTE
            Console.Error.WriteLine("[enqueue-ctrl-fault]");
#endif
            _pool.Release(buf);
        }
    }

    private delegate void CtrlWrite(ref BinWriter w);
}
