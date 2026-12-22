using Anvil.IO;

namespace Bellows.Protocol.Wire;

/// <summary>A subject/reply reference as written (PROTOCOL.md §1): mode + alias or inline bytes.
/// ref struct so inline spans stay stack-confined; validate() mirrors the decode-side rules so a
/// malformed client SDK call fails at the call site, not on the wire.</summary>
public readonly ref struct SubjectRef
{
    public readonly RefMode Mode;
    public readonly uint Alias;
    public readonly ReadOnlySpan<byte> Inline;

    public SubjectRef(RefMode mode, uint alias, ReadOnlySpan<byte> inlineBytes)
    {
        Mode = mode;
        Alias = alias;
        Inline = inlineBytes;
    }

    public static SubjectRef None => new(RefMode.None, 0, default);
    public static SubjectRef OfAlias(uint alias) => new(RefMode.Alias, alias, default);
    public static SubjectRef OfInline(ReadOnlySpan<byte> subject) => new(RefMode.Inline, 0, subject);

    /// <summary>Wire bytes this ref contributes after its mode byte is folded into the fixed header.</summary>
    public int ExtraSize => Mode == RefMode.Inline ? 2 + Inline.Length : 0;

    public void Validate(bool subjectRequired, string what)
    {
        switch (Mode)
        {
            case RefMode.None:
                if (subjectRequired)
                    throw new WireException(CloseReason.ProtocolViolation, $"{what}: subject required");
                break;
            case RefMode.Alias:
                if (Alias == 0)
                    throw new WireException(CloseReason.BadAlias, $"{what}: alias 0 is reserved");
                break;
            case RefMode.Inline:
                if (Inline.Length > Bwp.MaxStringLength)
                    throw new WireException(CloseReason.ProtocolViolation, $"{what}: inline too long");
                break;
            default:
                throw new WireException(CloseReason.ProtocolViolation, $"{what}: bad mode");
        }
    }
}

public static partial class Frames
{
    // ---- framing kernels ------------------------------------------------------------------------

    private static void BeginFrame(ref BinWriter w, FrameKind kind, byte flags, uint bodyLen)
    {
        w.WriteUInt32(bodyLen + 4); // frameLen covers kind+flags+reserved+body
        w.WriteUInt16((ushort)kind);
        w.WriteByte(flags);
        w.WriteByte(0);
    }

    private static void WriteString(ref BinWriter w, ReadOnlySpan<byte> s)
    {
        if (s.Length > Bwp.MaxStringLength)
            throw new WireException(CloseReason.ProtocolViolation, "string exceeds u16 length prefix");
        w.WriteUInt16((ushort)s.Length);
        w.WriteSpan(s);
    }

    private static void WriteInline(ref BinWriter w, in SubjectRef r)
    {
        if (r.Mode == RefMode.Inline)
            WriteString(ref w, r.Inline);
    }

    // ---- per-kind writers ------------------------------------------------------------------------

    public static void WriteHello(ref BinWriter w, byte pingMax, Caps caps, uint maxPayload,
        uint pingIntervalMs, ushort authTimeoutMs, ReadOnlySpan<byte> serverId)
    {
        uint body = (uint)HelloFixed.WireSize + 2 + (uint)serverId.Length;
        BeginFrame(ref w, FrameKind.Hello, 0, body);
        new HelloFixed
        {
            ProtocolVersion = Bwp.ProtocolVersion,
            PingMax = pingMax,
            Caps = (uint)caps,
            MaxPayload = maxPayload,
            PingIntervalMs = pingIntervalMs,
            AuthTimeoutMs = authTimeoutMs,
        }.WriteTo(ref w);
        WriteString(ref w, serverId);
    }

    public static void WriteStart(ref BinWriter w, Caps caps, ReadOnlySpan<byte> clientId,
        ReadOnlySpan<byte> token, ReadOnlySpan<byte> user, ReadOnlySpan<byte> password)
    {
        uint body = (uint)StartFixed.WireSize + 2 * 4 + (uint)(clientId.Length + token.Length + user.Length + password.Length);
        BeginFrame(ref w, FrameKind.Start, 0, body);
        new StartFixed { ProtocolVersion = Bwp.ProtocolVersion, Caps = (uint)caps }.WriteTo(ref w);
        WriteString(ref w, clientId);
        WriteString(ref w, token);
        WriteString(ref w, user);
        WriteString(ref w, password);
    }

    public static void WriteWelcome(ref BinWriter w, Caps grantedCaps, uint aliasMax, ulong connId,
        ulong serverTimeMs, ReadOnlySpan<byte> serverId)
    {
        uint body = (uint)WelcomeFixed.WireSize + 2 + (uint)serverId.Length;
        BeginFrame(ref w, FrameKind.Welcome, 0, body);
        new WelcomeFixed
        {
            GrantedCaps = (uint)grantedCaps,
            AliasMax = aliasMax,
            ConnId = connId,
            ServerTimeMs = serverTimeMs,
        }.WriteTo(ref w);
        WriteString(ref w, serverId);
    }

    public static void WritePingPong(ref BinWriter w, FrameKind kind, ulong opaque)
    {
        BeginFrame(ref w, kind, 0, (uint)PingFixed.WireSize);
        new PingFixed { Opaque = opaque }.WriteTo(ref w);
    }

    public static void WriteClose(ref BinWriter w, CloseReason reason, ReadOnlySpan<byte> message)
    {
        uint body = (uint)CloseFixed.WireSize + 2 + (uint)message.Length;
        BeginFrame(ref w, FrameKind.Close, 0, body);
        new CloseFixed { Reason = (ushort)reason }.WriteTo(ref w);
        WriteString(ref w, message);
    }

    public static void WriteReg(ref BinWriter w, uint alias, ReadOnlySpan<byte> subject)
    {
        if (alias == 0)
            throw new WireException(CloseReason.BadAlias, "REG alias 0");
        uint body = (uint)RegFixed.WireSize + 2 + (uint)subject.Length;
        BeginFrame(ref w, FrameKind.Reg, 0, body);
        new RegFixed { Alias = alias }.WriteTo(ref w);
        WriteString(ref w, subject);
    }

    public static void WriteSub(ref BinWriter w, uint sid, in SubjectRef subject, in SubjectRef queue)
    {
        subject.Validate(subjectRequired: true, "SUB subject");
        queue.Validate(subjectRequired: false, "SUB queue");
        uint body = (uint)SubFixed.WireSize + (uint)subject.ExtraSize + (uint)queue.ExtraSize;
        BeginFrame(ref w, FrameKind.Sub, 0, body);
        new SubFixed
        {
            Sid = sid,
            SubjAlias = subject.Alias,
            QueueAlias = queue.Alias,
            SubjMode = (byte)subject.Mode,
            QueueMode = (byte)queue.Mode,
        }.WriteTo(ref w);
        WriteInline(ref w, subject);
        WriteInline(ref w, queue);
    }

    public static void WriteUnsub(ref BinWriter w, uint sid, uint maxMsgs)
    {
        BeginFrame(ref w, FrameKind.Unsub, 0, (uint)UnsubFixed.WireSize);
        new UnsubFixed { Sid = sid, MaxMsgs = maxMsgs }.WriteTo(ref w);
    }

    /// <summary>
    /// RSUB / RUNSUB (M9) — one writer for both kinds: the bodies are identical and the kind byte is
    /// what separates "this interest exists" from "it is gone". Always emitted with the OPTIONAL flag,
    /// because a pre-M9 peer must skip it by rule (§2) rather than close the connection: that is the
    /// whole reason clustering is additive. Subject is required, queue optional (empty = plain sub).
    /// </summary>
    public static void WriteRsub(ref BinWriter w, FrameKind kind, in SubjectRef subject, in SubjectRef queue,
        int memberCount = 1)
    {
        if (kind is not (FrameKind.Rsub or FrameKind.Runsub))
            throw new ArgumentException("kind must be Rsub or Runsub", nameof(kind));
        subject.Validate(subjectRequired: true, "RSUB subject");
        queue.Validate(subjectRequired: false, "RSUB queue");
        uint body = (uint)RsubFixed.WireSize + (uint)subject.ExtraSize + (uint)queue.ExtraSize;
        BeginFrame(ref w, kind, FrameFlags.Optional, body);
        new RsubFixed
        {
            SubjAlias = subject.Alias,
            QueueAlias = queue.Alias,
            SubjMode = (byte)subject.Mode,
            QueueMode = (byte)queue.Mode,
            // Saturating: a group larger than u16 is still "at least this heavy", which is all the
            // receiver's weighting needs; overflowing to 0 would silently starve the peer entirely.
            MemberCount = memberCount > ushort.MaxValue ? ushort.MaxValue : (ushort)Math.Max(0, memberCount),
        }.WriteTo(ref w);
        WriteInline(ref w, subject);
        WriteInline(ref w, queue);
    }

    public static void WritePub(ref BinWriter w, in SubjectRef subject, in SubjectRef reply,
        ReadOnlySpan<byte> payload)
    {
        subject.Validate(subjectRequired: true, "PUB subject");
        reply.Validate(subjectRequired: false, "PUB reply");
        uint body = (uint)PubFixed.WireSize + (uint)subject.ExtraSize + (uint)reply.ExtraSize + (uint)payload.Length;
        BeginFrame(ref w, FrameKind.Pub, 0, body);
        new PubFixed
        {
            SubjAlias = subject.Alias,
            ReplyAlias = reply.Alias,
            SubjMode = (byte)subject.Mode,
            ReplyMode = (byte)reply.Mode,
        }.WriteTo(ref w);
        WriteInline(ref w, subject);
        WriteInline(ref w, reply);
        w.WriteSpan(payload);
    }

    public static void WriteDeliver(ref BinWriter w, uint sid, in SubjectRef subject,
        in SubjectRef reply, ReadOnlySpan<byte> payload)
    {
        subject.Validate(subjectRequired: true, "DELIVER subject");
        reply.Validate(subjectRequired: false, "DELIVER reply");
        uint body = (uint)DeliverFixed.WireSize + (uint)subject.ExtraSize + (uint)reply.ExtraSize + (uint)payload.Length;
        BeginFrame(ref w, FrameKind.Deliver, 0, body);
        new DeliverFixed
        {
            Sid = sid,
            SubjAlias = subject.Alias,
            ReplyAlias = reply.Alias,
            SubjMode = (byte)subject.Mode,
            ReplyMode = (byte)reply.Mode,
        }.WriteTo(ref w);
        WriteInline(ref w, subject);
        WriteInline(ref w, reply);
        w.WriteSpan(payload);
    }

    // ---- sizing helpers (callers rent buffers with these) -----------------------------------------

    /// <summary>Worst-case buffer a PUB needs: header + fixed + two max inline refs + payload.</summary>
    public static int PubFrameMaxSize(int payloadLen) =>
        Bwp.FrameHeaderSize + PubFixed.WireSize + 2 * (2 + Bwp.MaxStringLength) + payloadLen;

    public static int DeliverFrameMaxSize(int payloadLen) =>
        Bwp.FrameHeaderSize + DeliverFixed.WireSize + 2 * (2 + Bwp.MaxStringLength) + payloadLen;
}
