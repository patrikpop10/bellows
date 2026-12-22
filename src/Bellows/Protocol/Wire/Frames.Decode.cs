using System.Buffers.Binary;
using Anvil.IO;

namespace Bellows.Protocol.Wire;

// Body decoders (PROTOCOL.md §3–§8): each takes a RawFrame.Body already length-validated by
// FrameReader. Spans are extracted with an explicit cursor struct (static ref-int params would
// ref-taint the returned spans; a returned ref-struct keeps every span tied to `body`). G2 fixed
// headers decode through generated ReadFrom; cross-field rules (§3) are verified here. Truncated
// or inconsistent frames surface as WireException — the connection loop turns any of these into
// a single CLOSE, so no malformed bytes can crash or hang the reader.

public ref struct HelloView
{
    public byte ProtocolVersion; public byte PingMax; public Caps Caps;
    public uint MaxPayload; public uint PingIntervalMs; public ushort AuthTimeoutMs;
    public ReadOnlySpan<byte> ServerId;
}

public ref struct StartView
{
    public byte ProtocolVersion; public Caps Caps;
    public ReadOnlySpan<byte> ClientId; public ReadOnlySpan<byte> Token;
    public ReadOnlySpan<byte> User; public ReadOnlySpan<byte> Password;
}

public ref struct WelcomeView
{
    public Caps GrantedCaps; public uint AliasMax; public ulong ConnId; public ulong ServerTimeMs;
    public ReadOnlySpan<byte> ServerId;
}

public ref struct CloseView
{
    public CloseReason Reason; public ReadOnlySpan<byte> Message;
}

public ref struct RegView
{
    public uint Alias; public ReadOnlySpan<byte> Subject;
}

public ref struct SubView
{
    public uint Sid;
    public RefMode SubjMode; public uint SubjAlias; public ReadOnlySpan<byte> SubjInline;
    public RefMode QueueMode; public uint QueueAlias; public ReadOnlySpan<byte> QueueInline;
}

/// <summary>RSUB / RUNSUB decode (M9) — SubView without the sid: interest is identified by its
/// (subject, queue) pair alone, which is what makes an announce storm idempotent on the peer.</summary>
public ref struct RsubView
{
    public RefMode SubjMode; public uint SubjAlias; public ReadOnlySpan<byte> SubjInline;
    public RefMode QueueMode; public uint QueueAlias; public ReadOnlySpan<byte> QueueInline;
    /// <summary>How many local subscribers this announcement represents (queue-group weighting).</summary>
    public int MemberCount;
}

public ref struct PubView
{
    public RefMode SubjMode; public uint SubjAlias; public ReadOnlySpan<byte> SubjInline;
    public RefMode ReplyMode; public uint ReplyAlias; public ReadOnlySpan<byte> ReplyInline;
    public ReadOnlySpan<byte> Payload;
}

public ref struct DeliverView
{
    public uint Sid;
    public RefMode SubjMode; public uint SubjAlias; public ReadOnlySpan<byte> SubjInline;
    public RefMode ReplyMode; public uint ReplyAlias; public ReadOnlySpan<byte> ReplyInline;
    public ReadOnlySpan<byte> Payload;
}

public static partial class Frames
{
    /// <summary>Cursor step result: borrowed value + next position.</summary>
    private ref struct StrResult
    {
        public ReadOnlySpan<byte> Value;
        public int Next;
    }

    public static HelloView ReadHello(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, HelloFixed.WireSize);
        var br = new BinReader(body);
        HelloFixed f = HelloFixed.ReadFrom(ref br);
        var v = new HelloView
        {
            ProtocolVersion = f.ProtocolVersion,
            PingMax = f.PingMax,
            Caps = (Caps)f.Caps,
            MaxPayload = f.MaxPayload,
            PingIntervalMs = f.PingIntervalMs,
            AuthTimeoutMs = f.AuthTimeoutMs,
        };
        int pos = HelloFixed.WireSize;
        StrResult s = ReadStr(body, pos);
        v.ServerId = s.Value;
        pos = s.Next;
        RequireEnd(body, pos);
        return v;
    }

    public static StartView ReadStart(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, StartFixed.WireSize);
        var br = new BinReader(body);
        StartFixed f = StartFixed.ReadFrom(ref br);
        if (f.Reserved0 != 0 || f.Reserved1 != 0)
            throw new WireException(CloseReason.ProtocolViolation, "START reserved non-zero");
        var v = new StartView { ProtocolVersion = f.ProtocolVersion, Caps = (Caps)f.Caps };
        int pos = StartFixed.WireSize;
        StrResult s;
        s = ReadStr(body, pos); v.ClientId = s.Value; pos = s.Next;
        s = ReadStr(body, pos); v.Token = s.Value; pos = s.Next;
        s = ReadStr(body, pos); v.User = s.Value; pos = s.Next;
        s = ReadStr(body, pos); v.Password = s.Value; pos = s.Next;
        RequireEnd(body, pos);
        return v;
    }

    public static WelcomeView ReadWelcome(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, WelcomeFixed.WireSize);
        var br = new BinReader(body);
        WelcomeFixed f = WelcomeFixed.ReadFrom(ref br);
        var v = new WelcomeView
        {
            GrantedCaps = (Caps)f.GrantedCaps,
            AliasMax = f.AliasMax,
            ConnId = f.ConnId,
            ServerTimeMs = f.ServerTimeMs,
        };
        int pos = WelcomeFixed.WireSize;
        StrResult s = ReadStr(body, pos);
        v.ServerId = s.Value;
        pos = s.Next;
        RequireEnd(body, pos);
        return v;
    }

    public static ulong ReadPing(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, PingFixed.WireSize);
        var br = new BinReader(body);
        PingFixed f = PingFixed.ReadFrom(ref br);
        RequireEnd(body, PingFixed.WireSize);
        return f.Opaque;
    }

    public static CloseView ReadClose(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, CloseFixed.WireSize);
        var br = new BinReader(body);
        CloseFixed f = CloseFixed.ReadFrom(ref br);
        var v = new CloseView { Reason = (CloseReason)f.Reason };
        int pos = CloseFixed.WireSize;
        StrResult s = ReadStr(body, pos);
        v.Message = s.Value;
        pos = s.Next;
        RequireEnd(body, pos);
        return v;
    }

    public static RegView ReadReg(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, RegFixed.WireSize);
        var br = new BinReader(body);
        RegFixed f = RegFixed.ReadFrom(ref br);
        if (f.Alias == 0)
            throw new WireException(CloseReason.BadAlias, "REG alias 0");
        var v = new RegView { Alias = f.Alias };
        int pos = RegFixed.WireSize;
        StrResult s = ReadStr(body, pos);
        v.Subject = s.Value;
        pos = s.Next;
        RequireEnd(body, pos);
        return v;
    }

    public static SubView ReadSub(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, SubFixed.WireSize);
        var br = new BinReader(body);
        SubFixed f = SubFixed.ReadFrom(ref br);
        var view = new SubView
        {
            Sid = f.Sid,
            SubjMode = (RefMode)f.SubjMode,
            SubjAlias = f.SubjAlias,
            QueueMode = (RefMode)f.QueueMode,
            QueueAlias = f.QueueAlias,
        };
        CheckRefPair(view.SubjMode, view.SubjAlias, subjectRequired: true, "SUB subject");
        CheckRefPair(view.QueueMode, view.QueueAlias, subjectRequired: false, "SUB queue");
        int pos = SubFixed.WireSize;
        if (view.SubjMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.SubjInline = s.Value;
            pos = s.Next;
        }
        if (view.QueueMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.QueueInline = s.Value;
            pos = s.Next;
        }
        RequireEnd(body, pos);
        return view;
    }

    /// <summary>Decode RSUB or RUNSUB (M9) — identical bodies, so one reader. Reuses SUB's ref-pair
    /// rules verbatim: an alias mode with alias 0 or an inline mode with a stale alias is a
    /// ProtocolViolation, never a silent no-op (a mis-announced interest would otherwise quietly
    /// starve a whole queue group on the far side of the mesh).</summary>
    public static RsubView ReadRsub(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, RsubFixed.WireSize);
        var br = new BinReader(body);
        RsubFixed f = RsubFixed.ReadFrom(ref br);
        var view = new RsubView
        {
            SubjMode = (RefMode)f.SubjMode,
            SubjAlias = f.SubjAlias,
            QueueMode = (RefMode)f.QueueMode,
            QueueAlias = f.QueueAlias,
            MemberCount = f.MemberCount,
        };
        CheckRefPair(view.SubjMode, view.SubjAlias, subjectRequired: true, "RSUB subject");
        CheckRefPair(view.QueueMode, view.QueueAlias, subjectRequired: false, "RSUB queue");
        int pos = RsubFixed.WireSize;
        if (view.SubjMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.SubjInline = s.Value;
            pos = s.Next;
        }
        if (view.QueueMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.QueueInline = s.Value;
            pos = s.Next;
        }
        RequireEnd(body, pos);
        return view;
    }

    public static (uint Sid, uint MaxMsgs) ReadUnsub(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, UnsubFixed.WireSize);
        var br = new BinReader(body);
        UnsubFixed f = UnsubFixed.ReadFrom(ref br);
        RequireEnd(body, UnsubFixed.WireSize);
        return (f.Sid, f.MaxMsgs);
    }

    public static PubView ReadPub(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, PubFixed.WireSize);
        var br = new BinReader(body);
        PubFixed f = PubFixed.ReadFrom(ref br);
        var view = new PubView
        {
            SubjMode = (RefMode)f.SubjMode,
            SubjAlias = f.SubjAlias,
            ReplyMode = (RefMode)f.ReplyMode,
            ReplyAlias = f.ReplyAlias,
        };
        CheckRefPair(view.SubjMode, view.SubjAlias, subjectRequired: true, "PUB subject");
        CheckRefPair(view.ReplyMode, view.ReplyAlias, subjectRequired: false, "PUB reply");
        int pos = PubFixed.WireSize;
        if (view.SubjMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.SubjInline = s.Value;
            pos = s.Next;
        }
        if (view.ReplyMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.ReplyInline = s.Value;
            pos = s.Next;
        }
        view.Payload = body.Slice(pos); // rest = payload (PROTOCOL.md §3)
        return view;
    }

    public static DeliverView ReadDeliver(ReadOnlySpan<byte> body)
    {
        RequireBytes(body, DeliverFixed.WireSize);
        var br = new BinReader(body);
        DeliverFixed f = DeliverFixed.ReadFrom(ref br);
        var view = new DeliverView
        {
            Sid = f.Sid,
            SubjMode = (RefMode)f.SubjMode,
            SubjAlias = f.SubjAlias,
            ReplyMode = (RefMode)f.ReplyMode,
            ReplyAlias = f.ReplyAlias,
        };
        CheckRefPair(view.SubjMode, view.SubjAlias, subjectRequired: true, "DELIVER subject");
        CheckRefPair(view.ReplyMode, view.ReplyAlias, subjectRequired: false, "DELIVER reply");
        int pos = DeliverFixed.WireSize;
        if (view.SubjMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.SubjInline = s.Value;
            pos = s.Next;
        }
        if (view.ReplyMode == RefMode.Inline)
        {
            StrResult s = ReadStr(body, pos);
            view.ReplyInline = s.Value;
            pos = s.Next;
        }
        view.Payload = body.Slice(pos);
        return view;
    }

    // ---- shared decode kernels ------------------------------------------------------------------

    private static void RequireBytes(ReadOnlySpan<byte> body, int wireSize)
    {
        if (body.Length < wireSize)
            throw new WireException(CloseReason.ProtocolViolation, "frame body truncated (fixed header)");
    }

    private static StrResult ReadStr(ReadOnlySpan<byte> body, int pos)
    {
        if (pos + 2 > body.Length)
            throw new WireException(CloseReason.ProtocolViolation, "frame body truncated (string length)");
        int len = BinaryPrimitives.ReadUInt16LittleEndian(body.Slice(pos, 2));
        pos += 2;
        if (pos + len > body.Length)
            throw new WireException(CloseReason.ProtocolViolation, "frame body truncated (string bytes)");
        return new StrResult { Value = body.Slice(pos, len), Next = pos + len };
    }

    private static void RequireEnd(ReadOnlySpan<byte> body, int pos)
    {
        if (pos != body.Length)
            throw new WireException(CloseReason.ProtocolViolation, "trailing bytes in control frame");
    }

    private static void CheckRefPair(RefMode mode, uint alias, bool subjectRequired, string what)
    {
        switch (mode)
        {
            case RefMode.None:
                if (subjectRequired)
                    throw new WireException(CloseReason.ProtocolViolation, $"{what}: subject ref required");
                if (alias != 0)
                    throw new WireException(CloseReason.ProtocolViolation, $"{what}: alias must be 0 when mode=none");
                break;
            case RefMode.Alias:
                if (alias == 0)
                    throw new WireException(CloseReason.BadAlias, $"{what}: alias 0 is reserved");
                break;
            case RefMode.Inline:
                if (alias != 0)
                    throw new WireException(CloseReason.ProtocolViolation, $"{what}: alias must be 0 when mode=inline");
                break;
            default:
                throw new WireException(CloseReason.ProtocolViolation, $"{what}: invalid ref mode {mode}");
        }
    }
}
