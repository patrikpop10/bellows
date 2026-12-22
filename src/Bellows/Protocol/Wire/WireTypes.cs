namespace Bellows.Protocol.Wire;

/// <summary>BWP frame kinds (docs/PROTOCOL.md §3). Wire is u16 LE.</summary>
public enum FrameKind : ushort
{
    Hello = 0x01,
    Start = 0x02,
    Welcome = 0x03,
    Ping = 0x04,
    Pong = 0x05,
    Close = 0x06,
    Reg = 0x10,
    Sub = 0x11,
    Unsub = 0x12,
    Pub = 0x13,
    Deliver = 0x14,
    Mpub = 0x15, // reserved: capability-gated, undefined body in v0

    // M9 route mesh (docs/CLUSTERING.md): interest announcements, legal only on a CAP_ROUTE session.
    // Both are ALWAYS written with the OPTIONAL flag (§2), so a pre-M9 peer skips them by rule
    // instead of closing UNKNOWN_KIND — that is what keeps clustering additive rather than a major.
    Rsub = 0x16,
    Runsub = 0x17,
}

/// <summary>Frame header flag bits (PROTOCOL.md §2).</summary>
public static class FrameFlags
{
    /// <summary>Bit 7: an unknown kind/flag bearing this frame may be skipped (forward-compat rule, §2).</summary>
    public const byte Optional = 0x80;
}

/// <summary>Subject/reply reference modes (PROTOCOL.md §1, §5).</summary>
public enum RefMode : byte
{
    None = 0,
    Alias = 1,
    Inline = 2,
}

/// <summary>CLOSE reason codes (PROTOCOL.md §8).</summary>
public enum CloseReason : ushort
{
    Normal = 0,
    Shutdown = 1,
    AuthFailed = 2,
    AuthTimeout = 3,
    ProtocolViolation = 4,
    BadFrame = 5,
    UnknownKind = 6,
    PayloadTooBig = 7,
    SlowConsumer = 8,
    MaxSubscriptions = 9,
    HeartbeatMissed = 10,
    MaxAliases = 11,
    BadAlias = 12,
    DuplicateSid = 13,
    VersionMismatch = 14,
}

/// <summary>CAP_* bits in HELLO/START/WELCOME (PROTOCOL.md §3, §10).</summary>
[System.Flags]
public enum Caps : uint
{
    None = 0,
    Mpub = 1,
    /// <summary>M9: the peer speaks route sessions (RSUB/RUNSUB + forwarded PUB + route heartbeat).
    /// A server GRANTS this only to a START presenting the route credential (ServerConfig.RouteToken),
    /// so an unprivileged peer degrades to an ordinary client instead of learning the mesh's whole
    /// subject universe (docs/CLUSTERING.md D1/D3). Grant is the receiver's answer, not a request.</summary>
    Route = 2,
}

/// <summary>Protocol-level defaults and hard constants.</summary>
public static class Bwp
{
    /// <summary>Value of the HELLO/START protocolVersion byte for this spec (v0.x ⇒ 1).</summary>
    public const byte ProtocolVersion = 1;
    /// <summary>u32 len + u16 kind + u8 flags + u8 reserved.</summary>
    public const int FrameHeaderSize = 8;
    /// <summary>Server default max_payload (PROTOCOL.md §9).</summary>
    public const int DefaultMaxPayload = 1 << 20;
    /// <summary>Control-frame body cap (§9).</summary>
    public const int MaxControlBody = 4096;
    /// <summary>Frame-size slack above maxPayload for headers/inline refs (§9).</summary>
    public const int FrameOverhead = 128;
    /// <summary>u16 string prefix cap (§1).</summary>
    public const int MaxStringLength = ushort.MaxValue;
}

/// <summary>Outcome classification for <see cref="FrameReader"/>.</summary>
public enum FrameOutcome : byte { Ok, Skipped, NeedMore, Error }

/// <summary>Error detail for <see cref="FrameOutcome.Error"/> — maps to a CLOSE reason.</summary>
public enum FrameError : byte
{
    None,
    /// <summary>frameLen &lt; 4.</summary>
    BadLen,
    /// <summary>frameLen exceeds negotiated limits (§9) — close PAYLOAD_TOO_BIG/BAD_FRAME.</summary>
    FrameTooBig,
    /// <summary>reserved byte non-zero (§2).</summary>
    BadReserved,
    /// <summary>undefined flag bits without OPTIONAL set (§2).</summary>
    BadFlags,
    /// <summary>unparseable non-OPTIONAL kind (§2) — close UNKNOWN_KIND.</summary>
    UnknownKind,
}

/// <summary>Reader limits, negotiated from HELLO/WELCOME (§9).</summary>
public struct FrameLimits
{
    public int MaxFrameBytes;
    public int MaxControlBody;

    public static FrameLimits Default => new()
    {
        MaxFrameBytes = Bwp.DefaultMaxPayload + Bwp.FrameOverhead,
        MaxControlBody = Bwp.MaxControlBody,
    };

    public static FrameLimits ForPayload(int maxPayload) => new()
    {
        MaxFrameBytes = maxPayload + Bwp.FrameOverhead,
        MaxControlBody = Bwp.MaxControlBody,
    };
}

/// <summary>A validated raw frame — borrowed view of one wire record.</summary>
public readonly ref struct RawFrame
{
    public readonly FrameKind Kind;
    public readonly byte Flags;
    public readonly ReadOnlySpan<byte> Body;

    public RawFrame(FrameKind kind, byte flags, ReadOnlySpan<byte> body)
    {
        Kind = kind;
        Flags = flags;
        Body = body;
    }

    public bool IsOptional => (Flags & FrameFlags.Optional) != 0;
}

/// <summary>Thrown by body decoders and frame builders on wire violations (§4–§9). Catching this
/// at the connection loop is the CLOSE path — it never escapes as a crash class.</summary>
public sealed class WireException(CloseReason reason, string message) : System.Exception(message)
{
    public CloseReason Reason { get; } = reason;
}
