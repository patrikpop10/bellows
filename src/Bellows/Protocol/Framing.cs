namespace Bellows.Protocol;

/// <summary>Classification of a <see cref="FrameParser.TryParse"/> attempt.</summary>
public enum ParseOutcome : byte
{
    /// <summary>A complete frame was parsed; <c>consumed</c> bytes can be committed to the reader.
    /// On every other outcome <c>consumed</c> is unspecified and must not be used.</summary>
    Ok,
    /// <summary>Not enough buffered bytes for a full frame yet — read more and retry at the same offset.</summary>
    NeedMore,
    /// <summary>Protocol violation. Per NATS convention the server replies <c>-ERR</c> and closes.</summary>
    ProtocolError,
}

/// <summary>Detail for <see cref="ParseOutcome.ProtocolError"/> — drives the -ERR text and stats counters.</summary>
public enum ParseError : byte
{
    None,
    /// <summary>Empty control line (bare CRLF).</summary>
    EmptyLine,
    /// <summary>First token is not a known verb.</summary>
    UnknownVerb,
    /// <summary>Wrong argument count, or an empty required argument.</summary>
    MalformedArgs,
    /// <summary>A numeric argument contained a non-digit or overflowed the accepted range.</summary>
    BadNumber,
    /// <summary>Declared payload (or whole frame) exceeds the configured limit — rejected before buffering.</summary>
    PayloadTooBig,
    /// <summary>No CRLF within the configured control-line budget — stream is not NATS.</summary>
    ControlLineTooLong,
    /// <summary>Payload body not terminated by CRLF exactly where the length said it would be.</summary>
    BadPayloadFraming,
}

/// <summary>NATS wire frame classification after parsing. PUB/HPUB/MSG/HMSG all land as <see cref="Publish"/>.</summary>
public enum FrameKind : byte
{
    Connect,
    Info,
    Subscribe,
    Unsubscribe,
    Publish,
    Ping,
    Pong,
    Ok,
    Err,
}

/// <summary>Parser limits — the server feeds INFO-advertised values here (DESIGN.md §12: reject early, never trust wire lengths).</summary>
public struct ParseOptions
{
    /// <summary>Max bytes for a control line before <see cref="ParseError.ControlLineTooLong"/>. Read buffers must exceed this.</summary>
    public int MaxControlLine;
    /// <summary>Max total frame body (headers + payload) before <see cref="ParseError.PayloadTooBig"/>.</summary>
    public int MaxPayload;

    public static ParseOptions Default => new()
    {
        MaxControlLine = 4096,
        MaxPayload = 1 << 20, // matches NATS default max_payload
    };
}

/// <summary>
/// A parsed frame as <b>borrowed views</b> into the caller's buffer — valid only until the consumed
/// bytes are overwritten (same discipline as Anvil's <c>Utf8Key</c>). Anything that outlives the
/// parse step (subjects into the intern table, payloads into <c>MsgBuf</c>) must copy.
/// </summary>
public ref struct FrameView
{
    public FrameKind Kind;

    /// <summary>SET for MSG/HMSG (route-shaped frames); 0 otherwise. See <see cref="IsRouteForm"/>.</summary>
    public ulong Sid;
    /// <summary>UNSUB only: messages remaining before auto-unsubscribe; 0 = immediate (same as absent).</summary>
    public ulong MaxMsgs;
    /// <summary>True when the frame arrived as MSG/HMSG (route protocol shape) rather than PUB/HPUB.</summary>
    public bool IsRouteForm;

    /// <summary>CONNECT/INFO/+OK/-ERR argument (raw JSON or error text, no copy).</summary>
    public ReadOnlySpan<byte> Arg;
    /// <summary>PUB/HPUB/MSG/HMSG + SUB subject.</summary>
    public ReadOnlySpan<byte> Subject;
    /// <summary>SUB queue group (empty when absent).</summary>
    public ReadOnlySpan<byte> Queue;
    /// <summary>PUB/HPUB/MSG/HMSG reply subject (empty when absent).</summary>
    public ReadOnlySpan<byte> Reply;
    /// <summary>HPUB/HMSG/5-arg-MSG header block — the first <c>hdr</c> bytes of the body (empty when absent).</summary>
    public ReadOnlySpan<byte> Header;
    /// <summary>Body after the header block; empty for zero-length publishes.</summary>
    public ReadOnlySpan<byte> Payload;
}
