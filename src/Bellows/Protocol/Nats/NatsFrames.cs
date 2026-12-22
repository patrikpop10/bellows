using Anvil.IO;

namespace Bellows.Protocol.Nats;

/// <summary>
/// NATS text-protocol frame WRITERS — the server half of the M0 parser, which only ever read.
/// (post-1.0 ingest bridge: nats.go / natscli clients publish and subscribe against Bellows while
/// BWP clients keep the binary wire, both over the same router and the same M9 mesh.)
///
/// Every writer takes a <see cref="BinWriter"/> so a frame can be encoded straight into a pooled
/// <c>MsgBuf</c> on the connection's delivery lane — never into shared scratch. That is not a style
/// preference: the M9 route session had a shared control buffer raced by two producers, and the
/// symptom was a peer tearing down with no exception anywhere to explain it.
///
/// Formatting rules the tests pin down, because NATS clients are strict about them:
///   • every control line ends <c>CRLF</c>, and the payload of a message frame is followed by
///     <c>CRLF</c> too;
///   • numbers are plain ASCII decimals (no padding, no sign) — <c>nats.go</c> parses them with
///     <c>strconv.Atoi</c> and a stray byte aborts the connection;
///   • a reply-to is emitted only when present, giving the 4-argument form
///     <c>MSG &lt;subject&gt; &lt;sid&gt; &lt;#bytes&gt;</c> or the 5-argument form with the reply
///     between sid and length;
///   • headers are NOT emitted at all — the bridge advertises <c>headers_supported: false</c> in INFO,
///     so a conformant client never sends HPUB/HMSG and never expects HMSG. If one arrives anyway it is
///     rejected loudly rather than silently dropping metadata (see <c>NatsConn</c>).
/// </summary>
public static class NatsFrames
{
    private const byte Space = (byte)' ';
    private const byte Cr = (byte)'\r';
    private const byte Lf = (byte)'\n';

    /// <summary>Bytes a MSG frame will occupy. Callers size their buffer with this before encoding,
    /// which is what keeps the write path allocation-free and overflow-proof.</summary>
    public static int MsgSize(ReadOnlySpan<byte> subject, ReadOnlySpan<byte> reply, uint sid, int payloadLen) =>
        4 /* "MSG " */ + subject.Length + 1 + DecimalLen(sid)
        + (reply.IsEmpty ? 0 : 1 + reply.Length)
        + 1 + DecimalLen((uint)payloadLen) + 2 /* CRLF */
        + payloadLen + 2 /* CRLF */;

    public static void WriteMsg(ref BinWriter w, ReadOnlySpan<byte> subject, uint sid,
        ReadOnlySpan<byte> reply, ReadOnlySpan<byte> payload)
    {
        w.WriteSpan("MSG "u8);
        w.WriteSpan(subject);
        w.WriteByte(Space);
        WriteDecimal(ref w, sid);
        if (!reply.IsEmpty)
        {
            w.WriteByte(Space);
            w.WriteSpan(reply);
        }
        w.WriteByte(Space);
        WriteDecimal(ref w, (uint)payload.Length);
        w.WriteByte(Cr); w.WriteByte(Lf);
        w.WriteSpan(payload);
        w.WriteByte(Cr); w.WriteByte(Lf);
    }

    public static int InfoSize(ReadOnlySpan<byte> json) => 5 + json.Length + 2;   // "INFO " + json + CRLF

    /// <summary>INFO must be the very first bytes on the socket — a NATS client will not send CONNECT
    /// until it arrives, and most clients refuse to proceed without it.</summary>
    public static void WriteInfo(ref BinWriter w, ReadOnlySpan<byte> json)
    {
        w.WriteSpan("INFO "u8);
        w.WriteSpan(json);
        w.WriteByte(Cr); w.WriteByte(Lf);
    }

    public static int ControlSize(ReadOnlySpan<byte> verb) => verb.Length + 2;

    public static void WritePing(ref BinWriter w) { w.WriteSpan("PING"u8); w.WriteByte(Cr); w.WriteByte(Lf); }
    public static void WritePong(ref BinWriter w) { w.WriteSpan("PONG"u8); w.WriteByte(Cr); w.WriteByte(Lf); }
    public static void WriteOk(ref BinWriter w) { w.WriteSpan("+OK"u8); w.WriteByte(Cr); w.WriteByte(Lf); }

    /// <summary>Write a control verb into an arbitrary span (used for handshake frames, which are sent
    /// before the delivery lane exists).</summary>
    public static int WriteInfoTo(Span<byte> dest, ReadOnlySpan<byte> json)
    {
        int n = InfoSize(json);
        if (dest.Length < n)
            return 0;
        "INFO "u8.CopyTo(dest);
        json.CopyTo(dest[5..]);
        dest[n - 2] = Cr; dest[n - 1] = Lf;
        return n;
    }

    /// <summary>
    /// <c>-ERR '…'</c> is NATS' only structured error: the receiver sees the quoted reason, then the
    /// sender closes. Callers MUST close after it — an -ERR with an open socket teaches a client to
    /// retry a request that will never succeed.
    /// </summary>
    public static int ErrSize(string reason) => 5 /* -ERR ' */ + reason.Length + 2 /* ' */ + 2 /* CRLF */;

    public static void WriteErr(ref BinWriter w, string reason)
    {
        w.WriteSpan("-ERR '"u8);
        WriteAscii(ref w, reason);
        w.WriteByte((byte)'\'');
        w.WriteByte(Cr); w.WriteByte(Lf);
    }

    private static void WriteAscii(ref BinWriter w, string s)
    {
        // Stack-allocate for the error strings we actually use (all short ASCII); the fallback covers
        // an operator-authored message without ever allocating on the wire path for normal traffic.
        Span<byte> tmp = stackalloc byte[Math.Min(s.Length, 256)];
        int done = 0;
        while (done < s.Length)
        {
            int take = Math.Min(s.Length - done, tmp.Length);
            for (int i = 0; i < take; i++)
                tmp[i] = (byte)s[done + i];
            w.WriteSpan(tmp[..take]);
            done += take;
        }
    }

    private static void WriteDecimal(ref BinWriter w, uint value)
    {
        Span<byte> tmp = stackalloc byte[10];
        int i = tmp.Length;
        do
        {
            tmp[--i] = (byte)('0' + value % 10);
            value /= 10;
        }
        while (value > 0);
        w.WriteSpan(tmp.Slice(i));
    }

    private static int DecimalLen(uint value)
    {
        int n = 1;
        while (value >= 10) { value /= 10; n++; }
        return n;
    }
}

/// <summary>The INFO document Bellows sends. Hand-rolled JSON (no reflection, no serializer) for the
/// same reason every other byte in this repo is hand-written: <c>IsAotCompatible</c> + trim analysis
/// run as errors, and an anonymous object would drag reflection into a startup path.</summary>
public sealed class NatsInfo
{
    public string ServerId = "bellows-01";
    public string Version = "0.1.0";
    public int MaxPayload = 1_048_576;
    public ushort Protocol = 1;
    /// <summary>Seconds, not milliseconds — NATS' INFO field is defined in seconds and nats.go
    /// multiplies it into a duration. Emitting ms here would silently make a client's PING timer
    /// 1000× slower, and stale-connection behavior would differ per library instead of per spec.</summary>
    public uint PingIntervalSeconds = 5;
    public string Host = "0.0.0.0";
    public int Port = 4222;
    /// <summary>False until the bridge carries header blocks. Clients gate HPUB/HMSG and no-responders
    /// on this flag, so advertising it accurately IS the compatibility contract.</summary>
    public bool HeadersSupported;
    public bool TlsRequired;
    public bool AuthRequired;

    /// <summary>Render to the exact JSON bytes to follow "INFO ". Field order is stable on purpose:
    /// clients diff on presence, but tests (and humans reading a pcap) benefit from a fixed layout.</summary>
    public string ToJson()
    {
        var sb = new System.Text.StringBuilder(256);
        sb.Append('{')
          .Append("\"server_id\":\"").Append(Esc(ServerId)).Append("\",")
          .Append("\"server_name\":\"").Append(Esc(ServerId)).Append("\",")
          .Append("\"version\":\"").Append(Esc(Version)).Append("\",")
          .Append("\"proto\":").Append(Protocol).Append(',')
          .Append("\"host\":\"").Append(Esc(Host)).Append("\",")
          .Append("\"port\":").Append(Port).Append(',')
          .Append("\"headers\":").Append(HeadersSupported ? "true" : "false").Append(',')
          .Append("\"max_payload\":").Append(MaxPayload).Append(',')
          .Append("\"ping_interval\":").Append(PingIntervalSeconds).Append(',')
          .Append("\"tls_required\":").Append(TlsRequired ? "true" : "false").Append(',')
          .Append("\"auth_required\":").Append(AuthRequired ? "true" : "false");
        if (AuthRequired)
            sb.Append(",\"timeout\":5");
        sb.Append('}');
        return sb.ToString();

        static string Esc(string v) => v.Replace("\\", "\\\\").Replace("\"", "\\\"");
    }
}
