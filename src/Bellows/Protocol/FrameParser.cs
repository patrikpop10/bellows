using Anvil.Simd;

namespace Bellows.Protocol;

/// <summary>
/// Zero-allocation NATS wire-frame parser. <b>Reference status</b> after the BWP protocol pivot
/// (DESIGN.md §15): kept in-tree — fully fuzzed — as the seed for the post-1.0 NATS ingest bridge
/// and as the harness template the BWP `FrameCodec` tests copy. Not on the v1 server hot path.
///
/// The protocol is line-framed: every control line ends with CRLF and every PUB/HPUB/MSG/HMSG body
/// is <c>length</c> bytes followed by CRLF. We scan with <see cref="SimdSpan"/> (SIMD memchr for the
/// terminator and arg separators) and hand back borrowed <see cref="FrameView"/> spans — no strings,
/// no allocations, AOT-clean, one pass over the bytes.
///
/// Feeding contract: pass a contiguous window of buffered bytes starting exactly at a frame boundary.
/// <see cref="ParseOutcome.NeedMore"/> means "read more, retry at the same offset"; on
/// <see cref="ParseOutcome.Ok"/> advance the reader by <c>consumed</c>.
///
/// Interop notes: bare <c>\n</c> line terminators are accepted (clients emit them), but the CRLF
/// after a length-delimited body is required, matching gnatsd.
/// </summary>
public static class FrameParser
{
    /// <summary>Publish-shape variants — argument layouts differ per verb.</summary>
    private enum Verb { Pub, Hpub, Msg, Hmsg }

    public static ParseOutcome TryParse(
        ReadOnlySpan<byte> buffer,
        ParseOptions options,
        out FrameView frame,
        out int consumed,
        out ParseError error)
    {
        frame = default;
        consumed = 0;
        error = ParseError.None;

        if (buffer.IsEmpty)
            return ParseOutcome.NeedMore;

        // 1. control-line terminator (SIMD memchr)
        int eol = SimdSpan.IndexOf(buffer, (byte)'\n');
        if (eol < 0)
        {
            if (buffer.Length >= options.MaxControlLine)
            {
                error = ParseError.ControlLineTooLong;
                return ParseOutcome.ProtocolError;
            }
            return ParseOutcome.NeedMore;
        }
        if (eol + 1 > options.MaxControlLine)
        {
            error = ParseError.ControlLineTooLong;
            return ParseOutcome.ProtocolError;
        }

        // 2. the line without its terminator (tolerate CRLF or bare LF)
        ReadOnlySpan<byte> line = buffer.Slice(0, eol);
        if (!line.IsEmpty && line[^1] == (byte)'\r')
            line = line[..^1];
        if (line.IsEmpty)
        {
            error = ParseError.EmptyLine;
            return ParseOutcome.ProtocolError;
        }

        consumed = eol + 1; // control frames end at the '\n'; publish frames extend it

        // 3. verb dispatch — first byte narrows, exact prefix confirms
        switch (line[0])
        {
            case (byte)'P':
                if (MatchVerb(line, "PING"u8, out int a))
                    return ControlNoArgs(FrameKind.Ping, line, a, ref frame, ref error);
                if (MatchVerb(line, "PONG"u8, out a))
                    return ControlNoArgs(FrameKind.Pong, line, a, ref frame, ref error);
                if (MatchVerb(line, "PUB"u8, out a))
                    return ParsePublish(Verb.Pub, line, a, buffer, eol + 1, options, ref frame, ref consumed, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'S':
                if (MatchVerb(line, "SUB"u8, out a))
                    return ParseSubscribe(line, a, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'U':
                if (MatchVerb(line, "UNSUB"u8, out a))
                    return ParseUnsubscribe(line, a, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'M':
                if (MatchVerb(line, "MSG"u8, out a))
                    return ParsePublish(Verb.Msg, line, a, buffer, eol + 1, options, ref frame, ref consumed, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'H':
                if (MatchVerb(line, "HPUB"u8, out a))
                    return ParsePublish(Verb.Hpub, line, a, buffer, eol + 1, options, ref frame, ref consumed, ref error);
                if (MatchVerb(line, "HMSG"u8, out a))
                    return ParsePublish(Verb.Hmsg, line, a, buffer, eol + 1, options, ref frame, ref consumed, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'C':
                if (MatchVerb(line, "CONNECT"u8, out a))
                    return ControlWithArg(FrameKind.Connect, line, a, required: true, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'I':
                if (MatchVerb(line, "INFO"u8, out a))
                    return ControlWithArg(FrameKind.Info, line, a, required: true, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'+':
                if (MatchVerb(line, "+OK"u8, out a))
                    return ControlWithArg(FrameKind.Ok, line, a, required: false, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            case (byte)'-':
                if (MatchVerb(line, "-ERR"u8, out a))
                    return ControlWithArg(FrameKind.Err, line, a, required: false, ref frame, ref error);
                { error = ParseError.UnknownVerb; return ParseOutcome.ProtocolError; }

            default:
                error = ParseError.UnknownVerb;
                return ParseOutcome.ProtocolError;
        }
    }

    // ---- control frames -----------------------------------------------------------------------

    /// <summary>Matches VERB or "VERB rest..."; argStart points just past the verb (and its space).</summary>
    private static bool MatchVerb(ReadOnlySpan<byte> line, ReadOnlySpan<byte> verb, out int argStart)
    {
        if (line.Length == verb.Length)
        {
            argStart = line.Length;
            return line.SequenceEqual(verb);
        }
        if (line.Length > verb.Length && line[verb.Length] == (byte)' ')
        {
            argStart = verb.Length + 1;
            return line[..verb.Length].SequenceEqual(verb);
        }
        argStart = 0;
        return false;
    }

    private static ParseOutcome ControlNoArgs(FrameKind kind, ReadOnlySpan<byte> line, int argStart,
        ref FrameView frame, ref ParseError error)
    {
        if (HasMoreArgs(line, argStart))
        {
            error = ParseError.MalformedArgs;
            return ParseOutcome.ProtocolError;
        }
        frame.Kind = kind;
        return ParseOutcome.Ok;
    }

    private static ParseOutcome ControlWithArg(FrameKind kind, ReadOnlySpan<byte> line, int argStart,
        bool required, ref FrameView frame, ref ParseError error)
    {
        ReadOnlySpan<byte> arg = line[SkipSpaces(line, argStart)..];
        if (arg.IsEmpty && required)
        {
            error = ParseError.MalformedArgs;
            return ParseOutcome.ProtocolError;
        }
        frame.Kind = kind;
        frame.Arg = arg;
        return ParseOutcome.Ok;
    }

    private static ParseOutcome ParseSubscribe(ReadOnlySpan<byte> line, int argStart,
        ref FrameView frame, ref ParseError error)
    {
        // SUB <subject> [queue] <sid>  — 2 or 3 args; sid is always last
        Span<int> st = stackalloc int[8];
        Span<int> ln = stackalloc int[8];
        int argc = ReadArgs(line, ref argStart, st, ln, max: 3);
        if (argc is < 2 or > 3)
        {
            error = ParseError.MalformedArgs;
            return ParseOutcome.ProtocolError;
        }

        int sidIdx = argc - 1;
        if (!TryU64(Slice(line, st[sidIdx], ln[sidIdx]), out ulong sid))
        {
            error = ParseError.BadNumber;
            return ParseOutcome.ProtocolError;
        }

        frame.Kind = FrameKind.Subscribe;
        frame.Subject = Slice(line, st[0], ln[0]);
        frame.Queue = sidIdx == 2 ? Slice(line, st[1], ln[1]) : default;
        frame.Sid = sid;
        return ParseOutcome.Ok;
    }

    private static ParseOutcome ParseUnsubscribe(ReadOnlySpan<byte> line, int argStart,
        ref FrameView frame, ref ParseError error)
    {
        // UNSUB <sid> [maxmsgs]
        Span<int> st = stackalloc int[8];
        Span<int> ln = stackalloc int[8];
        int argc = ReadArgs(line, ref argStart, st, ln, max: 2);
        if (argc is < 1 or > 2)
        {
            error = ParseError.MalformedArgs;
            return ParseOutcome.ProtocolError;
        }
        if (!TryU64(Slice(line, st[0], ln[0]), out ulong sid))
        {
            error = ParseError.BadNumber;
            return ParseOutcome.ProtocolError;
        }

        frame.Kind = FrameKind.Unsubscribe;
        frame.Sid = sid;
        if (argc == 2)
        {
            if (!TryU64(Slice(line, st[1], ln[1]), out ulong maxMsgs))
            {
                error = ParseError.BadNumber;
                frame = default;
                return ParseOutcome.ProtocolError;
            }
            frame.MaxMsgs = maxMsgs;
        }
        return ParseOutcome.Ok;
    }

    // ---- publish frames (PUB / HPUB / MSG / HMSG) ---------------------------------------------

    private static ParseOutcome ParsePublish(Verb verb, ReadOnlySpan<byte> line, int argStart,
        ReadOnlySpan<byte> buffer, int dataStart, ParseOptions options,
        ref FrameView frame, ref int consumed, ref ParseError error)
    {
        // widest shape: HMSG <subj> <sid> <reply> <#bytes> <#hdr>
        Span<int> st = stackalloc int[10];
        Span<int> ln = stackalloc int[10];
        int argc = ReadArgs(line, ref argStart, st, ln, max: 5);

        int sidIdx = -1, replyIdx = -1, totalIdx = -1, hdrIdx = -1;
        bool shapeOk = true;
        switch (verb)
        {
            case Verb.Pub: // PUB <subj> [reply] <#bytes>
                if (argc is 2 or 3)
                {
                    if (argc == 3) replyIdx = 1;
                    totalIdx = argc - 1;
                }
                else shapeOk = false;
                break;
            case Verb.Hpub: // HPUB <subj> [reply] <total> <hdr>
                if (argc is 3 or 4)
                {
                    if (argc == 4) replyIdx = 1;
                    totalIdx = argc == 4 ? 2 : 1;
                    hdrIdx = totalIdx + 1;
                }
                else shapeOk = false;
                break;
            case Verb.Msg: // MSG <subj> <sid> [reply] <#bytes> [<hdr>]
                if (argc is 3 or 4 or 5)
                {
                    sidIdx = 1;
                    totalIdx = argc == 3 ? 2 : 3;
                    if (argc >= 4) replyIdx = 2;
                    if (argc == 5) hdrIdx = 4;
                }
                else shapeOk = false;
                break;
            case Verb.Hmsg: // HMSG <subj> <sid> <reply> <#bytes> <#hdr> — all required
                if (argc == 5)
                {
                    sidIdx = 1; replyIdx = 2; totalIdx = 3; hdrIdx = 4;
                }
                else shapeOk = false;
                break;
        }
        if (!shapeOk)
        {
            error = ParseError.MalformedArgs;
            return ParseOutcome.ProtocolError;
        }

        ulong sid = 0;
        if (sidIdx >= 0 && !TryU64(Slice(line, st[sidIdx], ln[sidIdx]), out sid))
        {
            error = ParseError.BadNumber;
            return ParseOutcome.ProtocolError;
        }
        if (!TryU64(Slice(line, st[totalIdx], ln[totalIdx]), out ulong totalU))
        {
            error = ParseError.BadNumber;
            return ParseOutcome.ProtocolError;
        }
        // reject oversized frames BEFORE any buffering/allocation (DESIGN.md §12)
        if (totalU > (ulong)options.MaxPayload)
        {
            error = ParseError.PayloadTooBig;
            return ParseOutcome.ProtocolError;
        }
        int total = (int)totalU;
        int hdr = 0;
        if (hdrIdx >= 0)
        {
            if (!TryU64(Slice(line, st[hdrIdx], ln[hdrIdx]), out ulong hdrU))
            {
                error = ParseError.BadNumber;
                return ParseOutcome.ProtocolError;
            }
            if (hdrU > totalU) // header can't exceed the frame body
            {
                error = ParseError.MalformedArgs;
                return ParseOutcome.ProtocolError;
            }
            hdr = (int)hdrU;
        }

        // body must be fully buffered, including its terminating CRLF — and fail as SOON as the
        // terminator position is decisive (keeps ring occupancy bounded on hostile streams)
        ReadOnlySpan<byte> data = buffer.Slice(dataStart);
        if (data.Length > total && data[total] != (byte)'\r')
        {
            error = ParseError.BadPayloadFraming;
            return ParseOutcome.ProtocolError;
        }
        if (data.Length < total + 2)
            return ParseOutcome.NeedMore;
        if (data[total + 1] != (byte)'\n')
        {
            error = ParseError.BadPayloadFraming;
            return ParseOutcome.ProtocolError;
        }

        frame.Kind = FrameKind.Publish;
        frame.Subject = Slice(line, st[0], ln[0]);
        frame.Reply = replyIdx >= 0 ? Slice(line, st[replyIdx], ln[replyIdx]) : default;
        frame.Sid = sid;
        frame.IsRouteForm = verb is Verb.Msg or Verb.Hmsg;
        frame.Header = hdr == 0 ? default : data[..hdr];
        frame.Payload = data.Slice(hdr, total - hdr);
        consumed = dataStart + total + 2;
        return ParseOutcome.Ok;
    }

    // ---- shared kernels -----------------------------------------------------------------------

    /// <summary>Reads up to <paramref name="max"/> space-separated args into parallel (start,len)
    /// spans. Returns the count, or <c>-1</c> if more args followed than <paramref name="max"/> —
    /// an oversized argument list is a shape error just like an undersized one.</summary>
    private static int ReadArgs(ReadOnlySpan<byte> line, ref int pos, Span<int> starts, Span<int> lens, int max)
    {
        int argc = 0;
        while (argc < max && NextArg(line, ref pos, out int s, out int l))
        {
            starts[argc] = s;
            lens[argc] = l;
            argc++;
        }
        return argc == max && HasMoreArgs(line, pos) ? -1 : argc;
    }

    private static bool NextArg(ReadOnlySpan<byte> line, ref int pos, out int start, out int length)
    {
        pos = SkipSpaces(line, pos);
        if (pos >= line.Length)
        {
            start = length = 0;
            return false;
        }
        int sp = SimdSpan.IndexOf(line.Slice(pos), (byte)' ');
        start = pos;
        length = sp < 0 ? line.Length - pos : sp;
        pos += length;
        return true;
    }

    private static bool HasMoreArgs(ReadOnlySpan<byte> line, int pos)
        => SkipSpaces(line, pos) != line.Length;

    private static int SkipSpaces(ReadOnlySpan<byte> line, int pos)
    {
        while (pos < line.Length && line[pos] == (byte)' ')
            pos++;
        return pos;
    }

    private static ReadOnlySpan<byte> Slice(ReadOnlySpan<byte> line, int start, int len)
        => line.Slice(start, len);

    /// <summary>Strict unsigned decimal: non-empty, ASCII digits only, ≤ 19 digits. No parsing
    /// allocations, no culture paths.</summary>
    private static bool TryU64(ReadOnlySpan<byte> s, out ulong value)
    {
        value = 0;
        if (s.IsEmpty || s.Length > 19)
            return false;
        foreach (byte b in s)
        {
            if (b < (byte)'0' || b > (byte)'9')
                return false;
            value = value * 10 + (ulong)(b - '0');
        }
        return true;
    }
}
