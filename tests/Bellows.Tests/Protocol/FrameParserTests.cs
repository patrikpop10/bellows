using System.Text;
using Bellows.Protocol;
using Xunit;

namespace Bellows.Tests.Protocol;

/// <summary>
/// Golden-vector + shape + fuzz tests for <see cref="FrameParser"/> (DESIGN.md §9: goldens first,
/// deterministic mutation fuzz, concatenation replay).
/// </summary>
public class FrameParserTests
{
    private static ParseOutcome Try(
        string input, out FrameView frame, out int consumed,
        out ParseError error, ParseOptions? options = null)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(input);
        return Try(bytes, out frame, out consumed, out error, options);
    }

    private static ParseOutcome Try(
        byte[] bytes, out FrameView frame, out int consumed,
        out ParseError error, ParseOptions? options = null)
    {
        frame = default;
        consumed = 0;
        error = ParseError.None;
        return FrameParser.TryParse(bytes, options ?? ParseOptions.Default, out frame, out consumed, out error);
    }

    private static void AssertOk(string input, FrameKind kind, int expectedConsumed = -1)
    {
        var outcome = Try(input, out FrameView f, out int consumed, out ParseError error);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal(ParseError.None, error);
        Assert.Equal(kind, f.Kind);
        if (expectedConsumed >= 0)
            Assert.Equal(expectedConsumed, consumed);
        else
            Assert.Equal(Encoding.UTF8.GetByteCount(input), consumed);
    }

    private static void AssertError(string input, ParseError expected)
    {
        // contract: `consumed` is only meaningful on Ok (the server closes the conn on any error)
        var outcome = Try(input, out _, out _, out ParseError error);
        Assert.Equal(ParseOutcome.ProtocolError, outcome);
        Assert.Equal(expected, error);
    }

    private static void AssertNeedMore(string input)
    {
        var outcome = Try(input, out _, out _, out ParseError error);
        Assert.Equal(ParseOutcome.NeedMore, outcome);
        Assert.Equal(ParseError.None, error);
    }

    // ---- control frames -----------------------------------------------------------------------

    [Fact] public void Ping() => AssertOk("PING\r\n", FrameKind.Ping);
    [Fact] public void Pong() => AssertOk("PONG\r\n", FrameKind.Pong);
    [Fact] public void Ping_BareLf() => AssertOk("PING\n", FrameKind.Ping);
    [Fact] public void Ping_TrailingSpaces() => AssertOk("PING  \r\n", FrameKind.Ping);
    [Fact] public void Ping_WithArg_IsMalformed() => AssertError("PING x\r\n", ParseError.MalformedArgs);

    [Fact]
    public void Ok_WithOptionalArg()
    {
        AssertOk("+OK\r\n", FrameKind.Ok);
        AssertOk("+OK later\r\n", FrameKind.Ok);
        var outcome = Try("+OK later\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("later"u8, f.Arg.ToArray());
    }

    [Fact]
    public void Err_KeepsQuotedTextVerbatim()
    {
        AssertOk("-ERR 'Authorization Violation'\r\n", FrameKind.Err);
        var outcome = Try("-ERR 'Authorization Violation'\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("'Authorization Violation'"u8, f.Arg.ToArray());
    }

    [Fact]
    public void Connect_KeepsRawJson()
    {
        string line = "CONNECT {\"verbose\":false,\"pedigree\":\"CLIENT A B\"}\r\n";
        AssertOk(line, FrameKind.Connect);
        var outcome = Try(line, out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("{\"verbose\":false,\"pedigree\":\"CLIENT A B\"}"u8, f.Arg.ToArray());
    }

    [Fact] public void Connect_MissingArg() => AssertError("CONNECT\r\n", ParseError.MalformedArgs);
    [Fact] public void Info_MissingArg() => AssertError("INFO\r\n", ParseError.MalformedArgs);

    [Fact]
    public void Info_KeepsJson()
    {
        string line = "INFO {\"server_id\":\"NLK\",\"max_payload\":1048576}\r\n";
        AssertOk(line, FrameKind.Info);
        var outcome = Try(line, out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.True(f.Arg.IndexOf((byte)'}') >= 0);
    }

    // ---- subscribe / unsubscribe --------------------------------------------------------------

    [Fact]
    public void Sub_TwoArgs()
    {
        AssertOk("SUB foo.bar 42\r\n", FrameKind.Subscribe);
        var outcome = Try("SUB foo.bar 42\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("foo.bar"u8, f.Subject.ToArray());
        Assert.Equal(0, f.Queue.Length);
        Assert.Equal(42UL, f.Sid);
    }

    [Fact]
    public void Sub_WithQueue()
    {
        AssertOk("SUB work.> workers 7\r\n", FrameKind.Subscribe);
        var outcome = Try("SUB work.> workers 7\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("work.>"u8, f.Subject.ToArray());
        Assert.Equal("workers"u8, f.Queue.ToArray());
        Assert.Equal(7UL, f.Sid);
    }

    [Fact] public void Sub_MissingSid() => AssertError("SUB foo\r\n", ParseError.MalformedArgs);
    [Fact] public void Sub_NoArgs() => AssertError("SUB\r\n", ParseError.MalformedArgs);
    [Fact] public void Sub_SidNotNumeric() => AssertError("SUB foo bar\r\n", ParseError.BadNumber);
    [Fact] public void Sub_TooManyArgs() => AssertError("SUB a b c 1\r\n", ParseError.MalformedArgs);
    [Fact] public void Sub_MultipleSpaces() => AssertOk("SUB   foo    3\r\n", FrameKind.Subscribe);

    [Fact]
    public void Unsub_SidOnly()
    {
        AssertOk("UNSUB 42\r\n", FrameKind.Unsubscribe);
        var outcome = Try("UNSCRIBE-NOPE 1\r\n", out _, out _, out _);
        Assert.Equal(ParseOutcome.ProtocolError, outcome); // sanity: prefix must match exactly
        outcome = Try("UNSUB 42\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal(42UL, f.Sid);
        Assert.Equal(0UL, f.MaxMsgs);
    }

    [Fact]
    public void Unsub_WithMaxMsgs()
    {
        AssertOk("UNSUB 9 100\r\n", FrameKind.Unsubscribe);
        var outcome = Try("UNSUB 9 100\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal(9UL, f.Sid);
        Assert.Equal(100UL, f.MaxMsgs);
    }

    [Fact] public void Unsub_BadMax() => AssertError("UNSUB 9 x\r\n", ParseError.BadNumber);
    [Fact] public void Unsub_NoArgs() => AssertError("UNSUB\r\n", ParseError.MalformedArgs);

    // ---- publish shapes ------------------------------------------------------------------------

    [Fact]
    public void Pub_Basic()
    {
        // "PUB foo 3\r\n" = 11 bytes, body "bar\r\n" = 5
        AssertOk("PUB foo 3\r\nbar\r\n", FrameKind.Publish, expectedConsumed: 16);
        var outcome = Try("PUB foo 3\r\nbar\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("foo"u8, f.Subject.ToArray());
        Assert.Equal(0, f.Reply.Length);
        Assert.Equal(0, f.Header.Length);
        Assert.Equal("bar"u8, f.Payload.ToArray());
        Assert.False(f.IsRouteForm);
    }

    [Fact]
    public void Pub_WithReply()
    {
        AssertOk("PUB foo bar.inbox 5\r\nhello\r\n", FrameKind.Publish);
        var outcome = Try("PUB foo bar.inbox 5\r\nhello\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("bar.inbox"u8, f.Reply.ToArray());
        Assert.Equal("hello"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Pub_ZeroLength()
    {
        AssertOk("PUB x 0\r\n\r\n", FrameKind.Publish, expectedConsumed: 11);
        var outcome = Try("PUB x 0\r\n\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal(0, f.Payload.Length);
    }

    [Fact]
    public void Pub_NewlinesInsidePayloadAreOpaque()
    {
        AssertOk("PUB x 6\r\na\nb\r\r\n\r\n", FrameKind.Publish); // 6 bytes of body then CRLF
        var outcome = Try("PUB x 6\r\na\nb\r\r\n\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("a\nb\r\r\n"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Hpub_HeaderSplit()
    {
        // HPUB <subj> <total=8> <hdr=3>; body "abc56789" => header "abc", payload "56789"
        AssertOk("HPUB foo 8 3\r\nabc56789\r\n", FrameKind.Publish);
        var outcome = Try("HPUB foo 8 3\r\nabc56789\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("abc"u8, f.Header.ToArray());
        Assert.Equal("56789"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Hpub_WithReply()
    {
        var outcome = Try("HPUB foo r.inbox 8 3\r\nabc56789\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("r.inbox"u8, f.Reply.ToArray());
        Assert.Equal("abc"u8, f.Header.ToArray());
        Assert.Equal("56789"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Msg_ThreeArgs_SubjectSidBytes()
    {
        var outcome = Try("MSG foo 42 5\r\nhello\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal(FrameKind.Publish, f.Kind);
        Assert.True(f.IsRouteForm);
        Assert.Equal(42UL, f.Sid);
        Assert.Equal("foo"u8, f.Subject.ToArray());
        Assert.Equal(0, f.Reply.Length);
        Assert.Equal("hello"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Msg_FourArgs_HasReply()
    {
        var outcome = Try("MSG foo 42 r.inbox 5\r\nhello\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("r.inbox"u8, f.Reply.ToArray());
        Assert.Equal("hello"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Msg_FiveArgs_HasHeader()
    {
        // total 9, header 4 => header "HDRh", body "ello!"
        var outcome = Try("MSG foo 42 r.inbox 9 4\r\nHDRhello!\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("HDRh"u8, f.Header.ToArray());
        Assert.Equal("ello!"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Hmsg_RequiresFiveArgs()
    {
        AssertError("HMSG foo 42 r.inbox 9\r\nHDRhello!\r\n", ParseError.MalformedArgs);
        var outcome = Try("HMSG foo 42 r.inbox 9 4\r\nHDRhello!\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.True(f.IsRouteForm);
    }

    [Fact]
    public void Pub_NumericSubjectNotConfused()
    {
        // subject "100" with bytes "5" — token count disambiguation, not numeric probing
        var outcome = Try("PUB 100 5\r\nhello\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("100"u8, f.Subject.ToArray());
        Assert.Equal("hello"u8, f.Payload.ToArray());
    }

    [Fact]
    public void Pub_NumericReply()
    {
        var outcome = Try("PUB subj 42 5\r\nhello\r\n", out FrameView f, out _, out _);
        Assert.Equal(ParseOutcome.Ok, outcome);
        Assert.Equal("42"u8, f.Reply.ToArray());
        Assert.Equal("hello"u8, f.Payload.ToArray());
    }

    // ---- errors ---------------------------------------------------------------------------------

    [Fact] public void UnknownVerb() => AssertError("BOGUS x\r\n", ParseError.UnknownVerb);
    [Fact] public void UnknownVerbClosePrefix() => AssertError("PUBX a 1\r\n", ParseError.UnknownVerb);
    [Fact] public void UnknownVerbMissingSpace() => AssertError("PINGO\r\n", ParseError.UnknownVerb);
    [Fact] public void EmptyLine() => AssertError("\r\n", ParseError.EmptyLine);
    [Fact] public void Pub_BadBytesToken() => AssertError("PUB foo xx\r\nbar\r\n", ParseError.BadNumber);
    [Fact] public void Pub_NegativeBytes() => AssertError("PUB foo -1\r\nbar\r\n", ParseError.BadNumber);
    [Fact] public void Pub_TooManyArgs() => AssertError("PUB a b c d\r\n", ParseError.MalformedArgs);
    [Fact] public void Pub_MissingArgs() => AssertError("PUB foo\r\n", ParseError.MalformedArgs);
    [Fact] public void Pub_BadFraming() => AssertError("PUB foo 3\r\nbarxy\r\n", ParseError.BadPayloadFraming);
    [Fact] public void Pub_BareLfAfterBodyIsFramingError() => AssertError("PUB foo 3\r\nbar\n", ParseError.BadPayloadFraming);
    [Fact] public void Hpub_HdrExceedsTotal() => AssertError("HPUB foo 4 8\r\nabcd\r\n", ParseError.MalformedArgs);
    [Fact] public void Hpub_BadHdrToken() => AssertError("HPUB foo 8 zz\r\n", ParseError.BadNumber);
    [Fact] public void Msg_TooManyArgs() => AssertError("MSG a b c d e f\r\n", ParseError.MalformedArgs);
    [Fact] public void HugeLengthRejectedBeforeBuffering()
        => AssertError("PUB foo 99999999999999999999999\r\n", ParseError.BadNumber); // >19 digits

    [Fact]
    public void PayloadTooBig_HonoursOption()
    {
        // default limit (1 MiB): a 5-byte body is fine…
        AssertOk("PUB foo 5\r\nhello\r\n", FrameKind.Publish);
        // …but a tight max_payload rejects it up front, before requiring the body buffered
        var opts = new ParseOptions { MaxControlLine = 4096, MaxPayload = 4 };
        var outcome = Try("PUB foo 5\r\nhello", out _, out _, out ParseError error, opts);
        Assert.Equal(ParseOutcome.ProtocolError, outcome);
        Assert.Equal(ParseError.PayloadTooBig, error);
    }

    [Fact]
    public void ControlLineTooLong_WithoutNewline()
    {
        byte[] stream = new byte[64];
        Array.Fill(stream, (byte)'x');
        var opts = new ParseOptions { MaxControlLine = 16, MaxPayload = 1024 };
        var outcome = Try(stream, out _, out _, out ParseError error, opts);
        Assert.Equal(ParseOutcome.ProtocolError, outcome);
        Assert.Equal(ParseError.ControlLineTooLong, error);
    }

    // ---- incomplete input ------------------------------------------------------------------------

    [Fact] public void EmptyBufferIsNeedMore() => AssertNeedMore("");
    [Fact] public void PartialVerb() => AssertNeedMore("SU");
    [Fact] public void PartialControlLine() => AssertNeedMore("SUB foo.> 7");
    [Fact] public void MissingBody() => AssertNeedMore("PUB foo 5\r\nhel");
    [Fact] public void MissingBodyTerminator() => AssertNeedMore("PUB foo 5\r\nhello\r");
    [Fact] public void PartialBodyTerminatorOnlyFirstByte() => AssertNeedMore("MSG a 1 5\r\nhello");
    [Fact] public void HeaderNotBufferedYet() => AssertNeedMore("HPUB foo 8 3\r\nabc5678");

    // ---- stream replay + fuzz ---------------------------------------------------------------------

    [Fact]
    public void ConcatenatedFrames_ReplayExactly()
    {
        var rng = new Random(0xB01C);
        var sb = new StringBuilder();
        var expected = new List<(string subject, string payload, string reply)>();

        for (int i = 0; i < 2000; i++)
        {
            switch (rng.Next(4))
            {
                case 0: sb.Append("PING\r\n"); break;
                case 1: sb.Append($"SUB topic.{i} q{rng.Next(3)} {i}\r\n"); break;
                case 2: sb.Append("UNSUB 17 3\r\n"); break;
                default:
                {
                    int len = rng.Next(0, 64);
                    var payload = new char[len];
                    for (int j = 0; j < len; j++)
                        payload[j] = (char)('!' + rng.Next(90)); // printable ASCII only
                    string body = new string(payload);
                    string reply = rng.Next(2) == 0 ? $"in.{i}" : "";
                    if (reply.Length > 0)
                        sb.Append($"PUB s.{i} {reply} {len}\r\n");
                    else
                        sb.Append($"PUB s.{i} {len}\r\n");
                    sb.Append(body).Append("\r\n");
                    expected.Add(($"s.{i}", body, reply));
                    break;
                }
            }
        }

        byte[] stream = Encoding.UTF8.GetBytes(sb.ToString());
        int off = 0, pubs = 0, frames = 0;
        while (off < stream.Length)
        {
            var outcome = FrameParser.TryParse(stream.AsSpan(off), ParseOptions.Default,
                out FrameView f, out int consumed, out ParseError error);
            Assert.Equal(ParseOutcome.Ok, outcome);
            Assert.True(consumed > 0);
            off += consumed;
            frames++;
            if (f.Kind == FrameKind.Publish)
            {
                var (subject, payload, reply) = expected[pubs++];
                Assert.Equal(subject, Encoding.UTF8.GetString(f.Subject));
                Assert.Equal(payload, Encoding.UTF8.GetString(f.Payload));
                Assert.Equal(reply, Encoding.UTF8.GetString(f.Reply));
            }
        }
        Assert.Equal(stream.Length, off);
        Assert.Equal(expected.Count, pubs);
        Assert.True(frames > 1);
        Assert.Equal(ParseOutcome.NeedMore, FrameParser.TryParse(stream.AsSpan(off), ParseOptions.Default,
            out _, out _, out _));
    }

    [Fact]
    public void MutatedValidFrames_NeverThrow_AlwaysValidOutcome()
    {
        string[] seeds =
        [
            "PING\r\n", "PONG\r\n", "+OK\r\n", "-ERR 'x'\r\n",
            "CONNECT {\"a\":1}\r\n", "INFO {\"b\":[1,2]}\r\n",
            "SUB a.b q 1\r\n", "UNSUB 2 100\r\n",
            "PUB a r 5\r\nhello\r\n", "HPUB a 8 3\r\nabc56789\r\n",
            "MSG a 1 r 5\r\nhello\r\n", "HMSG a 1 r 9 4\r\nHDRhello!\r\n",
        ];
        var rng = new Random(0xC0FFEE);
        for (int iter = 0; iter < 50_000; iter++)
        {
            byte[] buffer = Encoding.UTF8.GetBytes(seeds[rng.Next(seeds.Length)]);
            int mutations = 1 + rng.Next(3);
            for (int m = 0; m < mutations; m++)
                buffer[rng.Next(buffer.Length)] = (byte)rng.Next(256);

            var outcome = FrameParser.TryParse(buffer, ParseOptions.Default,
                out FrameView f, out int consumed, out ParseError error);
            Assert.True(outcome is ParseOutcome.Ok or ParseOutcome.NeedMore or ParseOutcome.ProtocolError);
            if (outcome == ParseOutcome.Ok)
            {
                Assert.InRange(consumed, 1, buffer.Length);
                Assert.True(f.Payload.Length <= ParseOptions.Default.MaxPayload);
            }
            if (outcome == ParseOutcome.ProtocolError)
                Assert.NotEqual(ParseError.None, error);
        }
    }
}
