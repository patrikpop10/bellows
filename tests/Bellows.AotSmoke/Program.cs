using System.Text;
using Bellows.Protocol;

// Representative hot paths, executed under NativeAOT (DESIGN.md §9/AOT): every check must hold
// with the SIMD dispatch ladder the AOT binary actually compiled in — no JIT assumptions.
int checks = 0, failures = 0;

void Check(bool ok, string name)
{
    checks++;
    if (!ok) { failures++; Console.Error.WriteLine($"FAIL: {name}"); }
}

// 1. control frames
Expect("PING\r\n", FrameKind.Ping);
Expect("PONG\n", FrameKind.Pong);
Expect("-ERR 'no res'\r\n", FrameKind.Err);

// 2. publish shapes incl. header split
Expect("PUB a.b.c 5\r\nhello\r\n", FrameKind.Publish);
Expect("HPUB a.b 8 3\r\nabc56789\r\n", FrameKind.Publish);
Expect("HMSG a.b 4 r 9 4\r\nHDRhello!\r\n", FrameKind.Publish);

// 3. stream replay — 20k frames through the exact loop the connection reader will run
var sb = new StringBuilder();
for (int i = 0; i < 20_000; i++)
    sb.Append($"PUB topic.{i % 64} in.{i} 24\r\n0123456789abcdef01234567\r\n");
byte[] stream = Encoding.UTF8.GetBytes(sb.ToString());
int off = 0, frames = 0, payloads = 0;
while (off < stream.Length)
{
    var outcome = FrameParser.TryParse(stream.AsSpan(off), ParseOptions.Default,
        out FrameView f, out int consumed, out _);
    if (outcome != ParseOutcome.Ok) break;
    if (f.Kind == FrameKind.Publish && f.Payload.SequenceEqual("0123456789abcdef01234567"u8)) payloads++;
    off += consumed;
    frames++;
}
Check(frames == 20_000 && off == stream.Length, $"stream replay ({frames} frames)");
Check(payloads == 20_000, "payload views intact");

// 4. NeedMore at partial boundaries
ExpectNeedMore("PUB a 30\r\ntoo short");
// 5. error classification survives AOT
ExpectError("QUIT\r\n", ParseError.UnknownVerb);
ExpectError("PUB a -1\r\n", ParseError.BadNumber);

Console.WriteLine($"AotSmoke: {checks - failures}/{checks} checks passed");
return failures == 0 ? 0 : 1;

void Expect(string text, FrameKind kind)
{
    byte[] b = Encoding.UTF8.GetBytes(text);
    var o = FrameParser.TryParse(b, ParseOptions.Default, out FrameView f, out int consumed, out ParseError e);
    Check(o == ParseOutcome.Ok && f.Kind == kind && consumed == b.Length, $"parse '{text[..Math.Min(text.Length, 24)]}'");
}

void ExpectNeedMore(string text)
{
    var o = FrameParser.TryParse(Encoding.UTF8.GetBytes(text), ParseOptions.Default, out _, out _, out _);
    Check(o == ParseOutcome.NeedMore, $"needmore '{text[..Math.Min(text.Length, 24)]}'");
}

void ExpectError(string text, ParseError expected)
{
    var o = FrameParser.TryParse(Encoding.UTF8.GetBytes(text), ParseOptions.Default, out _, out _, out ParseError e);
    Check(o == ParseOutcome.ProtocolError && e == expected, $"error '{text}' -> {expected}");
}
