using System.Text;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Bellows.Protocol;

namespace Bellows.Bench;

public static class Program
{
    public static void Main(string[] args) =>
        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
}

/// <summary>
/// Hot-path parse throughput on a realistic concatenated stream (DESIGN.md §8: the parser must
/// sustain multiple M msg/s aggregate; here we measure bytes/s and ops/s with zero allocations
/// asserted by MemoryDiagnoser).
/// </summary>
[MemoryDiagnoser]
[ShortRunJob]
public class ParserBench
{
    private byte[] _stream = null!;
    private ParseOptions _options;

    [Params(16, 128)]
    public int PayloadSize { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var sb = new StringBuilder();
        var body = new string('x', PayloadSize);
        for (int i = 0; i < 5000; i++)
        {
            if ((i & 0x3F) == 0) sb.Append("PING\r\n");
            if ((i & 0xFF) == 0) sb.Append($"SUB bench.subject.{i} workers {i}\r\n");
            sb.Append($"PUB bench.subject.{i % 256} in.{i} {PayloadSize}\r\n{body}\r\n");
        }
        _stream = Encoding.UTF8.GetBytes(sb.ToString());
        _options = ParseOptions.Default;
    }

    [Benchmark]
    public long ParseAll()
    {
        int off = 0;
        long frames = 0, touched = 0;
        while (off < _stream.Length)
        {
            var outcome = FrameParser.TryParse(_stream.AsSpan(off), _options,
                out FrameView frame, out int consumed, out ParseError error);
            if (outcome != ParseOutcome.Ok)
                throw new InvalidOperationException($"stream broke at {off}: {outcome}/{error}");
            touched += frame.Subject.Length + frame.Reply.Length + frame.Payload.Length; // keep views live
            off += consumed;
            frames++;
        }
        return frames + touched;
    }
}
