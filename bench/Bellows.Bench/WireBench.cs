using System.Buffers;
using System.Text;
using Anvil.IO;
using BenchmarkDotNet.Attributes;
using Bellows.Protocol.Wire;

namespace Bellows.Bench;

/// <summary>
/// BWP hot-path codec budget (DESIGN.md §8): PUB encode + DELIVER decode must be pure
/// struct+span work — 0 B/op — so the socket, not the codec, sets the throughput ceiling.
/// </summary>
[MemoryDiagnoser]
[ShortRunJob]
public class WireBench
{
    private byte[] _payload = null!;
    private byte[] _single = null!;   // one encoded PUB frame
    private byte[] _stream = null!;   // 1000 PUB frames back to back
    private readonly FrameLimits _limits = FrameLimits.Default;

    [GlobalSetup]
    public void Setup()
    {
        _payload = Encoding.UTF8.GetBytes(new string('m', 128));
        var buf = new byte[512];
        var w = new BinWriter(buf);
        Frames.WritePub(ref w, SubjectRef.OfAlias(42), SubjectRef.None, _payload);
        _single = buf[..(int)w.Position];

        _stream = new byte[_single.Length * 1000];
        for (int i = 0; i < 1000; i++)
            _single.CopyTo(_stream, i * _single.Length);
    }

    [Benchmark]
    public int EncodePub()
    {
        byte[] rent = ArrayPool<byte>.Shared.Rent(256);
        try
        {
            var w = new BinWriter(rent);
            Frames.WritePub(ref w, SubjectRef.OfAlias(42), SubjectRef.None, _payload);
            return (int)w.Position;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rent);
        }
    }

    [Benchmark]
    public long DecodeStream()
    {
        int off = 0;
        long sum = 0;
        while (off < _stream.Length)
        {
            var outcome = FrameReader.TryParse(_stream.AsSpan(off), _limits,
                out RawFrame f, out int consumed, out _);
            if (outcome != FrameOutcome.Ok)
                throw new InvalidOperationException($"stream broke at {off}: {outcome}");
            sum += Frames.ReadPub(f.Body).Payload.Length;
            off += consumed;
        }
        return sum;
    }
}
