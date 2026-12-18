using System.Buffers;
using Anvil.IO;
using Bellows.Messaging;
using BenchmarkDotNet.Attributes;
using MemoryPack;

namespace Bellows.Bench;

/// <summary>Shapes the messaging layer pays for at P3 — the wire layer's numbers (13 ns encode
/// / 8 ns decode / 0 B) are the ceiling this must approach on the flat end and acceptably
/// exceed on the rich end (docs/MESSAGING.md §5).</summary>
[Message("bench.flat")]
[MemoryPackable]
public partial struct FlatMsg
{
    public long Id;
    public int A;
    public int B;
    public double C;
}

[Message("bench.order")]
[MemoryPackable]
public partial record OrderMsg
{
    public ulong Id { get; init; }
    public required string Region { get; init; }
    public double Amount { get; init; }
    public List<string> Tags { get; init; } = [];
}

/// <summary>
/// Messaging hot-path budget: MessageCodec.Write (publish side, per message) and
/// MessageCodec.Read (delivery side, per message) vs the raw payload memcpy the client already
/// does. MemoryDiagnoser asserts the allocation contract in §5 — flat shapes stay 0 B/op in
/// steady state (ArrayPool-warm), rich shapes pay only MemoryPack's intrinsic string/list work.
/// </summary>
[MemoryDiagnoser]
[ShortRunJob]
public class MessagingBench
{
    private readonly FlatMsg _flat = new() { Id = 42, A = 1, B = 2, C = 3.5 };
    private OrderMsg _order = null!;
    private byte[] _flatFramed = null!;
    private byte[] _orderFramed = null!;
    private byte[] _cursor = null!;
    private byte[] _scratch = null!;

    [GlobalSetup]
    public void Setup()
    {
        _order = new OrderMsg { Id = 7, Region = "eu-central-1", Amount = 19.99, Tags = ["a", "bb", "ccc"] };

        _flatFramed = Framed(in _flat);
        _orderFramed = Framed(in _order);
        _cursor = new byte[4096];
        _scratch = new byte[_orderFramed.Length];

        // Warm the pool path so steady-state numbers do not carry first-rent noise.
        for (int i = 0; i < 200; i++)
        {
            var w = new BinWriter(_cursor);
            FlatMsg.Write(in _flat, ref w);
            OrderMsg.Write(in _order, ref w);
            var r1 = new BinReader(_flatFramed);
            FlatMsg.Read(ref r1);
            var r2 = new BinReader(_orderFramed);
            OrderMsg.Read(ref r2);
        }
    }

    private static byte[] Framed<T>(in T message) where T : IMessageCodec<T>
    {
        var buf = new byte[1024];
        var w = new BinWriter(buf);
        T.Write(in message, ref w);
        return buf[..(int)w.Position];
    }

    [Benchmark(Baseline = true)]
    public int RawMemcpy()
    {
        // What the raw client lane costs per message payload: one span copy, no codec.
        _orderFramed.AsSpan().CopyTo(_scratch);
        return _scratch.Length;
    }

    [Benchmark]
    public int FlatWrite()
    {
        var w = new BinWriter(_cursor);
        FlatMsg.Write(in _flat, ref w);
        return (int)w.Position;
    }

    [Benchmark]
    public FlatMsg FlatRead()
    {
        var r = new BinReader(_flatFramed);
        return FlatMsg.Read(ref r);
    }

    [Benchmark]
    public int OrderWrite()
    {
        var w = new BinWriter(_cursor);
        OrderMsg.Write(in _order, ref w);
        return (int)w.Position;
    }

    [Benchmark]
    public OrderMsg OrderRead()
    {
        var r = new BinReader(_orderFramed);
        return OrderMsg.Read(ref r);
    }

    [Benchmark]
    public int OrderRoundtrip()
    {
        var w = new BinWriter(_cursor);
        OrderMsg.Write(in _order, ref w);
        var r = new BinReader(_cursor.AsSpan(0, (int)w.Position));
        return OrderMsg.Read(ref r).Tags.Count;
    }
}
