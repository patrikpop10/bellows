using Anvil.IO;
using Bellows.Messaging;
using MemoryPack;
using Xunit;

namespace Bellows.Messaging.Tests;

/// <summary>[MemoryPackable] + [Message] with every shape a v1 message should carry:
/// scalars, string, collections, nested message member.</summary>
[Message("tests.invoice")]
[MemoryPackable]
internal partial record Invoice
{
    public required ulong Id { get; init; }
    public required string Customer { get; init; }
    public double Amount { get; init; }
    public List<string> Lines { get; init; } = [];
    public LineItem? Head { get; init; }
    [MemoryPackable]
    internal partial record LineItem
    {
        public required string Sku { get; init; }
        public int Qty { get; init; }
    }
}

/// <summary>Flat struct message — the zero-allocation gate's subject (§5).</summary>
[Message("tests.coord")]
[MemoryPackable]
internal partial struct Coords
{
    public int X;
    public int Y;
    public double Z;

    public static Coords Sample => new() { X = 1, Y = 2, Z = 3.5 };
}

public class CodecTests
{
    private static byte[] RoundtripBytes<T>(in T message) where T : IMessageCodec<T>
    {
        byte[] buf = new byte[Math.Max(256, T.SizeHint(in message))];
        var w = new BinWriter(buf);
        T.Write(in message, ref w);
        return [.. buf.AsSpan(0, (int)w.Position)];
    }

    [Fact]
    public void Generated_Constants_Mirror_The_Attribute()
    {
        Assert.Equal("tests.invoice", Invoice.TopicPattern);
        Assert.Equal((ushort)1, Invoice.SchemaVersion);
        Assert.Equal("tests.coord", Coords.TopicPattern);
    }

    [Fact]
    public void Record_With_Collections_Roundtrips()
    {
        var inv = new Invoice
        {
            Id = 42,
            Customer = "acme \u00fcnicode",
            Amount = 12.75,
            Lines = ["a", "b", "c"],
            Head = new Invoice.LineItem { Sku = "sku-1", Qty = 7 },
        };
        byte[] framed = RoundtripBytes(inv);
        var r = new BinReader(framed);
        Invoice back = Invoice.Read(ref r);
        // Member-wise on purpose: record equality would hit List<T> reference equality,
        // which is the test bug this line used to hide.
        Assert.Equal(inv.Id, back.Id);
        Assert.Equal(inv.Customer, back.Customer);
        Assert.Equal(inv.Amount, back.Amount);
        Assert.Equal(inv.Head, back.Head);
        Assert.Equal(inv.Lines, back.Lines);
    }

    [Fact]
    public void Struct_Roundtrips()
    {
        Coords c = Coords.Sample;
        byte[] framed = RoundtripBytes(c);
        var r = new BinReader(framed);
        Assert.Equal(c, Coords.Read(ref r));
    }

    [Fact]
    public void SizeHint_Covers_Framing_For_Atypical_Messages()
    {
        // Hint = blob + 10 (two varints). A message whose exact framing fits must not throw.
        var inv = new Invoice { Id = 1, Customer = "x", Amount = 0, Lines = ["y"] };
        byte[] buf = new byte[Invoice.SizeHint(in inv)];
        var w = new BinWriter(buf);
        Invoice.Write(in inv, ref w); // no InsufficientCapacityException = hint honored here
        Assert.True(w.Position > 0);
    }

    [Fact]
    public void Schema_Skew_Throws_SchemaMismatch_Not_Garbage()
    {
        var inv = new Invoice { Id = 7, Customer = "z" };
        byte[] buf = new byte[512];
        var w = new BinWriter(buf);
        MessageCodec.Write(ref w, schemaVersion: 99, in inv); // producer on version 99
        int written = (int)w.Position; // hoisted: ref structs cannot be captured by the probe
        var ex = Assert.Throws<SchemaMismatchException>(() =>
        {
            var r = new BinReader(buf.AsSpan(0, written));
            return Invoice.Read(ref r);
        });
        Assert.Contains("99", ex.Message);
        Assert.Contains("1", ex.Message); // consumer's stamp, from the generated constant
    }

    [Fact]
    public void Flat_Struct_Roundtrip_Is_Allocation_Free()
    {
        byte[] buf = new byte[256];
        Coords c = Coords.Sample;
        // Warm the pool path (rents land in the cache, the buffer writer grows nothing).
        for (int i = 0; i < 25; i++)
        {
            var w = new BinWriter(buf);
            Coords.Write(in c, ref w);
            var r = new BinReader(buf.AsSpan(0, (int)w.Position));
            _ = Coords.Read(ref r);
        }
        long before = GC.GetAllocatedBytesForCurrentThread();
        Coords last = default;
        for (int i = 0; i < 100; i++)
        {
            // No asserts inside the measured region — xunit's own comparison machinery allocates.
            var w = new BinWriter(buf);
            Coords.Write(in c, ref w);
            var r = new BinReader(buf.AsSpan(0, (int)w.Position));
            last = Coords.Read(ref r);
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.True(allocated <= 0, $"flat struct roundtrip allocated {allocated} B over 100 iterations (budget: 0)");
        Assert.Equal(c.X, last.X);
        Assert.Equal(c.Y, last.Y);
        Assert.Equal(c.Z, last.Z);
    }
}

public class RegistryTests
{
    [Fact]
    public void ModuleInitializer_Boots_Every_Generated_Message()
    {
        // Belt: generator-emitted [ModuleInitializer] registers at type-init, not first message.
        Assert.True(MessageRegistry.TryGet(typeof(OrderPlaced), out var meta));
        Assert.Equal("tests.region.*", meta!.TopicPattern);
        Assert.Equal((ushort)1, meta.SchemaVersion);
        Assert.True(MessageRegistry.TryGet(typeof(Invoice), out _));
        Assert.True(MessageRegistry.TryGet(typeof(Coords), out _));
        MessageMetadata[] snap = MessageRegistry.Snapshot();
        Assert.Contains(snap, m => m.MessageType == typeof(OrderPlaced));
        // Sorted snapshot for stable diagnostics output.
        for (int i = 1; i < snap.Length; i++)
            Assert.True(string.CompareOrdinal(snap[i - 1].TopicPattern, snap[i].TopicPattern) <= 0);
    }
}
