using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using Anvil.IO;
using MemoryPack;

namespace Bellows.Messaging;

/// <summary>
/// Framing shared by every generated <see cref="IMessageCodec{T}"/> (docs/MESSAGING.md §4.1):
/// <c>varint schemaVersion | varint byteLen | MemoryPack blob</c>. The blob is written through a
/// pooled struct buffer (ArrayPool, never heap-grows for message-sized payloads) and lands in the
/// cursor as one span copy; reads hand MemoryPack the cursor span directly (zero copy).
/// Version mismatch throws — observable skew, never a silent misread (§6).
/// </summary>
public static class MessageCodec
{
    /// <summary>Two varint preambles worst case (10 B) on top of the blob.</summary>
    public const int FramingOverhead = 10;

    /// <summary>Initial-capacity hint: MemoryPack's exact size when the type is flat, plus the
    /// framing. Callers must treat it as a start, not a bound — the cursor may legitimately be
    /// deeper for variable members; under-size surfaces as InsufficientCapacityException (the
    /// P2 publish lane retries with a doubled rent, §5).</summary>
    public static int SizeHint<T>(in T message)
    {
        PooledBufferWriter buffer = new(initialSize: 64);
        try
        {
            // 'in' writer: MemoryPackWriter is a ref struct holding a ref field into our storage —
            // the struct writer advances in place, no boxing, no copy.
            MemoryPackSerializer.Serialize(in buffer, in message);
            return buffer.Written + FramingOverhead;
        }
        finally { buffer.Dispose(); }
    }

    /// <summary>Encode into the cursor. Requires at least <see cref="SizeHint{T}"/> remaining
    /// capacity for the happy path; throws <c>InsufficientCapacity</c> when the cursor is short.</summary>
    public static void Write<T>(ref BinWriter writer, ushort schemaVersion, in T message)
    {
        PooledBufferWriter buffer = new(initialSize: 64);
        try
        {
            MemoryPackSerializer.Serialize(in buffer, in message);
            writer.WriteVarUInt32(schemaVersion);
            writer.WriteVarUInt32((uint)buffer.Written);
            writer.WriteSpan(buffer.WrittenSpan);
        }
        finally { buffer.Dispose(); }
    }

    /// <summary>Decode from the cursor; the blob view is valid only during the call (§5 wire-span
    /// rule) and MemoryPack fully materializes <typeparamref name="T"/> from it. The DAM annotation
    /// satisfies MemoryPack's trim contract; every generated call site closes the generic over its
    /// concrete <c>[MemoryPackable]</c> type (BELLM002), so nothing reflects.</summary>
    public static T Read<[System.Diagnostics.CodeAnalysis.DynamicallyAccessedMembers(
        System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes.All)] T>(
        ref BinReader reader, ushort expectedSchemaVersion)
    {
        uint version = reader.ReadVarUInt32();
        if (version != expectedSchemaVersion)
            throw new SchemaMismatchException((ushort)version, expectedSchemaVersion);
        uint len = reader.ReadVarUInt32();
        ReadOnlySpan<byte> blob = reader.ReadSpan(len);
        return MemoryPackSerializer.Deserialize<T>(blob)!; // T? by signature; our contract: messages are non-null (§4 framing)
    }
}

/// <summary>Wire schema skew: the producer stamped a different <c>MessageAttribute.Version</c>
/// than this consumer was generated against (§6: fail loud, never misparse).</summary>
public sealed class SchemaMismatchException(ushort actualVersion, ushort expectedVersion)
    : InvalidOperationException($"message schema version {actualVersion} on the wire, consumer expects {expectedVersion}");

/// <summary>
/// ArrayPool-backed <see cref="IBufferWriter{Byte}"/> — struct so MemoryPack's generic
/// serialize path is box-free (§5 budget: flat payloads = zero heap in steady state). Growth,
/// when it happens, rents a new pool array and copies; the old one returns immediately.
/// </summary>
public struct PooledBufferWriter : IBufferWriter<byte>, IDisposable
{
    private byte[] _buf;
    private int _pos;

    public PooledBufferWriter(int initialSize = 256)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(initialSize, 1);
        _buf = ArrayPool<byte>.Shared.Rent(initialSize);
        _pos = 0;
    }

    public readonly int Written => _pos;
    public readonly ReadOnlySpan<byte> WrittenSpan => _buf.AsSpan(0, _pos);

    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 0);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(_pos + count, _buf.Length);
        _pos += count;
    }

    // IBufferWriter contract: honor sizeHint — MemoryPack may write straight into the returned
    // view. Memory<T> over the pool array is allocation-free.
    public Memory<byte> GetMemory(int sizeHint = 0) => Grow(sizeHint).AsMemory(_pos);

    public Span<byte> GetSpan(int sizeHint = 0) => Grow(sizeHint).AsSpan(_pos);

    private byte[] Grow(int sizeHint)
    {
        int need = Math.Max(sizeHint, 1);
        if (_buf.Length - _pos >= need)
            return _buf;
        int grown = Math.Max(_buf.Length * 2, _pos + need);
        byte[] next = ArrayPool<byte>.Shared.Rent(grown);
        _buf.AsSpan(0, _pos).CopyTo(next);
        ArrayPool<byte>.Shared.Return(_buf, clearArray: false); // codec bytes are not secrets; pool discipline of the wire layer
        _buf = next;
        return _buf;
    }

    public void Dispose()
    {
        if (_buf is not null)
            ArrayPool<byte>.Shared.Return(_buf, clearArray: false);
        this = default; // double-dispose guard: a default writer owns nothing
    }
}

/// <summary>Compile-time metadata snapshot of every generated <c>[Message]</c> type in this
/// assembly, keyed by runtime type (registry bootstrap is the generator's
/// <c>[ModuleInitializer]</c> — no scanning, no first-message cost, §4.2). Diagnostics/ops and
/// the P2 dispatch fallback read it; the hot path never does (static generics already bound).</summary>
public static class MessageRegistry
{
    private static readonly Dictionary<Type, MessageMetadata> Map = new();
    private static readonly object Gate = new();

    public static void Register<T>() where T : IMessageShape<T>
    {
        lock (Gate)
            Map[typeof(T)] = new MessageMetadata(typeof(T), T.TopicPattern, T.SchemaVersion);
    }

    public static bool TryGet(Type messageType, [NotNullWhen(true)] out MessageMetadata? metadata)
    {
        lock (Gate)
            return Map.TryGetValue(messageType, out metadata);
    }

    public static MessageMetadata[] Snapshot()
    {
        lock (Gate)
        {
            MessageMetadata[] copy = [.. Map.Values];
            Array.Sort(copy, (a, b) => string.CompareOrdinal(a.TopicPattern, b.TopicPattern));
            return copy;
        }
    }
}

/// <summary>Registered view of one message shape.</summary>
public sealed record MessageMetadata(Type MessageType, string TopicPattern, ushort SchemaVersion);
