using Anvil.Collections;
using Anvil.Memory;

namespace Bellows.Streams.Runtime;

/// <summary>One queued ingest unit: a native buffer (subject|reply|payload) plus stream routing.
/// Unmanaged so it lives inline in <see cref="MpMcRing{T}"/>.</summary>
internal struct IngestItem
{
    public nint Data;
    public int StreamIndex;
    public int SubjectLen;
    public int ReplyToLen;
    public int PayloadLen;
    public int ClassIndex;
}

/// <summary>Preallocated native size-class buffer pool for the ingest pump thread: per-class
/// <see cref="NativeBlock"/> backing arrays carved into fixed slots, recycled through
/// <see cref="MpMcRing{T}"/> free lists (<c>nint</c> slot addresses). Everything is allocated
/// up-front so the broker pump callback only does TryDequeue/TryEnqueue — no GC allocation, no
/// OS page faults, no locks. Running out of free slots is a non-blocking drop signal.</summary>
internal sealed class IngestBufferPool : IDisposable
{
    public const int DefaultMaxBytes = 4 * 1024 * 1024;
    private const int MinClassBytes = 256;
    private static readonly int[] DefaultSlotsPerClass = [256, 128, 64, 32, 16, 8, 4, 2];

    private readonly int[] _classSizes;
    private readonly NativeBlock[] _blocks;
    private readonly MpMcRing<nint>[] _free;
    private bool _disposed;

    public int MaxBytes => _classSizes[^1];
    public int ClassCount => _classSizes.Length;

    public IngestBufferPool(int maxBytes = DefaultMaxBytes, int uniformSlotsPerClass = 0)
    {
        if (maxBytes < MinClassBytes)
            throw new ArgumentOutOfRangeException(nameof(maxBytes), $"maxBytes must be >= {MinClassBytes}");
        if (uniformSlotsPerClass < 0)
            throw new ArgumentOutOfRangeException(nameof(uniformSlotsPerClass));

        var sizes = new List<int>();
        for (int size = MinClassBytes; ; size *= 2)
        {
            sizes.Add(size);
            if (size >= maxBytes) break;
            if (size > int.MaxValue / 2)
                throw new ArgumentOutOfRangeException(nameof(maxBytes), "maxBytes too large");
        }
        _classSizes = sizes.ToArray();
        int classes = _classSizes.Length;
        _blocks = new NativeBlock[classes];
        _free = new MpMcRing<nint>[classes];

        int created = 0;
        try
        {
            for (int i = 0; i < classes; i++)
            {
                int classSize = _classSizes[i];
                int slots = uniformSlotsPerClass > 0
                    ? uniformSlotsPerClass
                    : DefaultSlotsPerClass[Math.Min(i, DefaultSlotsPerClass.Length - 1)];
                int ringCapacity = 2;
                while (ringCapacity < slots) ringCapacity <<= 1;

                NativeBlock block = NativeBlock.Alloc((nuint)((long)classSize * slots));
                _blocks[i] = block;
                MpMcRing<nint> free = new((nuint)ringCapacity);
                _free[i] = free;
                created = i + 1;

                for (int s = 0; s < slots; s++)
                {
                    nint slot = block.Pointer + (nint)((long)s * classSize);
                    if (!free.TryEnqueue(slot))
                        throw new InvalidOperationException("ingest pool free-list initialization failed");
                }
            }
        }
        catch
        {
            for (int i = 0; i < created; i++)
            {
                _free[i]?.Dispose();
                _blocks[i]?.Dispose();
            }
            throw;
        }
    }

    /// <summary>Try to rent a slot >= <paramref name="requiredBytes"/>. Non-blocking; false means
    /// the chosen class has no free slot (or the record is bigger than the largest class).</summary>
    public bool TryRent(int requiredBytes, out nint data, out int capacity, out int classIndex)
    {
        data = 0;
        capacity = 0;
        classIndex = -1;
        if (_disposed) return false;
        if (requiredBytes <= 0) requiredBytes = 1;
        if (requiredBytes > _classSizes[^1]) return false;
        int idx = 0;
        while (_classSizes[idx] < requiredBytes) idx++;
        classIndex = idx;
        if (_free[idx].TryDequeue(out data))
        {
            capacity = _classSizes[idx];
            return true;
        }
        data = 0;
        return false;
    }

    /// <summary>Return a slot to its class free list. Must be called exactly once per rent.</summary>
    public void Return(nint data, int classIndex)
    {
        if (data == 0 || _disposed) return;
        if ((uint)classIndex >= (uint)_free.Length)
            throw new ArgumentOutOfRangeException(nameof(classIndex));
        if (!_free[classIndex].TryEnqueue(data))
            throw new InvalidOperationException("ingest pool free list overflow (double return?)");
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        for (int i = _free.Length - 1; i >= 0; i--)
        {
            _free[i]?.Dispose();
            _blocks[i]?.Dispose();
        }
    }
}
