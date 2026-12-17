using System.Buffers;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Threading;
using Anvil.Collections;
using Anvil.Memory;

namespace Bellows.Runtime;

/// <summary>
/// Refcounted native message buffer (DESIGN.md B6): a payload block that fans out across
/// connection writer tasks without copies. Layout is a 16-byte header followed by the frame
/// bytes: <c>[capacity:u32 │ refs:u32 │ len:u32 │ class:u32 │ bytes…]</c>. Blocks are carved
/// from chunks allocated through Anvil <see cref="NativeBlock"/> (page-backed, counted by
/// <see cref="NativeBlock.LiveBlocks"/> — the leak canary sees everything) and recycled through
/// per-size-class lock-free stacks.
///
/// Handle discipline (DESIGN §17): the public surface passes handles as <see cref="long"/> so
/// async methods never touch native integer types (stable C# forbids it); every pointer
/// computation lives in these SYNC unsafe helpers.
///
/// Ownership contract (memory-model §1/§3): producer sets <c>refs = 1</c> BEFORE the ring publish
/// (the ring's release-write publishes the payload); each consumer that dequeued owns exactly one
/// reference and releases after staging; the pool disposes only after all connections joined.
/// </summary>
public sealed unsafe class MsgBufPool : IDisposable
{
    internal const int HeaderBytes = 16;
    private const uint Magic = 0x5A77A6C3; // pool debug canary stored in the unused len slot pre-publish
    internal const int MinClassBits = 7;   // 128 B class incl. header
    internal const int MaxClassBits = 23;  // 8 MiB — rents above this fail (maxPayload guards)
    private const int Classes = MaxClassBits - MinClassBits + 1; // 17
    private const int Stripes = 8; // per-class stripe count (DESIGN §5: split contended hot lines)
    private const int FreeStackCapacity = 2048;

    private readonly LockFreeStack<nuint>[] _free = new LockFreeStack<nuint>[Classes * Stripes];
    [ThreadStatic] private static int t_stripe;
    private static int _stripeSeq;

    private static int Stripe()
    {
        if (t_stripe == 0)
            t_stripe = (System.Threading.Interlocked.Increment(ref _stripeSeq) % (Stripes - 1)) + 1;
        return t_stripe;
    }
    private readonly List<NativeBlock> _chunks = [];
    private readonly object _chunkLock = new();
    private long _acquisitions;
    private long _outstanding;
    private long _chunkBytes;
    private long _overflowLeaked;
    private bool _disposed;

    public MsgBufPool()
    {
        for (int i = 0; i < Classes * Stripes; i++)
            _free[i] = new LockFreeStack<nuint>(FreeStackCapacity);
    }

    public long Outstanding => Volatile.Read(ref _outstanding);
    public long Acquisitions => Volatile.Read(ref _acquisitions);
    public long ChunkBytes => Volatile.Read(ref _chunkBytes);
    public long OverflowLeaked => Volatile.Read(ref _overflowLeaked);
    public int FreeDepthTotal
    {
        get
        {
            int sum = 0;
            foreach (var stack in _free) sum += (int)stack.Count;
            return sum;
        }
    }

    /// <summary>Reserve a buffer with at least <paramref name="capacity"/> writable bytes.
    /// Returns the payload handle (header precedes it); refs start at 0 — producer must AddRef
    /// before handoff.</summary>
    public long Acquire(int capacity)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        int bits = ClassBits(capacity);
        int classIdx = bits - MinClassBits;
        nuint size = (nuint)1 << bits;

        int slot = classIdx * Stripes + Stripe();
        if (!_free[slot].TryPop(out nuint block))
        {
            // steal from sibling stripes before mapping fresh memory (threads migrate roles;
            // without stealing, hot classes grow chunks unboundedly while others idle free)
            bool stolen = false;
            for (int s2 = 1; s2 < Stripes && !stolen; s2++)
            {
                int victim = classIdx * Stripes + (t_stripe + s2) % Stripes;
                stolen = _free[victim].TryPop(out block);
                if (stolen) slot = victim;
            }
            if (!stolen)
            {
                for (int s2 = 0; s2 < Stripes; s2++)
                {
                    int victim = classIdx * Stripes + s2;
                    stolen = _free[victim].TryPop(out block);
                    if (stolen) { slot = victim; break; }
                }
            }
            if (!stolen)
                block = CarveChunk(classIdx * Stripes + Stripe(), classIdx, size);
        }

        Interlocked.Increment(ref _acquisitions);
        Interlocked.Increment(ref _outstanding);

        // header lives in the 16 bytes BEFORE the payload handle — every consumer (Release,
        // GetLength, AddRef, Capacity) addresses it relative to the handle. Writing it at
        // block+HeaderBytes put it inside the payload and made Release corrupt the PREVIOUS
        // block's live header: one word, heap corruption, SIGSEGV in malloc (DESIGN §20).
        uint* hdr = (uint*)block;
#if BELL_POOLCHECK
        if (hdr[0] != 0 && hdr[0] != Magic)
            throw new InvalidOperationException($"pool: corrupt block hdr at {block:x} ([{hdr[0]:x} {hdr[1]:x} {hdr[2]:x} {hdr[3]:x}])");
#endif
        hdr[0] = (uint)(size - HeaderBytes); // capacity
        hdr[1] = 0;                          // refs
        hdr[2] = 0;                          // len
        hdr[3] = (uint)classIdx;
#if BELL_POOLCHECK
        *(uint*)((nuint)block + size - 4) = Magic; // tail canary — payload end+... (capacity region last word is writable scratch)
#endif
        return (long)(block + HeaderBytes);
    }

    /// <summary>Release one reference; the last holder recycles the block. Returns true when freed.</summary>
    public bool Release(long handle)
    {
        if (handle == 0)
            return false;
        uint* hdr = (uint*)((nuint)handle - HeaderBytes);
#if BELL_POOLCHECK
        if (hdr[1] == 0)
            throw new InvalidOperationException($"pool: DOUBLE-RELEASE handle={handle:x} hdr=[{hdr[0]:x} {hdr[1]:x} {hdr[2]:x} {hdr[3]:x}]");
#endif
        if (Interlocked.Decrement(ref hdr[1]) != 0)
            return false;

        int classIdx = (int)hdr[3];
        Interlocked.Decrement(ref _outstanding);
        int slot = classIdx * Stripes + Stripe();
        if (!_free[slot].TryPush((nuint)handle - HeaderBytes))
        {
            // free-stack overflow (8192/class vs ring capacities — effectively unreachable):
            // leak the block rather than free memory another thread may still observe. Fail-loud count.
            Interlocked.Increment(ref _overflowLeaked);
        }
        return true;
    }

    public void Dispose()
    {
        _disposed = true;
        lock (_chunkLock)
        {
            foreach (var chunk in _chunks)
                chunk.Dispose();
            _chunks.Clear();
        }
        foreach (var stack in _free)
            stack.Dispose();
    }

    private static int ClassBits(int capacity)
    {
        int needed = capacity + HeaderBytes;
        int bits = BitOperations.Log2((uint)needed - 1) + 1;
        if (bits < MinClassBits) bits = MinClassBits;
        if (bits > MaxClassBits)
            throw new ArgumentOutOfRangeException(nameof(capacity), $"MsgBufPool max class is {1 << MaxClassBits} bytes");
        return bits;
    }

    private nuint CarveChunk(int slot, int classIdx, nuint blockSize)
    {
        // ~256 KiB per chunk (at least 1 block); chunks return to the OS only at pool dispose
        int blocks = (int)Math.Max(1, (256 * 1024) / (uint)blockSize);
        nuint chunkBytes = (nuint)blocks * blockSize;

        NativeBlock chunk;
        lock (_chunkLock)
        {
            chunk = NativeBlock.Alloc(chunkBytes);
            _chunks.Add(chunk);
            Interlocked.Add(ref _chunkBytes, (long)chunkBytes);
        }

        nint basePtr = chunk.Pointer;
        for (int i = 1; i < blocks; i++)
            _free[slot].TryPush((nuint)(basePtr + (nint)((ulong)i * (ulong)blockSize)));
        return (nuint)basePtr;
    }
}

/// <summary>Static header ops over a pool handle. All members SYNC (stable-C# rule, DESIGN §17).</summary>
public static unsafe class MsgBuf
{
    public static void SetLength(long handle, int len) => ((uint*)handle - 2)[0] = (uint)len;   // hdr[2]
    public static int GetLength(long handle) => (int)*((uint*)handle - 2);
    public static void AddRef(long handle, int n = 1) => Interlocked.Add(ref ((uint*)handle - 3)[0], (uint)n); // hdr[1]

    /// <summary>Span of the usable payload region (capacity bytes after the header).</summary>
    public static Span<byte> AsSpan(long handle) =>
        MemoryMarshal.CreateSpan(ref *(byte*)handle, Capacity(handle));

    public static Span<byte> AsSpan(long handle, int capacity) =>
        MemoryMarshal.CreateSpan(ref *(byte*)handle, capacity);

    /// <summary>Span of exactly the encoded length.</summary>
    public static Span<byte> AsWrittenSpan(long handle) =>
        MemoryMarshal.CreateSpan(ref *(byte*)handle, GetLength(handle));

    public static int Capacity(long handle) => (int)*((uint*)handle - 4); // hdr[0]

    /// <summary>Copy the written frame into a pooled array (safe across awaits; caller returns it).
    /// M2 staging measure — the M4 engine sends native directly (DESIGN §17).</summary>
    public static byte[] ToPooledArray(long handle)
    {
        int len = GetLength(handle);
        byte[] dst = ArrayPool<byte>.Shared.Rent(len);
        AsWrittenSpan(handle).CopyTo(dst);
        return dst;
    }
}
