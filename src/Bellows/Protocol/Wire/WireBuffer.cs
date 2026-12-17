namespace Bellows.Protocol.Wire;

/// <summary>
/// Contiguous, growable stream buffer with frame peek/consume — the M1 scaffold that keeps the
/// framing API honest ("pass a contiguous window at a frame boundary"). The M2 connection layer
/// swaps this for <c>ByteRing</c> + compact-on-wrap (DESIGN.md §16 deviation); the frame decode
/// surface stays identical because it only ever sees <see cref="Readable"/>.
///
/// Not thread-safe by design: one owner task per direction (client pump / server conn).
/// </summary>
public sealed class WireBuffer
{
    private readonly int _maxBytes;
    private byte[] _buf;
    private int _start;
    private int _end;

    public WireBuffer(int initialBytes = 16 * 1024, int maxBytes = 4 * 1024 * 1024)
    {
        _buf = new byte[Math.Max(1024, initialBytes)];
        _maxBytes = maxBytes;
    }

    public ReadOnlySpan<byte> Readable => _buf.AsSpan(_start, _end - _start);
    public int ReadableLength => _end - _start;

    /// <summary>A writable window of at least <paramref name="atLeast"/> bytes at the tail
    /// (compacts, grows, or throws <see cref="BufferFullException"/> beyond the configured cap).
    /// Invalidates any outstanding frame views — process before reading again.</summary>
    public Span<byte> Writable(int atLeast)
    {
        if (_buf.Length - _end < atLeast)
        {
            Compact();
            if (_buf.Length - _end < atLeast)
            {
                int size = _buf.Length;
                while (size - _end < atLeast)
                {
                    checked { size *= 2; }
                    if (size > _maxBytes)
                        throw new BufferFullException($"WireBuffer cannot grow past {_maxBytes}");
                }
                Array.Resize(ref _buf, size);
            }
        }
        return _buf.AsSpan(_end);
    }

    /// <summary>Mark <paramref name="count"/> freshly written tail bytes as readable.</summary>
    public void CommitRead(int count) => _end += count;

    /// <summary>Discard the first <paramref name="count"/> readable bytes.</summary>
    public void Consume(int count)
    {
        _start += count;
        if (_start == _end)
            _start = _end = 0; // reset to front when empty — keeps the common loop O(1)
    }

    /// <summary>
    /// Try to take the next complete, validated frame. On Ok/Skipped the bytes are consumed
    /// automatically; the returned <paramref name="frame"/> body view is valid until the next
    /// <see cref="Writable"/> call — decode-to-copy immediately (client pump discipline).
    /// </summary>
    public bool TryNextFrame(in FrameLimits limits, out RawFrame frame,
        out FrameOutcome outcome, out FrameError error)
    {
        var outcome2 = FrameReader.TryParse(Readable, limits, out frame, out int consumed, out error);
        outcome = outcome2;
        if (outcome2 is FrameOutcome.Ok or FrameOutcome.Skipped)
            Consume(consumed);
        return outcome2 == FrameOutcome.Ok;
    }

    private void Compact()
    {
        if (_start == 0)
            return;
        System.Array.Copy(_buf, _start, _buf, 0, _end - _start);
        _end -= _start;
        _start = 0;
    }
}

public sealed class BufferFullException(string message) : System.Exception(message);
