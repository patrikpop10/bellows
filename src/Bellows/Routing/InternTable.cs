using Anvil.Collections;
using Anvil.IO;
using Anvil.Memory;

namespace Bellows.Routing;

/// <summary>
/// Global subject/token interning (DESIGN.md B8): bytes copied into an immortal arena, keyed by
/// Anvil's SwissTable under <see cref="Utf8Key"/>. Wire traffic is alias-based (BWP §5), so the
/// only writers/readers here are cold paths — REG/SUB/UNSUB and inline subjects — which is why a
/// single lock is correct and the hot path never touches this class.
///
/// Id space: subject ids and token ids share one namespace (plain strings). The wildcard tokens
/// are reserved sentinels below and never interned.
/// </summary>
public sealed unsafe class InternTable : IDisposable
{
    public const long TokenStar = -1;
    public const long TokenGt = -2;
    private const long FirstId = 1;

    private readonly Arena _arena = Arena.Chunked();
    private readonly FlatMap<Utf8Key, ulong, Utf8Key> _ids = new(1024);
    private readonly Lock _gate = new();
    private ulong _next = FirstId;

    /// <summary>Intern a subject/token; returns its stable id. Same bytes ⇒ same id.</summary>
    public ulong Intern(ReadOnlySpan<byte> subject)
    {
        lock (_gate)
        {
            var borrowed = new Utf8Key(subject); // borrow valid only for the lookup
            if (_ids.TryGetValue(borrowed, out ulong existing))
                return existing;
            Span<byte> copy = _arena.AllocUtf8(subject); // map-lifetime storage (the Utf8Key rule)
            ulong id = _next++;
            _ids.TryAdd(new Utf8Key(copy), id);
            return id;
        }
    }

    /// <summary>Split on '.' and map tokens; '*'/'&gt;' become sentinels, others interned.
    /// Empty tokens are kept as their own ids (matching is literal, like gnatsd).</summary>
    public long[] Tokenize(ReadOnlySpan<byte> subject)
    {
        int count = 1;
        foreach (byte b in subject)
            if (b == (byte)'.') count++;
        long[] tokens = new long[count];
        int idx = 0, start = 0;
        for (int i = 0; i <= subject.Length; i++)
        {
            if (i == subject.Length || subject[i] == (byte)'.')
            {
                ReadOnlySpan<byte> tok = subject.Slice(start, i - start);
                tokens[idx++] = tok switch
                {
                    { Length: 1 } when tok[0] == (byte)'*' => TokenStar,
                    { Length: 1 } when tok[0] == (byte)'>' => TokenGt,
                    _ => (long)Intern(tok),
                };
                start = i + 1;
            }
        }
        return tokens;
    }

    public static bool HasWildcard(long[] tokens)
    {
        foreach (long t in tokens)
            if (t is TokenStar or TokenGt) return true;
        return false;
    }

    public ulong Count => _ids.Count;

    public void Dispose()
    {
        _ids.Dispose();
        _arena.Dispose();
    }
}
