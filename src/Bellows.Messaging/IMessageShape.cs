using Anvil.IO;

namespace Bellows.Messaging;

/// <summary>
/// Compile-time message metadata, implemented by the source generator for every
/// <see cref="MessageAttribute"/> type (never by hand — hand-written impls are legal but the
/// generator wins the topic-drift fight). Static-abstract shape: dispatch binds
/// <c>T</c> generically, so struct messages are never boxed and the per-type lookup table is
/// built at type-init, not first message (docs/MESSAGING.md §4).
/// </summary>
public interface IMessageShape<T>
{
    /// <summary>Subscribe pattern from the attribute (concrete or wildcarded).</summary>
    static abstract string TopicPattern { get; }

    /// <summary>Wire schema stamp from <see cref="MessageAttribute.Version"/> — carried in the
    /// codec preamble so producer/consumer skew is observable (§6), never a silent misread.</summary>
    static abstract ushort SchemaVersion { get; }
}

/// <summary>
/// Codec seam over the Anvil cursor stack (<c>BinWriter</c>/<c>BinReader</c>), implemented by
/// the generator at P1 for flat shapes and delegating to the default MemoryPack source-gen
/// codec for richer members (decided D-3). All members are static-abstract: zero reflection,
/// zero interface lookup on the hot path — endpoints call through the closed generic directly.
/// </summary>
public interface IMessageCodec<T> : IMessageShape<T>
{
    /// <summary>Initial-capacity hint for <c>Write</c> (not a bound — variable members can exceed
    /// it; callers retry on <c>InsufficientCapacityException</c> with a doubled buffer, §5).</summary>
    static abstract int SizeHint(in T message);

    /// <summary>Encode into the cursor. Writes the schema preamble first (version varint).</summary>
    static abstract void Write(in T message, ref BinWriter writer);

    /// <summary>Decode from the cursor over the DELIVER payload span — valid only during the
    /// call (§5: handlers receive decoded <c>T</c>, never the raw wire view).</summary>
    static abstract T Read(ref BinReader reader);
}
