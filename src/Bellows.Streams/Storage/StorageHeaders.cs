using Anvil.IO;

namespace Bellows.Streams.Storage;

// [NativeStruct] fixed on-disk headers (docs/STREAMS.md §4.3). Declaration order is the wire /
// file layout, little-endian. Bodies (subject/reply/payload) are written after the fixed struct.

/// <summary>Segment file header — exactly 64 bytes at offset 0 of <c>seg-*.bst</c>.
/// <c>HeaderCrc32</c> covers the 56 prefix bytes before it; the reserved tail pads to 64.</summary>
[NativeStruct]
public partial struct SegmentHeader
{
    public uint Magic;
    public uint Version;
    public uint Size;            // segment capacity in bytes (fixed at creation)
    public ulong SegmentIndex;   // 0-based monotonic segment file index
    public ulong FirstSeq;       // logical first sequence carried by this segment
    public ulong LastSeq;        // last committed valid sequence (FirstSeq - 1 when empty)
    public ulong WriteOffset;    // end offset of the last valid contiguous record
    public long CreatedUnixMs;
    public uint Flags;
    public uint HeaderCrc32;     // SimdSpan.Crc32 over the 56 bytes before this field
    public uint Reserved;        // pads to 64 bytes
}

/// <summary>Per-record header — exactly 40 bytes, followed by subject | replyTo | payload bytes
/// and zero padding to an 8-byte aligned total. <c>Crc32</c> covers bytes [8 .. recordLen).</summary>
[NativeStruct]
public partial struct RecordHeader
{
    public uint Magic;
    public uint Crc32;
    public ulong Seq;
    public long TimestampUnixMs;
    public uint SubjectLen;
    public uint ReplyToLen;
    public uint PayloadLen;
    public uint RecordFlags;
}
