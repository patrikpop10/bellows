using System.Buffers.Binary;
using Anvil.IO;
using Anvil.Simd;

namespace Bellows.Streams.Storage;

/// <summary>A single open segment file: fixed-size preallocated file (never truncated), mapped
/// read-write, with a logical write offset and an O(1) seq→offset index. Not thread-safe by
/// itself — <see cref="StreamLog"/> serialises access with its reader/writer lock.</summary>
internal sealed class Segment : IDisposable
{
    public string Path { get; }
    public SegmentHeader Header;
    public MemoryMap Map;
    public FileStream File { get; private set; }
    public ulong Index => Header.SegmentIndex;
    public ulong FirstSeq => Header.FirstSeq;
    public int Size => (int)Header.Size;
    public int WriteOffset { get; set; }
    public ulong LastSeq { get; set; }
    public bool Dirty { get; set; }
    /// <summary>File offset for every record, indexed by seq - FirstSeq (contiguous).</summary>
    public List<int> Offsets { get; } = [];
    private bool _disposed;

    private Segment(string path, FileStream file, MemoryMap map, SegmentHeader header)
    {
        Path = path;
        File = file;
        Map = map;
        Header = header;
    }

    /// <summary>Create a fresh preallocated segment file (SetLength + Flush(true) first, then
    /// map, write header, msync + fsync).</summary>
    public static Segment Create(string path, ulong index, ulong firstSeq, int segmentBytes, long createdUnixMs)
    {
        StorageFormat.ValidateSegmentBytes(segmentBytes);
        if (firstSeq == 0) throw new ArgumentOutOfRangeException(nameof(firstSeq), "sequences start at 1");
        FileStream? file = null;
        MemoryMap? map = null;
        try
        {
            file = new FileStream(path, FileMode.CreateNew, FileAccess.ReadWrite,
                FileShare.ReadWrite | FileShare.Delete);
            file.SetLength(segmentBytes);
            file.Flush(true); // preallocate + durability before the first mapping
            map = MemoryMap.OpenReadWrite(path);
            var header = new SegmentHeader
            {
                Magic = StorageFormat.SegmentMagic,
                Version = StorageFormat.FormatVersion,
                Size = (uint)segmentBytes,
                SegmentIndex = index,
                FirstSeq = firstSeq,
                LastSeq = firstSeq - 1,
                WriteOffset = (ulong)SegmentHeader.WireSize,
                CreatedUnixMs = createdUnixMs,
                Flags = 0,
            };
            var seg = new Segment(path, file, map, header)
            {
                WriteOffset = SegmentHeader.WireSize,
                LastSeq = firstSeq - 1,
            };
            seg.WriteHeaderToMap();
            map.Flush();          // msync(MS_SYNC)
            file.Flush(true);     // fsync disk barrier
            seg.Dirty = false;
            file = null!;         // owned by the segment now
            map = null!;
            return seg;
        }
        catch
        {
            map?.Dispose();
            file?.Dispose();
            try { System.IO.File.Delete(path); } catch { /* best effort */ }
            throw;
        }
    }

    /// <summary>Open an existing segment, validate the header (magic/version/size/index/CRC),
    /// then scan records to find the last valid contiguous record and recover a stale header.</summary>
    public static Segment Open(string path, ulong expectedIndex)
    {
        long fileLength;
        try
        {
            fileLength = new FileInfo(path).Length;
        }
        catch (IOException)
        {
            throw new CorruptSegmentException($"segment unreadable: {path}");
        }
        if (fileLength <= SegmentHeader.WireSize || fileLength > StorageFormat.MaxSegmentBytes)
            throw new CorruptSegmentException($"segment {path} has invalid length {fileLength}");

        MemoryMap? map = null;
        try
        {
            map = MemoryMap.OpenReadWrite(path);
            var headerSpan = map.AsSpan(0, SegmentHeader.WireSize);
            var br = new BinReader(headerSpan);
            SegmentHeader header = SegmentHeader.ReadFrom(ref br);

            if (header.Magic != StorageFormat.SegmentMagic)
                throw new CorruptSegmentException($"segment {path}: bad magic 0x{header.Magic:x8}");
            if (header.Version != StorageFormat.FormatVersion)
                throw new CorruptSegmentException($"segment {path}: unsupported version {header.Version}");
            if (header.Size != (uint)fileLength || header.Size < StorageFormat.MinSegmentBytes
                || header.Size > StorageFormat.MaxSegmentBytes)
                throw new CorruptSegmentException($"segment {path}: size header {header.Size} vs file {fileLength}");
            if (header.SegmentIndex != expectedIndex)
                throw new CorruptSegmentException(
                    $"segment {path}: index header {header.SegmentIndex} vs name {expectedIndex}");
            if (header.FirstSeq == 0)
                throw new CorruptSegmentException($"segment {path}: FirstSeq must be >= 1");
            if (header.WriteOffset < SegmentHeader.WireSize || header.WriteOffset > header.Size)
                throw new CorruptSegmentException($"segment {path}: write offset {header.WriteOffset} out of range");

            uint computedHeaderCrc = SimdSpan.Crc32(headerSpan.Slice(0, 56));
            if (computedHeaderCrc != header.HeaderCrc32)
                throw new CorruptSegmentException($"segment {path}: header CRC mismatch");

            int size = (int)header.Size;
            var offsets = new List<int>();
            int offset = SegmentHeader.WireSize;
            ulong expectedSeq = header.FirstSeq;
            ulong lastSeq = header.FirstSeq - 1;
            ReadOnlySpan<byte> mapSpan = map.AsSpan();

            while (offset + RecordHeader.WireSize <= size)
            {
                var recSlice = mapSpan.Slice(offset, size - offset);
                var rb = new BinReader(recSlice.Slice(0, RecordHeader.WireSize));
                RecordHeader rh = RecordHeader.ReadFrom(ref rb);
                if (rh.Magic != StorageFormat.RecordMagic)
                    break; // preallocated zero slack, or torn/garbage tail: stop at last contiguous record
                long bodyAndHeader = (long)RecordHeader.WireSize + rh.SubjectLen + rh.ReplyToLen + rh.PayloadLen;
                if (bodyAndHeader > size - offset)
                    break;
                int recordLen = StorageFormat.RoundUp8(bodyAndHeader);
                if (recordLen > size - offset)
                    break;
                uint crc = SimdSpan.Crc32(mapSpan.Slice(offset + 8, recordLen - 8));
                if (crc != rh.Crc32)
                    break;
                if (rh.Seq != expectedSeq)
                    break; // sequence gap / stale tail — treat as uncommitted
                offsets.Add(offset);
                lastSeq = rh.Seq;
                expectedSeq++;
                offset += recordLen;
            }

            bool staleHeader = header.LastSeq != lastSeq || header.WriteOffset != (ulong)offset;
            header.LastSeq = lastSeq;
            header.WriteOffset = (ulong)offset;
            var seg = new Segment(path, null!, map, header)
            {
                WriteOffset = offset,
                LastSeq = lastSeq,
            };
            seg.Offsets.AddRange(offsets);
            if (staleHeader)
            {
                seg.File = new FileStream(path, FileMode.Open, FileAccess.ReadWrite,
                    FileShare.ReadWrite | FileShare.Delete);
                seg.WriteHeaderToMap();
                map.Flush();
                seg.File.Flush(true);
            }
            else
            {
                seg.File = new FileStream(path, FileMode.Open, FileAccess.ReadWrite,
                    FileShare.ReadWrite | FileShare.Delete);
            }
            seg.Dirty = false;
            map = null!; // owned by the segment now
            return seg;
        }
        catch (CorruptSegmentException)
        {
            map?.Dispose();
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            map?.Dispose();
            throw new CorruptSegmentException($"segment {path}: {ex.Message}");
        }
    }

    public void WriteHeaderToMap()
    {
        Header.LastSeq = LastSeq;
        Header.WriteOffset = (ulong)WriteOffset;
        Header.HeaderCrc32 = 0;
        var span = Map.AsSpan(0, SegmentHeader.WireSize);
        var w = new BinWriter(span);
        Header.WriteTo(ref w);
        uint crc = SimdSpan.Crc32(span.Slice(0, 56));
        Header.HeaderCrc32 = crc;
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(56, 4), crc);
    }

    /// <summary>Write the in-memory header, msync the map and fsync the file descriptor.</summary>
    public void Commit()
    {
        if (!Dirty) return;
        WriteHeaderToMap();
        Map.Flush();
        File.Flush(true);
        Dirty = false;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        try { Map?.Dispose(); } catch { /* best effort */ }
        try { File?.Dispose(); } catch { /* best effort */ }
    }
}
