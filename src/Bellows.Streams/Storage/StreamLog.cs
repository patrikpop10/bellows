using System.Buffers.Binary;
using System.Text;
using Anvil.IO;
using Anvil.Simd;

namespace Bellows.Streams.Storage;

/// <summary>A record read back from the log (bytes copied out of the mapped segment so the
/// caller never borrows a map span across the stream lock).</summary>
public sealed class StreamRecord
{
    public ulong Seq { get; }
    public long TimestampUnixMs { get; }
    public byte[] Subject { get; }
    public byte[] ReplyTo { get; }
    public byte[] Payload { get; }
    public uint Flags { get; }
    public bool IsGap => (Flags & RecordFlags.Gap) != 0;

    public StreamRecord(ulong seq, long timestampUnixMs, byte[] subject, byte[] replyTo,
        byte[] payload, uint flags)
    {
        Seq = seq;
        TimestampUnixMs = timestampUnixMs;
        Subject = subject;
        ReplyTo = replyTo;
        Payload = payload;
        Flags = flags;
    }

    public string SubjectText => Encoding.UTF8.GetString(Subject);
    public string? ReplyToText => ReplyTo.Length == 0 ? null : Encoding.UTF8.GetString(ReplyTo);
    public string PayloadText => Encoding.UTF8.GetString(Payload);
}

public readonly record struct RetentionResult(int DeletedSegments, ulong FirstSeq);

/// <summary>One stream's segmented log: append records (seq 1..N contiguous), commit group
/// barriers (msync + fsync), O(1) seq→offset reads, and sealed-segment retention. Thread-safe:
/// appends/commits/retention take the write lock, reads take the read lock.</summary>
public sealed class StreamLog : IDisposable
{
    private static readonly byte[] GapSubjectBytes = Encoding.UTF8.GetBytes(StorageFormat.GapSubject);

    private readonly ReaderWriterLockSlim _rw = new(LockRecursionPolicy.NoRecursion);
    private readonly List<Segment> _segments;
    private bool _disposed;
    private ulong _committedSeq;

    public string Name { get; }
    public string DirectoryPath { get; }
    public int SegmentBytes { get; }
    public int SegmentCount
    {
        get { _rw.EnterReadLock(); try { return _segments.Count; } finally { _rw.ExitReadLock(); } }
    }

    /// <summary>First sequence still available (advances as retention deletes oldest segments).</summary>
    public ulong FirstSeq
    {
        get { _rw.EnterReadLock(); try { return _segments[0].FirstSeq; } finally { _rw.ExitReadLock(); } }
    }

    /// <summary>Last appended valid sequence (FirstSeq - 1 when the stream is empty).</summary>
    public ulong LastSeq
    {
        get { _rw.EnterReadLock(); try { return _segments[^1].LastSeq; } finally { _rw.ExitReadLock(); } }
    }

    internal StreamLog(string name, string directoryPath, List<Segment> segments, int segmentBytes)
    {
        Name = name;
        DirectoryPath = directoryPath;
        _segments = segments;
        SegmentBytes = segmentBytes;
        _committedSeq = segments[^1].LastSeq;
    }

    /// <summary>Last sequence durably established by <see cref="Commit"/> (msync + fsync). On
    /// recovery all scanned valid records are persisted/committed before the log opens.</summary>
    public ulong LastCommittedSeq
    {
        get { _rw.EnterReadLock(); try { return _committedSeq; } finally { _rw.ExitReadLock(); } }
    }

    public IReadOnlyList<string> SegmentPaths()
    {
        _rw.EnterReadLock();
        try
        {
            var list = new List<string>(_segments.Count);
            foreach (var seg in _segments) list.Add(seg.Path);
            return list;
        }
        finally { _rw.ExitReadLock(); }
    }

    /// <summary>Append one record, assigning the next per-stream sequence (1..N). Writes into the
    /// active mapped segment; durability is established by <see cref="Commit"/> (msync + fsync).
    /// A record that does not fit in an empty segment throws <see cref="RecordTooLargeException"/>.</summary>
    public ulong Append(ReadOnlySpan<byte> subject, ReadOnlySpan<byte> replyTo, ReadOnlySpan<byte> payload,
        uint flags = RecordFlags.None, long? timestampUnixMs = null)
    {
        _rw.EnterWriteLock();
        try
        {
            ThrowIfDisposed();
            long rawLen = (long)RecordHeader.WireSize + subject.Length + replyTo.Length + payload.Length;
            if (rawLen > int.MaxValue)
                throw new RecordTooLargeException("record exceeds the maximum addressable size");
            int recordLen = StorageFormat.RoundUp8(rawLen);
            int maxRecord = SegmentBytes - SegmentHeader.WireSize;
            if (recordLen > maxRecord)
                throw new RecordTooLargeException(
                    $"record of {recordLen} bytes exceeds segment capacity {maxRecord} bytes (segmentBytes={SegmentBytes})");

            Segment active = _segments[^1];
            long nowMs = timestampUnixMs ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            if (SegmentBytes - active.WriteOffset < recordLen)
            {
                // Roll to a fresh preallocated segment. The previous active segment must have
                // records: an empty active always fits a record that passed the capacity check.
                active.Commit();
                int nextIndex = checked((int)active.Index + 1);
                string path = Path.Combine(DirectoryPath, StorageFormat.SegmentFileName((ulong)nextIndex));
                var next = Segment.Create(path, (ulong)nextIndex, active.LastSeq + 1, SegmentBytes, nowMs);
                _segments.Add(next);
                active = next;
            }

            ulong seq = active.LastSeq + 1;
            int start = active.WriteOffset;
            Span<byte> mapSpan = active.Map.AsSpan(start, recordLen);

            var header = new RecordHeader
            {
                Magic = StorageFormat.RecordMagic,
                Crc32 = 0,
                Seq = seq,
                TimestampUnixMs = nowMs,
                SubjectLen = (uint)subject.Length,
                ReplyToLen = (uint)replyTo.Length,
                PayloadLen = (uint)payload.Length,
                RecordFlags = flags,
            };
            var w = new BinWriter(mapSpan);
            header.WriteTo(ref w);
            w.WriteSpan(subject);
            w.WriteSpan(replyTo);
            w.WriteSpan(payload);
            int written = (int)w.Position;
            if (written < recordLen)
                mapSpan.Slice(written, recordLen - written).Clear(); // padding bytes covered by CRC

            // CRC covers bytes [8 .. recordLen): everything after Magic+Crc32.
            uint crc = SimdSpan.Crc32(mapSpan.Slice(8, recordLen - 8));
            BinaryPrimitives.WriteUInt32LittleEndian(mapSpan.Slice(4, 4), crc);

            active.Offsets.Add(start);
            active.WriteOffset = start + recordLen;
            active.LastSeq = seq;
            active.Dirty = true;
            return seq;
        }
        finally { _rw.ExitWriteLock(); }
    }

    /// <summary>Engine-generated gap marker (RecordFlags.Gap, subject <c>$STREAM.GAP</c>).</summary>
    public ulong AppendGap(long? timestampUnixMs = null) =>
        Append(GapSubjectBytes, ReadOnlySpan<byte>.Empty, ReadOnlySpan<byte>.Empty,
            RecordFlags.Gap, timestampUnixMs);

    /// <summary>Group-commit barrier: write dirty segment headers, then msync the mapping and
    /// fsync the file descriptor (Anvil's MemoryMap.Flush is msync only — no fsync).</summary>
    public void Commit()
    {
        _rw.EnterWriteLock();
        try
        {
            ThrowIfDisposed();
            foreach (var seg in _segments)
                seg.Commit();
            _committedSeq = _segments[^1].LastSeq;
        }
        finally { _rw.ExitWriteLock(); }
    }

    /// <summary>Read the record for <paramref name="seq"/>, or null when the seq is outside the
    /// retained range or fails integrity checks. O(1) lookup inside the segment via its offset
    /// index (segment located by binary search over contiguous ranges).</summary>
    public StreamRecord? ReadRecordAt(ulong seq)
    {
        _rw.EnterReadLock();
        try
        {
            if (_disposed) return null;
            if (seq == 0 || _segments.Count == 0) return null;
            if (seq < _segments[0].FirstSeq || seq > _segments[^1].LastSeq) return null;

            int lo = 0, hi = _segments.Count - 1;
            while (lo < hi)
            {
                int mid = (lo + hi + 1) >> 1;
                if (_segments[mid].FirstSeq <= seq) lo = mid;
                else hi = mid - 1;
            }
            Segment seg = _segments[lo];
            if (seq < seg.FirstSeq) return null;
            ulong index = seq - seg.FirstSeq;
            if (index >= (ulong)seg.Offsets.Count) return null;
            int offset = seg.Offsets[(int)index];
            if (offset < SegmentHeader.WireSize || offset + RecordHeader.WireSize > seg.Size)
                return null;

            ReadOnlySpan<byte> mapSpan = seg.Map.AsSpan();
            var rb = new BinReader(mapSpan.Slice(offset, RecordHeader.WireSize));
            RecordHeader rh = RecordHeader.ReadFrom(ref rb);
            if (rh.Magic != StorageFormat.RecordMagic || rh.Seq != seq) return null;
            long rawLen = (long)RecordHeader.WireSize + rh.SubjectLen + rh.ReplyToLen + rh.PayloadLen;
            if (rawLen > seg.Size - offset) return null;
            int recordLen = StorageFormat.RoundUp8(rawLen);
            if (recordLen > seg.Size - offset) return null;
            uint crc = SimdSpan.Crc32(mapSpan.Slice(offset + 8, recordLen - 8));
            if (crc != rh.Crc32) return null;

            int body = offset + RecordHeader.WireSize;
            int subjectLen = (int)rh.SubjectLen;
            int replyLen = (int)rh.ReplyToLen;
            int payloadLen = (int)rh.PayloadLen;
            byte[] subject = mapSpan.Slice(body, subjectLen).ToArray();
            byte[] reply = mapSpan.Slice(body + subjectLen, replyLen).ToArray();
            byte[] payload = mapSpan.Slice(body + subjectLen + replyLen, payloadLen).ToArray();
            return new StreamRecord(seq, rh.TimestampUnixMs, subject, reply, payload, rh.RecordFlags);
        }
        finally { _rw.ExitReadLock(); }
    }

    /// <summary>Retention: delete oldest SEALED segments (never the active segment) until the
    /// segment count / total segment bytes fit the limits. Segments are unmapped and closed under
    /// the write lock before File.Delete (required on Windows, clean inode release on Unix).</summary>
    public RetentionResult EnforceRetention(int? maxSegments, long? maxBytes)
    {
        if (maxSegments is < 1)
            throw new ArgumentOutOfRangeException(nameof(maxSegments), "maxSegments must be >= 1");
        if (maxBytes is <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxBytes), "maxBytes must be > 0");

        _rw.EnterWriteLock();
        try
        {
            ThrowIfDisposed();
            int deleted = 0;
            while (_segments.Count > 1)
            {
                long totalBytes = (long)_segments.Count * SegmentBytes;
                bool overCount = maxSegments is int ms && _segments.Count > ms;
                bool overBytes = maxBytes is long mb && totalBytes > mb;
                if (!overCount && !overBytes) break;

                Segment oldest = _segments[0];
                oldest.Dispose();
                _segments.RemoveAt(0);
                try { File.Delete(oldest.Path); } catch (FileNotFoundException) { }
                deleted++;
            }
            return new RetentionResult(deleted, _segments[0].FirstSeq);
        }
        finally { _rw.ExitWriteLock(); }
    }

    public void Dispose()
    {
        _rw.EnterWriteLock();
        try
        {
            if (_disposed) return;
            _disposed = true;
            foreach (var seg in _segments)
                seg.Dispose();
            _segments.Clear();
        }
        finally { _rw.ExitWriteLock(); }
        _rw.Dispose();
    }

    private void ThrowIfDisposed()
    {
        if (_disposed) throw new ObjectDisposedException(nameof(StreamLog));
    }
}
