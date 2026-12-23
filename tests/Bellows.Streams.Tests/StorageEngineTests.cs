using System.Buffers.Binary;
using System.Text;
using Anvil.IO;
using Anvil.Simd;
using Bellows.Streams.Storage;
using Xunit;

namespace Bellows.Streams.Tests;

/// <summary>M2.1 storage-engine gates: on-disk headers, preallocated segments, rollover,
/// commit barriers, recovery scan (uncommitted + torn tail), retention, atomic cursor files,
/// data-directory lock, name validation (docs/STREAMS.md §4).</summary>
public class StorageEngineTests
{
    // ------------------------------------------------------------------ helpers
    private static string NewDataDir()
    {
        string dir = Path.Combine(Path.GetTempPath(), "bstreams-test-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void Cleanup(string dir)
    {
        try { if (Directory.Exists(dir)) Directory.Delete(dir, true); } catch { /* best effort */ }
    }

    private static byte[] ReadShared(string path)
    {
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        byte[] buf = new byte[fs.Length];
        fs.ReadExactly(buf);
        return buf;
    }

    private static SegmentHeader ParseSegmentHeader(byte[] fileBytes)
    {
        var br = new BinReader(fileBytes.AsSpan(0, SegmentHeader.WireSize));
        return SegmentHeader.ReadFrom(ref br);
    }

    private static RecordHeader ParseRecordHeader(byte[] fileBytes, int offset)
    {
        var br = new BinReader(fileBytes.AsSpan(offset, RecordHeader.WireSize));
        return RecordHeader.ReadFrom(ref br);
    }

    private static string SegPath(string dir, string stream, ulong index) =>
        Path.Combine(dir, "streams", stream, StorageFormat.SegmentFileName(index));

    // ------------------------------------------------------------------ headers & names
    [Fact]
    public void Headers_Are64And40Bytes_WithCrcOverDocumentedRanges()
    {
        Assert.Equal(64, SegmentHeader.WireSize);
        Assert.Equal(40, RecordHeader.WireSize);

        var seg = new SegmentHeader
        {
            Magic = StorageFormat.SegmentMagic,
            Version = StorageFormat.FormatVersion,
            Size = 1024,
            SegmentIndex = 7,
            FirstSeq = 11,
            LastSeq = 19,
            WriteOffset = 512,
            CreatedUnixMs = 1_700_000_000_000,
            Flags = 0,
            HeaderCrc32 = 0,
            Reserved = 0,
        };
        byte[] sb = new byte[SegmentHeader.WireSize];
        var w = new BinWriter(sb);
        seg.WriteTo(ref w);
        Assert.Equal(64, (int)w.Position);
        // HeaderCrc32 is field offset 56, covering the 56 prefix bytes before it; 4 reserved bytes tail.
        Assert.Equal(0u, BinaryPrimitives.ReadUInt32LittleEndian(sb.AsSpan(56, 4)));
        uint segCrc = SimdSpan.Crc32(sb.AsSpan(0, 56));
        BinaryPrimitives.WriteUInt32LittleEndian(sb.AsSpan(56, 4), segCrc);
        Assert.Equal(new byte[4], sb.AsSpan(60, 4).ToArray());
        var sbr = new BinReader(sb);
        SegmentHeader segBack = SegmentHeader.ReadFrom(ref sbr);
        Assert.Equal(StorageFormat.SegmentMagic, segBack.Magic);
        Assert.Equal(7UL, segBack.SegmentIndex);
        Assert.Equal(11UL, segBack.FirstSeq);
        Assert.Equal(19UL, segBack.LastSeq);
        Assert.Equal(512UL, segBack.WriteOffset);
        Assert.Equal(1_700_000_000_000L, segBack.CreatedUnixMs);
        Assert.Equal(segCrc, segBack.HeaderCrc32);

        var rec = new RecordHeader
        {
            Magic = StorageFormat.RecordMagic,
            Crc32 = 0,
            Seq = 3,
            TimestampUnixMs = 42,
            SubjectLen = 5,
            ReplyToLen = 2,
            PayloadLen = 9,
            RecordFlags = RecordFlags.Gap,
        };
        byte[] rb = new byte[RecordHeader.WireSize];
        var rw = new BinWriter(rb);
        rec.WriteTo(ref rw);
        Assert.Equal(40, (int)rw.Position);
        // Crc32 is field 4 and Seq starts at offset 8 (CRC coverage starts after Magic+Crc32).
        Assert.Equal(0u, BinaryPrimitives.ReadUInt32LittleEndian(rb.AsSpan(4, 4)));
        Assert.Equal(3UL, BinaryPrimitives.ReadUInt64LittleEndian(rb.AsSpan(8, 8)));
        var rbr = new BinReader(rb);
        RecordHeader recBack = RecordHeader.ReadFrom(ref rbr);
        Assert.Equal(StorageFormat.RecordMagic, recBack.Magic);
        Assert.Equal(3UL, recBack.Seq);
        Assert.Equal(42L, recBack.TimestampUnixMs);
        Assert.Equal(5u, recBack.SubjectLen);
        Assert.Equal(2u, recBack.ReplyToLen);
        Assert.Equal(9u, recBack.PayloadLen);
        Assert.Equal(RecordFlags.Gap, recBack.RecordFlags);
    }

    [Theory]
    [InlineData("default")]
    [InlineData("DRAW")]
    [InlineData("a")]
    [InlineData("A-Z_09")]
    [InlineData("0123456789012345678901234567890123456789012345678901234567890123")] // 64 chars
    public void Names_ValidGrammarAccepted(string name)
    {
        Assert.True(StorageFormat.IsValidName(name));
        StorageFormat.ValidateName(name, "stream");
    }

    [Theory]
    [InlineData("")]
    [InlineData("a/b")]
    [InlineData("../evil")]
    [InlineData("a.b")]
    [InlineData("a b")]
    [InlineData("a$b")]
    [InlineData("é")]
    [InlineData("01234567890123456789012345678901234567890123456789012345678901234")] // 65 chars
    public void Names_InvalidGrammarRejected(string name)
    {
        Assert.False(StorageFormat.IsValidName(name));
        Assert.Throws<ArgumentException>(() => StorageFormat.ValidateName(name, "stream"));
    }

    [Fact]
    public void SegmentFileNames_Are20DigitZeroPaddedAndRoundTrip()
    {
        Assert.Equal("seg-00000000000000000000.bst", StorageFormat.SegmentFileName(0));
        Assert.Equal("seg-00000000000000000007.bst", StorageFormat.SegmentFileName(7));
        Assert.Equal("seg-00000000000000000123.bst", StorageFormat.SegmentFileName(123));
        Assert.True(StorageFormat.TryParseSegmentFileName("seg-00000000000000000123.bst", out ulong parsed));
        Assert.Equal(123UL, parsed);
        Assert.False(StorageFormat.TryParseSegmentFileName("seg-123.bst", out _));
        Assert.False(StorageFormat.TryParseSegmentFileName("seg-0000000000000000012x.bst", out _));
        Assert.False(StorageFormat.TryParseSegmentFileName("other-00000000000000000001.bst", out _));
    }

    [Fact]
    public void SegmentBytes_LimitsAndAlignmentEnforced()
    {
        StorageFormat.ValidateSegmentBytes(StorageFormat.DefaultSegmentBytes); // 64 MiB default
        StorageFormat.ValidateSegmentBytes(StorageFormat.MaxSegmentBytes);    // 1 GiB max
        StorageFormat.ValidateSegmentBytes(StorageFormat.MinSegmentBytes);
        Assert.Equal(64 * 1024 * 1024, StorageFormat.DefaultSegmentBytes);
        Assert.Equal(1 << 30, StorageFormat.MaxSegmentBytes);
        Assert.Throws<ArgumentOutOfRangeException>(() => StorageFormat.ValidateSegmentBytes(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => StorageFormat.ValidateSegmentBytes(StorageFormat.MinSegmentBytes - 8));
        Assert.Throws<ArgumentOutOfRangeException>(() => StorageFormat.ValidateSegmentBytes(StorageFormat.MaxSegmentBytes + 8));
        Assert.Throws<ArgumentOutOfRangeException>(() => StorageFormat.ValidateSegmentBytes(513)); // not 8-aligned
    }

    // ------------------------------------------------------------------ lock
    [Fact]
    public void DataDirectoryLock_IsExclusiveAndReusableAfterRelease()
    {
        string dir = NewDataDir();
        try
        {
            using (var l1 = DataDirectoryLock.Acquire(dir))
            {
                Assert.True(File.Exists(Path.Combine(dir, "bstreams.lock")));
                Assert.Throws<DataDirectoryLockedException>(() => DataDirectoryLock.Acquire(dir));
                Assert.Throws<DataDirectoryLockedException>(() => StreamStorage.Open(dir));
            }
            using (var l2 = DataDirectoryLock.Acquire(dir))
            {
                Assert.True(File.Exists(l2.LockPath));
            }
            using (var storage = StreamStorage.Open(dir))
            {
                Assert.True(File.Exists(storage.LockPath));
                Assert.Equal(Path.GetFullPath(dir), storage.DataDirectory);
                Assert.Throws<DataDirectoryLockedException>(() => StreamStorage.Open(dir));
            }
            Assert.False(File.Exists(Path.Combine(dir, "bstreams.lock")));
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ layout / rollover / format
    [Fact]
    public void Append_Rollover_ReadAt_Commit_AndOnDiskLayout()
    {
        string dir = NewDataDir();
        const long T = 1_700_000_000_000;
        byte[] payload = new byte[60];
        for (int i = 0; i < payload.Length; i++) payload[i] = (byte)('a' + i % 26);
        try
        {
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 }))
            {
                Assert.True(Directory.Exists(storage.StreamsDirectory));
                Assert.True(Directory.Exists(storage.ConsumersDirectory));
                var log = storage.OpenStream("orders");
                Assert.Equal(256, log.SegmentBytes);
                Assert.Equal(1UL, log.FirstSeq);
                Assert.Equal(0UL, log.LastSeq); // empty sentinel = firstSeq - 1
                Assert.Equal(1, log.SegmentCount);
                Assert.Equal(0UL, log.ReadRecordAt(1)?.Seq ?? 0);

                string seg0Path = SegPath(dir, "orders", 0);
                Assert.True(File.Exists(seg0Path));
                Assert.Equal(256L, new FileInfo(seg0Path).Length); // fixed preallocated size
                byte[] seg0Bytes = ReadShared(seg0Path);
                SegmentHeader h0 = ParseSegmentHeader(seg0Bytes);
                Assert.Equal(StorageFormat.SegmentMagic, h0.Magic);
                Assert.Equal(StorageFormat.FormatVersion, h0.Version);
                Assert.Equal(256u, h0.Size);
                Assert.Equal(0UL, h0.SegmentIndex);
                Assert.Equal(1UL, h0.FirstSeq);
                Assert.Equal(0UL, h0.LastSeq);
                Assert.Equal((ulong)SegmentHeader.WireSize, h0.WriteOffset);
                Assert.Equal(SimdSpan.Crc32(seg0Bytes.AsSpan(0, 56)), h0.HeaderCrc32);
                Assert.True(h0.CreatedUnixMs > 0);

                // record 1: 40 + 14 ("orders.created") + 8 ("_INBOX.1") + 60 = 122 -> padded 128
                ulong s1 = log.Append("orders.created"u8, "_INBOX.1"u8, payload, timestampUnixMs: T);
                Assert.Equal(1UL, s1);
                StreamRecord? r1 = log.ReadRecordAt(1);
                Assert.NotNull(r1);
                Assert.Equal(1UL, r1!.Seq);
                Assert.Equal(T, r1.TimestampUnixMs);
                Assert.Equal("orders.created", r1.SubjectText);
                Assert.Equal("_INBOX.1", r1.ReplyToText);
                Assert.Equal(payload, r1.Payload);
                Assert.False(r1.IsGap);

                // record 2 (120 bytes) cannot fit in 256-64-128=64 remaining -> rolls segment 1
                ulong s2 = log.Append("orders.created"u8, ReadOnlySpan<byte>.Empty, payload, timestampUnixMs: T + 1);
                Assert.Equal(2UL, s2);
                Assert.Equal(2, log.SegmentCount);
                Assert.Equal(2UL, log.LastSeq);
                string seg1Path = SegPath(dir, "orders", 1);
                Assert.True(File.Exists(seg1Path));
                SegmentHeader h1 = ParseSegmentHeader(ReadShared(seg1Path));
                Assert.Equal(1UL, h1.SegmentIndex);
                Assert.Equal(2UL, h1.FirstSeq);   // first seq this segment carries
                Assert.Equal(1UL, h1.LastSeq);    // empty sentinel until its first append commits
                Assert.Equal((ulong)SegmentHeader.WireSize, h1.WriteOffset);

                // rolling committed the sealed segment 0's header
                SegmentHeader h0After = ParseSegmentHeader(ReadShared(seg0Path));
                Assert.Equal(1UL, h0After.LastSeq);
                Assert.Equal((ulong)(SegmentHeader.WireSize + 128), h0After.WriteOffset);
                Assert.Equal(SimdSpan.Crc32(ReadShared(seg0Path).AsSpan(0, 56)), h0After.HeaderCrc32);

                // record 3 (120 bytes) cannot fit in seg 1's remaining 72 bytes -> rolls segment 2;
                // record 4 (gap, 56 bytes) fits after it in seg 2 (64..184..240)
                ulong s3 = log.Append("orders.created"u8, ReadOnlySpan<byte>.Empty, payload, timestampUnixMs: T + 2);
                Assert.Equal(3UL, s3);
                Assert.Equal(3, log.SegmentCount);
                string seg2Path = SegPath(dir, "orders", 2);
                Assert.True(File.Exists(seg2Path));
                SegmentHeader h2 = ParseSegmentHeader(ReadShared(seg2Path));
                Assert.Equal(2UL, h2.SegmentIndex);
                Assert.Equal(3UL, h2.FirstSeq);
                Assert.Equal(2UL, h2.LastSeq);
                Assert.Equal((ulong)SegmentHeader.WireSize, h2.WriteOffset);
                // rolling committed segment 1's header
                SegmentHeader h1CommittedEarly = ParseSegmentHeader(ReadShared(seg1Path));
                Assert.Equal(2UL, h1CommittedEarly.LastSeq);
                Assert.Equal((ulong)(SegmentHeader.WireSize + 120), h1CommittedEarly.WriteOffset);
                ulong s4 = log.AppendGap(timestampUnixMs: T + 3);
                Assert.Equal(4UL, s4);
                Assert.Equal(3, log.SegmentCount);
                StreamRecord? gap = log.ReadRecordAt(4);
                Assert.NotNull(gap);
                Assert.True(gap!.IsGap);
                Assert.Equal(RecordFlags.Gap, gap.Flags);
                Assert.Equal(StorageFormat.GapSubject, gap.SubjectText);
                Assert.Empty(gap.Payload);
                Assert.Equal(T + 3, gap.TimestampUnixMs);

                // out-of-range reads are null, never throw
                Assert.Null(log.ReadRecordAt(0));
                Assert.Null(log.ReadRecordAt(5));

                log.Commit();
                byte[] seg2Bytes = ReadShared(seg2Path);
                SegmentHeader h2Committed = ParseSegmentHeader(seg2Bytes);
                Assert.Equal(4UL, h2Committed.LastSeq);
                Assert.Equal((ulong)(SegmentHeader.WireSize + 120 + 56), h2Committed.WriteOffset);
                Assert.Equal(SimdSpan.Crc32(seg2Bytes.AsSpan(0, 56)), h2Committed.HeaderCrc32);

                // record 1 raw bytes at offset 64 of segment 0: 8-byte aligned, CRC over [8..len)
                byte[] seg0 = ReadShared(seg0Path);
                RecordHeader rh1 = ParseRecordHeader(seg0, SegmentHeader.WireSize);
                Assert.Equal(StorageFormat.RecordMagic, rh1.Magic);
                Assert.Equal(1UL, rh1.Seq);
                Assert.Equal(T, rh1.TimestampUnixMs);
                Assert.Equal(14u, rh1.SubjectLen);
                Assert.Equal(8u, rh1.ReplyToLen);
                Assert.Equal(60u, rh1.PayloadLen);
                Assert.Equal(RecordFlags.None, rh1.RecordFlags);
                int rec1Len = StorageFormat.RoundUp8(40 + 14 + 8 + 60);
                Assert.Equal(128, rec1Len);
                Assert.Equal(0, rec1Len % 8);
                Assert.Equal(SimdSpan.Crc32(seg0.AsSpan(SegmentHeader.WireSize + 8, rec1Len - 8)), rh1.Crc32);
                Assert.Equal("orders.created", Encoding.UTF8.GetString(seg0, 64 + 40, 14));
            }

            // reopen: everything recovered, no commit needed on the read path
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 }))
            {
                var log = storage.OpenStream("orders");
                Assert.Equal(3, log.SegmentCount);
                Assert.Equal(1UL, log.FirstSeq);
                Assert.Equal(4UL, log.LastSeq);
                Assert.Equal(payload, log.ReadRecordAt(1)!.Payload);
                Assert.Equal("orders.created", log.ReadRecordAt(2)!.SubjectText);
                Assert.True(log.ReadRecordAt(4)!.IsGap);
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public void RecordTooLarge_ThrowsWithoutMutatingStream()
    {
        string dir = NewDataDir();
        try
        {
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 });
            var log = storage.OpenStream("big");
            // 40 + 3 + 200 = 243 -> padded 248 > segment capacity (256 - 64 = 192)
            Assert.Throws<RecordTooLargeException>(() =>
                log.Append("big"u8, ReadOnlySpan<byte>.Empty, new byte[200]));
            Assert.Equal(0UL, log.LastSeq);
            Assert.Equal(1, log.SegmentCount);
            ulong seq = log.Append("ok"u8, ReadOnlySpan<byte>.Empty, "x"u8);
            Assert.Equal(1UL, seq);
            Assert.Equal("x", log.ReadRecordAt(1)!.PayloadText);
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ recovery
    [Fact]
    public void Recovery_RecoversUncommittedMappedRecords_AfterKillWithoutCommit()
    {
        string dir = NewDataDir();
        try
        {
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 512 }))
            {
                var log = storage.OpenStream("rec");
                log.Append("s.one"u8, ReadOnlySpan<byte>.Empty, "one"u8, timestampUnixMs: 10);
                log.Append("s.two"u8, "_INBOX.r"u8, "two"u8, timestampUnixMs: 20);
                log.Commit();
                // Uncommitted append: header on disk still says LastSeq=2/older offset, but the
                // mmap page-cache bytes survive process death; startup scan recovers seq 3.
                log.Append("s.three"u8, ReadOnlySpan<byte>.Empty, "three"u8, timestampUnixMs: 30);
            } // dispose without Commit — kill -9-like
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 512 }))
            {
                var log = storage.OpenStream("rec");
                Assert.Equal(1UL, log.FirstSeq);
                Assert.Equal(3UL, log.LastSeq);
                StreamRecord? r3 = log.ReadRecordAt(3);
                Assert.NotNull(r3);
                Assert.Equal("three", r3!.PayloadText);
                Assert.Equal(30L, r3.TimestampUnixMs);
                Assert.Equal("s.two", log.ReadRecordAt(2)!.SubjectText);
                Assert.Equal("_INBOX.r", log.ReadRecordAt(2)!.ReplyToText);

                // The stale header was rewritten to match the scanned valid prefix.
                byte[] bytes = ReadShared(log.SegmentPaths()[0]);
                SegmentHeader h = ParseSegmentHeader(bytes);
                Assert.Equal(3UL, h.LastSeq);
                Assert.True(h.WriteOffset > (ulong)SegmentHeader.WireSize);
                Assert.Equal(SimdSpan.Crc32(bytes.AsSpan(0, 56)), h.HeaderCrc32);
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public void Recovery_StopsAtCorruptRecord_RewritesHeader_AndOverwritesSlackOnNextAppend()
    {
        string dir = NewDataDir();
        const int segmentBytes = 512;
        try
        {
            string segPath;
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = segmentBytes }))
            {
                var log = storage.OpenStream("torn");
                log.Append("t.a"u8, ReadOnlySpan<byte>.Empty, "aaaa"u8, timestampUnixMs: 1); // 40+3+4=47 -> 48
                log.Append("t.b"u8, ReadOnlySpan<byte>.Empty, new byte[20], timestampUnixMs: 2); // 40+3+20=63 -> 64
                log.Commit();
                segPath = log.SegmentPaths()[0];
                Assert.Equal(64 + 48 + 64, (int)ParseSegmentHeader(ReadShared(segPath)).WriteOffset);

                // Corrupt one payload byte of record 2 (offset 64+48+40+3 = 155) behind the map.
                using (var fs = new FileStream(segPath, FileMode.Open, FileAccess.ReadWrite,
                    FileShare.ReadWrite | FileShare.Delete))
                {
                    fs.Position = 64 + 48 + RecordHeader.WireSize + 3;
                    fs.WriteByte((byte)'Z');
                    fs.Flush(true);
                }
            }

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = segmentBytes }))
            {
                var log = storage.OpenStream("torn");
                Assert.Equal(1UL, log.LastSeq); // corrupt record treated as uncommitted — valid prefix kept
                Assert.Equal(1UL, log.FirstSeq);
                Assert.NotNull(log.ReadRecordAt(1));
                Assert.Null(log.ReadRecordAt(2));
                byte[] bytes = ReadShared(segPath);
                SegmentHeader h = ParseSegmentHeader(bytes);
                Assert.Equal(1UL, h.LastSeq);
                Assert.Equal((ulong)(64 + 48), h.WriteOffset);
                Assert.Equal(SimdSpan.Crc32(bytes.AsSpan(0, 56)), h.HeaderCrc32);

                // Next append overwrites the slack at the recovered offset with a new seq 2.
                ulong seq2 = log.Append("t.x"u8, ReadOnlySpan<byte>.Empty, "new!"u8, timestampUnixMs: 3); // 47 -> 48
                Assert.Equal(2UL, seq2);
                StreamRecord? r2 = log.ReadRecordAt(2);
                Assert.NotNull(r2);
                Assert.Equal("t.x", r2!.SubjectText);
                Assert.Equal("new!", r2.PayloadText);
                Assert.Equal(3L, r2.TimestampUnixMs);
                log.Commit();
                Assert.Equal(2UL, ParseSegmentHeader(ReadShared(segPath)).LastSeq);
            }

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = segmentBytes }))
            {
                var log = storage.OpenStream("torn");
                Assert.Equal(2UL, log.LastSeq);
                Assert.Equal("new!", log.ReadRecordAt(2)!.PayloadText);
                Assert.NotNull(log.ReadRecordAt(1));
                Assert.Null(log.ReadRecordAt(3)); // stale trailing bytes never resurrect a record
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public void CorruptHeaderOrMissingSegment_RejectedAsCorrupt()
    {
        string dir = NewDataDir();
        try
        {
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 }))
            {
                var bad = storage.OpenStream("bad");
                bad.Append("a"u8, ReadOnlySpan<byte>.Empty, "one"u8);
                bad.Commit();
            }
            string badPath = SegPath(dir, "bad", 0);
            using (var fs = new FileStream(badPath, FileMode.Open, FileAccess.ReadWrite,
                FileShare.ReadWrite | FileShare.Delete))
            {
                fs.Position = 0;
                fs.WriteByte((byte)'X'); // breaks magic + header CRC
                fs.Flush(true);
            }
            var ex = Assert.Throws<CorruptSegmentException>(() =>
            {
                using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 });
                storage.OpenStream("bad");
            });
            Assert.Contains("bad", ex.Message, StringComparison.OrdinalIgnoreCase);

            // Missing middle segment (0..2 exist, delete 0; also need contiguous-from-any-base:
            // deleting segment 1 while keeping 0 and 2 triggers the gap check).
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 }))
            {
                var log = storage.OpenStream("gap");
                log.Append("g"u8, ReadOnlySpan<byte>.Empty, new byte[60]); // 40+1+60=101 -> 104
                log.Append("g"u8, ReadOnlySpan<byte>.Empty, new byte[60]); // rolls to seg1
                log.Append("g"u8, ReadOnlySpan<byte>.Empty, new byte[60]); // rolls to seg2
                log.Commit();
                Assert.Equal(3, log.SegmentCount);
            }
            // release the log handle by disposing storage above; now delete the middle segment
            File.Delete(SegPath(dir, "gap", 1));
            Assert.Throws<CorruptSegmentException>(() =>
            {
                using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 });
                storage.OpenStream("gap");
            });
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ retention + cursors
    [Fact]
    public void Retention_DeletesOldestSealedOnly_ClampsCursorAndReportsSkipped()
    {
        string dir = NewDataDir();
        const int segmentBytes = 256;
        try
        {
            byte[] Payload(int i) => Enumerable.Repeat((byte)(i + 1), 60).ToArray(); // record len 104

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = segmentBytes }))
            {
                var log = storage.OpenStream("ret");
                for (int i = 0; i < 4; i++)
                    log.Append("s"u8, ReadOnlySpan<byte>.Empty, Payload(i), timestampUnixMs: i);
                log.Commit();
                Assert.Equal(4, log.SegmentCount);
                Assert.Equal(1UL, log.FirstSeq);
                Assert.Equal(4UL, log.LastSeq);
                Assert.Equal(4 * segmentBytes, 4 * log.SegmentBytes);

                RetentionResult r = log.EnforceRetention(maxSegments: 2, maxBytes: null);
                Assert.Equal(2, r.DeletedSegments);
                Assert.Equal(3UL, r.FirstSeq); // oldest surviving segment (seq 3) starts at 3
                Assert.Equal(2, log.SegmentCount);
                Assert.False(File.Exists(SegPath(dir, "ret", 0)));
                Assert.False(File.Exists(SegPath(dir, "ret", 1)));
                Assert.True(File.Exists(SegPath(dir, "ret", 2)));
                Assert.True(File.Exists(SegPath(dir, "ret", 3)));
                Assert.Null(log.ReadRecordAt(1));
                Assert.Null(log.ReadRecordAt(2));
                Assert.Equal(3UL, log.ReadRecordAt(3)!.Seq);
                Assert.Equal(4UL, log.ReadRecordAt(4)!.Seq);

                // maxBytes: keep at most 1 segment (256 bytes)
                RetentionResult r2 = log.EnforceRetention(maxSegments: null, maxBytes: segmentBytes);
                Assert.Equal(1, r2.DeletedSegments);
                Assert.Equal(4UL, r2.FirstSeq);
                Assert.Equal(1, log.SegmentCount);
                Assert.Null(log.ReadRecordAt(3));
                Assert.NotNull(log.ReadRecordAt(4));

                // never deletes the active segment even with an absurd budget
                RetentionResult r3 = log.EnforceRetention(maxSegments: 1, maxBytes: 1);
                Assert.Equal(0, r3.DeletedSegments);
                Assert.Equal(1, log.SegmentCount);

                // appending after retention rolls to segment index 4 and continues seq 5
                ulong seq5 = log.Append("s"u8, ReadOnlySpan<byte>.Empty, Payload(4), timestampUnixMs: 5);
                Assert.Equal(5UL, seq5);
                Assert.Equal(2, log.SegmentCount);
                Assert.True(File.Exists(SegPath(dir, "ret", 4)));
                Assert.Equal(5UL, log.ReadRecordAt(5)!.Seq);
                Assert.Equal(4UL, log.ReadRecordAt(4)!.Seq);
                log.Commit();
            }

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = segmentBytes }))
            {
                var log = storage.OpenStream("ret");
                Assert.Equal(4UL, log.FirstSeq);
                Assert.Equal(5UL, log.LastSeq);
                Assert.NotNull(log.ReadRecordAt(5));
                Assert.Null(log.ReadRecordAt(3));

                // cursor clamp to the new firstSeq (floor = firstSeq - 1)
                ConsumerCursorStore.WriteCursorAtomic(dir, "ret", "reader", 2);
                CursorRead clamped = ConsumerCursorStore.ReadCursorClamped(dir, "ret", "reader", log.FirstSeq);
                Assert.Equal(3UL, clamped.AckSeq);
                Assert.Equal(1UL, clamped.Skipped); // past cursor: seq 3 (firstSeq=4 -> floor 3)
                // clamping is a read-side view (the raw cursor stays until the consumer re-acks)
                Assert.Equal(2UL, ConsumerCursorStore.ReadCursor(dir, "ret", "reader"));

                ConsumerCursorStore.WriteCursorAtomic(dir, "ret", "reader", 5);
                CursorRead upToDate = ConsumerCursorStore.ReadCursorClamped(dir, "ret", "reader", log.FirstSeq);
                Assert.Equal(5UL, upToDate.AckSeq);
                Assert.Equal(0UL, upToDate.Skipped);

                CursorRead missing = ConsumerCursorStore.ReadCursorClamped(dir, "ret", "nobody", 4);
                Assert.Equal(3UL, missing.AckSeq);
                Assert.Equal(3UL, missing.Skipped); // seqs 1..3 were removed before any ack
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public void CursorStore_WritesAtomically_LeavesNoTempFiles_AndRejectsBadContent()
    {
        string dir = NewDataDir();
        try
        {
            string cursorPath = ConsumerCursorStore.CursorPath(dir, "DRAW", "viewer-1");
            Assert.EndsWith(Path.Combine("consumers", "DRAW", "viewer-1.cur"), cursorPath);
            Assert.EndsWith(Path.Combine("consumers", "DRAW", "viewer-1.json"),
                ConsumerCursorStore.DefinitionPath(dir, "DRAW", "viewer-1"));

            ConsumerCursorStore.WriteCursorAtomic(dir, "DRAW", "viewer-1", 0x0102030405060708UL);
            byte[] bytes = File.ReadAllBytes(cursorPath);
            Assert.Equal(ConsumerCursorStore.CursorFileBytes, bytes.Length);
            Assert.Equal(ConsumerCursorStore.CursorMagic, BinaryPrimitives.ReadUInt32LittleEndian(bytes));
            Assert.Equal(ConsumerCursorStore.CursorVersion, BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(4, 4)));
            Assert.Equal(0x0102030405060708UL, ConsumerCursorStore.ReadCursor(dir, "DRAW", "viewer-1"));
            Assert.Equal(0UL, ConsumerCursorStore.ReadCursor(dir, "DRAW", "missing"));

            // overwrite must replace atomically and leave the consumer directory clean
            ConsumerCursorStore.WriteCursorAtomic(dir, "DRAW", "viewer-1", 99);
            Assert.Equal(99UL, ConsumerCursorStore.ReadCursor(dir, "DRAW", "viewer-1"));
            string consumerDir = Path.GetDirectoryName(cursorPath)!;
            Assert.Equal(new[] { "viewer-1.cur" },
                Directory.GetFiles(consumerDir).Select(f => Path.GetFileName(f)!).ToArray());

            // invalid content throws instead of silently resetting a durable consumer
            File.WriteAllBytes(cursorPath, [1, 2, 3]);
            Assert.Throws<InvalidDataException>(() => ConsumerCursorStore.ReadCursor(dir, "DRAW", "viewer-1"));

            // names are validated before any path is constructed
            Assert.Throws<ArgumentException>(() =>
                ConsumerCursorStore.WriteCursorAtomic(dir, "../evil", "c", 1));
            Assert.Throws<ArgumentException>(() =>
                ConsumerCursorStore.WriteCursorAtomic(dir, "DRAW", "a/b", 1));
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public void OpenStream_RejectsInvalidNames_AndEmptyExistingStreamDirGetsSegment0()
    {
        string dir = NewDataDir();
        try
        {
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 256 }))
            {
                Assert.Throws<ArgumentException>(() => storage.OpenStream("../evil"));
                Assert.Throws<ArgumentException>(() => storage.OpenStream("a/b"));
                Assert.Empty(storage.OpenStreamNames());

                // pre-existing empty stream directory is treated as a fresh stream
                Directory.CreateDirectory(Path.Combine(storage.StreamsDirectory, "empty"));
                var log = storage.OpenStream("empty");
                Assert.Equal(1, log.SegmentCount);
                Assert.True(File.Exists(SegPath(dir, "empty", 0)));
                Assert.Equal(["empty"], storage.OpenStreamNames());
            }
        }
        finally { Cleanup(dir); }
    }
}
