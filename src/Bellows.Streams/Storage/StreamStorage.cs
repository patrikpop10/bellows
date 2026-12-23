using System.Buffers.Binary;
using System.Globalization;

namespace Bellows.Streams.Storage;

/// <summary>Options for opening a Streams data directory.</summary>
public sealed record StorageOptions
{
    public int SegmentBytes { get; init; } = StorageFormat.DefaultSegmentBytes;
}

/// <summary>Owns a data directory: acquires <c>bstreams.lock</c> (exit-3 idiom for callers on
/// <see cref="DataDirectoryLockedException"/>), creates the streams/consumers directories and
/// opens/creates stream logs. Disposing closes every open segment map and releases the lock.</summary>
public sealed class StreamStorage : IDisposable
{
    private readonly StorageOptions _options;
    private readonly DataDirectoryLock _lockHandle;
    private readonly Dictionary<string, StreamLog> _streams = [];
    private readonly object _gate = new();
    private bool _disposed;

    public string DataDirectory { get; }
    public string StreamsDirectory { get; }
    public string ConsumersDirectory { get; }
    public string LockPath => _lockHandle.LockPath;

    private StreamStorage(string dataDirectory, string streamsDirectory, string consumersDirectory,
        StorageOptions options, DataDirectoryLock lockHandle)
    {
        DataDirectory = dataDirectory;
        StreamsDirectory = streamsDirectory;
        ConsumersDirectory = consumersDirectory;
        _options = options;
        _lockHandle = lockHandle;
    }

    /// <summary>Open (or create) a data directory, holding its exclusive lock until disposed.
    /// Throws <see cref="DataDirectoryLockedException"/> if another holder owns the lock.</summary>
    public static StreamStorage Open(string dataDirectory, StorageOptions? options = null)
    {
        options ??= new StorageOptions();
        StorageFormat.ValidateSegmentBytes(options.SegmentBytes);
        DataDirectoryLock? lockHandle = DataDirectoryLock.Acquire(dataDirectory);
        try
        {
            string root = lockHandle.DataDirectory;
            string streams = Path.Combine(root, StorageFormat.StreamsDirName);
            string consumers = Path.Combine(root, StorageFormat.ConsumersDirName);
            Directory.CreateDirectory(streams);
            Directory.CreateDirectory(consumers);
            return new StreamStorage(root, streams, consumers, options, lockHandle);
        }
        catch
        {
            lockHandle.Dispose();
            throw;
        }
    }

    /// <summary>Open an existing stream directory (scanning/recovering segments) or create a new
    /// one with one empty segment. <paramref name="segmentBytes"/> applies only when creating a
    /// new stream; existing segments keep the fixed size they were created with.</summary>
    public StreamLog OpenStream(string name, int? segmentBytes = null)
    {
        StorageFormat.ValidateName(name, "stream");
        if (segmentBytes is int requested)
            StorageFormat.ValidateSegmentBytes(requested);

        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_streams.TryGetValue(name, out StreamLog? existing))
                return existing;

            string dir = Path.Combine(StreamsDirectory, name);
            var segments = new List<Segment>();
            try
            {
                var found = new List<(ulong Index, string Path)>();
                if (Directory.Exists(dir))
                {
                    foreach (string file in Directory.GetFiles(dir))
                    {
                        string fileName = Path.GetFileName(file);
                        if (!fileName.StartsWith("seg-", StringComparison.Ordinal))
                            continue; // ignore unrelated files (e.g. leftover temp files)
                        if (!StorageFormat.TryParseSegmentFileName(fileName, out ulong index))
                            throw new CorruptSegmentException($"invalid segment file name: {fileName}");
                        found.Add((index, file));
                    }
                }

                if (found.Count > 0)
                {
                    found.Sort((a, b) => a.Index.CompareTo(b.Index));
                    for (int i = 1; i < found.Count; i++)
                    {
                        if (found[i].Index != found[i - 1].Index + 1)
                            throw new CorruptSegmentException(
                                $"stream '{name}': missing segment between {found[i - 1].Index} and {found[i].Index}");
                    }
                    foreach ((ulong index, string path) in found)
                        segments.Add(Segment.Open(path, index));

                    for (int i = 1; i < segments.Count; i++)
                    {
                        Segment prev = segments[i - 1];
                        Segment cur = segments[i];
                        if (prev.Offsets.Count == 0)
                            throw new CorruptSegmentException(
                                $"stream '{name}': sealed segment {prev.Index} is empty");
                        if (cur.FirstSeq != prev.LastSeq + 1)
                            throw new CorruptSegmentException(
                                $"stream '{name}': sequence gap between segment {prev.Index} (last {prev.LastSeq}) " +
                                $"and segment {cur.Index} (first {cur.FirstSeq})");
                    }
                    // Last segment may be an empty active segment created right before a crash.
                    for (int i = 0; i < segments.Count - 1; i++)
                    {
                        if (segments[i].Size != segments[^1].Size)
                            throw new CorruptSegmentException(
                                $"stream '{name}': segment sizes differ ({segments[i].Size} vs {segments[^1].Size})");
                    }
                }
                else
                {
                    int size = segmentBytes ?? _options.SegmentBytes;
                    StorageFormat.ValidateSegmentBytes(size);
                    Directory.CreateDirectory(dir);
                    string path = Path.Combine(dir, StorageFormat.SegmentFileName(0));
                    long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                    segments.Add(Segment.Create(path, 0, 1, size, nowMs));
                }
            }
            catch
            {
                foreach (Segment seg in segments)
                    seg.Dispose();
                throw;
            }

            int segBytes = segments[^1].Size;
            var log = new StreamLog(name, dir, segments, segBytes);
            _streams[name] = log;
            return log;
        }
    }

    public IReadOnlyList<string> OpenStreamNames()
    {
        lock (_gate)
        {
            var names = new List<string>(_streams.Keys);
            names.Sort(StringComparer.Ordinal);
            return names;
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            foreach (StreamLog stream in _streams.Values)
            {
                try { stream.Dispose(); } catch { /* best effort during shutdown */ }
            }
            _streams.Clear();
        }
        _lockHandle.Dispose();
    }
}

/// <summary>Result of reading a durable consumer cursor with retention clamping.</summary>
public readonly record struct CursorRead(ulong AckSeq, ulong Skipped);

/// <summary>Durable consumer cursor file (<c>consumers/&lt;STREAM&gt;/&lt;NAME&gt;.cur</c>):
/// 16 bytes = magic "BSC1" u32 LE, version u32 LE, ackSeq u64 LE. Writes go through a temp file in
/// the same directory plus <c>File.Move(overwrite: true)</c> so a crash never leaves a torn cursor.
/// Ephemeral consumers never call this store (docs/STREAMS.md §4.1).</summary>
public static class ConsumerCursorStore
{
    public const uint CursorMagic = 0x31435342; // "BSC1" little-endian
    public const uint CursorVersion = 1;
    public const int CursorFileBytes = 16;

    public static string ConsumerDirectory(string dataDirectory, string stream)
    {
        StorageFormat.ValidateName(stream, "stream");
        return Path.Combine(Path.GetFullPath(dataDirectory), StorageFormat.ConsumersDirName, stream);
    }

    public static string DefinitionPath(string dataDirectory, string stream, string consumer)
    {
        StorageFormat.ValidateName(consumer, "consumer");
        return Path.Combine(ConsumerDirectory(dataDirectory, stream),
            consumer + ".json");
    }

    public static string CursorPath(string dataDirectory, string stream, string consumer)
    {
        StorageFormat.ValidateName(consumer, "consumer");
        return Path.Combine(ConsumerDirectory(dataDirectory, stream),
            consumer + ".cur");
    }

    /// <summary>Read the raw ackSeq (0 when the cursor file does not exist). Invalid content throws
    /// <see cref="InvalidDataException"/> rather than silently resetting the consumer.</summary>
    public static ulong ReadCursor(string dataDirectory, string stream, string consumer)
    {
        string path = CursorPath(dataDirectory, stream, consumer);
        if (!File.Exists(path))
            return 0;
        byte[] bytes;
        try
        {
            bytes = File.ReadAllBytes(path);
        }
        catch (IOException ex)
        {
            throw new InvalidDataException($"cursor unreadable: {path} ({ex.Message})", ex);
        }
        if (bytes.Length != CursorFileBytes)
            throw new InvalidDataException($"cursor {path}: expected {CursorFileBytes} bytes, got {bytes.Length}");
        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(bytes);
        uint version = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(4, 4));
        if (magic != CursorMagic || version != CursorVersion)
            throw new InvalidDataException($"cursor {path}: bad magic/version");
        return BinaryPrimitives.ReadUInt64LittleEndian(bytes.AsSpan(8, 8));
    }

    /// <summary>Read the cursor clamped to a stream's current <paramref name="firstSeq"/>: the
    /// clamped cursor is never below <c>firstSeq - 1</c> and <c>Skipped</c> reports how many
    /// records retention removed past the old cursor.</summary>
    public static CursorRead ReadCursorClamped(string dataDirectory, string stream, string consumer, ulong firstSeq)
    {
        if (firstSeq == 0) throw new ArgumentOutOfRangeException(nameof(firstSeq));
        ulong raw = ReadCursor(dataDirectory, stream, consumer);
        ulong floor = firstSeq - 1;
        if (raw < floor)
            return new CursorRead(floor, floor - raw);
        return new CursorRead(raw, 0);
    }

    /// <summary>Atomically persist ackSeq: write temp file (fsync) then rename over the target.</summary>
    public static void WriteCursorAtomic(string dataDirectory, string stream, string consumer, ulong ackSeq)
    {
        string path = CursorPath(dataDirectory, stream, consumer);
        string dir = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(dir);

        byte[] bytes = new byte[CursorFileBytes];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, CursorMagic);
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(4, 4), CursorVersion);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(8, 8), ackSeq);

        string tmp = Path.Combine(dir,
            "." + consumer + "." + Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture) + ".tmp");
        try
        {
            using (var fs = new FileStream(tmp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                fs.Write(bytes, 0, bytes.Length);
                fs.Flush(true);
            }
            File.Move(tmp, path, overwrite: true);
        }
        catch
        {
            try { File.Delete(tmp); } catch { /* best effort */ }
            throw;
        }
    }
}
