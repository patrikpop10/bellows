using System.Globalization;

namespace Bellows.Streams.Storage;

/// <summary>Constants, name validation and path naming for the on-disk stream format
/// (docs/STREAMS.md §4). Streams/consumers names are restricted to a single path segment so no
/// config can escape the data directory.</summary>
public static class StorageFormat
{
    public const uint SegmentMagic = 0x31475342; // bytes "BSG1" little-endian
    public const uint RecordMagic = 0x31525342;  // bytes "BSR1" little-endian
    public const uint FormatVersion = 1;

    public const int DefaultSegmentBytes = 64 * 1024 * 1024; // 64 MiB
    public const int MaxSegmentBytes = 1024 * 1024 * 1024;   // 1 GiB (AsSpan casts length to int)
    public const int MinSegmentBytes = 128;                  // header (64) + one minimal padded record

    public const string LockFileName = "bstreams.lock";
    public const string StreamsDirName = "streams";
    public const string ConsumersDirName = "consumers";
    public const string SegmentExtension = ".bst";
    public const string GapSubject = "$STREAM.GAP";

    public const int MaxNameLength = 64;

    /// <summary>Stream / consumer name grammar: <c>^[A-Za-z0-9_-]{1,64}$</c>.</summary>
    public static bool IsValidName(ReadOnlySpan<char> name)
    {
        if (name.Length is < 1 or > MaxNameLength)
            return false;
        for (int i = 0; i < name.Length; i++)
        {
            char c = name[i];
            bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                      || (c >= '0' && c <= '9') || c == '_' || c == '-';
            if (!ok) return false;
        }
        return true;
    }

    public static void ValidateName(string? name, string what)
    {
        if (name is null || !IsValidName(name))
            throw new ArgumentException(
                $"{what} name must match ^[A-Za-z0-9_-]{{1,64}}$ (got {(name is null ? "<null>" : $"'{name}'")})",
                name is null ? what : nameof(name));
    }

    public static void ValidateSegmentBytes(int segmentBytes)
    {
        if (segmentBytes < MinSegmentBytes || segmentBytes > MaxSegmentBytes)
            throw new ArgumentOutOfRangeException(nameof(segmentBytes),
                $"segmentBytes must be in [{MinSegmentBytes}, {MaxSegmentBytes}] (got {segmentBytes})");
        if ((segmentBytes & 7) != 0)
            throw new ArgumentOutOfRangeException(nameof(segmentBytes),
                $"segmentBytes must be 8-byte aligned so record padding stays exact (got {segmentBytes})");
    }

    /// <summary><c>seg-&lt;20-digit index&gt;.bst</c>.</summary>
    public static string SegmentFileName(ulong index) =>
        "seg-" + index.ToString("D20", CultureInfo.InvariantCulture) + SegmentExtension;

    public static bool TryParseSegmentFileName(string fileName, out ulong index)
    {
        index = 0;
        const int prefixLen = 4;              // "seg-"
        const int suffixLen = 4;              // ".bst"
        const int digitLen = 20;
        if (fileName.Length != prefixLen + digitLen + suffixLen) return false;
        if (!fileName.StartsWith("seg-", StringComparison.Ordinal) ||
            !fileName.EndsWith(SegmentExtension, StringComparison.Ordinal))
            return false;
        ReadOnlySpan<char> digits = fileName.AsSpan(prefixLen, digitLen);
        for (int i = 0; i < digits.Length; i++)
            if (digits[i] < '0' || digits[i] > '9') return false;
        return ulong.TryParse(digits, NumberStyles.None, CultureInfo.InvariantCulture, out index);
    }

    public static int RoundUp8(long value) => (int)((value + 7) & ~7L);
}

/// <summary>RecordHeader.RecordFlags bits.</summary>
public static class RecordFlags
{
    public const uint None = 0;
    /// <summary>Engine-generated gap marker on broker reconnect (subject <c>$STREAM.GAP</c>).</summary>
    public const uint Gap = 1;
}

/// <summary>Thrown when an existing segment file fails header/record integrity checks.</summary>
public sealed class CorruptSegmentException(string message) : IOException(message);

/// <summary>Thrown when a record cannot fit in a segment even when empty.</summary>
public sealed class RecordTooLargeException(string message) : ArgumentException(message);

/// <summary>Thrown by <see cref="DataDirectoryLock.Acquire"/> when another process holds the lock.</summary>
public sealed class DataDirectoryLockedException(string message) : IOException(message);
