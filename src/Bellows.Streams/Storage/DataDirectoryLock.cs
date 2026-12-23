namespace Bellows.Streams.Storage;

/// <summary>Exclusive process lock for a Streams data directory: <c>&lt;dataDir&gt;/bstreams.lock</c>
/// held as a <see cref="FileStream"/> with <see cref="FileShare.None"/> (the same OS-drops-it-on-exit
/// idiom as bell's serve lock). On Windows/<see cref="System.IO.IOException"/> when held, callers map
/// <see cref="DataDirectoryLockedException"/> to exit code 3.</summary>
public sealed class DataDirectoryLock : IDisposable
{
    private FileStream? _stream;
    public string DataDirectory { get; }
    public string LockPath { get; }

    private DataDirectoryLock(string dataDirectory, string lockPath, FileStream stream)
    {
        DataDirectory = dataDirectory;
        LockPath = lockPath;
        _stream = stream;
    }

    public static DataDirectoryLock Acquire(string dataDirectory)
    {
        if (string.IsNullOrWhiteSpace(dataDirectory))
            throw new ArgumentException("data directory required", nameof(dataDirectory));
        string dir = Path.GetFullPath(dataDirectory);
        Directory.CreateDirectory(dir);
        string lockPath = Path.Combine(dir, StorageFormat.LockFileName);
        FileStream? fs = null;
        try
        {
            fs = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
            // Best-effort holder diagnostics; the OS lock itself is the authority.
            try
            {
                fs.SetLength(0);
                using var w = new StreamWriter(fs, leaveOpen: true);
                w.Write($"pid={Environment.ProcessId} started={DateTimeOffset.UtcNow:O}\n");
                w.Flush();
                fs.Flush(true);
            }
            catch (IOException)
            {
            }
            return new DataDirectoryLock(dir, lockPath, fs);
        }
        catch (IOException ex)
        {
            fs?.Dispose();
            throw new DataDirectoryLockedException(
                $"data directory lock is already held: {lockPath} ({ex.Message})");
        }
        catch
        {
            fs?.Dispose();
            throw;
        }
    }

    public void Dispose()
    {
        var stream = Interlocked.Exchange(ref _stream, null);
        if (stream is null) return;
        stream.Dispose(); // releases the OS lock
        try { File.Delete(LockPath); } catch { /* best effort — next start truncates anyway */ }
    }
}
