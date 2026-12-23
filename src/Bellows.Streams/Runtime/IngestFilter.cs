namespace Bellows.Streams.Runtime;

/// <summary>Subject filter applied at ingest before anything is queued (docs/STREAMS.md §3):
/// a stream configured with <c>subjects: [">"]</c> matches the broker's own control traffic too
/// (the router has no <c>$</c> filter), so the API prefix, <c>_INBOX.</c> and <c>$SYS.</c> must
/// never be ingested or the sidecar would log its own replies and loop.</summary>
public static class IngestFilter
{
    public const string InboxPrefix = "_INBOX.";
    public const string SysPrefix = "$SYS.";

    public static bool IsReserved(string subject, string apiPrefix)
    {
        return subject.StartsWith(apiPrefix, StringComparison.Ordinal)
               || subject.StartsWith(InboxPrefix, StringComparison.Ordinal)
               || subject.StartsWith(SysPrefix, StringComparison.Ordinal)
               || string.Equals(subject, Storage.StorageFormat.GapSubject, StringComparison.Ordinal);
    }
}
