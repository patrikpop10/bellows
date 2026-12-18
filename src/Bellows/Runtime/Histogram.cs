using System.Diagnostics;
using System.Text;

namespace Bellows.Runtime;

/// <summary>
/// B15 fixed-bucket latency histogram: power-of-two µs buckets, interlocked increment — no
/// locks, no allocations after construction, bounded (24 buckets ≈ 1 µs … 8.4 s). Reads are
/// advisory snapshots (counters are eventually-consistent across writers, same class as the
/// rest of <see cref="ServerStats"/>). Percentiles are bucket-approximate by construction —
/// enough for /varz and soak diffing, not for litigation.
/// </summary>
public sealed class FixedHistogram
{
    private const int Buckets = 24; // upper edge of bucket i: 2^i microseconds
    private readonly long[] _counts = new long[Buckets];
    private long _total;
    private readonly double _nsPerTick = 1_000_000_000.0 / Stopwatch.Frequency;

    public void RecordTick(long startTimestamp)
    {
        double us = (Stopwatch.GetTimestamp() - startTimestamp) * _nsPerTick / 1000.0;
        // bucket = ceil(log2(us)), clamped; values < 1 µs land in bucket 0. Simple, provably
        // monotone; the bit-twiddle version fumbled exact powers of two — not worth the 5 ns.
        int b = us < 1 ? 0 : (int)Math.Ceiling(Math.Log2(us));
        if (b >= Buckets) b = Buckets - 1;
        Interlocked.Increment(ref _counts[b]);
        Interlocked.Increment(ref _total);
    }

    public long Total => Volatile.Read(ref _total);

    /// <summary>Approximate percentile in µs (upper edge of the bucket containing rank p).</summary>
    public double PercentileUs(double p)
    {
        long total = Volatile.Read(ref _total);
        if (total == 0)
            return 0;
        long rank = Math.Max(1, (long)(total * p));
        long cum = 0;
        for (int i = 0; i < Buckets; i++)
        {
            cum += Volatile.Read(ref _counts[i]);
            if (cum >= rank)
                return 1L << i;
        }
        return 1L << (Buckets - 1);
    }

    public string ToJson()
    {
        var sb = new StringBuilder(256);
        sb.Append("{\"buckets_us\":[");
        for (int i = 0; i < Buckets; i++)
        {
            if (i > 0) sb.Append(',');
            sb.Append(1L << i);
        }
        sb.Append("],\"counts\":[");
        for (int i = 0; i < Buckets; i++)
        {
            if (i > 0) sb.Append(',');
            sb.Append(Volatile.Read(ref _counts[i]));
        }
        sb.Append("],\"total\":").Append(Total)
          .Append(",\"p50_us\":").Append(PercentileUs(0.50).ToString("F0"))
          .Append(",\"p99_us\":").Append(PercentileUs(0.99).ToString("F0"))
          .Append('}');
        return sb.ToString();
    }
}
