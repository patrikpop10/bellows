namespace Bellows.Streams.Config;

/// <summary>Pure token-level wildcard matching for Bellows subjects (docs/STREAMS.md §3):
/// '.' separates tokens; <c>*</c> matches exactly one token; <c>&gt;</c> is only legal as the last
/// token and matches ONE OR MORE remaining tokens (matching the broker router's "&gt; eats ≥1
/// tokens" rule). Used for config pattern validation, the pairwise non-overlap check inside a
/// stream, and consumer filterSubject matching.</summary>
public static class SubjectPatterns
{
    public static string[] Validate(string? pattern)
    {
        if (pattern is null)
            throw new ArgumentException("subject pattern must not be null", nameof(pattern));
        if (pattern.Length == 0)
            throw new ArgumentException("subject pattern must not be empty", nameof(pattern));
        string[] tokens = pattern.Split('.');
        for (int i = 0; i < tokens.Length; i++)
        {
            string token = tokens[i];
            if (token.Length == 0)
                throw new ArgumentException($"subject pattern '{pattern}' contains an empty token", nameof(pattern));
            if (token == ">" && i != tokens.Length - 1)
                throw new ArgumentException($"subject pattern '{pattern}': '>' must be the last token", nameof(pattern));
        }
        return tokens;
    }

    public static bool IsValid(string? pattern)
    {
        if (string.IsNullOrEmpty(pattern)) return false;
        string[] tokens = pattern.Split('.');
        for (int i = 0; i < tokens.Length; i++)
        {
            string token = tokens[i];
            if (token.Length == 0) return false;
            if (token == ">" && i != tokens.Length - 1) return false;
        }
        return true;
    }

    /// <summary>True when some concrete subject is matched by both patterns. Patterns must be
    /// valid (call <see cref="Validate"/> first); throws <see cref="ArgumentException"/> otherwise.</summary>
    public static bool Overlaps(string patternA, string patternB) =>
        OverlapsTokens(Validate(patternA), Validate(patternB));

    public static bool OverlapsTokens(string[] a, string[] b)
    {
        ValidateTokens(a);
        ValidateTokens(b);
        bool aGt = a[^1] == ">";
        bool bGt = b[^1] == ">";
        int aPrefix = aGt ? a.Length - 1 : a.Length;
        int bPrefix = bGt ? b.Length - 1 : b.Length;

        // Length ranges: exact pattern = [len, len]; trailing '>' requires ≥ len tokens (prefix + ≥1).
        int aMin = a.Length;
        int bMin = b.Length;
        int aMax = aGt ? int.MaxValue : a.Length;
        int bMax = bGt ? int.MaxValue : b.Length;
        int minCommon = Math.Max(aMin, bMin);
        int maxCommon = Math.Min(aMax, bMax);
        if (minCommon > maxCommon) return false;

        int commonPrefix = Math.Min(aPrefix, bPrefix);
        for (int i = 0; i < commonPrefix; i++)
        {
            string x = a[i];
            string y = b[i];
            if (x != "*" && y != "*" && x != y)
                return false;
        }
        return true;
    }

    private static void ValidateTokens(string[] tokens)
    {
        if (tokens.Length == 0)
            throw new ArgumentException("subject pattern must not be empty");
        for (int i = 0; i < tokens.Length; i++)
        {
            string token = tokens[i];
            if (string.IsNullOrEmpty(token))
                throw new ArgumentException("subject pattern contains an empty token");
            if (token == ">" && i != tokens.Length - 1)
                throw new ArgumentException("subject pattern: '>' must be the last token");
        }
    }

    /// <summary>True when concrete <paramref name="subject"/> matches wildcard pattern.</summary>
    public static bool Matches(string pattern, string subject)
    {
        string[] p = Validate(pattern);
        string[] s = subject.Split('.');
        bool gt = p[^1] == ">";
        int prefix = gt ? p.Length - 1 : p.Length;
        if (gt)
        {
            if (s.Length < p.Length) return false; // '>' eats at least one token after the prefix
        }
        else
        {
            if (s.Length != p.Length) return false;
        }
        for (int i = 0; i < prefix; i++)
        {
            string pt = p[i];
            if (pt != "*" && pt != s[i]) return false;
        }
        return true;
    }
}
