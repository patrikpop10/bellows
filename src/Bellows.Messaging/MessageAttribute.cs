namespace Bellows.Messaging;

/// <summary>
/// Marks a partial type as a transport message bound to a BWP subject pattern
/// (docs/MESSAGING.md §4). Subscribe-side the topic may carry wildcards (<c>*</c> whole-token,
/// <c>&gt;</c> trailing tail); publish-side the subject is always an explicit concrete string
/// (decided D-2 — the generator rejects pattern topics in publish-typed helpers, BELLM003).
/// The companion source generator (Bellows.Messaging.Generators) implements <see cref="IMessageShape{T}"/>
/// for the type — the attribute alone declares intent, the generator does the binding.
/// </summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, AllowMultiple = false, Inherited = false)]
public sealed class MessageAttribute(string topic) : Attribute
{
    /// <summary>Subject or subject pattern (§ PROTOCOL.md token grammar, validated by
    /// <see cref="TopicGrammar"/> at build time and by the builder at registration time).</summary>
    public string Topic { get; } = topic ?? throw new ArgumentNullException(nameof(topic));

    /// <summary>Schema stamp carried in the message preamble — consumer mismatch is observable,
    /// never silent (§4.3). Bump when the wire shape of the type changes.</summary>
    public ushort Version { get; set; } = 1;
}

/// <summary>
/// BWP subject-pattern grammar (shared truth with the generator's copy): dot-separated tokens,
/// each of <c>[A-Za-z0-9_-]+</c> or the wildcard tokens <c>*</c> (exactly one level) and
/// <c>&gt;</c> (tail, only legal as the final token). Mirrors the server's interning rules.
/// </summary>
public static class TopicGrammar
{
    public static bool IsValid(string topic, bool allowWildcard = true)
    {
        if (topic.Length == 0)
            return false;
        int i = 0;
        while (i < topic.Length)
        {
            int start = i;
            while (i < topic.Length && topic[i] != '.')
                i++;
            int len = i - start;
            if (len == 0)
                return false; // empty token (including leading/trailing dot)
            bool isTokenWildcard = topic[start] == '*' || topic[start] == '>';
            if (isTokenWildcard && len != 1)
                return false; // '*'/'>' are whole tokens, never prefixes
            if (isTokenWildcard && !allowWildcard)
                return false;
            if (!isTokenWildcard)
            {
                for (int j = start; j < start + len; j++)
                {
                    char c = topic[j];
                    if (!(char.IsAsciiLetterOrDigit(c) || c == '-' || c == '_'))
                        return false;
                }
            }
            if (topic[start] == '>' && i != topic.Length)
                return false; // '>' must be the final token
            if (i < topic.Length)
            {
                i++; // skip '.'
                if (i == topic.Length)
                    return false; // trailing dot = empty final token
            }
        }
        return true;
    }
}
