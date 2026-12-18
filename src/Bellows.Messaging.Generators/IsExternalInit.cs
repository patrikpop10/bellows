// netstandard2.0 polyfill: record init accessors need this modreq type; Roslyn's own analyzer
// templates ship the same three lines. Do not consume — compiler plumbing only.
namespace System.Runtime.CompilerServices
{
    internal static class IsExternalInit
    {
    }
}
