using System.Linq;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bellows.Messaging.Generators;

/// <summary>
/// The <c>[Message]</c> binding (docs/MESSAGING.md §4): for every top-level non-generic partial
/// type, emits the <see cref="IMessageCodec{T}"/> implementation (topic + schema constants,
/// MessageCodec framing calls with the concrete type — static everything, zero reflection) and
/// the <c>[ModuleInitializer]</c> registry entry. Validation runs first: BELLM001 (not partial),
/// BELLM002 (no [MemoryPackable] — D-3 default codec), BELLM004 (bad topic), BELLM005
/// (generic/nested — P1 scope). BELLM003 (wildcard in publish position) is checked at
/// registration runtime in P2, where publish call sites exist.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class MessageGenerator : IIncrementalGenerator
{
    private const string MessageAttrName = "Bellows.Messaging.MessageAttribute";
    private const string MemoryPackableAttrName = "MemoryPack.MemoryPackableAttribute";

    private static readonly DiagnosticDescriptor MustBePartial = new(
        "BELLM001", "[Message] types must be partial",
        "Type '{0}' carries [Message] but is not declared partial - the source generator cannot bind it",
        "Bellows.Messaging", DiagnosticSeverity.Error, true);

    private static readonly DiagnosticDescriptor NeedsMemoryPackable = new(
        "BELLM002", "[Message] types must also carry [MemoryPackable]",
        "Type '{0}' has no [MemoryPackable] - its serializer would fall back to the reflection resolver, violating the zero-reflection rule (docs/MESSAGING.md D-3)",
        "Bellows.Messaging", DiagnosticSeverity.Error, true);

    private static readonly DiagnosticDescriptor BadTopic = new(
        "BELLM004", "[Message] topic violates the BWP subject grammar",
        "Topic '{1}' on type '{0}' is not a valid BWP subject pattern (dot-separated ASCII [A-Za-z0-9_-] tokens; '*' whole-token; '>' only as the final token)",
        "Bellows.Messaging", DiagnosticSeverity.Error, true);

    private static readonly DiagnosticDescriptor UnsupportedShape = new(
        "BELLM005", "[Message] type shape not supported",
        "Type '{0}' is generic or nested - P1 binds top-level non-generic types only (docs/MESSAGING.md §7)",
        "Bellows.Messaging", DiagnosticSeverity.Error, true);

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        // Location objects make the pipeline non-equatable — fine for registration-time volume,
        // revisit if a build shows generator cache misses (§5 budgets govern runtime, not here).
        var messages = context.SyntaxProvider
            .ForAttributeWithMetadataName(
                MessageAttrName,
                predicate: static (node, _) => node is TypeDeclarationSyntax,
                transform: static (gctx, _) =>
                {
                    var symbol = (INamedTypeSymbol)gctx.TargetSymbol;
                    var node = (TypeDeclarationSyntax)gctx.TargetNode;
                    AttributeData? attr = symbol.GetAttributes()
                        .FirstOrDefault(a => a.AttributeClass?.ToDisplayString() == MessageAttrName);
                    string? topic = attr is { ConstructorArguments.Length: 1 }
                        ? attr.ConstructorArguments[0].Value as string
                        : null;
                    ushort version = 1;
                    if (attr is not null)
                    {
                        TypedConstant named = attr.NamedArguments
                            .FirstOrDefault(kvp => kvp.Key == "Version").Value;
                        if (named.Value is ushort v) version = v;
                    }
                    bool isPartial = false;
                    foreach (SyntaxToken m in node.Modifiers)
                        if (m.IsKind(SyntaxKind.PartialKeyword)) { isPartial = true; break; }
                    bool hasMemoryPackable = symbol.GetAttributes()
                        .Any(a => a.AttributeClass?.ToDisplayString() == MemoryPackableAttrName);
                    string keyword = node.Kind() switch
                    {
                        SyntaxKind.RecordDeclaration => "record",
                        SyntaxKind.RecordStructDeclaration => "record struct",
                        SyntaxKind.StructDeclaration => "struct",
                        _ => "class",
                    };
                    bool unsupported = symbol.IsGenericType
                        || symbol.ContainingSymbol is INamedTypeSymbol
                        || node.TypeParameterList?.Parameters.Count > 0;
                    return new Bound(
                        symbol.ToDisplayString(),
                        symbol.ContainingNamespace.IsGlobalNamespace ? null : symbol.ContainingNamespace.ToDisplayString(),
                        symbol.Name,
                        keyword,
                        topic,
                        version,
                        isPartial,
                        hasMemoryPackable,
                        unsupported,
                        node.GetLocation());
                })
            .Collect();

        context.RegisterSourceOutput(messages, static (spc, batch) =>
        {
            foreach (Bound m in batch)
            {
                bool bad = false;
                if (!m.IsPartial)
                {
                    spc.ReportDiagnostic(Diagnostic.Create(MustBePartial, m.Location, m.Display));
                    bad = true;
                }
                if (m.Topic is null || !IsValidTopic(m.Topic))
                {
                    spc.ReportDiagnostic(Diagnostic.Create(BadTopic, m.Location, m.Display, m.Topic ?? "<missing>"));
                    bad = true;
                }
                if (m.Unsupported)
                {
                    spc.ReportDiagnostic(Diagnostic.Create(UnsupportedShape, m.Location, m.Display));
                    bad = true;
                }
                if (m.Topic is not null && IsValidTopic(m.Topic) && !m.HasMemoryPackable)
                {
                    // only nag about the codec when the rest of the declaration is otherwise bindable
                    spc.ReportDiagnostic(Diagnostic.Create(NeedsMemoryPackable, m.Location, m.Display));
                    bad = true;
                }
                if (bad)
                    continue; // no partial emission for broken bindings — the error is the feature
                spc.AddSource($"{m.Display.Replace('.', '_')}.Message.g.cs", Source(m));
            }
        });
    }

    private static string Source(Bound m)
    {
        var sb = new StringBuilder();
        sb.Append("""
            // <auto-generated/>
            // Generated by Bellows.Messaging.Generators (docs/MESSAGING.md §4). Do not edit.
            #nullable enable

            """);
        string self = m.Name; // same declaration scope, unqualified name is enough
        if (m.Namespace is not null)
            sb.Append("namespace ").Append(m.Namespace).AppendLine(";\n");
        sb.Append("partial ").Append(m.Keyword).Append(' ').Append(self)
            .AppendLine(" : global::Bellows.Messaging.IMessageCodec<SELF>");
        sb.Append("{\n");
        sb.Append("""
                /// <summary>Topic pattern bound from [Message] at compile time.</summary>
                public static string TopicPattern => "TOPIC";

                /// <summary>Wire schema stamp from [Message]; consumers see SchemaMismatchException on skew.</summary>
                public static ushort SchemaVersion => VERSION;

                /// <summary>Initial-capacity hint (see Bellows.Messaging.IMessageCodec&lt;T&gt; contract).</summary>
                public static int SizeHint(in SELF message) => global::Bellows.Messaging.MessageCodec.SizeHint(in message);

                /// <summary>Framed encode: varint schema | varint length | MemoryPack blob.</summary>
                public static void Write(in SELF message, ref global::Anvil.IO.BinWriter writer) =>
                    global::Bellows.Messaging.MessageCodec.Write(ref writer, VERSION, in message);

                /// <summary>Framed decode; throws SchemaMismatchException when the producer stamped another version.</summary>
                public static SELF Read(ref global::Anvil.IO.BinReader reader) =>
                    global::Bellows.Messaging.MessageCodec.Read<SELF>(ref reader, VERSION);

                [global::System.Runtime.CompilerServices.ModuleInitializer]
                internal static void __BellowsMessageRegistryInit() =>
                    global::Bellows.Messaging.MessageRegistry.Register<SELF>();
            }
            """);
        return sb.ToString()
            .Replace("SELF", self)
            .Replace("VERSION", m.Version.ToString())
            .Replace("TOPIC", Escape(m.Topic!));
    }

    private static string Escape(string topic) => topic.Replace("\\", "\\\\").Replace("\"", "\\\"");

    /// <summary>Generator-side copy of <c>Bellows.Messaging.TopicGrammar</c> — analyzers must not
    /// reference the runtime assembly; the copies are pinned equal by Grammar_Copies_Are_Pinned_Equal.</summary>
    public static bool IsValidTopic(string topic)
    {
        if (topic.Length == 0) return false;
        string[] tokens = topic.Split('.');
        foreach (string token in tokens)
        {
            if (token.Length == 0) return false;
            if (token is "*" or ">") continue;
            foreach (char c in token)
                if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c is '-' or '_'))
                    return false;
        }
        for (int i = 0; i < tokens.Length - 1; i++)
            if (tokens[i] is ">") return false;
        return true;
    }

    private sealed record Bound(
        string Display, string? Namespace, string Name, string Keyword,
        string? Topic, ushort Version, bool IsPartial, bool HasMemoryPackable,
        bool Unsupported, Location Location);
}
