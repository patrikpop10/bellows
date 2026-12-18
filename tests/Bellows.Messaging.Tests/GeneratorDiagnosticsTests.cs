using System.Collections.Immutable;
using Bellows.Messaging.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Bellows.Messaging.Tests;

/// <summary>
/// In-proc driver tests for the binding diagnostics (P1 gate: "BELLM diagnostics tested").
/// The generator runs over synthetic source; only diagnostics and generated text are asserted —
/// full compile semantics live in the real test types above (§4.1).
/// </summary>
public class GeneratorDiagnosticsTests
{
    private const string Preamble = """
        using Bellows.Messaging;
        using MemoryPack;
        """;

    private static ImmutableArray<Diagnostic> Run(string body, out string generated)
    {
        var tree = CSharpSyntaxTree.ParseText(Preamble + body, new CSharpParseOptions(LanguageVersion.CSharp13));
        var refs = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Where(static p => p.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            .Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToList();
        var comp = CSharpCompilation.Create("gen-probe", [tree], refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver driver = CSharpGeneratorDriver.Create(new MessageGenerator().AsSourceGenerator());
        driver = driver.RunGeneratorsAndUpdateCompilation(comp, out Compilation updated, out _);
        var result = driver.GetRunResult();
        generated = string.Concat(result.GeneratedTrees.Select(static t => t.ToString()));
        return result.Diagnostics;
    }

    private static string[] Ids(ImmutableArray<Diagnostic> diags) => [.. diags.Select(d => d.Id)];

    [Fact]
    public void Valid_Declaration_Binds_And_Emits_Nothing_But_Goodness()
    {
        string generated = "";
        var diags = Run("""

            [Message("orders.created")]
            [MemoryPackable]
            internal partial record OrderCreated
            {
                public int Id { get; init; }
            }
            """, out generated);
        Assert.Empty(diags);
        Assert.Contains("TopicPattern => \"orders.created\"", generated);
        Assert.Contains("IMessageCodec<OrderCreated>", generated);
        Assert.Contains("MessageRegistry.Register<OrderCreated>", generated);
        Assert.Contains("[global::System.Runtime.CompilerServices.ModuleInitializer]", generated);
    }

    [Fact]
    public void BELLM001_Non_Partial()
    {
        var diags = Run("""

            [Message("orders.created")]
            [MemoryPackable]
            internal record NotPartial { }
            """, out string gen);
        Assert.Contains("BELLM001", Ids(diags));
        Assert.DoesNotContain("NotPartial", gen); // no emission for broken bindings
    }

    [Fact]
    public void BELLM002_Missing_MemoryPackable()
    {
        var diags = Run("""

            [Message("orders.created")]
            internal partial class NoSerializer { }
            """, out string gen);
        Assert.Contains("BELLM002", Ids(diags));
        Assert.Empty(gen);
    }

    [Fact]
    public void BELLM004_Bad_Topic()
    {
        var diags = Run("""

            [Message("orders..created")]
            [MemoryPackable]
            internal partial record BadTopic { }
            """, out _);
        Assert.Contains("BELLM004", Ids(diags));
    }

    [Fact]
    public void BELLM004_Wildcard_Mid_Topic_Rejected()
    {
        var diags = Run("""

            [Message("a.>.b")]
            [MemoryPackable]
            internal partial record BadWildcard { }
            """, out _);
        Assert.Contains("BELLM004", Ids(diags)); // '>' not final
    }

    [Fact]
    public void BELLM005_Generic_And_Nested_Rejected()
    {
        var diags = Run("""

            [Message("a.gen")]
            [MemoryPackable]
            internal partial class GenMsg<T> { }

            internal partial class Outer
            {
                [Message("a.nested")]
                [MemoryPackable]
                internal partial class NestedMsg { }
            }
            """, out _);
        Assert.Equal(2, diags.Count(d => d.Id == "BELLM005"));
    }

    [Fact]
    public void Grammar_Copies_Are_Pinned_Equal()
    {
        // The runtime TopicGrammar and the generator's copy must never diverge — same table, both sides.
        string[] cases = ["a.b", "a.*", "a.>", "a", ">", "*", "", ".a", "a.", "a..b", "a.*b", "a.>.b", "a b", "a.b!", "a-_1.2"];
        foreach (string topic in cases)
            Assert.Equal(TopicGrammar.IsValid(topic), MessageGenerator.IsValidTopic(topic));
    }
}
