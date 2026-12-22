using System.Text;
using Bellows.Protocol.Wire;

// Emits two artifacts kept in sync with docs/PROTOCOL.md §12:
//  1. the C# `Vectors` array literal (pasted into Goldens.cs)
//  2. a markdown table row set (pasted into PROTOCOL.md)
// Run: dotnet run --project tools/Bellows.GenGoldens

var names = new[]
{
    "hello", "start", "welcome", "ping", "pong", "close", "reg", "reg_queue",
    "sub", "sub_inline", "unsub", "rsub", "rsub_weighted", "rsub_inline", "runsub",
    "pub", "pub_empty", "deliver", "optional_unknown",
};

var sb = new StringBuilder();
sb.AppendLine("    public static readonly (string Name, byte[] Bytes)[] Vectors =");
sb.AppendLine("    [");
foreach (string name in names)
{
    byte[] bytes = name == "optional_unknown"
        ? [0x04, 0x00, 0x00, 0x00, 0xff, 0xff, 0x80, 0x00]
        : Goldens.Encode(name);
    string hex = string.Join(", ", bytes.Select(b => $"0x{b:x2}"));
    sb.AppendLine($"        (\"{name}\", [{hex}]),");
}
sb.AppendLine("    ];");
Console.WriteLine(sb);

Console.WriteLine("// markdown (appendix)");
foreach (string name in names)
{
    byte[] bytes = name == "optional_unknown"
        ? [0x04, 0x00, 0x00, 0x00, 0xff, 0xff, 0x80, 0x00]
        : Goldens.Encode(name);
    Console.WriteLine($"| `{name}` | {bytes.Length} | {Convert.ToHexString(bytes).ToLowerInvariant()} |");
}
