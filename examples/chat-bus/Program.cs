using Bellows.Messaging;
using Bellows.Runtime;
using MemoryPack;

// bell-chat on the BUS: the message is a record, the room pattern lives on the type, the printer
// is an IConsumer — registration is fluent, serialization is generated. ~half the lines of
// examples/chat, same wire.

string? Flag(string name) =>
    args.FirstOrDefault(a => a.StartsWith($"--{name}="))?.Substring(name.Length + 3)
    ?? (Array.IndexOf(args, $"--{name}") >= 0 && Array.IndexOf(args, $"--{name}") + 1 < args.Length
        && !args[Array.IndexOf(args, $"--{name}") + 1].StartsWith("--")
        ? args[Array.IndexOf(args, $"--{name}") + 1] : null);

int port = int.Parse(Flag("port") ?? "4222");
string room = Flag("room") is { Length: > 0 } r ? r : "lobby";
string name = Flag("name") is { Length: > 0 } n ? n : Environment.UserName;

Server? embedded = null;
if (args.Contains("--embedded"))
{
    embedded = new Server(new ServerConfig { ServerId = "chat-bus", AuthTimeoutMs = 10_000 });
    await embedded.StartAsync(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, port));
    Console.WriteLine($"(embedded broker on :{port})");
}

await using (embedded)
await using (var bus = await BellowsBus.CreateAsync(o => o
    .Connect($"127.0.0.1:{port}", c => c.AutoReconnect(maxAttempts: 3))
    .Endpoint("chat", e => e.Consume<ChatMsg, Printer>(() => new Printer(name)))))
{
    Console.WriteLine($"chat-bus: {name} in #{room} ({bus.Configuration.Endpoints[0].Plans[0].TopicPattern}) — /quit, /room <name>");
    string? line;
    while ((line = Console.ReadLine()) is not null)
    {
        if (line is "/quit" or "/exit") break;
        if (line.StartsWith("/room ")) { room = line["/room ".Length..].Trim(); continue; }
        if (line.Length == 0) continue;
        try
        {
            bus.Publish($"chat.{room}", new ChatMsg { Room = room, User = name, Text = line });
        }
        catch (Exception e) when (e is Bellows.Client.ConnectionClosedException)
        {
            Console.Error.WriteLine($"!! broker gone: {e.Message}");
            return 1;
        }
    }
    return 0;
}

/// <summary>One type, one pattern: subscribed automatically at Endpoint wiring (§4).</summary>
[Message("chat.*")]
[MemoryPackable]
internal partial record ChatMsg
{
    public required string Room { get; init; }
    public required string User { get; init; }
    public required string Text { get; init; }
}

internal sealed class Printer(string me) : IConsumer<ChatMsg>
{
    public ValueTask Consume(MessageContext ctx, ChatMsg m)
    {
        // ctx.Subject = the concrete room it arrived on, regardless of the subscribe pattern.
        string tag = ctx.Subject["chat.".Length..];
        Console.WriteLine($"  <{tag}> {m.User}: {m.Text}{(m.User == me ? "  (me)" : "")}");
        return default;
    }
}
