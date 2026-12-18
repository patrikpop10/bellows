using System.Net;
using System.Text;
using Bellows.Client;
using Bellows.Runtime;

// bell-chat — the smallest thing that proves the client's shape: connect once, get pushed to
// forever, die with the broker. Two terminals talking through one server:
//
//   terminal 1:  bell serve --port 14300              (or any broker)
//   terminal 2:  dotnet run --project examples/chat -- --port 14300 --name alice
//   terminal 3:  dotnet run --project examples/chat -- --port 14300 --name bob --room crew
//
// Solo demo: add --embedded — same-connection echo delivers your lines back (talk into a room).
// Commands: /quit leaves, /room <name> hops rooms live.

string? Flag(string name) =>
    args.FirstOrDefault(a => a.StartsWith($"--{name}="))?.Substring(name.Length + 3)
    ?? (Array.IndexOf(args, $"--{name}") >= 0 && Array.IndexOf(args, $"--{name}") + 1 < args.Length
        && !args[Array.IndexOf(args, $"--{name}") + 1].StartsWith("--")
        ? args[Array.IndexOf(args, $"--{name}") + 1] : null);

int port = int.Parse(Flag("port") ?? "4222");
string room = Flag("room") is { Length: > 0 } r ? r : "lobby";
string name = Flag("name") is { Length: > 0 } n ? n : Environment.UserName;
bool embedded = args.Contains("--embedded");

Server? server = null;
if (embedded)
{
    server = new Server(new ServerConfig { ServerId = "chat-embedded", AuthTimeoutMs = 10_000 });
    await server.StartAsync(new IPEndPoint(IPAddress.Loopback, port));
    Console.WriteLine($"(embedded broker on :{port})");
}

Console.WriteLine($"connecting 127.0.0.1:{port} as {name}#{room} — /quit, /room <name>");
BellowsClient client;
try
{
    client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port),
        new ClientOptions { ClientId = name, ConnectTimeout = TimeSpan.FromSeconds(5) });
}
catch (Exception e)
{
    Console.Error.WriteLine($"cannot reach broker: {e.Message} — start one:  bell serve --port {port}");
    if (server is not null) await server.DisposeAsync();
    return 1;
}
await using (client)
await using (server)
{
    uint sid = 0;
    Action join = () =>
    {
        if (sid != 0) client.Unsubscribe(sid);
        sid = client.Subscribe($"chat.{room}", Deliver);
        Console.WriteLine($"joined #{room}");
    };
    join();

    // Liveness (M8): a dead broker ends the chat — no zombie windows hung on a finished socket.
    // `leaving` suppresses the report for our own clean exits (EOF//quit), where Closed fires too.
    int leaving = 0;
    var lost = Task.Run(async () =>
    {
        Exception? why = await client.Closed;
        if (Volatile.Read(ref leaving) == 0)
        {
            Console.WriteLine();
            Console.Error.WriteLine($"!! connection lost: {why?.Message ?? "closed"}");
            Environment.Exit(1); // ReadLine blocks the main thread — the only way out is through the process
        }
    });

    string? line;
    while ((line = Console.ReadLine()) is not null)
    {
        if (lost.IsCompleted) break;
        if (line.Length == 0) continue;
        if (line is "/quit" or "/exit") break;
        if (line.StartsWith("/room ")) { room = line["/room ".Length..].Trim(); if (room.Length > 0) join(); continue; }
        client.Publish($"chat.{room}", Encoding.UTF8.GetBytes($"{name}: {line}"));
    }
    Volatile.Write(ref leaving, 1);
    if (sid != 0) client.Unsubscribe(sid);
    return lost.IsCompleted ? 1 : 0;
}

void Deliver(BellowsMessage m)
{
    // Runs on the client pump thread (zero-hop lane): decode cheap, print, never block.
    string body = Encoding.UTF8.GetString(m.Payload);
    int sep = body.IndexOf(": ", StringComparison.Ordinal);
    string who = sep > 0 ? body[..sep] : "?";
    string text = sep > 0 ? body[(sep + 2)..] : body;
    Console.WriteLine($"  <{m.Subject["chat.".Length..]}> {who}: {text}");
}
