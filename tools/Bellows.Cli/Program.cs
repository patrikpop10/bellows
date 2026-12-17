using System.Diagnostics;
using System.Net;
using System.Text;
using Bellows.Client;
using Bellows.Runtime;

// `bell` — Bellows operator CLI: serve | sub | pub | req | ping | bench (DESIGN.md §7 M2).
// Own bench tool is a v1 deliverable precisely because BWP is not NATS-compatible (B2): it is
// also the conformance harness — server and client only meet through this protocol.

if (args.Length == 0)
{
    PrintUsage();
    return 2;
}

string cmd = args[0];
var opts = ParseFlags(args[1..]);

switch (cmd)
{
    case "serve":
        return await ServeAsync(opts);
    case "sub":
        return await SubAsync(opts);
    case "pub":
        return await PubAsync(opts);
    case "req":
        return await ReqAsync(opts);
    case "ping":
        return await PingAsync(opts);
    case "bench":
        return await BenchAsync(opts);
    default:
        PrintUsage();
        return 2;
}

void PrintUsage()
{
    Console.WriteLine("""
        bell — Bellows broker CLI (BWP v0)
          bell serve  [--port 4222] [--token T] [--max-payload N] [--id NAME]
          bell sub    SUBJECT [--queue Q] [--count N] [--url host:port] [--token T]
          bell pub    SUBJECT [MESSAGE] [--reply R] [--url host:port] [--token T]
          bell req    SUBJECT [MESSAGE] [--url host:port] [--token T]
          bell ping   [--url host:port]
          bell bench  [--msgs 100000] [--size 128] [--embedded] [--url host:port]
        """);
}

static Dictionary<string, string?> ParseFlags(string[] args)
{
    var map = new Dictionary<string, string?>(StringComparer.Ordinal);
    var positional = new List<string>();
    for (int i = 0; i < args.Length; i++)
    {
        if (args[i].StartsWith("--"))
        {
            string key = args[i][2..];
            bool hasValue = i + 1 < args.Length && !args[i + 1].StartsWith("--");
            map[key] = hasValue ? args[++i] : "";
        }
        else
        {
            positional.Add(args[i]);
        }
    }
    map[""] = positional.Count > 0 ? string.Join(' ', positional) : null;
    return map;
}

IPEndPoint Endpoint(Dictionary<string, string?> o)
{
    string url = o.TryGetValue("url", out string? u) && u is not null ? u : "127.0.0.1:4222";
    string[] parts = url.Split(':', 2);
    return new IPEndPoint(IPAddress.Parse(parts[0]), int.Parse(parts[1]));
}

async Task<int> ServeAsync(Dictionary<string, string?> o)
{
    var cfg = new ServerConfig
    {
        Port = o.TryGetValue("port", out string? port) && port is not null ? int.Parse(port) : 4222,
        AuthToken = o.GetValueOrDefault("token"),
        ServerId = o.GetValueOrDefault("id") ?? Environment.MachineName,
    };
    if (o.TryGetValue("max-payload", out string? mp) && mp is not null)
        cfg = cfg with { MaxPayload = int.Parse(mp) };

    var server = new Server(cfg);
    await server.StartAsync(new IPEndPoint(IPAddress.Any, cfg.Port));
    Console.WriteLine($"bell serve: {cfg.ServerId} on :{server.Port} (BWP v0)");

    var stop = new TaskCompletionSource();
    Console.CancelKeyPress += (_, e) => { e.Cancel = true; stop.TrySetResult(); };
    await stop.Task;
    await server.StopAsync();
    return 0;
}

async Task<int> SubAsync(Dictionary<string, string?> o)
{
    string? subject = o[""];
    if (subject is null) { Console.Error.WriteLine("sub: SUBJECT required"); return 2; }
    int count = o.TryGetValue("count", out string? c) && c is not null ? int.Parse(c) : 0;
    uint seen = 0;

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var done = new TaskCompletionSource();
    client.Subscribe(subject, m =>
    {
        Console.WriteLine($"[{m.Subject}] {Encoding.UTF8.GetString(m.Payload)}{(m.ReplyTo is not null ? $" -> {m.ReplyTo}" : "")}");
        if (count != 0 && Interlocked.Increment(ref seen) >= count)
            done.TrySetResult();
    }, queue: o.GetValueOrDefault("queue"));
    Console.WriteLine($"subscribed: {subject}{(count != 0 ? $" (will exit after {count})" : " (Ctrl-C to quit)")}");
    await done.Task;
    return 0;
}

async Task<int> PubAsync(Dictionary<string, string?> o)
{
    string? args = o[""];
    if (args is null) { Console.Error.WriteLine("pub: SUBJECT [MESSAGE] required"); return 2; }
    string[] parts = args.Split(' ', 2);
    string subject = parts[0];
    byte[] payload = parts.Length > 1 ? Encoding.UTF8.GetBytes(parts[1]) : [];

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    client.Publish(subject, payload, replyTo: o.GetValueOrDefault("reply"));
    Console.WriteLine($"published {payload.Length}B to {subject}");
    return 0;
}

async Task<int> ReqAsync(Dictionary<string, string?> o)
{
    string? args = o[""];
    if (args is null) { Console.Error.WriteLine("req: SUBJECT [MESSAGE] required"); return 2; }
    string[] parts = args.Split(' ', 2);
    byte[] payload = parts.Length > 1 ? Encoding.UTF8.GetBytes(parts[1]) : [];

    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var sw = Stopwatch.StartNew();
    var reply = await client.RequestAsync(parts[0], payload);
    Console.WriteLine($"reply on {reply.Subject}: {Encoding.UTF8.GetString(reply.Payload)} ({sw.Elapsed.TotalMilliseconds:F1}ms)");
    return 0;
}

async Task<int> PingAsync(Dictionary<string, string?> o)
{
    await using var client = await BellowsClient.ConnectAsync(Endpoint(o), ClientOpts(o));
    var sw = Stopwatch.StartNew();
    bool ok = await client.PingAsync();
    Console.WriteLine(ok ? $"pong in {sw.Elapsed.TotalMilliseconds:F1}ms" : "timeout");
    return ok ? 0 : 1;
}

/// <summary>Round-trip bench: publishes through the alias path, subscriber measures end-to-end
/// latency (send timestamp embedded in payload). M2 echo semantics = pub + sub on the SAME
/// connection (cross-connection fan-out arrives with the M3 router, then --split will work).</summary>
async Task<int> BenchAsync(Dictionary<string, string?> o)
{
    int msgs = o.TryGetValue("msgs", out string? m) && m is not null ? int.Parse(m) : 100_000;
    int size = o.TryGetValue("size", out string? s) && s is not null ? int.Parse(s) : 128;
    Server? embedded = null;
    IPEndPoint ep = Endpoint(o);

    if (o.ContainsKey("embedded") || ep.Port == 0)
    {
        embedded = new Server(new ServerConfig { ServerId = "bell-bench-embedded" });
        await embedded.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        ep = new IPEndPoint(IPAddress.Loopback, embedded.Port);
        Console.WriteLine("bench: embedded server");
    }

    const string subject = "bench.rt";
    long[] sendTicks = new long[msgs];
    var latencies = new double[msgs];
    int received = 0;
    var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    int exit = 1;

    try
    {
        await using var client = await BellowsClient.ConnectAsync(ep, new ClientOptions());
        client.Subscribe(subject, msg =>
        {
            int idx = UnsafeReadIndex(msg.Payload);
            if (idx >= 0 && idx < msgs)
            {
                latencies[idx] = (Stopwatch.GetTimestamp() - sendTicks[idx]) * 1000.0 / Stopwatch.Frequency;
                if (Interlocked.Increment(ref received) == msgs)
                    all.TrySetResult();
            }
        });

        byte[] payload = new byte[size];
        var sw = Stopwatch.StartNew();
        const int inflightWindow = 1024; // credit flow: pace the producer to the writer's drain rate
        for (int i = 0; i < msgs; i++)
        {
            EncodeIndex(payload, i);
            sendTicks[i] = Stopwatch.GetTimestamp();
            client.Publish(subject, payload);
            int spin = 0;
            while (Volatile.Read(ref received) + inflightWindow <= i)
            {
                if (++spin == 20_000_000)
                {
                    Console.Error.WriteLine($"stalled at i={i} received={Volatile.Read(ref received)}");
                    if (embedded is not null)
                        Console.Error.WriteLine($"server: delivered={embedded.Stats.Delivered} active={embedded.Stats.ActiveConnections} slow={embedded.Stats.SlowConsumerCloses} perr={embedded.Stats.ProtocolErrorCloses} outstanding={embedded.Pool.Outstanding} bytesIn={embedded.Stats.BytesIn} bytesOut={embedded.Stats.BytesOut}");
                    return 3;
                }
                Thread.SpinWait(64);
            }
        }
        long publishDoneMs = sw.ElapsedMilliseconds;

        await all.Task.WaitAsync(TimeSpan.FromSeconds(60));
        long totalMs = sw.ElapsedMilliseconds;

        Array.Sort(latencies);
        Console.WriteLine($"""
            bench: {msgs} msgs x {size}B, same-connection echo (BWP aliases active)
              wall            : {totalMs} ms ({msgs / (double)Math.Max(1, totalMs) * 1000:N0} msg/s end-to-end)
              publish-side    : {publishDoneMs} ms ({msgs / (double)Math.Max(1, publishDoneMs) * 1000:N0} msg/s offered)
              latency p50     : {Percentile(latencies, 0.50):F3} ms
              latency p99     : {Percentile(latencies, 0.99):F3} ms
              latency max     : {latencies[^1]:F3} ms
            """);
        exit = received == msgs ? 0 : 1;
    }
    catch (TimeoutException)
    {
        Console.Error.WriteLine($"bench TIMEOUT: got {received}/{msgs} messages");
        exit = 1;
    }
    finally
    {
        if (embedded is not null)
            await embedded.StopAsync();
    }
    return exit;
}

static double Percentile(double[] sorted, double p) =>
    sorted[Math.Min(sorted.Length - 1, (int)(p * sorted.Length))];

// ---- helpers: 4-byte index header in payload (no string allocs on the hot send path)

static void EncodeIndex(byte[] payload, int index)
{
    payload[0] = (byte)index;
    payload[1] = (byte)(index >> 8);
    payload[2] = (byte)(index >> 16);
    payload[3] = (byte)(index >> 24);
}

static int UnsafeReadIndex(ReadOnlySpan<byte> payload) =>
    payload.Length >= 4 ? payload[0] | (payload[1] << 8) | (payload[2] << 16) | (payload[3] << 24) : -1;

static ClientOptions ClientOpts(Dictionary<string, string?> o) => new()
{
    Token = o.GetValueOrDefault("token"),
};
