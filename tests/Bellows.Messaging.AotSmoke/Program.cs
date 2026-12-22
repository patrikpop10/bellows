using System.Collections.Concurrent;
using System.Net;
using Anvil.IO;
using Bellows.Messaging;
using Bellows.Runtime;
using MemoryPack;

// P4: the messaging layer runs natively. Every construct an app uses — [Message] bindings,
// MemoryPack formatters, codec framing, registry, live bus (span lane), filters, typed
// request/reply, schema-skew refusal — executed inside the AOT binary. No JIT anywhere.
ThreadPool.SetMinThreads(64, 64); // live-socket sections on loaded CI runners (M6 lesson)
int checks = 0, fails = 0;
void Check(bool ok, string name)
{
    checks++;
    if (!ok)
    {
        fails++;
        Console.Error.WriteLine($"FAIL: {name}");
    }
}

// ---- 1. codec under AOT: generated flat struct + rich record, framing round-trips ---------------
Flat f = Flat.Sample;
byte[] buf = new byte[256];
var w = new BinWriter(buf);
Flat.Write(in f, ref w);
var r = new BinReader(buf.AsSpan(0, (int)w.Position));
Flat back = Flat.Read(ref r);
Check(back.A == f.A && back.B == f.B, "flat struct codec roundtrip");

var rich = new Rich { Id = 42, Name = "unicodé ✓", Tags = ["a", "bb", "ccc"] };
byte[] buf2 = new byte[512];
var w2 = new BinWriter(buf2);
Rich.Write(in rich, ref w2);
var r2 = new BinReader(buf2.AsSpan(0, (int)w2.Position));
Rich richBack = Rich.Read(ref r2);
Check(richBack.Id == 42 && richBack.Name == rich.Name && richBack.Tags.Count == 3, "rich record codec roundtrip");

byte[] buf3 = new byte[512]; // schema skew refuses, never misparses (§6)
var w3 = new BinWriter(buf3);
MessageCodec.Write(ref w3, 99, in rich);
bool threw = false;
try
{
    var r3 = new BinReader(buf3.AsSpan(0, (int)w3.Position));
    Rich.Read(ref r3);
}
catch (SchemaMismatchException) { threw = true; }
Check(threw, "schema mismatch throws (not garbage)");

Check(MessageRegistry.TryGet(typeof(Rich), out var meta) && meta!.TopicPattern == "smoke.rich",
    "[ModuleInitializer] registry bootstrap under AOT");

// ---- 2. live bus over loopback sockets, native end to native ------------------------------------
var server = new Server(new ServerConfig { ServerId = "msg-aot", Engine = ServerEngine.BclAsync, AuthTimeoutMs = 20_000 });
await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
try
{
    var seen = new ConcurrentQueue<Rich>();
    var filterLog = new List<string>();
    await using (var sub = await BellowsBus.CreateAsync(o => o
        .Connect($"127.0.0.1:{server.Port}", c => c.RequestTimeout(TimeSpan.FromSeconds(20)))
        .UseMiddleware<CountFilter>(() => new CountFilter(filterLog))
        .Endpoint("sink", e => e.Consume<Rich, Sink>(() => new Sink(seen)))))
    await using (var pub = await BellowsBus.CreateAsync(o => o
        .Connect($"127.0.0.1:{server.Port}", c => c.RequestTimeout(TimeSpan.FromSeconds(20)))
        .Endpoint("echoer", e => e.Consume<EchoReq, Echo>(() => new Echo()))))
    {
        // pub subscribes smoke.echo (its endpoint) and publishes smoke.rich; the v1 same-session
        // echo means pub also self-receives its rich traffic — harmless, and it exercises both lanes.
        for (int i = 0; i < 1_000; i++)
            pub.Publish("smoke.rich", new Rich { Id = i, Name = $"n{i}", Tags = ["t"] });

        Check(await WaitUntil(() => sub.DeliveredCount >= 1_000, 20_000), "1000 messages through the AOT bus (span lane)");
        Check(sub.DecodeFailures + sub.HandlerFailures + pub.DecodeFailures + pub.HandlerFailures == 0, "no faults on the lane");
        Check(filterLog.Count >= 1_000, "filter chain executes under AOT");
        Check(seen.Count >= 1_000, "consumer received payloads");

        Check(await WaitUntil(() => server.HasMatchingSubscriptions("smoke.echo"), 10_000), "echo subscription visible");
        try
        {
            EchoAck ack = await sub.RequestAsync<EchoReq, EchoAck>("smoke.echo",
                new EchoReq { Text = "aot-round" }, CancellationToken.None);
            Check(ack.EchoText == "aot-round", "typed request/reply under AOT");
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"request/reply failed: {e.GetType().Name}: {e.Message}");
            Check(false, "typed request/reply under AOT");
        }
    }
}
finally
{
    await server.DisposeAsync();
}

Console.WriteLine($"messaging-aot smoke: {checks - fails}/{checks} checks PASS{(fails == 0 ? "" : $" — {fails} FAILURES")}");
return fails == 0 ? 0 : 1;

static async Task<bool> WaitUntil(Func<bool> cond, int ms)
{
    for (int waited = 0; waited < ms; waited += 25)
    {
        if (cond())
            return true;
        await Task.Delay(25);
    }
    return cond();
}

// ---- message shapes + consumers ------------------------------------------------------------------
[Message("smoke.flat")]
[MemoryPackable]
internal partial struct Flat
{
    public long A;
    public long B;
    public static Flat Sample => new() { A = 11, B = 22 };
}

[Message("smoke.rich")]
[MemoryPackable]
internal partial record Rich
{
    public int Id { get; init; }
    public required string Name { get; init; }
    public List<string> Tags { get; init; } = [];
}

[Message("smoke.echo")]
[MemoryPackable]
internal partial record EchoReq
{
    public required string Text { get; init; }
}

[Message("smoke.ack")]
[MemoryPackable]
internal partial record EchoAck
{
    public required string EchoText { get; init; }
}

internal sealed class Sink(ConcurrentQueue<Rich> seen) : IConsumer<Rich>
{
    public ValueTask Consume(MessageContext ctx, Rich message)
    {
        seen.Enqueue(message);
        return default;
    }
}

internal sealed class Echo : IConsumer<EchoReq>
{
    public ValueTask Consume(MessageContext ctx, EchoReq message)
    {
        if (ctx.ReplyTo is not null)
            ctx.Reply(new EchoAck { EchoText = message.Text });
        return default;
    }
}

internal sealed class CountFilter(List<string> log) : IFilter
{
    public ValueTask Invoke<T>(MessageContext ctx, T message, Downstream<T> next)
    {
        lock (log) log.Add("f");
        return next(ctx, message);
    }
}
