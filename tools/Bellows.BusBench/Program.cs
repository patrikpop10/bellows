using System.Diagnostics;
using System.Net;
using Anvil.IO;
using Bellows.Client;
using Bellows.Messaging;
using Bellows.Runtime;
using MemoryPack;

// P3 lane comparison (docs/MESSAGING.md §5): the same framed 140-byte wire shape delivered three
// ways —
//   raw-Subscribe   : today's client copy at the boundary (the bus runs on this under the hood)
//   raw-SubscribeRaw: zero-copy span lane (the floor a SubscribeSpan patch would give the bus)
//   bus             : BellowsBus Concurrency(1) — codec + context + filter chain on top
// Credit-paced (window 1024 < MaxPendingMsgs), single pub/sub pair, embedded BCL server.

const int Warmup = 50_000;
const int Messages = 300_000;
const int Window = 1024;
var pad = new string('p', 128);

Console.WriteLine($"bellows bus-bench — {Messages:N0} msgs (+{Warmup:N0} warm), ~{pad.Length} B payload, window {Window}, engine bcl");
var server = new Server(new ServerConfig { Engine = ServerEngine.BclAsync, ServerId = "busbench" });
await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
var ep = new IPEndPoint(IPAddress.Loopback, server.Port);
Console.WriteLine($"server :{server.Port}\n");

try
{
    // ---- 1. raw Subscribe (BellowsMessage + payload ToArray at the client boundary) -----------
    {
        var counter = new LaneCounter();
        await using var sub = await BellowsClient.ConnectAsync(ep);
        await using var pub = await BellowsClient.ConnectAsync(ep);
        byte[] payload = BenchMsg.Encode(1, pad); // byte-identical framing to the bus lane
        sub.Subscribe("bench.raw", _ => counter.Hit());
        await WaitUntil(() => server.HasMatchingSubscriptions("bench.raw"));
        await Measure("raw-Subscribe", counter, () => pub.Publish("bench.raw", payload),
            drainMs: () => counter.Hits);
    }

    // ---- 2. raw SubscribeRaw (span sink, no copy — the patch target's floor) -------------------
    {
        var counter = new LaneCounter();
        await using var sub = await BellowsClient.ConnectAsync(ep);
        await using var pub = await BellowsClient.ConnectAsync(ep);
        byte[] payload = BenchMsg.Encode(2, pad);
        sub.SubscribeRaw("bench.rawspan");
        sub.OnRawDelivery = _ => counter.Hit();
        await WaitUntil(() => server.HasMatchingSubscriptions("bench.rawspan"));
        await Measure("raw-SubscribeRaw", counter, () => pub.Publish("bench.rawspan", payload),
            drainMs: () => counter.Hits);
    }

    // ---- 3. BellowsBus Concurrency(1) ----------------------------------------------------------
    {
        var counter = new LaneCounter();
        await using var busSub = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("bench", e => e.Consume<BenchMsg, Counter>(() => new Counter(counter))));
        await using var busPub = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("pub", e => e.Consume<BenchMsg, Counter>(() => new Counter(new LaneCounter()))));
        var msg = new BenchMsg { Lane = 3, Pad = pad }; // hoisted: app-object cost excluded, both lanes
        await WaitUntil(() => server.HasMatchingSubscriptions("bench.bus"));
        await Measure("bus-concurrency1", counter, () => busPub.Publish("bench.bus", in msg),
            drainMs: () => counter.Hits, busPub, busSub);
    }

    // ---- 4. bus publish-only (nobody subscribed: isolates encode+client cost) -------------------
    {
        var sent = new LaneCounter();
        await using var busPub = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("pub", e => e.Consume<Flat128, FlatSink>(() => new FlatSink(sent))));
        var flat = Flat128.Sample;
        await Measure("bus-publish-only", sent, () =>
        {
            busPub.Publish("bench.nobody", in flat);
            Interlocked.Increment(ref sent.Hits); // self-paced: nothing is received
        }, drainMs: () => sent.Hits, busPub);
    }

    // ---- 5. flat struct end-to-end (no strings: pure transport+codec cost) ---------------------
    {
        Console.WriteLine("   [bus-flat-e2e] booting...");
        var counter = new LaneCounter();
        await using var busSub = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("flat", e => e.Consume<Flat128, FlatSink>(() => new FlatSink(counter))));
        Console.WriteLine("   [bus-flat-e2e] sub bus up");
        await using var busPub = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("pub2", e => e.Consume<Flat128, FlatSink>(() => new FlatSink(new LaneCounter()))));
        Console.WriteLine("   [bus-flat-e2e] pub bus up");
        var flat = Flat128.Sample;
        await WaitUntil(() => server.HasMatchingSubscriptions("bench.flat"));
        Console.WriteLine("   [bus-flat-e2e] subscriptions visible, measuring...");
        await Measure("bus-flat-e2e", counter, () => busPub.Publish("bench.flat", in flat),
            drainMs: () => counter.Hits, busPub, busSub);
    }
}
finally
{
    await server.DisposeAsync();
}

async Task Measure(string lane, LaneCounter counter, Action publish, Func<long> drainMs,
    BellowsBus? busPub = null, BellowsBus? busSub = null)
{
    var stall = new Stopwatch();
    bool Deadline() { if (!stall.IsRunning) stall.Restart(); if (stall.ElapsedMilliseconds <= 15_000) return false; stall.Reset(); return true; }
    void NoteProgress() => stall.Restart(); // any fresh progress clears the stall clock

    // warmup (also heats the JIT + ArrayPool) with credit pacing + stall escape + reporting
    for (int i = 0; i < Warmup; i++)
    {
        publish();
        while (i - Volatile.Read(ref counter.Hits) > Window && !Deadline()) Thread.SpinWait(20);
        if (Deadline()) { Console.WriteLine($"   [{lane}] warmup stall at i={i} hits={counter.Hits}"); }
        NoteProgress();
    }
    await WaitUntil(() => Volatile.Read(ref counter.Hits) >= Warmup, 15_000);
    counter.Reset();
    stall.Reset();

    GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
    long alloc0 = GC.GetTotalAllocatedBytes(true);
    var sw = Stopwatch.StartNew();
    long lastProgress = 0;
    for (int i = 0; i < Messages; i++)
    {
        publish();
        while (i - Volatile.Read(ref counter.Hits) > Window && !Deadline()) Thread.SpinWait(20);
        if (Deadline())
            Console.WriteLine($"   [{lane}] !! stall escape t={sw.Elapsed.TotalSeconds,5:N1}s sent={i + 1,7:N0} hits={counter.Hits,7:N0}" +
                (busSub is null ? "" : $" subDelivered={busSub.DeliveredCount} decodeFail={busSub.DecodeFailures} handlerFail={busSub.HandlerFailures}") +
                $" slowCloses={server.Stats.SlowConsumerCloses}");
        NoteProgress();
        if (sw.ElapsedMilliseconds - lastProgress >= 2000)
        {
            lastProgress = sw.ElapsedMilliseconds;
            Console.WriteLine($"   [{lane}] t={sw.Elapsed.TotalSeconds,5:N1}s sent={i + 1,7:N0} hits={counter.Hits,7:N0}");
        }
    }
    bool complete = await WaitUntil(() => Volatile.Read(ref counter.Hits) >= Messages, 30_000);
    sw.Stop();
    double allocPerMsg = (GC.GetTotalAllocatedBytes(true) - alloc0) / (double)Messages;
    if (!complete || counter.Hits != Messages)
    {
        Console.WriteLine($"  !! {lane}: INCOMPLETE — hits={counter.Hits}/{Messages}");
        if (busSub is not null)
            Console.WriteLine($"     sub bus: delivered={busSub.DeliveredCount} decodeFail={busSub.DecodeFailures} handlerFail={busSub.HandlerFailures}");
        if (busPub is not null)
            Console.WriteLine($"     pub bus: published={busPub.PublishedCount}");
        Console.WriteLine($"     server slow-consumer closes: {server.Stats.SlowConsumerCloses}, auth timeouts: {server.Stats.AuthTimeouts}");
    }
    Console.WriteLine($"{lane,-18} {Messages / sw.Elapsed.TotalSeconds,12:N0} msg/s  {sw.Elapsed.TotalSeconds,6:N2} s  {allocPerMsg,7:N1} B/msg");
}

static async Task<bool> WaitUntil(Func<bool> cond, int timeoutMs = 5000)
{
    for (int waited = 0; waited < timeoutMs; waited += 10)
    {
        if (cond()) return true;
        await Task.Delay(10);
    }
    return cond();
}

internal sealed class LaneCounter
{
    public long Hits;
    public void Hit() => Interlocked.Increment(ref Hits);
    public void Reset() => Interlocked.Exchange(ref Hits, 0);
}

[Message("bench.bus")]
[MemoryPackable]
internal partial record BenchMsg
{
    public int Lane { get; init; }
    public string? Pad { get; init; }

    /// <summary>The wire shape the raw lanes ship: byte-identical to the bus's framed payload
    /// (MessageCodec framing), so every lane moves the same bytes through the same server.</summary>
    public static byte[] Encode(int lane, string pad)
    {
        var msg = new BenchMsg { Lane = lane, Pad = pad };
        byte[] buf = new byte[512];
        var w = new BinWriter(buf);
        MessageCodec.Write(ref w, 1, in msg);
        return buf[..(int)w.Position];
    }
}

internal sealed class Counter(LaneCounter lane) : IConsumer<BenchMsg>
{
    public ValueTask Consume(MessageContext ctx, BenchMsg message)
    {
        lane.Hit();
        return default;
    }
}

/// <summary>128 B of longs — the flat-shape control against BenchMsg's string/list cost.</summary>
[Message("bench.flat")]
[MemoryPackable]
internal partial record struct Flat128
{
    public long A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P;
    public static Flat128 Sample => new()
    {
        A = 1, B = 2, C = 3, D = 4, E = 5, F = 6, G = 7, H = 8,
        I = 9, J = 10, K = 11, L = 12, M = 13, N = 14, O = 15, P = 16,
    };
}

internal sealed class FlatSink(LaneCounter lane) : IConsumer<Flat128>
{
    public ValueTask Consume(MessageContext ctx, Flat128 message)
    {
        lane.Hit();
        return default;
    }
}
