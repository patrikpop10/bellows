using System.Collections.Concurrent;
using System.Net;
using Bellows.Client;
using Bellows.Messaging;
using Bellows.Runtime;
using MemoryPack;
using Xunit;

namespace Bellows.Messaging.Tests;

[Message("tests.ack")]
[MemoryPackable]
internal partial record AckReply
{
    public bool Ok { get; init; }
    public string? Echo { get; init; }
}

/// <summary>
/// P2 gates: the bus speaks real BWP over a live server (both engines where available).
/// Harness mirrors ServerTests — loopback, ephemeral port, patience-poll on counters.
/// </summary>
public class BusLiveTests
{
    public static TheoryData<ServerEngine> Engines
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (OperatingSystem.IsLinux())
                data.Add(ServerEngine.EpollReactor);
            return data;
        }
    }

    private static async Task<Server> StartServerAsync(ServerEngine engine)
    {
        var server = new Server(new ServerConfig { Engine = engine });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return server;
    }

    private static async Task<bool> WaitUntil(Func<bool> condition, int timeoutMs = 5000)
    {
        for (int waited = 0; waited < timeoutMs; waited += 20)
        {
            if (condition())
                return true;
            await Task.Delay(20);
        }
        return condition();
    }

    /// <summary>At-most-once honesty (MESSAGING §6): a PUB that beats the consumer's SUB to the
    /// router is legally lost. Every live test gates on server-side subscription visibility
    /// before publishing — the same discipline as ServerTests.</summary>
    private static async Task SubscriptionVisibleAsync(Server server, string concreteSubject)
    {
        Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions(concreteSubject)),
            $"subscription matching '{concreteSubject}' never reached the router");
    }

    private sealed class Recorder<T>(Action<MessageContext, T> onMessage) : IConsumer<T>
    {
        public ValueTask Consume(MessageContext ctx, T message)
        {
            onMessage(ctx, message);
            return default;
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Publish_Consume_End_To_End(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        try
        {
            var seen = new ConcurrentQueue<(string Region, string Subject, bool Acked)>();
            await using var consumer = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("orders", e => e.Consume<OrderPlaced, Recorder<OrderPlaced>>(
                    () => new Recorder<OrderPlaced>((ctx, m) => seen.Enqueue((m.Region, ctx.Subject, ctx.Acknowledged))))));
            await using var publisher = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("unused", e => e.Consume<OrderPlaced, Recorder<OrderPlaced>>(
                    () => new Recorder<OrderPlaced>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.eu");
            publisher.Publish("tests.region.eu", new OrderPlaced { Region = "eu" });
            Assert.True(await WaitUntil(() => !seen.IsEmpty), "delivery never arrived");
            seen.TryPeek(out var first);
            Assert.Equal("eu", first.Region);
            Assert.Equal("tests.region.eu", first.Subject); // concrete arrival subject, not the pattern
            Assert.Equal(1, publisher.PublishedCount);
            Assert.Equal(0, publisher.DecodeFailures + publisher.HandlerFailures);
        }
        finally { await server.DisposeAsync(); }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Queue_Group_Splits_Messages_Exactly_Once(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        try
        {
            var hitsA = 0;
            var hitsB = 0;
            await using var busA = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("workers", e => e.QueueGroup("split")
                    .Consume<OrderPlaced, Recorder<OrderPlaced>>(
                        () => new Recorder<OrderPlaced>((_, _) => Interlocked.Increment(ref hitsA)))));
            await using var busB = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("workers", e => e.QueueGroup("split")
                    .Consume<OrderPlaced, Recorder<OrderPlaced>>(
                        () => new Recorder<OrderPlaced>((_, _) => Interlocked.Increment(ref hitsB)))));
            await using var pub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<AckReply, Recorder<AckReply>>(() => new Recorder<AckReply>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.us");
            for (int i = 0; i < 40; i++)
                pub.Publish("tests.region.us", new OrderPlaced { Region = "us" });

            Assert.True(await WaitUntil(() => Volatile.Read(ref hitsA) + Volatile.Read(ref hitsB) >= 40),
                $"queue group split lost messages: {hitsA}+{hitsB}");
            // RR queue-group semantics: BOTH members must have work, and nobody double-gets.
            Assert.True(hitsA > 0 && hitsB > 0, $"split starved a member: {hitsA}+{hitsB}");
            Assert.Equal(40, hitsA + hitsB);
        }
        finally { await server.DisposeAsync(); }
    }

    [Fact]
    public async Task Concurrency_Lane_Hands_Off_And_Never_Loses()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        try
        {
            var seen = new ConcurrentBag<int>();
            await using var bus = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("workers", e => e.Concurrency(4)
                    .Consume<OrderPlaced, Recorder<OrderPlaced>>(
                        () => new Recorder<OrderPlaced>((_, m) => seen.Add(int.Parse(m.Region))))));
            await using var pub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<AckReply, Recorder<AckReply>>(() => new Recorder<AckReply>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.5");
            for (int i = 0; i < 200; i++)
                pub.PublishBatched("tests.region.5", new OrderPlaced { Region = i.ToString() });
            pub.Flush();

            Assert.True(await WaitUntil(() => seen.Count >= 200), $"worker lane lost messages: {seen.Count}/200");
            Assert.Equal(200, seen.Distinct().Count()); // exactly-once through the channel
            Assert.Equal(0, bus.DroppedWhenFull);
        }
        finally { await server.DisposeAsync(); }
    }

    [Fact]
    public async Task Typed_Request_Await_Reply()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        try
        {
            await using var responder = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("billing", e => e.Consume<OrderPlaced, Replier>()));
            await using var requester = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}", c => c.RequestTimeout(TimeSpan.FromSeconds(10))) // suite runs parallel; 2 s default is CI-harsh (OPS §6 lesson)
                .Endpoint("p", e => e.Consume<AckReply, Recorder<AckReply>>(() => new Recorder<AckReply>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.ask");
            AckReply ack = await requester.RequestAsync<OrderPlaced, AckReply>("tests.region.ask",
                new OrderPlaced { Region = "charge-9" }, CancellationToken.None);
            Assert.True(ack.Ok);
            Assert.Equal("charge-9", ack.Echo);
        }
        finally { await server.DisposeAsync(); }
    }

    private sealed class Replier : IConsumer<OrderPlaced>
    {
        public ValueTask Consume(MessageContext ctx, OrderPlaced message)
        {
            ctx.Reply(new AckReply { Ok = true, Echo = message.Region });
            return default;
        }
    }

    [Fact]
    public async Task Schema_Skew_Is_Counted_And_Never_Fatal()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        try
        {
            var got = 0;
            await using var bus = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("invoices", e => e.Consume<Invoice, Recorder<Invoice>>(
                    () => new Recorder<Invoice>((_, _) => Interlocked.Increment(ref got)))));

            // Raw client, deliberately stamped schema 99: the v1 consumer must refuse to parse it...
            await using var attacker = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port));
            await SubscriptionVisibleAsync(server, "tests.invoice");
            byte[] buf = new byte[512];
            var w = new Anvil.IO.BinWriter(buf);
            MessageCodec.Write(ref w, 99, new Invoice { Id = 1, Customer = "ghost" });
            attacker.Publish("tests.invoice", buf.AsSpan(0, (int)w.Position));

            // ...and stay alive for the next GOOD message.
            var inv = new Invoice { Id = 2, Customer = "real", Lines = ["x"] };
            bus.Publish("tests.invoice", in inv);

            Assert.True(await WaitUntil(() => Volatile.Read(ref got) == 1), "valid invoice never delivered");
            await WaitUntil(() => bus.DecodeFailures >= 1);
            Assert.Equal(1, bus.DecodeFailures);
            Assert.Equal(0, bus.HandlerFailures);
        }
        finally { await server.DisposeAsync(); }
    }

    private sealed class TagFilter(string tag, List<string> log) : IFilter
    {
        public async ValueTask Invoke<T>(MessageContext ctx, T message, Downstream<T> next)
        {
            lock (log) log.Add($"pre:{tag}");
            await next(ctx, message);
            lock (log) log.Add($"post:{tag}");
        }
    }

    [Fact]
    public async Task Filters_Wrap_In_Registration_Order()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        try
        {
            var log = new List<string>();
            await using var bus = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .UseMiddleware<TagFilter>(() => new TagFilter("one", log))
                .UseMiddleware<TagFilter>(() => new TagFilter("two", log))
                .Endpoint("orders", e => e.Consume<OrderPlaced, Recorder<OrderPlaced>>(
                    () => new Recorder<OrderPlaced>((_, _) => { lock (log) log.Add("consume"); }))));
            await using var pub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<AckReply, Recorder<AckReply>>(() => new Recorder<AckReply>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.x");
            pub.Publish("tests.region.x", new OrderPlaced { Region = "x" });
            Assert.True(await WaitUntil(() => { lock (log) return log.Contains("consume"); }), "no delivery");
            string[] snapshot;
            lock (log) snapshot = [.. log];
            Assert.Equal(["pre:one", "pre:two", "consume", "post:two", "post:one"], snapshot);
        }
        finally { await server.DisposeAsync(); }
    }

    [Fact]
    public async Task Handler_Failure_Hits_The_Hook_And_The_Lane_Survives()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        try
        {
            var hook = new ConcurrentQueue<string>();
            int ok = 0;
            await using var bus = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("orders", e => e
                    .Consume<OrderPlaced, Recorder<OrderPlaced>>(() => new Recorder<OrderPlaced>((_, m) =>
                    {
                        if (m.Region == "boom") throw new InvalidOperationException("handler exploded");
                        Interlocked.Increment(ref ok);
                    }))
                    .OnError((ex, ctx) => hook.Enqueue($"{ex.GetType().Name}@{ctx.Subject}"))));
            await using var pub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<AckReply, Recorder<AckReply>>(() => new Recorder<AckReply>((_, _) => { }))));

            await SubscriptionVisibleAsync(server, "tests.region.boom");
            pub.Publish("tests.region.boom", new OrderPlaced { Region = "boom" });
            pub.Publish("tests.region.fine", new OrderPlaced { Region = "fine" });

            Assert.True(await WaitUntil(() => !hook.IsEmpty), "OnError hook never fired");
            hook.TryPeek(out var hookMsg);
            Assert.Equal("InvalidOperationException@tests.region.boom", hookMsg);
            Assert.True(await WaitUntil(() => Volatile.Read(ref ok) == 1), "lane died after a handler fault");
            Assert.Equal(1, bus.HandlerFailures);
        }
        finally { await server.DisposeAsync(); }
    }

    [Fact]
    public async Task Publish_Rejects_Patterns_And_Disposed_Sessions()
    {
        var server = await StartServerAsync(ServerEngine.BclAsync);
        var msg = new OrderPlaced { Region = "eu" };
        await using (var bus = await BellowsBus.CreateAsync(o => o
            .Connect($"127.0.0.1:{server.Port}")
            .Endpoint("p", e => e.Consume<OrderPlaced, Recorder<OrderPlaced>>(() => new Recorder<OrderPlaced>((_, _) => { })))))
        {
            Assert.Throws<ArgumentException>(() => bus.Publish("tests.region.*", in msg)); // D-2 enforced at the call
        }
        // disposed bus: loud, typed refusal
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            var dead = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<OrderPlaced, Recorder<OrderPlaced>>(() => new Recorder<OrderPlaced>((_, _) => { }))));
            await dead.DisposeAsync();
            dead.Publish("tests.region.eu", in msg);
        });
        await server.DisposeAsync();
    }
}
