using Bellows.Messaging;
using MemoryPack;
using Xunit;

namespace Bellows.Messaging.Tests;

/// <summary>
/// P1+P2 contract: [Message] + [MemoryPackable] is the whole user declaration — the generator
/// supplies the IMessageCodec implementation, the framing, and the registry bootstrap (§4.1).
/// These tests cover the builder surface; live dispatch lives in BusLiveTests.
/// </summary>
[Message("tests.region.*")]
[MemoryPackable]
internal partial record OrderPlaced
{
    public required string Region { get; init; }
}

internal sealed class CountingConsumer : IConsumer<OrderPlaced>
{
    public ValueTask Consume(MessageContext ctx, OrderPlaced message)
    {
        ctx.Ack();
        return default;
    }
}

internal sealed class NoopFilter : IFilter
{
    public ValueTask Invoke<T>(MessageContext ctx, T message, Downstream<T> next) => next(ctx, message);
}

public class BuilderTests
{
    [Fact]
    public void Preview_Captures_The_Registration_Without_Connecting()
    {
        var cfg = BellowsBus.Preview(o => o
            .Connect("10.0.0.7:4222", c => c.Token("t").AutoReconnect(maxAttempts: 5))
            .UseMiddleware<NoopFilter>()
            .Endpoint("audit", e => e
                .QueueGroup("audit-workers")
                .Concurrency(4)
                .Consume<OrderPlaced, CountingConsumer>())
            .Endpoint("echo", e => e.Consume<OrderPlaced, CountingConsumer>()));

        Assert.Equal(("10.0.0.7", 4222), (cfg.Connection.Host, cfg.Connection.Port));
        Assert.Equal("t", cfg.Connection.Token);
        Assert.Equal(2, cfg.Endpoints.Count);
        Assert.Equal(4, cfg.Endpoints[0].Concurrency);
        Assert.Single(cfg.Endpoints[1].Plans);
        Assert.Equal("tests.region.*", cfg.Endpoints[1].Plans[0].TopicPattern);
        Assert.Equal(1, cfg.FilterCount);
    }

    [Theory]
    [InlineData("host:0")]
    [InlineData("host:70000")]
    [InlineData("no-colon")]
    [InlineData(":4222")]
    public void Connect_Rejects_Malformed_Url(string url)
        => Assert.Throws<ArgumentException>(() => new BusBuilder().Connect(url));

    [Fact]
    public void Endpoint_Rejects_Duplicate_Name_And_Empty_Plans()
    {
        Assert.Throws<ArgumentException>(() => new BusBuilder()
            .Endpoint("a", e => e.Consume<OrderPlaced, CountingConsumer>())
            .Endpoint("a", e => e.Consume<OrderPlaced, CountingConsumer>()));
        Assert.Throws<ArgumentException>(() => new BusBuilder().Endpoint("empty", _ => { }));
    }

    [Fact]
    public void Concurrency_Must_Be_At_Least_One()
        => Assert.Throws<ArgumentException>(() => new BusBuilder()
            .Endpoint("a", e => e.Consume<OrderPlaced, CountingConsumer>().Concurrency(0)));

    [Fact]
    public void Bad_Topic_Fails_At_Build_Not_At_Delivery()
    {
        // A hand-written codec (no attribute) could smuggle a bogus topic past the generator —
        // the runtime grammar check in Build() is the second lock (generator is the first).
        Assert.Throws<ArgumentException>(() => BellowsBus.Preview(o =>
            o.Endpoint("a", e => e.Consume<SmuggledBad, CountingBad>())));
    }

    internal sealed record SmuggledBad : IMessageCodec<SmuggledBad>
    {
        public static string TopicPattern => "tests..bad";
        public static ushort SchemaVersion => 1;
        public static int SizeHint(in SmuggledBad message) => 0;
        public static void Write(in SmuggledBad message, ref Anvil.IO.BinWriter writer) => throw new NotSupportedException();
        public static SmuggledBad Read(ref Anvil.IO.BinReader reader) => throw new NotSupportedException();
    }

    internal sealed class CountingBad : IConsumer<SmuggledBad>
    {
        public ValueTask Consume(MessageContext ctx, SmuggledBad message) => default;
    }
}

public class TopicGrammarTests
{
    [Theory]
    [InlineData("orders.created", true)]
    [InlineData("products.region.*", true)]
    [InlineData("a.>", true)]
    [InlineData("x-y_z.0.9", true)]
    [InlineData(">", true)]
    [InlineData("", false)]
    [InlineData(".a", false)]
    [InlineData("a.", false)]
    [InlineData("a..b", false)]
    [InlineData("a.*b", false)]           // wildcard must be a whole token
    [InlineData("a.>.b", false)]          // '>' only as the final token
    [InlineData("a b", false)]            // space
    [InlineData("a.b!", false)]           // punctuation
    public void Grammar_Matches_The_Table(string topic, bool valid)
        => Assert.Equal(valid, TopicGrammar.IsValid(topic));

    [Fact]
    public void NoWildcard_Mode_Rejects_Patterns_But_Keeps_Plain_Queues()
    {
        Assert.True(TopicGrammar.IsValid("audit-workers", allowWildcard: false));
        Assert.False(TopicGrammar.IsValid("audit.*", allowWildcard: false));
    }
}

public class BusLifecycleTests
{
    [Fact]
    public async Task Dead_Port_Fails_At_Connect_Not_At_First_Publish()
    {
        // Port 1 on loopback: nothing listens. Connection must surface as a connect failure,
        // and the half-built bus must not leak (CreateAsync disposes it before rethrowing).
        await Assert.ThrowsAnyAsync<Exception>(() => BellowsBus.CreateAsync(o => o
            .Connect("127.0.0.1:1", c => c.AutoReconnect(maxAttempts: 0))
            .Endpoint("a", e => e.Consume<OrderPlaced, CountingConsumer>())).AsTask());
    }
}
