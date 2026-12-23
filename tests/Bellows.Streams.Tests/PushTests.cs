using System.Net;
using System.Text;
using Bellows.Client;
using Bellows.Runtime;
using Bellows.Streams.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Bellows.Streams.Wire;
using Xunit;

namespace Bellows.Streams.Tests;

/// <summary>M2.4 push-consumer gates on the live in-process broker: binary PushEnvelope codec,
/// FIFO flow-control window (maxInFlight/maxInFlightBytes), filterSubject skipping, ack/NACK,
/// redelivery timer with Redelivered/attempts, maxDeliveries park, ackPolicy none, debounced
/// ackFloor durability + reload, ephemeral expiry/no-files, and the C# SubscribePush auto-ack/nack helper.</summary>
public class PushTests
{
    private static string NewDataDir()
    {
        string dir = Path.Combine(Path.GetTempPath(), "bstreams-test-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    private static void Cleanup(string dir)
    {
        try { if (Directory.Exists(dir)) Directory.Delete(dir, true); } catch { /* best effort */ }
    }

    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 10_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(15);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }

    private static async Task<Server> StartServerAsync(string id = "push-test")
    {
        var server = new Server(new ServerConfig { ServerId = id, AuthTimeoutMs = 10_000 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return server;
    }

    private static async Task<BellowsClient> AttachRuntimeClientAsync(Server server, StreamsRuntime runtime)
    {
        ClientOptions opts = runtime.BindClientOptions(new ClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(5),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });
        var client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port), opts);
        await runtime.AttachClientAsync(client);
        return client;
    }

    private static ValueTask<StreamsClient> ConnectSdkAsync(Server server) =>
        StreamsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port), new StreamsClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(5),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });

    private static ValueTask<BellowsClient> ConnectRawAsync(Server server) =>
        BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port), new ClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(5),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });

    private sealed class RawSink
    {
        private readonly object _gate = new();
        public readonly List<(PushEnvelope Envelope, string? ReplyTo)> Messages = [];
        public void Add(PushEnvelope env, string? replyTo)
        {
            lock (_gate) Messages.Add((env, replyTo));
        }
        public List<(PushEnvelope Envelope, string? ReplyTo)> Snapshot()
        {
            lock (_gate) return [.. Messages];
        }
        public int Count
        {
            get { lock (_gate) return Messages.Count; }
        }
    }

    private static async Task<(BellowsClient Client, RawSink Sink)> SubscribeRawAsync(Server server, string subject)
    {
        var raw = await ConnectRawAsync(server);
        var sink = new RawSink();
        raw.Subscribe(subject, m =>
        {
            try
            {
                PushEnvelope env = ControlWire.DecodePushEnvelope(m.Payload);
                sink.Add(env, m.ReplyTo);
            }
            catch (InvalidDataException)
            {
                // ignore malformed
            }
        });
        Assert.True(await raw.PingAsync(CancellationToken.None));
        return (raw, sink);
    }

    private static async Task<InfoConsumerDto> PollConsumerAsync(StreamsClient sdk, string name,
        Func<InfoConsumerDto, bool> predicate, int timeoutMs = 8000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (true)
        {
            InfoResponse info = await sdk.InfoAsync();
            InfoConsumerDto? c = info.Consumers.FirstOrDefault(x => x.Name == name);
            if (c is not null && predicate(c)) return c;
            if (Environment.TickCount64 >= deadline)
                throw new TimeoutException($"consumer '{name}' predicate never became true");
            await Task.Delay(20);
        }
    }

    // ------------------------------------------------------------------ push envelope codec
    [Fact]
    public void PushEnvelope_BinaryCodecRoundTripsAndRejectsMalformed()
    {
        byte[] bytes = ControlWire.EncodePushEnvelope(new PushEnvelope
        {
            Redelivered = true,
            Seq = 44,
            TimestampUnixMs = 1_700_000_000_123,
            Attempts = 3,
            RecordFlags = RecordFlags.None,
            Stream = "PUSH",
            Consumer = "pc",
            Subject = "p.ok",
            ReplyTo = "_INBOX.r",
            Payload = [1, 2, 3],
        });
        PushEnvelope env = ControlWire.DecodePushEnvelope(bytes);
        Assert.True(env.Redelivered);
        Assert.Equal(44UL, env.Seq);
        Assert.Equal(1_700_000_000_123L, env.TimestampUnixMs);
        Assert.Equal(3u, env.Attempts);
        Assert.Equal(RecordFlags.None, env.RecordFlags);
        Assert.Equal("PUSH", env.Stream);
        Assert.Equal("pc", env.Consumer);
        Assert.Equal("p.ok", env.Subject);
        Assert.Equal("_INBOX.r", env.ReplyTo);
        Assert.Equal([1, 2, 3], env.Payload);
        Assert.Throws<InvalidDataException>(() =>
            ControlWire.DecodePushEnvelope(bytes.AsSpan(0, bytes.Length - 1)));
        Assert.Throws<InvalidDataException>(() => ControlWire.DecodePushEnvelope([.. bytes, 9]));
    }

    // ------------------------------------------------------------------ flow control, filter, redelivery, park
    [Fact]
    public async Task Push_SdkFlowControl_Filter_Redelivery_Park_AndDurability()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "PUSH", Subjects = ["p.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                EphemeralConsumerTimeout = TimeSpan.FromMinutes(1),
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                var (raw, sink) = await SubscribeRawAsync(server, "deliver.raw");
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    await sdk.PublishAsync("PUSH", "p.ok", "one"u8);   // seq 1
                    await sdk.PublishAsync("PUSH", "p.skip", "skip"u8);// seq 2 (filtered out)
                    await sdk.PublishAsync("PUSH", "p.ok", "three"u8); // seq 3
                    await sdk.PublishAsync("PUSH", "p.ok", "four"u8);  // seq 4

                    CreateConsumerResponse created = await sdk.CreateConsumerAsync("PUSH", "pc",
                        ephemeral: false, filterSubject: "p.ok", start: "first", push: new PushConfigDto
                        {
                            DeliverSubject = "deliver.raw",
                            MaxInFlight = 2,
                            MaxInFlightBytes = 100_000,
                            AckWaitMs = 120,
                            MaxDeliveries = 2,
                            AckPolicy = "explicit",
                        });
                    Assert.True(created.Ok);
                    Assert.Equal("deliver.raw", created.DeliverSubject);

                    // Bounded window: only seq 1 and seq 3 are delivered (seq 2 filtered, seq 4 waits)
                    await WaitUntil(() => sink.Snapshot().Count == 2, "first window of 2 pushed");
                    var first = sink.Snapshot();
                    Assert.Equal([1UL, 3UL], first.Select(x => x.Envelope.Seq));
                    Assert.Equal(["one", "three"], first.Select(x => Text(x.Envelope.Payload)));
                    Assert.All(first, x => Assert.False(x.Envelope.Redelivered));
                    Assert.All(first, x => Assert.Equal(1u, x.Envelope.Attempts));
                    Assert.All(first, x => Assert.Equal("$STREAM.ACK", x.ReplyTo));
                    Assert.All(first, x => Assert.Equal("PUSH", x.Envelope.Stream));
                    Assert.All(first, x => Assert.Equal("pc", x.Envelope.Consumer));

                    InfoConsumerDto mid = await PollConsumerAsync(sdk, "pc", c => c.InFlight == 2);
                    Assert.Equal(0UL, mid.AckFloor);
                    Assert.Equal(2, mid.InFlight);
                    Assert.Equal(3UL, mid.PumpCursor);
                    Assert.Equal("explicit", mid.AckPolicy);

                    // ack seq 1 frees one window slot; filter-skipped seq 2 advances AckFloor to 2; seq 4 is pushed
                    await sdk.AckAsync("PUSH", "pc", 1);
                    await WaitUntil(() => sink.Snapshot().Any(x => x.Envelope.Seq == 4UL), "seq 4 pushed after ack");
                    InfoConsumerDto afterAck = await PollConsumerAsync(sdk, "pc",
                        c => c.InFlight == 2 && c.AckFloor == 2);
                    Assert.Equal(2UL, afterAck.AckFloor);
                    Assert.Contains(sink.Snapshot(), x => x.Envelope.Seq == 4UL && !x.Envelope.Redelivered);

                    // no more acks: seq 3/4 redeliver with Redelivered+attempts 2, then maxDeliveries=2 parks them
                    await WaitUntil(() => sink.Snapshot().Count(x =>
                        x.Envelope.Redelivered && x.Envelope.Attempts == 2) >= 2, "redelivery attempts=2", 5000);
                    InfoConsumerDto parked = await PollConsumerAsync(sdk, "pc",
                        c => c.Parked == 2 && c.InFlight == 0 && c.AckFloor == 4);
                    Assert.Equal(2L, parked.Parked);
                    Assert.Equal(4UL, parked.AckFloor);
                    int parkedCount = sink.Count;
                    await Task.Delay(250); // no further deliveries after parking
                    Assert.Equal(parkedCount, sink.Count);
                    Assert.Equal(4UL, parked.PumpCursor);

                    // durable ackFloor is persisted (debounced) to consumers/PUSH/pc.cur
                    await WaitUntil(() =>
                        ConsumerCursorStore.ReadCursor(dir, "PUSH", "pc") == 4, "debounced ackFloor persisted");
                    Assert.True(File.Exists(ConsumerCursorStore.DefinitionPath(dir, "PUSH", "pc")));

                    DeleteConsumerResponse deleted = await sdk.DeleteConsumerAsync("PUSH", "pc");
                    Assert.True(deleted.Deleted);
                    Assert.Empty(Directory.GetFiles(Path.Combine(dir, "consumers", "PUSH")));
                    Assert.Empty((await sdk.InfoAsync()).Consumers);
                }
                finally
                {
                    await raw.DisposeAsync();
                }
                await attached.DisposeAsync();
            }
            finally
            {
                await server.DisposeAsync();
            }
        }
        finally { Cleanup(dir); }
    }

    private static string Text(byte[] bytes) => Encoding.UTF8.GetString(bytes);

    // ------------------------------------------------------------------ SDK SubscribePush auto ack/nack
    [Fact]
    public async Task Push_SdkSubscribePush_AutoAcksOnResolve_AndNacksOnHandlerThrow()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "PUSH", Subjects = ["q.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    for (int i = 1; i <= 4; i++)
                        await sdk.PublishAsync("PUSH", "q.ok", Encoding.UTF8.GetBytes($"v{i}"));
                    var seen = new List<(ulong Seq, bool Redelivered, uint Attempts)>();
                    var seenLock = new object();
                    using var sub = sdk.SubscribePush("deliver.sdk", env =>
                    {
                        if (env.Seq == 2 && !env.Redelivered)
                            throw new InvalidOperationException("handler threw once");
                        lock (seenLock) seen.Add((env.Seq, env.Redelivered, env.Attempts));
                        return Task.CompletedTask;
                    });
                    Assert.True(await sdk.PingAsync());
                    await sdk.CreateConsumerAsync("PUSH", "sdkc", ephemeral: true, start: "first", push: new PushConfigDto
                    {
                        DeliverSubject = "deliver.sdk",
                        MaxInFlight = 1, // serializes deliveries so auto-ack/nack ordering is deterministic
                        AckWaitMs = 10_000,
                        AckPolicy = "explicit",
                    });

                    InfoConsumerDto done = await PollConsumerAsync(sdk, "sdkc",
                        c => c.AckFloor == 4 && c.InFlight == 0, 10_000);
                    Assert.Equal(4UL, done.AckFloor);
                    List<(ulong Seq, bool Redelivered, uint Attempts)> results;
                    lock (seenLock) results = [.. seen];
                    Assert.Equal([1UL, 2UL, 3UL, 4UL], results.Select(r => r.Seq));
                    // seq 2 initially threw before recording -> SDK nacked -> server redelivered it;
                    // the handler then completed and the SDK auto-acked the redelivered attempt.
                    Assert.All(results.Where(r => r.Seq != 2), r => Assert.Equal(1u, r.Attempts));
                    Assert.Contains(results, r => r is { Seq: 2, Redelivered: true, Attempts: 2 });
                }
                finally
                {
                    await attached.DisposeAsync();
                }
            }
            finally
            {
                await server.DisposeAsync();
            }
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ ackPolicy none
    [Fact]
    public async Task Push_AckPolicyNone_DeliversAtMostOnceWithoutAcks()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "PUSH", Subjects = ["n.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                var (raw, sink) = await SubscribeRawAsync(server, "deliver.none");
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    for (int i = 1; i <= 4; i++)
                        await sdk.PublishAsync("PUSH", "n.event", Encoding.UTF8.GetBytes($"e{i}"));
                    await sdk.CreateConsumerAsync("PUSH", "none", ephemeral: false, start: "first", push: new PushConfigDto
                    {
                        DeliverSubject = "deliver.none",
                        MaxInFlight = 2,
                        AckWaitMs = 80,
                        AckPolicy = "none",
                    });
                    await WaitUntil(() => sink.Count == 4, "all 4 delivered without acks", 5000);
                    Assert.Equal([1UL, 2UL, 3UL, 4UL], sink.Snapshot().Select(x => x.Envelope.Seq));
                    InfoConsumerDto c = await PollConsumerAsync(sdk, "none",
                        x => x.AckFloor == 4 && x.InFlight == 0);
                    Assert.Equal("none", c.AckPolicy);
                    await Task.Delay(250); // well past ackWaitMs: no redeliveries in none policy
                    Assert.Equal(4, sink.Count);
                    Assert.Equal(0L, c.Parked);
                }
                finally
                {
                    await raw.DisposeAsync();
                }
                await attached.DisposeAsync();
            }
            finally
            {
                await server.DisposeAsync();
            }
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ durable reload + ephemeral expiry
    [Fact]
    public async Task Push_DurableReloadKeepsAckFloor_AndEphemeralExpiresWithoutFiles()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "PUSH", Subjects = ["r.*"] },
            ]);

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 }))
            using (var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
                       {
                           EphemeralConsumerTimeout = TimeSpan.FromMilliseconds(200),
                           HealthProbeInterval = TimeSpan.FromMilliseconds(50),
                       }))
            {
                Server server = await StartServerAsync("push-a");
                try
                {
                    BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                    var (raw, sink) = await SubscribeRawAsync(server, "deliver.dp");
                    try
                    {
                        await using StreamsClient sdk = await ConnectSdkAsync(server);
                        await sdk.PublishAsync("PUSH", "r.first", "one"u8);  // seq 1
                        await sdk.PublishAsync("PUSH", "r.second", "two"u8); // seq 2
                        await sdk.CreateConsumerAsync("PUSH", "dp", ephemeral: false, start: "first", push: new PushConfigDto
                        {
                            DeliverSubject = "deliver.dp",
                            MaxInFlight = 1,
                            AckWaitMs = 5000,
                        });
                        await sdk.CreateConsumerAsync("PUSH", "ep", ephemeral: true, start: "first", push: new PushConfigDto
                        {
                            DeliverSubject = "deliver.ep",
                            MaxInFlight = 1,
                        });
                        List<string> files = Directory.GetFiles(Path.Combine(dir, "consumers", "PUSH"))
                            .Select(f => Path.GetFileName(f)!).OrderBy(f => f).ToList();
                        Assert.Equal(["dp.cur", "dp.json"], files); // ephemeral push writes no files

                        await WaitUntil(() => sink.Count == 1 && sink.Snapshot()[0].Envelope.Seq == 1, "seq1 delivered");
                        await sdk.AckAsync("PUSH", "dp", 1);
                        await WaitUntil(() => sink.Count == 2 && sink.Snapshot()[1].Envelope.Seq == 2, "seq2 delivered");
                        await sdk.AckAsync("PUSH", "dp", 2);
                        await PollConsumerAsync(sdk, "dp", c => c.AckFloor == 2);
                        await WaitUntil(() => ConsumerCursorStore.ReadCursor(dir, "PUSH", "dp") == 2,
                            "durable push ackFloor persisted");

                        // ephemeral consumer expiry (no acks/deliveries activity)
                        await PollConsumerAsync(sdk, "dp", c => c.Name == "dp");
                        long end = Environment.TickCount64 + 3000;
                        while ((await sdk.InfoAsync()).Consumers.Any(c => c.Name == "ep"))
                        {
                            if (Environment.TickCount64 >= end) throw new TimeoutException("ephemeral push consumer never expired");
                            await Task.Delay(20);
                        }
                        Assert.Equal(["dp.cur", "dp.json"],
                            Directory.GetFiles(Path.Combine(dir, "consumers", "PUSH"))
                                .Select(f => Path.GetFileName(f)!).OrderBy(f => f).ToList());
                    }
                    finally
                    {
                        await raw.DisposeAsync();
                    }
                    await attached.DisposeAsync();
                }
                finally
                {
                    await server.DisposeAsync();
                }
            }

            // reopen the same data dir: durable push consumer + ackFloor survive, pump resumes at seq 3
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 }))
            using (var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
                       {
                           EphemeralConsumerTimeout = TimeSpan.FromMilliseconds(200),
                           HealthProbeInterval = TimeSpan.FromMilliseconds(50),
                       }))
            {
                Server server = await StartServerAsync("push-b");
                try
                {
                    BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                    var (raw, sink) = await SubscribeRawAsync(server, "deliver.dp");
                    try
                    {
                        await using StreamsClient sdk = await ConnectSdkAsync(server);
                        InfoConsumerDto reloaded = Assert.Single((await sdk.InfoAsync()).Consumers);
                        Assert.Equal("dp", reloaded.Name);
                        Assert.Equal(2UL, reloaded.AckFloor);
                        Assert.Equal("deliver.dp", reloaded.DeliverSubject);
                        Assert.False(reloaded.Ephemeral);

                        await sdk.PublishAsync("PUSH", "r.third", "three"u8); // seq 3
                        await WaitUntil(() => sink.Count == 1 && sink.Snapshot()[0].Envelope.Seq == 3,
                            "resumed push at seq 3 after reload");
                        Assert.Equal("three", Text(sink.Snapshot()[0].Envelope.Payload));
                        Assert.False(sink.Snapshot()[0].Envelope.Redelivered);
                    }
                    finally
                    {
                        await raw.DisposeAsync();
                    }
                    await attached.DisposeAsync();
                }
                finally
                {
                    await server.DisposeAsync();
                }
            }
        }
        finally { Cleanup(dir); }
    }
}
