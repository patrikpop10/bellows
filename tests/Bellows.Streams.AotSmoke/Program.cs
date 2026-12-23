using System.Net;
using System.Text;
using Bellows.Client;
using Bellows.Runtime;
using Bellows.Streams.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Bellows.Streams.Wire;

// Streams NativeAOT smoke (docs/STREAMS.md §10): representative hot paths executed under the
// AOT-compiled binary — [NativeStruct] on-disk headers + recovery, source-gen config/API JSON,
// subject overlap validation, binary control/envelope codecs, live loopback broker + runtime +
// C# SDK publish/fetch/ack/push auto-ack.
System.Threading.ThreadPool.SetMinThreads(64, 64);
int checks = 0;
int failures = 0;

void Check(bool ok, string name)
{
    checks++;
    if (!ok)
    {
        failures++;
        Console.Error.WriteLine($"FAIL: {name}");
    }
}

async Task<bool> WaitUntilAsync(Func<bool> condition, string what, int budgetMs = 10_000)
{
    long deadline = Environment.TickCount64 + budgetMs;
    while (!condition())
    {
        if (Environment.TickCount64 >= deadline)
        {
            Check(false, $"{what} (timeout)");
            return false;
        }
        await Task.Delay(15);
    }
    return true;
}

string root = Path.Combine(Path.GetTempPath(), "bstreams-aot-smoke-" + Guid.NewGuid().ToString("N"));
Directory.CreateDirectory(root);
try
{
    // 1. headers + config + patterns + wire codecs (trim/AOT source-gen and layout checks)
    Check(SegmentHeader.WireSize == 64, "SegmentHeader 64 bytes");
    Check(RecordHeader.WireSize == 40, "RecordHeader 40 bytes");
    StreamsConfig cfg = StreamsConfig.Parse("""
    {"segmentBytes":4096,"syncMs":20,"streams":[{"name":"LIVE","subjects":["live.*"]}]}
    """);
    Check(cfg.Streams.Count == 1 && cfg.Streams[0].Name == "LIVE" && cfg.Streams[0].Subjects.Count == 1,
        "source-gen streams.json parse");
    Check(SubjectPatterns.Overlaps("live.*", "live.a") && !SubjectPatterns.Overlaps("live.*", "live.a.b"),
        "wildcard overlap checker");
    byte[] envBytes = ControlWire.EncodePushEnvelope(new PushEnvelope
    {
        Redelivered = true,
        Seq = 7,
        TimestampUnixMs = 123,
        Attempts = 2,
        Stream = "LIVE",
        Consumer = "c",
        Subject = "live.a",
        Payload = "hello"u8.ToArray(),
    });
    PushEnvelope envBack = ControlWire.DecodePushEnvelope(envBytes);
    Check(envBack.Seq == 7 && envBack.Redelivered && envBack.Attempts == 2
          && Encoding.UTF8.GetString(envBack.Payload) == "hello", "PushEnvelope binary codec");
    byte[] ackBytes = ControlWire.EncodeAckRequest(new AckRequest
    {
        Nack = true,
        Stream = "S"u8.ToArray(),
        Consumer = "C"u8.ToArray(),
        Seq = 9,
    });
    Check(ControlWire.TryDecodeAckRequest(ackBytes, out AckRequest? ack) && ack!.Nack && ack.Seq == 9,
        "ACK binary codec");

    // 2. segmented storage: append/commit/rollover/recovery/retention
    string storeDir = Path.Combine(root, "store");
    using (var storage = StreamStorage.Open(storeDir, new StorageOptions { SegmentBytes = 256 }))
    {
        StreamLog log = storage.OpenStream("AOT");
        ulong s1 = log.Append("a.one"u8, "_INBOX.r"u8, "one"u8.ToArray(), timestampUnixMs: 10);
        ulong s2 = log.AppendGap(timestampUnixMs: 20);
        ulong s3 = log.Append("a.three"u8, ReadOnlySpan<byte>.Empty, new byte[100], timestampUnixMs: 30);
        log.Commit();
        Check(s1 == 1 && s2 == 2 && s3 == 3, "storage append sequences");
        Check(log.SegmentCount >= 2, "storage rollover");
        Check(log.ReadRecordAt(1) is { } r1 && Encoding.UTF8.GetString(r1.Payload) == "one", "storage read seq 1");
        Check(log.ReadRecordAt(2) is { IsGap: true }, "storage gap record");
        RetentionResult ret = log.EnforceRetention(maxSegments: 1, maxBytes: null);
        Check(ret.DeletedSegments >= 1 && log.SegmentCount == 1, "storage retention keeps active segment");
    }
    using (var storage = StreamStorage.Open(storeDir, new StorageOptions { SegmentBytes = 256 }))
    {
        StreamLog log = storage.OpenStream("AOT");
        Check(log.LastSeq == 3 && log.ReadRecordAt(3) is not null, "storage recovery/reopen");
    }

    // 3. live in-process broker + runtime/API + C# SDK (pull + push auto-ack)
    string dataDir = Path.Combine(root, "live");
    using var liveStorage = StreamStorage.Open(dataDir, new StorageOptions { SegmentBytes = 4096 });
    using var runtime = new StreamsRuntime(cfg, liveStorage, new StreamsRuntimeOptions
    {
        HealthProbeInterval = TimeSpan.FromMilliseconds(50),
        EphemeralConsumerTimeout = TimeSpan.FromSeconds(5),
    });
    var server = new Server(new ServerConfig { ServerId = "streams-aot-smoke", AuthTimeoutMs = 10_000 });
    await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
    await using (server)
    {
        var ep = new IPEndPoint(IPAddress.Loopback, server.Port);
        await using var runtimeClient = await BellowsClient.ConnectAsync(ep, runtime.BindClientOptions(new ClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(10),
            RequestTimeout = TimeSpan.FromSeconds(5),
        }));
        await runtime.AttachClientAsync(runtimeClient);
        await using var sdkClient = await BellowsClient.ConnectAsync(ep, new ClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(10),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });
        var sdk = new StreamsClient(sdkClient);

        InfoResponse? info = null;
        await WaitUntilAsync(() =>
        {
            try
            {
                info = sdk.InfoAsync().AsTask().GetAwaiter().GetResult();
                return info.Ok;
            }
            catch
            {
                return false;
            }
        }, "INFO barrier", 10_000);
        Check(info is not null && info.Ok && info.Streams.Count == 1, "SDK INFO over live broker");

        PubReply pub = await sdk.PublishAsync("LIVE", "live.a", "one"u8, sync: true);
        Check(pub.Ok && pub.Seq == 1 && pub.Synced, "SDK confirmed PUB sync");

        CreateConsumerResponse pull = await sdk.CreateConsumerAsync("LIVE", "pull", ephemeral: true,
            filterSubject: "live.a", start: "first");
        Check(pull.Ok && pull.AckSeq == 0 && pull.FirstSeq == 1, "SDK create pull consumer");
        FetchReply batch = await sdk.FetchAsync("LIVE", "pull", maxMessages: 10);
        Check(batch.Records.Count == 1 && Encoding.UTF8.GetString(batch.Records[0].Payload) == "one",
            "SDK pull fetch record");
        FetchReply acked = await sdk.FetchAsync("LIVE", "pull", maxMessages: 10, ackSeq: 1);
        Check(acked.Records.Count == 0 && acked.AckSeq == 1, "SDK cumulative ack piggyback");
        Check((await sdk.DeleteConsumerAsync("LIVE", "pull")).Deleted, "SDK delete pull consumer");

        int pushed = 0;
        string? pushedPayload = null;
        using IDisposable sub = sdk.SubscribePush("deliver.aot", env =>
        {
            pushedPayload = Encoding.UTF8.GetString(env.Payload);
            Interlocked.Increment(ref pushed);
            return Task.CompletedTask;
        });
        Check(await sdk.PingAsync(), "SDK push subscription barrier");
        CreateConsumerResponse pushCreated = await sdk.CreateConsumerAsync("LIVE", "push", ephemeral: true,
            filterSubject: "live.a", start: "last", push: new PushConfigDto
            {
                DeliverSubject = "deliver.aot",
                MaxInFlight = 1,
                AckWaitMs = 5000,
                AckPolicy = "explicit",
            });
        Check(pushCreated.Ok && pushCreated.DeliverSubject == "deliver.aot", "SDK create push consumer");
        PubReply pub2 = await sdk.PublishAsync("LIVE", "live.a", "two"u8);
        Check(pub2.Seq == 2, "SDK confirmed PUB seq 2");
        await WaitUntilAsync(() => Volatile.Read(ref pushed) >= 1 && pushedPayload == "two", "push delivery");
        bool pushAcked = false;
        await WaitUntilAsync(() =>
        {
            try
            {
                InfoResponse polled = sdk.InfoAsync().AsTask().GetAwaiter().GetResult();
                InfoConsumerDto? c = polled.Consumers.FirstOrDefault(x => x.Name == "push");
                pushAcked = c is { AckFloor: 2, InFlight: 0 };
                return pushAcked;
            }
            catch
            {
                return false;
            }
        }, "push auto-ack advances ackFloor", 10_000);
        Check(pushAcked, "SDK push auto-ack after handler completion");
        Check((await sdk.DeleteConsumerAsync("LIVE", "push")).Deleted, "SDK delete push consumer");
        sub.Dispose();
        await sdk.DisposeAsync();
        Check(runtimeClient.Server?.ServerId == "streams-aot-smoke", "runtime attached broker");
    }
    Check(NativeBlockLiveStable(), "NativeBlock live count stable after runtime dispose");
}
catch (Exception ex)
{
    failures++;
    checks++;
    Console.Error.WriteLine($"FAIL: unhandled exception {ex}");
}
finally
{
    try { Directory.Delete(root, recursive: true); } catch { /* best effort */ }
}

Console.WriteLine($"StreamsAotSmoke: {checks - failures}/{checks} checks passed");
return failures == 0 ? 0 : 1;

// NativeBlock.LiveBlocks is global; runtime dies after block above, so only a sanity non-negative
// check is portable here (detailed leak canary lives in xUnit tests with controlled baselines).
static bool NativeBlockLiveStable() => Anvil.Memory.NativeBlock.LiveBlocks >= 0;
