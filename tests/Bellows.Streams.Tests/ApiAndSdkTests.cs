using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bellows.Client;
using Bellows.Runtime;
using Bellows.Streams.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Bellows.Streams.Wire;
using Xunit;

namespace Bellows.Streams.Tests;

/// <summary>M2.3 gates: binary control codecs, six-subject API, confirmed $STREAM.PUB + msgId
/// dedupe + sync barrier, pull consumers (durable cursor, serial lease, filter, long-poll, NACK),
/// token auth + JSON fetch mode, durable reload/ephemeral expiry, StreamsClient muxed inbox with
/// tiny AliasMax, and ConsumeAsync auto-ack.</summary>
public class ApiAndSdkTests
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
            await Task.Delay(10);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }

    private static async Task<Server> StartServerAsync(string id = "api-test", uint? aliasMax = null)
    {
        var server = new Server(new ServerConfig
        {
            ServerId = id,
            AuthTimeoutMs = 10_000,
            AliasMax = aliasMax ?? (1u << 20),
        });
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

    private static ValueTask<StreamsClient> ConnectSdkAsync(Server server, StreamsClientOptions? options = null) =>
        StreamsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port), options ?? new StreamsClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(5),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });

    private static byte[] JsonBytes<T>(T value, JsonTypeInfo<T> info) =>
        JsonSerializer.SerializeToUtf8Bytes(value, info);

    private static string Text(byte[] bytes) => Encoding.UTF8.GetString(bytes);

    // ------------------------------------------------------------------ wire codecs
    [Fact]
    public void ControlWire_BinaryFramesRoundTripAndRejectMalformed()
    {
        byte[] pubReqBytes = ControlWire.EncodePubRequest(new PubRequest
        {
            Token = "tok"u8.ToArray(),
            Sync = true,
            RequestId = 0x1122334455667788UL,
            MsgId = 99,
            Stream = "DRAW"u8.ToArray(),
            Subject = "draw.s.events"u8.ToArray(),
            ReplyTo = "_INBOX.x"u8.ToArray(),
            Payload = [1, 2, 3, 4],
        });
        Assert.True(ControlWire.TryDecodePubRequest(pubReqBytes, out PubRequest? pubReq));
        Assert.Equal("tok"u8.ToArray(), pubReq!.Token);
        Assert.True(pubReq.Sync);
        Assert.Equal(0x1122334455667788UL, pubReq.RequestId);
        Assert.Equal(99UL, pubReq.MsgId);
        Assert.Equal("DRAW", Text(pubReq.Stream));
        Assert.Equal("draw.s.events", Text(pubReq.Subject));
        Assert.Equal("_INBOX.x", Text(pubReq.ReplyTo));
        Assert.Equal([1, 2, 3, 4], pubReq.Payload);
        Assert.False(ControlWire.TryDecodePubRequest(pubReqBytes.AsSpan(0, pubReqBytes.Length - 1), out _));
        Assert.False(ControlWire.TryDecodePubRequest([.. pubReqBytes, 0], out _));

        byte[] pubReplyBytes = ControlWire.EncodePubReply(new PubReply
        {
            Ok = true,
            Synced = true,
            Deduplicated = true,
            RequestId = 0x1122334455667788UL,
            Seq = 42,
            Error = null,
        });
        Assert.Equal(0x1122334455667788UL, ControlWire.ReadReplyRequestId(pubReplyBytes));
        PubReply pubReply = ControlWire.DecodePubReply(pubReplyBytes);
        Assert.True(pubReply.Ok);
        Assert.True(pubReply.Synced);
        Assert.True(pubReply.Deduplicated);
        Assert.Equal(42UL, pubReply.Seq);
        Assert.Null(pubReply.Error);
        PubReply errReply = ControlWire.DecodePubReply(ControlWire.EncodePubReply(new PubReply
        {
            Ok = false,
            RequestId = 7,
            Error = "nope",
        }));
        Assert.False(errReply.Ok);
        Assert.Equal("nope", errReply.Error);
        Assert.Equal(7UL, errReply.RequestId);

        byte[] fetchReqBytes = ControlWire.EncodeFetchRequest(new FetchRequest
        {
            Token = [],
            RequestId = 55,
            Stream = "S"u8.ToArray(),
            Consumer = "C"u8.ToArray(),
            MaxMessages = 12,
            HasAckSeq = true,
            AckSeq = 34,
            Nack = true,
            ExpiresMs = 250,
        });
        Assert.True(ControlWire.TryDecodeFetchRequest(fetchReqBytes, out FetchRequest? fetchReq));
        Assert.Equal(55UL, fetchReq!.RequestId);
        Assert.Equal("S", Text(fetchReq.Stream));
        Assert.Equal("C", Text(fetchReq.Consumer));
        Assert.Equal(12, fetchReq.MaxMessages);
        Assert.True(fetchReq.HasAckSeq);
        Assert.Equal(34UL, fetchReq.AckSeq);
        Assert.True(fetchReq.Nack);
        Assert.Equal(250, fetchReq.ExpiresMs);

        byte[] fetchReplyBytes = ControlWire.EncodeFetchReply(new FetchReply
        {
            Ok = true,
            Redelivered = true,
            More = true,
            RequestId = 55,
            AckSeq = 10,
            LeaseFrom = 11,
            LeaseTo = 12,
            LeaseDeadlineUnixMs = 123456,
            Skipped = 2,
            Records =
            [
                new FetchRecordWire
                {
                    Seq = 11,
                    TimestampUnixMs = 999,
                    Subject = "a.b"u8.ToArray(),
                    ReplyTo = "_INBOX.r"u8.ToArray(),
                    Payload = [9, 8],
                    Flags = 1,
                    Redelivered = true,
                },
            ],
        });
        Assert.Equal(55UL, ControlWire.ReadReplyRequestId(fetchReplyBytes));
        FetchReply fetchReply = ControlWire.DecodeFetchReply(fetchReplyBytes);
        Assert.True(fetchReply.Ok);
        Assert.True(fetchReply.Redelivered);
        Assert.True(fetchReply.More);
        Assert.Equal(10UL, fetchReply.AckSeq);
        Assert.Equal(11UL, fetchReply.LeaseFrom);
        Assert.Equal(12UL, fetchReply.LeaseTo);
        Assert.Equal(123456L, fetchReply.LeaseDeadlineUnixMs);
        Assert.Equal(2UL, fetchReply.Skipped);
        var rec = Assert.Single(fetchReply.Records);
        Assert.Equal(11UL, rec.Seq);
        Assert.Equal(999L, rec.TimestampUnixMs);
        Assert.Equal("a.b", Text(rec.Subject));
        Assert.Equal("_INBOX.r", Text(rec.ReplyTo));
        Assert.Equal([9, 8], rec.Payload);
        Assert.Equal(1u, rec.Flags);
        Assert.True(rec.Redelivered);
        Assert.Throws<InvalidDataException>(() => ControlWire.DecodeFetchReply(
            fetchReplyBytes.AsSpan(0, fetchReplyBytes.Length - 1)));
        Assert.Throws<InvalidDataException>(() => ControlWire.DecodePubReply([]));

        byte[] ackBytes = ControlWire.EncodeAckRequest(new AckRequest
        {
            Token = "t"u8.ToArray(),
            Nack = true,
            Stream = "S"u8.ToArray(),
            Consumer = "C"u8.ToArray(),
            Seq = 77,
        });
        Assert.True(ControlWire.TryDecodeAckRequest(ackBytes, out AckRequest? ack));
        Assert.True(ack!.Nack);
        Assert.Equal(77UL, ack.Seq);
        Assert.Equal("S", Text(ack.Stream));
        Assert.Equal("C", Text(ack.Consumer));
        Assert.Equal("t"u8.ToArray(), ack.Token);
        Assert.False(ControlWire.TryDecodeAckRequest(ackBytes.AsSpan(0, 3), out _));
    }

    // ------------------------------------------------------------------ confirmed PUB / dedupe / sync
    [Fact]
    public async Task Sdk_PublishConfirmed_ForcesSyncCommit_AndDedupeWindowEvicts()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 5000, [
                new StreamDefinitionConfig { Name = "ORDERS", Subjects = ["orders.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                PubDedupeCapacity = 2,
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    StreamLog log = runtime.GetStream("ORDERS");

                    var sw = System.Diagnostics.Stopwatch.StartNew();
                    PubReply p1 = await sdk.PublishAsync("ORDERS", "orders.created", "hello"u8,
                        replyTo: "_INBOX.r"u8, sync: false);
                    Assert.Equal(1UL, p1.Seq);
                    Assert.False(p1.Synced);
                    Assert.False(p1.Deduplicated);
                    Assert.Equal(0UL, log.LastCommittedSeq); // 5 s barrel has not fired
                    StreamRecord r1 = log.ReadRecordAt(1)!;
                    Assert.Equal("orders.created", r1.SubjectText);
                    Assert.Equal("_INBOX.r", r1.ReplyToText);
                    Assert.Equal("hello", r1.PayloadText);
                    Assert.False(r1.IsGap);

                    PubReply pSync = await sdk.PublishAsync("ORDERS", "orders.created", "synced"u8, sync: true);
                    Assert.Equal(2UL, pSync.Seq);
                    Assert.True(pSync.Synced);
                    Assert.True(log.LastCommittedSeq >= 2);
                    Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"sync publish waited {sw.Elapsed}");
                    Assert.True(File.ReadAllBytes(log.SegmentPaths()[0]).Length == 4096);

                    // msgId dedupe window = 2
                    PubReply d1 = await sdk.PublishAsync("ORDERS", "orders.a", "first"u8, msgId: 42);
                    Assert.Equal(3UL, d1.Seq);
                    Assert.False(d1.Deduplicated);
                    PubReply d2 = await sdk.PublishAsync("ORDERS", "orders.a", "second"u8, msgId: 42);
                    Assert.Equal(3UL, d2.Seq);
                    Assert.True(d2.Deduplicated);
                    Assert.Equal(3UL, log.LastSeq); // no second append
                    Assert.Equal("first", log.ReadRecordAt(3)!.PayloadText);

                    Assert.Equal(4UL, (await sdk.PublishAsync("ORDERS", "orders.a", "m43"u8, msgId: 43)).Seq);
                    Assert.Equal(5UL, (await sdk.PublishAsync("ORDERS", "orders.a", "m44"u8, msgId: 44)).Seq);
                    // 43 and 44 evicted 42 -> publishing 42 again appends a new record
                    PubReply d3 = await sdk.PublishAsync("ORDERS", "orders.a", "again"u8, msgId: 42);
                    Assert.Equal(6UL, d3.Seq);
                    Assert.False(d3.Deduplicated);
                    Assert.Equal(6UL, log.LastSeq);

                    // a new stream message via normal ingest still uses seq 7
                    PubReply d4 = await sdk.PublishAsync("ORDERS", "orders.b", "b7"u8);
                    Assert.Equal(7UL, d4.Seq);

                    InfoResponse info = await sdk.InfoAsync();
                    Assert.True(info.Ok);
                    Assert.Equal("$STREAM.", info.ApiPrefix);
                    Assert.Equal(7L, info.Ingested);
                    var streamInfo = Assert.Single(info.Streams);
                    Assert.Equal("ORDERS", streamInfo.Name);
                    Assert.Equal(7UL, streamInfo.LastSeq);
                    Assert.Equal(["orders.*"], streamInfo.Subjects);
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

    // ------------------------------------------------------------------ pull fetch: filter, clamp, lease, NACK, long-poll
    [Fact]
    public async Task Sdk_PullFetch_AppliesCumulativeAckClamp_Filter_LeaseExpiry_Nack_AndLongPollWake()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "EVENTS", Subjects = ["ev.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                ConsumerLeaseDuration = TimeSpan.FromMilliseconds(150),
                EphemeralConsumerTimeout = TimeSpan.FromMinutes(1),
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    StreamLog log = runtime.GetStream("EVENTS");

                    // seqs: 1=ev.a, 2=ev.b, 3=ev.a, 4=ev.b
                    await sdk.PublishAsync("EVENTS", "ev.a", "one"u8);
                    await sdk.PublishAsync("EVENTS", "ev.b", "two"u8);
                    await sdk.PublishAsync("EVENTS", "ev.a", "three"u8);
                    await sdk.PublishAsync("EVENTS", "ev.b", "four"u8);

                    CreateConsumerResponse created = await sdk.CreateConsumerAsync("EVENTS", "c1",
                        ephemeral: false, filterSubject: "*.b", start: "first");
                    Assert.True(created.Ok);
                    Assert.Equal(0UL, created.AckSeq);
                    Assert.Equal(1UL, created.FirstSeq);
                    Assert.True(File.Exists(ConsumerCursorStore.DefinitionPath(dir, "EVENTS", "c1")));
                    Assert.True(File.Exists(ConsumerCursorStore.CursorPath(dir, "EVENTS", "c1")));

                    FetchReply batch = await sdk.FetchAsync("EVENTS", "c1", maxMessages: 10);
                    Assert.Equal([2UL, 4UL], batch.Records.Select(r => r.Seq));
                    Assert.Equal("two", Text(batch.Records[0].Payload));
                    Assert.Equal("four", Text(batch.Records[1].Payload));
                    Assert.Equal(1UL, batch.LeaseFrom);
                    Assert.Equal(4UL, batch.LeaseTo); // filtered seq 1/3 are covered by the lease through 4
                    Assert.Equal(0UL, batch.AckSeq);
                    Assert.False(batch.Redelivered);
                    Assert.True(batch.LeaseDeadlineUnixMs > 0);
                    Assert.False(batch.More);

                    // cumulative ack arrives on the NEXT fetch; empty fetch at the tail
                    FetchReply acked = await sdk.FetchAsync("EVENTS", "c1", maxMessages: 10, ackSeq: 4);
                    Assert.Empty(acked.Records);
                    Assert.Equal(4UL, acked.AckSeq);
                    Assert.Equal(4UL, ConsumerCursorStore.ReadCursor(dir, "EVENTS", "c1"));

                    // bogus ack above lastSeq is clamped to lastSeq and cannot skip future records
                    await sdk.PublishAsync("EVENTS", "ev.b", "five"u8); // seq 5
                    await sdk.PublishAsync("EVENTS", "ev.a", "six"u8);  // seq 6
                    FetchReply bogus = await sdk.FetchAsync("EVENTS", "c1", maxMessages: 1, ackSeq: 99_999);
                    // clamp sets ack to 6, so the batch scans 7..6 -> empty
                    Assert.Empty(bogus.Records);
                    Assert.Equal(6UL, bogus.AckSeq);
                    await sdk.PublishAsync("EVENTS", "ev.b", "seven"u8); // seq 7 must not be skipped
                    FetchReply afterBogus = await sdk.FetchAsync("EVENTS", "c1", maxMessages: 1, ackSeq: 6);
                    Assert.Equal([7UL], afterBogus.Records.Select(r => r.Seq));
                    Assert.Equal("seven", Text(afterBogus.Records[0].Payload));

                    // filtered-only records advance the cursor automatically (no busy spin)
                    CreateConsumerResponse filtered = await sdk.CreateConsumerAsync("EVENTS", "cf",
                        ephemeral: true, filterSubject: "*.zz", start: "first");
                    Assert.True(filtered.Ephemeral);
                    FetchReply filteredEmpty = await sdk.FetchAsync("EVENTS", "cf", maxMessages: 10);
                    Assert.Empty(filteredEmpty.Records);
                    Assert.Equal(7UL, filteredEmpty.AckSeq); // all 7 existing records skipped
                    await sdk.PublishAsync("EVENTS", "ev.b", "eight"u8); // seq 8
                    FetchReply filteredStill = await sdk.FetchAsync("EVENTS", "cf", maxMessages: 10);
                    Assert.Empty(filteredStill.Records);
                    Assert.Equal(8UL, filteredStill.AckSeq);

                    // lease expiry redelivers seq with Redelivered flag
                    await sdk.CreateConsumerAsync("EVENTS", "lease", ephemeral: false, start: "first");
                    FetchReply first = await sdk.FetchAsync("EVENTS", "lease", maxMessages: 1);
                    Assert.Equal([1UL], first.Records.Select(r => r.Seq));
                    Assert.False(first.Redelivered);
                    await Task.Delay(220); // > 150 ms lease duration
                    FetchReply expired = await sdk.FetchAsync("EVENTS", "lease", maxMessages: 1);
                    Assert.Equal([1UL], expired.Records.Select(r => r.Seq));
                    Assert.True(expired.Redelivered);
                    Assert.True(expired.Records[0].Redelivered);

                    // explicit NACK flag on the next fetch redelivers the same batch
                    FetchReply nacked = await sdk.FetchAsync("EVENTS", "lease", maxMessages: 1, nack: true);
                    Assert.Equal([1UL], nacked.Records.Select(r => r.Seq));
                    Assert.True(nacked.Redelivered);

                    // acking 1 advances cleanly to seq 2 without redelivery
                    FetchReply nextRec = await sdk.FetchAsync("EVENTS", "lease", maxMessages: 1, ackSeq: 1);
                    Assert.Equal([2UL], nextRec.Records.Select(r => r.Seq));
                    Assert.False(nextRec.Redelivered);

                    // long-poll: timeout returns empty after ~expiresMs without busy spin
                    await sdk.CreateConsumerAsync("EVENTS", "lp", ephemeral: true, start: "last");
                    var sw = System.Diagnostics.Stopwatch.StartNew();
                    FetchReply timedOut = await sdk.FetchAsync("EVENTS", "lp", expiresMs: 250);
                    Assert.Empty(timedOut.Records);
                    Assert.True(sw.ElapsedMilliseconds >= 180, $"long-poll returned after {sw.ElapsedMilliseconds} ms");

                    // long-poll wakes on append signal, and the API pump stays responsive meanwhile
                    Task<FetchReply> parked = sdk.FetchAsync("EVENTS", "lp", maxMessages: 1, expiresMs: 5000).AsTask();
                    await Task.Delay(60);
                    InfoResponse infoDuringPoll = await sdk.InfoAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500));
                    Assert.True(infoDuringPoll.Ok);
                    await sdk.PublishAsync("EVENTS", "ev.b", "wake"u8); // seq 9
                    FetchReply woken = await parked.WaitAsync(TimeSpan.FromSeconds(2));
                    Assert.Equal([9UL], woken.Records.Select(r => r.Seq));
                    Assert.Equal("wake", Text(woken.Records[0].Payload));

                    // ACK/NACK fire-and-forget subject updates the pull cursor too
                    await sdk.AckAsync("EVENTS", "lp", 9);
                    InfoResponse info = await PollInfoAsync(sdk, i =>
                        i.Consumers.Any(c => c.Name == "lp" && c.AckSeq == 9));
                    Assert.Contains(info.Consumers, c => c.Name == "lp" && c.AckSeq == 9 && !c.LeaseActive);
                    await sdk.NackAsync("EVENTS", "lp", 9);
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

    private static async Task<InfoResponse> PollInfoAsync(StreamsClient sdk, Func<InfoResponse, bool> predicate,
        int timeoutMs = 5000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (true)
        {
            InfoResponse info = await sdk.InfoAsync();
            if (predicate(info)) return info;
            if (Environment.TickCount64 >= deadline)
                throw new TimeoutException("INFO predicate never became true");
            await Task.Delay(20);
        }
    }

    // ------------------------------------------------------------------ durable reload + ephemeral hygiene
    [Fact]
    public async Task Sdk_DurableConsumerPersistsAcrossRestart_AndEphemeralConsumerLeavesNoFilesAndExpires()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "DUR", Subjects = ["d.*"] },
            ]);

            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 }))
            using (var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
                       {
                           EphemeralConsumerTimeout = TimeSpan.FromMilliseconds(200),
                           HealthProbeInterval = TimeSpan.FromMilliseconds(50),
                       }))
            {
                Server server = await StartServerAsync("dur-a");
                try
                {
                    BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                    try
                    {
                        await using StreamsClient sdk = await ConnectSdkAsync(server);
                        await sdk.PublishAsync("DUR", "d.one", "one"u8);
                        await sdk.PublishAsync("DUR", "d.two", "two"u8);
                        await sdk.CreateConsumerAsync("DUR", "dc", ephemeral: false, start: "first");
                        await sdk.CreateConsumerAsync("DUR", "ec", ephemeral: true, start: "first");

                        // ephemeral consumer never writes .json/.cur
                        List<string> files = Directory.GetFiles(Path.Combine(dir, "consumers", "DUR"))
                            .Select(f => Path.GetFileName(f)!).OrderBy(f => f).ToList();
                        Assert.Equal(["dc.cur", "dc.json"], files);

                        FetchReply first = await sdk.FetchAsync("DUR", "dc", maxMessages: 1);
                        Assert.Equal([1UL], first.Records.Select(r => r.Seq));
                        // next fetch acks seq 1 and returns seq 2 (ackSeq 1 persisted)
                        FetchReply second = await sdk.FetchAsync("DUR", "dc", maxMessages: 1, ackSeq: 1);
                        Assert.Equal([2UL], second.Records.Select(r => r.Seq));
                        Assert.Equal(1UL, ConsumerCursorStore.ReadCursor(dir, "DUR", "dc"));

                        // ephemeral consumer expires on inactivity; no files ever appear
                        await PollInfoAsync(sdk, i => !i.Consumers.Any(c => c.Name == "ec"));
                        Assert.Equal(["dc.cur", "dc.json"],
                            Directory.GetFiles(Path.Combine(dir, "consumers", "DUR"))
                                .Select(f => Path.GetFileName(f)!).OrderBy(f => f).ToList());
                        await Assert.ThrowsAsync<StreamsApiException>(
                            async () => await sdk.FetchAsync("DUR", "ec", maxMessages: 1));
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

            // reopen the same data directory: durable consumer + cursor reloaded
            using (var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 }))
            using (var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
                       {
                           EphemeralConsumerTimeout = TimeSpan.FromMilliseconds(200),
                           HealthProbeInterval = TimeSpan.FromMilliseconds(50),
                       }))
            {
                Server server = await StartServerAsync("dur-b");
                try
                {
                    BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                    try
                    {
                        await using StreamsClient sdk = await ConnectSdkAsync(server);
                        InfoResponse info = await sdk.InfoAsync();
                        var dc = Assert.Single(info.Consumers);
                        Assert.Equal("dc", dc.Name);
                        Assert.Equal(1UL, dc.AckSeq);
                        Assert.False(dc.Ephemeral);

                        // lease state is not durable; seq 2 (unacked before restart) is delivered again
                        FetchReply resumed = await sdk.FetchAsync("DUR", "dc", maxMessages: 1);
                        Assert.Equal([2UL], resumed.Records.Select(r => r.Seq));
                        Assert.Equal(1UL, resumed.AckSeq);
                        Assert.Equal([2UL], resumed.Records.Select(r => r.Seq));

                        DeleteConsumerResponse deleted = await sdk.DeleteConsumerAsync("DUR", "dc");
                        Assert.True(deleted.Ok);
                        Assert.True(deleted.Deleted);
                        Assert.Empty(Directory.GetFiles(Path.Combine(dir, "consumers", "DUR")));
                        Assert.Empty((await sdk.InfoAsync()).Consumers);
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
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ token auth + JSON fetch mode
    [Fact]
    public async Task Api_JsonFetchMode_TokenAuth_AndUnauthorizedMutatingEndpoints()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "SEC", Subjects = ["sec.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                ApiToken = "topsecret",
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using var raw = await BellowsClient.ConnectAsync(
                        new IPEndPoint(IPAddress.Loopback, server.Port),
                        new ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(5), RequestTimeout = TimeSpan.FromSeconds(5) });

                    // INFO is read-only: works with an empty body / no token
                    BellowsMessage infoMsg = await raw.RequestAsync("$STREAM.INFO", ReadOnlySpan<byte>.Empty,
                        default).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                    InfoResponse info = JsonSerializer.Deserialize(infoMsg.Payload,
                        ControlJsonContext.Default.InfoResponse)!;
                    Assert.True(info.Ok);
                    Assert.Equal("$STREAM.", info.ApiPrefix);

                    // CREATE without token is rejected
                    byte[] createNoToken = JsonBytes(new CreateConsumerRequest
                    {
                        RequestId = 10,
                        Stream = "SEC",
                        Name = "c1",
                        Start = "first",
                    }, ControlJsonContext.Default.CreateConsumerRequest);
                    BellowsMessage createDeniedMsg = await raw.RequestAsync("$STREAM.CONSUMER.CREATE",
                        createNoToken).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                    var createDenied = JsonSerializer.Deserialize(createDeniedMsg.Payload,
                        ControlJsonContext.Default.CreateConsumerResponse)!;
                    Assert.False(createDenied.Ok);
                    Assert.Contains("unauthorized", createDenied.Error);
                    Assert.Equal(10UL, createDenied.RequestId);

                    // CREATE with token succeeds (durable)
                    byte[] createOkBytes = JsonBytes(new CreateConsumerRequest
                    {
                        RequestId = 11,
                        Token = "topsecret",
                        Stream = "SEC",
                        Name = "c1",
                        Start = "first",
                    }, ControlJsonContext.Default.CreateConsumerRequest);
                    BellowsMessage createOkMsg = await raw.RequestAsync("$STREAM.CONSUMER.CREATE",
                        createOkBytes).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                    var createOk = JsonSerializer.Deserialize(createOkMsg.Payload,
                        ControlJsonContext.Default.CreateConsumerResponse)!;
                    Assert.True(createOk.Ok);
                    Assert.Equal(11UL, createOk.RequestId);
                    Assert.Equal(0UL, createOk.AckSeq);
                    Assert.Equal(1UL, createOk.FirstSeq);

                    // ingest one record through the normal broker lane, then JSON-mode FETCH
                    raw.Publish("sec.one", "payload-1"u8);
                    raw.Flush();
                    await WaitUntil(() => runtime.GetStream("SEC").LastSeq >= 1, "sec.one ingested");

                    byte[] fetchJsonBytes = JsonBytes(new FetchJsonRequest
                    {
                        RequestId = 12,
                        Token = "topsecret",
                        Stream = "SEC",
                        Consumer = "c1",
                        MaxMessages = 10,
                        ExpiresMs = 0,
                    }, ControlJsonContext.Default.FetchJsonRequest);
                    BellowsMessage fetchMsg = await raw.RequestAsync("$STREAM.CONSUMER.FETCH", fetchJsonBytes)
                        .AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                    FetchJsonResponse fetchResp = JsonSerializer.Deserialize(fetchMsg.Payload,
                        ControlJsonContext.Default.FetchJsonResponse)!;
                    Assert.True(fetchResp.Ok);
                    Assert.Equal(12UL, fetchResp.RequestId);
                    var fetchRec = Assert.Single(fetchResp.Records);
                    Assert.Equal("sec.one", fetchRec.Subject);
                    Assert.Equal("payload-1", Text(Convert.FromBase64String(fetchRec.Payload)));
                    Assert.Equal(1UL, fetchResp.LeaseFrom);
                    Assert.Equal(1UL, fetchResp.LeaseTo);

                    // JSON FETCH without token is denied
                    byte[] fetchDeniedBytes = JsonBytes(new FetchJsonRequest
                    {
                        RequestId = 13,
                        Stream = "SEC",
                        Consumer = "c1",
                    }, ControlJsonContext.Default.FetchJsonRequest);
                    BellowsMessage fetchDeniedMsg = await raw.RequestAsync("$STREAM.CONSUMER.FETCH", fetchDeniedBytes)
                        .AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                    FetchJsonResponse fetchDenied = JsonSerializer.Deserialize(fetchDeniedMsg.Payload,
                        ControlJsonContext.Default.FetchJsonResponse)!;
                    Assert.False(fetchDenied.Ok);
                    Assert.Contains("unauthorized", fetchDenied.Error);
                    Assert.Equal(13UL, fetchDenied.RequestId);

                    // SDK with wrong token: INFO open, mutating/fetch endpoints fail cleanly
                    await using StreamsClient sdkBad = await ConnectSdkAsync(server, new StreamsClientOptions
                    {
                        ApiToken = "wrong",
                        ConnectTimeout = TimeSpan.FromSeconds(5),
                        RequestTimeout = TimeSpan.FromSeconds(5),
                    });
                    Assert.True((await sdkBad.InfoAsync()).Ok);
                    await Assert.ThrowsAsync<StreamsApiException>(
                        async () => await sdkBad.CreateConsumerAsync("SEC", "c2"));
                    await Assert.ThrowsAsync<StreamsApiException>(
                        async () => await sdkBad.PublishAsync("SEC", "sec.x", "x"u8));
                    await Assert.ThrowsAsync<StreamsApiException>(
                        async () => await sdkBad.FetchAsync("SEC", "c1", maxMessages: 1));
                    await Assert.ThrowsAsync<StreamsApiException>(
                        async () => await sdkBad.DeleteConsumerAsync("SEC", "c1"));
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

    // ------------------------------------------------------------------ tiny AliasMax = no per-request alias burn
    [Fact]
    public async Task Sdk_MuxedInbox_ZeroPerRequestAliasBurn_UnderTinyAliasMax()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "ALIAS", Subjects = ["a.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync("alias-max", aliasMax: 100);
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    await sdk.CreateConsumerAsync("ALIAS", "c", ephemeral: true, start: "first");

                    // 150 request/reply calls over one inbox subscription. If any call minted a
                    // fresh _INBOX.<guid> alias, the client would pass AliasMax=100 and fail.
                    for (int i = 0; i < 150; i++)
                    {
                        InfoResponse info = await sdk.InfoAsync();
                        Assert.True(info.Ok);
                    }
                    for (int i = 0; i < 20; i++)
                    {
                        FetchReply empty = await sdk.FetchAsync("ALIAS", "c", maxMessages: 1);
                        Assert.True(empty.Ok);
                    }
                    PubReply pub = await sdk.PublishAsync("ALIAS", "a.one", "p"u8);
                    Assert.Equal(1UL, pub.Seq);
                    await sdk.AckAsync("ALIAS", "c", 1);
                    Assert.True((await sdk.DeleteConsumerAsync("ALIAS", "c")).Ok);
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

    // ------------------------------------------------------------------ ConsumeAsync auto-ack
    [Fact]
    public async Task Sdk_ConsumeAsync_AutoAcksAsIteratorAdvances()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "CONS", Subjects = ["c.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                ConsumerLeaseDuration = TimeSpan.FromSeconds(5),
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                BellowsClient attached = await AttachRuntimeClientAsync(server, runtime);
                try
                {
                    await using StreamsClient sdk = await ConnectSdkAsync(server);
                    for (int i = 1; i <= 5; i++)
                        await sdk.PublishAsync("CONS", "c.event", Encoding.UTF8.GetBytes($"payload-{i}"));
                    await sdk.CreateConsumerAsync("CONS", "reader", ephemeral: false, start: "first");

                    var received = new List<string>();
                    using var cts = new CancellationTokenSource();
                    await using (var e = sdk.ConsumeAsync("CONS", "reader", maxMessages: 2, longPollMs: 50,
                        ct: cts.Token).GetAsyncEnumerator())
                    {
                        for (int i = 0; i < 5; i++)
                        {
                            Assert.True(await e.MoveNextAsync());
                            received.Add(Text(e.Current.Payload));
                        }
                        Assert.Equal(["payload-1", "payload-2", "payload-3", "payload-4", "payload-5"], received);

                        // Advancing once more resumes past the 5th yield, piggybacks ackSeq=5 on
                        // the next long-poll fetch, then parks; cancel to end the iteration.
                        cts.CancelAfter(150);
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await e.MoveNextAsync());
                    }

                    InfoResponse info = await PollInfoAsync(sdk,
                        i => i.Consumers.Any(c => c.Name == "reader" && c.AckSeq == 5));
                    Assert.Contains(info.Consumers, c => c.Name == "reader" && c.AckSeq == 5);
                    Assert.Equal(5UL, ConsumerCursorStore.ReadCursor(dir, "CONS", "reader"));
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
}
