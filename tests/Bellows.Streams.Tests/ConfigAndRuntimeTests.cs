using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Runtime;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Xunit;

namespace Bellows.Streams.Tests;

/// <summary>M2.2 gates: streams.json source-gen config + pairwise wildcard non-overlap, reserved
/// prefix filtering, native size-class ingest pool + non-blocking drop accounting, writer thread
/// group commit/append+commit signals, broker reconnect gap markers and PING health probes.</summary>
public class ConfigAndRuntimeTests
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

    private static async Task<Server> StartServerAsync(string id = "streams-test")
    {
        var server = new Server(new ServerConfig { ServerId = id, AuthTimeoutMs = 10_000 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return server;
    }

    private static async Task<Server> StartServerOnPortAsync(int port, string id)
    {
        for (int attempt = 0; ; attempt++)
        {
            var server = new Server(new ServerConfig { ServerId = id, AuthTimeoutMs = 10_000 });
            try
            {
                await server.StartAsync(new IPEndPoint(IPAddress.Loopback, port));
                return server;
            }
            catch (SocketException) when (attempt < 50)
            {
                await server.DisposeAsync();
                await Task.Delay(50);
            }
        }
    }

    private static ValueTask<BellowsClient> ConnectClientAsync(Server server, StreamsRuntime runtime,
        ClientOptions? template = null)
    {
        ClientOptions options = runtime.BindClientOptions(template ?? new ClientOptions
        {
            ConnectTimeout = TimeSpan.FromSeconds(5),
            RequestTimeout = TimeSpan.FromSeconds(5),
        });
        return BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port), options);
    }

    private static ValueTask<BellowsClient> ConnectPubAsync(Server server) =>
        BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
            new ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(5), RequestTimeout = TimeSpan.FromSeconds(5) });

    // ------------------------------------------------------------------ patterns
    [Theory]
    [InlineData("orders.created")]
    [InlineData("orders.*")]
    [InlineData("orders.*.events")]
    [InlineData("orders.>")]
    [InlineData(">")]
    [InlineData("*")]
    [InlineData("a.1_2-3.$x")]
    public void Patterns_ValidAccepted(string pattern)
    {
        Assert.True(SubjectPatterns.IsValid(pattern));
        Assert.NotEmpty(SubjectPatterns.Validate(pattern));
    }

    [Theory]
    [InlineData("")]
    [InlineData(".")]
    [InlineData(".a")]
    [InlineData("a.")]
    [InlineData("a..b")]
    [InlineData("a.>.b")]
    [InlineData(">.a")]
    public void Patterns_InvalidRejected(string pattern)
    {
        Assert.False(SubjectPatterns.IsValid(pattern));
        Assert.Throws<ArgumentException>(() => SubjectPatterns.Validate(pattern));
    }

    [Fact]
    public void Patterns_NullRejected()
    {
        Assert.Throws<ArgumentException>(() => SubjectPatterns.Validate(null));
    }

    [Theory]
    [InlineData("a.*", "a.b", true)]
    [InlineData("a.>", "a.b", true)]
    [InlineData("a.>", "a.b.c", true)]
    [InlineData("a.*.c", "a.b.*", true)]
    [InlineData("a.*.c", "a.>", true)]
    [InlineData("*.b", "a.*", true)]
    [InlineData("a.*", "a.>", true)]
    [InlineData(">", "a", true)]
    [InlineData(">", "a.b", true)]
    [InlineData(">", "*", true)]
    [InlineData(">", "a.>", true)]
    [InlineData("a.*", "b.*", false)]
    [InlineData("a.>", "b.>", false)]
    [InlineData("a.*", "a", false)]
    [InlineData("a.>", "a", false)]
    [InlineData("a.b", "a.b.c", false)]
    [InlineData("a.*", "a.b.c", false)]
    [InlineData("a.b.>", "a.b", false)]
    [InlineData("a.*.c", "a.b", false)]
    [InlineData("a.*.c", "a.*.d", false)]
    public void Patterns_OverlapMatrix(string a, string b, bool expected)
    {
        Assert.Equal(expected, SubjectPatterns.Overlaps(a, b));
        Assert.Equal(expected, SubjectPatterns.Overlaps(b, a)); // symmetric
    }

    [Theory]
    [InlineData("a.*", "a.b", true)]
    [InlineData("a.*", "a", false)]
    [InlineData("a.*", "a.b.c", false)]
    [InlineData("a.>", "a.b", true)]
    [InlineData("a.>", "a", false)] // '>' eats >= 1 token
    [InlineData("a.>", "a.b.c", true)]
    [InlineData("a.b.c", "a.b.c", true)]
    [InlineData("a.b.c", "a.b.d", false)]
    [InlineData("*", "a", true)]
    [InlineData("*", "a.b", false)]
    [InlineData(">", "a", true)]
    [InlineData(">", "a.b", true)]
    public void Patterns_MatchesSemantics(string pattern, string subject, bool expected)
    {
        Assert.Equal(expected, SubjectPatterns.Matches(pattern, subject));
    }

    // ------------------------------------------------------------------ config
    [Fact]
    public void Config_ParseDefaultsAndCamelCaseJson_WithCommentsAndTrailingCommas()
    {
        var defaults = StreamsConfig.Parse("{}");
        Assert.Equal("$STREAM.", defaults.ApiPrefix);
        Assert.Equal(StorageFormat.DefaultSegmentBytes, defaults.SegmentBytes);
        Assert.Equal(50, defaults.SyncMs);
        Assert.Empty(defaults.Streams);

        const string json = """
        {
          // comments are skipped; trailing commas are fine
          "apiPrefix": "$MY.",
          "segmentBytes": 4096,
          "syncMs": 25,
          "streams": [
            {
              "name": "DRAW",
              "subjects": ["draw.*.events", "draw.*.snapshot"],
              "maxSegments": 8,
              "maxBytes": 1048576,
            },
          ],
        }
        """;
        StreamsConfig cfg = StreamsConfig.Parse(json);
        Assert.Equal("$MY.", cfg.ApiPrefix);
        Assert.Equal(4096, cfg.SegmentBytes);
        Assert.Equal(25, cfg.SyncMs);
        var stream = Assert.Single(cfg.Streams);
        Assert.Equal("DRAW", stream.Name);
        Assert.Equal(["draw.*.events", "draw.*.snapshot"], stream.Subjects);
        Assert.Equal(8, stream.MaxSegments);
        Assert.Equal(1048576L, stream.MaxBytes);
    }

    [Fact]
    public void Config_LoadFile_AndMalformedJsonReportStreamsConfigException()
    {
        string dir = NewDataDir();
        try
        {
            string path = Path.Combine(dir, "streams.json");
            File.WriteAllText(path, """{"streams":[{"name":"S","subjects":["s.*"]}]}""");
            StreamsConfig cfg = StreamsConfig.LoadFile(path);
            Assert.Equal("S", Assert.Single(cfg.Streams).Name);

            Assert.Throws<StreamsConfigException>(() => StreamsConfig.LoadFile(Path.Combine(dir, "missing.json")));
            Assert.Throws<StreamsConfigException>(() => StreamsConfig.Parse("{not json"));
            Assert.Throws<StreamsConfigException>(() => StreamsConfig.Parse(""));
        }
        finally { Cleanup(dir); }
    }

    [Theory]
    [InlineData("""{"streams":[{"name":"../evil","subjects":["a"]}]}""")]
    [InlineData("""{"streams":[{"name":"a/b","subjects":["a"]}]}""")]
    [InlineData("""{"streams":[{"name":"DRAW","subjects":["a"]},{"name":"draw","subjects":["b"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":[]}]}""")]
    [InlineData("""{"streams":[{"name":"S"}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":[""]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a..b"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a.>.b"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a.*","a.>"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a.*","a.b"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["x","x"]}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":[">","a"]}]}""")]
    [InlineData("""{"apiPrefix":"","streams":[]}""")]
    [InlineData("""{"apiPrefix":"$A B.","streams":[]}""")]
    [InlineData("""{"segmentBytes":513}""")]
    [InlineData("""{"segmentBytes":64}""")]
    [InlineData("""{"segmentBytes":2000000000}""")]
    [InlineData("""{"syncMs":0}""")]
    [InlineData("""{"syncMs":-1}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a"],"maxSegments":0}]}""")]
    [InlineData("""{"streams":[{"name":"S","subjects":["a"],"maxBytes":0}]}""")]
    public void Config_InvalidDocumentRejected(string json)
    {
        Assert.Throws<StreamsConfigException>(() => StreamsConfig.Parse(json));
    }

    [Fact]
    public void Config_OverlapBetweenDifferentStreamsIsAllowed()
    {
        StreamsConfig cfg = StreamsConfig.Parse("""
        {"streams":[
          {"name":"A","subjects":["orders.*"]},
          {"name":"B","subjects":["orders.created"]}
        ]}
        """);
        Assert.Equal(2, cfg.Streams.Count);
    }

    // ------------------------------------------------------------------ reserved filter
    [Theory]
    [InlineData("$STREAM.INFO", "$STREAM.", true)]
    [InlineData("$STREAM.PUB", "$STREAM.", true)]
    [InlineData("_INBOX.abc", "$STREAM.", true)]
    [InlineData("_INBOX.abc", "$OTHER.", true)]
    [InlineData("$SYS.stat", "$STREAM.", true)]
    [InlineData("$SYS.stat", "$OTHER.", true)]
    [InlineData("draw.s.events", "$STREAM.", false)]
    [InlineData("$STREAMS.x", "$STREAM.", false)]
    [InlineData("$STREAM.INFO", "$OTHER.", false)]
    [InlineData("$STREAM.GAP", "$OTHER.", true)] // engine-only gap subject is never read from the wire
    [InlineData("$OTHER.INFO", "$OTHER.", true)]
    public void ReservedPrefixFilter_Matrix(string subject, string apiPrefix, bool expected)
    {
        Assert.Equal(expected, IngestFilter.IsReserved(subject, apiPrefix));
    }

    // ------------------------------------------------------------------ native pool
    [Fact]
    public void IngestBufferPool_RentsBySizeClass_Exhausts_Returns_AndDisposesNativeBlocks()
    {
        long liveBefore = NativeBlock.LiveBlocks;
        var pool = new IngestBufferPool(maxBytes: 4096, uniformSlotsPerClass: 2);
        try
        {
            Assert.Equal(4096, pool.MaxBytes);
            Assert.Equal(5, pool.ClassCount); // 256, 512, 1024, 2048, 4096
            Assert.True(pool.TryRent(200, out nint a, out int capA, out int ciA));
            Assert.Equal(256, capA);
            Assert.Equal(0, ciA);
            Assert.NotEqual(0, a);
            Assert.True(pool.TryRent(300, out nint b, out int capB, out int ciB));
            Assert.Equal(512, capB);
            Assert.Equal(1, ciB);
            Assert.NotEqual(0, b);
            Assert.True(pool.TryRent(300, out nint b2, out int capB2, out int ciB2));
            Assert.Equal(512, capB2);
            Assert.Equal(1, ciB2);
            Assert.False(pool.TryRent(300, out nint zero, out _, out int ciFail));
            Assert.Equal((nint)0, zero);
            Assert.Equal(1, ciFail); // the exhausted class still answers with its index

            // other classes are independent; oversize is rejected outright
            Assert.True(pool.TryRent(600, out nint c, out int capC, out int ciC));
            Assert.Equal(1024, capC);
            Assert.False(pool.TryRent(5000, out _, out _, out _));

            // returning puts a slot back on its class free list (MpMcRing is FIFO, not LIFO)
            pool.Return(a, ciA);
            Assert.True(pool.TryRent(200, out nint a2, out int capA2, out int ciA2));
            Assert.NotEqual((nint)0, a2);
            Assert.Equal(capA, capA2);
            Assert.Equal(ciA, ciA2);

            pool.Return(a2, ciA2);
            pool.Return(b, ciB);
            pool.Return(b2, ciB2);
            pool.Return(c, ciC);
        }
        finally
        {
            pool.Dispose();
        }
        Assert.Equal(liveBefore, NativeBlock.LiveBlocks);
    }

    // ------------------------------------------------------------------ runtime ingest/commit
    [Fact]
    public async Task Runtime_IngestsViaBroker_CommitsAndSignals_FiltersReserved_AndFansOutAcrossStreams()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", segmentBytes: 4096, syncMs: 20, [
                new StreamDefinitionConfig { Name = "ORDERS", Subjects = ["orders.*"] },
                new StreamDefinitionConfig { Name = "ALL", Subjects = ["orders.created"] }, // overlap across streams OK
                new StreamDefinitionConfig { Name = "WILD", Subjects = [">"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromMilliseconds(50),
            });
            Server server = await StartServerAsync();
            try
            {
                await using var client = await ConnectClientAsync(server, runtime);
                await runtime.AttachClientAsync(client);
                await using var pub = await ConnectPubAsync(server);

                Task appendWait = runtime.WaitForAppendAsync("ORDERS", 0).AsTask();
                pub.Publish("orders.created", "hello"u8, replyTo: "_INBOX.reply");
                pub.Flush();

                await WaitUntil(() => runtime.Ingested >= 3, "orders.created ingested into 3 streams");
                await appendWait.WaitAsync(TimeSpan.FromSeconds(5));
                // already past sequence 0 vs just appended: a waiter with afterSeq=0 returns at once
                await runtime.WaitForAppendAsync("ORDERS", 0).AsTask().WaitAsync(TimeSpan.FromSeconds(1));

                foreach (string name in new[] { "ORDERS", "ALL", "WILD" })
                    Assert.Equal(1UL, runtime.GetStream(name).LastSeq);

                StreamRecord rec = runtime.GetStream("ORDERS").ReadRecordAt(1)!;
                Assert.Equal("orders.created", rec.SubjectText);
                Assert.Equal("_INBOX.reply", rec.ReplyToText);
                Assert.Equal("hello", rec.PayloadText);
                Assert.True(rec.TimestampUnixMs > 0);
                Assert.Equal(RecordFlags.None, rec.Flags);
                Assert.False(rec.IsGap);

                await runtime.WaitForCommitAsync("ORDERS", 1).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(runtime.GetStream("ORDERS").LastCommittedSeq >= 1);

                // reserved prefixes match ">" but never enter the log; counted, not toasted
                long skippedBefore = runtime.SkippedReserved;
                pub.Publish("_INBOX.x", "a"u8);
                pub.Publish("$SYS.stat", "b"u8);
                pub.Publish("$STREAM.INFO", "{}"u8);
                pub.Flush();
                await WaitUntil(() => runtime.SkippedReserved >= skippedBefore + 3, "reserved subjects filtered");
                Assert.Equal(1UL, runtime.GetStream("WILD").LastSeq);

                pub.Publish("other.subject", "payload"u8);
                pub.Flush();
                await WaitUntil(() => runtime.Ingested >= 4, "other.subject ingested into WILD");
                Assert.Equal(2UL, runtime.GetStream("WILD").LastSeq);
                Assert.Equal("other.subject", runtime.GetStream("WILD").ReadRecordAt(2)!.SubjectText);
                Assert.Null(runtime.GetStream("ORDERS").ReadRecordAt(2));
                Assert.Null(runtime.GetStream("ALL").ReadRecordAt(2));
                // ALL got exactly the single overlapping orders.created publish
                Assert.Equal(1UL, runtime.GetStream("ALL").LastSeq);

                await WaitUntil(() => runtime.HealthProbes >= 2 && runtime.BrokerHealthy, "PING health probes healthy");
                Assert.Null(runtime.WriterFault);
            }
            finally
            {
                await server.DisposeAsync();
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public async Task Runtime_DropsWhenPoolExhausted_CallbackAllocatesZeroManagedBytes()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", segmentBytes: 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "S", Subjects = ["drop.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                IngestMaxBytes = 1024,       // classes 256, 512, 1024
                IngestSlotsPerClass = 1,
                IngestRingCapacity = 4,
                HealthProbeInterval = TimeSpan.FromHours(1),
            });
            try
            {
                // Exhaust the 256-byte class's single slot: subject+payload 106 bytes would use it.
                Assert.True(runtime.BufferPool.TryRent(200, out nint held, out int cap, out int ci));
                Assert.Equal(256, cap);
                Assert.Equal(0, ci);

                bool accepted = runtime.IngestEnvelope(0, "drop.x", null, new byte[100]);
                Assert.False(accepted);
                Assert.Equal(1, runtime.DroppedIngest);
                Assert.Equal(0, runtime.Ingested);
                runtime.BufferPool.Return(held, ci);

                // Warm-up call exercises JIT/paths once, then the steady-state call must allocate
                // ZERO managed bytes on the pump thread (no await/file I/O/heap copies).
                Assert.True(runtime.IngestEnvelope(0, "drop.warm", null, "w"u8));
                await WaitUntil(() => runtime.Ingested >= 1, "warm-up ingested and slot returned");

                long before = GC.GetAllocatedBytesForCurrentThread();
                bool zeroAlloc = runtime.IngestEnvelope(0, "drop.alloc", null, "abc"u8);
                long delta = GC.GetAllocatedBytesForCurrentThread() - before;
                Assert.True(zeroAlloc);
                Assert.Equal(0, delta);
                await WaitUntil(() => runtime.Ingested >= 2, "alloc-test record ingested");

                // Oversize records are rejected without touching a slot.
                long droppedBefore = runtime.DroppedIngest;
                Assert.False(runtime.IngestEnvelope(0, "drop.big", null, new byte[2000]));
                Assert.Equal(droppedBefore + 1, runtime.DroppedIngest);
                Assert.Null(runtime.WriterFault);
            }
            finally
            {
                runtime.Dispose();
            }
        }
        finally { Cleanup(dir); }
    }

    [Fact]
    public async Task Runtime_GroupCommitWaitsForSyncMs_AndDisposeFlushesDrain()
    {
        string dir = NewDataDir();
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", segmentBytes: 4096, syncMs: 5000, [
                new StreamDefinitionConfig { Name = "T", Subjects = ["t.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromHours(1),
            });
            StreamLog log = runtime.GetStream("T");
            try
            {
                Assert.True(runtime.IngestEnvelope(0, "t.one", null, "payload"u8));
                await WaitUntil(() => runtime.Ingested >= 1, "t.one ingested");
                Assert.Equal(1UL, log.LastSeq);
                // Group commit barrel is 5 s: the append is visible in the mapped log but not yet
                // committed (msync+fsync not fired).
                await Task.Delay(100);
                Assert.Equal(0UL, log.LastCommittedSeq);
                Assert.Equal("payload", log.ReadRecordAt(1)!.PayloadText);
            }
            finally
            {
                runtime.Dispose(); // graceful writer stop drains and commits immediately
            }
            Assert.Equal(1UL, log.LastCommittedSeq);
        }
        finally { Cleanup(dir); }
    }

    // ------------------------------------------------------------------ reconnect gap markers + health
    [Fact]
    public async Task Runtime_AppendsGapMarkersOnReconnect_AndTracksBrokerHealth()
    {
        string dir = NewDataDir();
        Server? serverA = null;
        Server? serverB = null;
        BellowsClient? client = null;
        try
        {
            StreamsConfig cfg = StreamsConfig.Create("$STREAM.", segmentBytes: 4096, syncMs: 10, [
                new StreamDefinitionConfig { Name = "GAP", Subjects = ["gap.*"] },
            ]);
            using var storage = StreamStorage.Open(dir, new StorageOptions { SegmentBytes = 4096 });
            using var runtime = new StreamsRuntime(cfg, storage, new StreamsRuntimeOptions
            {
                HealthProbeInterval = TimeSpan.FromMilliseconds(100),
            });

            serverA = await StartServerAsync("gap-a");
            int port = serverA.Port;
            client = await ConnectClientAsync(serverA, runtime, new ClientOptions
            {
                ConnectTimeout = TimeSpan.FromSeconds(5),
                RequestTimeout = TimeSpan.FromMilliseconds(500),
                ReconnectBackoff = TimeSpan.FromMilliseconds(30),
                ReconnectMaxBackoff = TimeSpan.FromMilliseconds(100),
            });
            await runtime.AttachClientAsync(client);
            await WaitUntil(() => runtime.HealthProbes >= 2 && runtime.BrokerHealthy, "PING probes healthy on A");

            await using (var pubA = await ConnectPubAsync(serverA))
            {
                pubA.Publish("gap.one", "1"u8);
                pubA.Flush();
            }
            await WaitUntil(() => runtime.Ingested >= 1, "gap.one ingested");
            StreamLog log = runtime.GetStream("GAP");
            Assert.Equal(1UL, log.LastSeq);
            Assert.Equal("gap.one", log.ReadRecordAt(1)!.SubjectText);

            await serverA.StopAsync();
            await serverA.DisposeAsync();
            serverA = null;

            // Broker returns on the same port; AutoReconnect replays the SUB with the same sid,
            // OnReconnected asks the writer for one engine-generated gap marker per stream.
            serverB = await StartServerOnPortAsync(port, "gap-b");
            await WaitUntil(() => runtime.GapMarkers >= 1, "gap marker appended after reconnect", 15_000);
            Assert.Equal(2UL, log.LastSeq);
            StreamRecord gap = log.ReadRecordAt(2)!;
            Assert.True(gap.IsGap);
            Assert.Equal(RecordFlags.Gap, gap.Flags);
            Assert.Equal(StorageFormat.GapSubject, gap.SubjectText);
            Assert.Empty(gap.Payload);
            Assert.Equal(1L, runtime.GapMarkers);

            await WaitUntil(() => runtime.BrokerHealthy && runtime.HealthProbes >= 3, "broker healthy after reconnect");
            Assert.True(serverB.HasMatchingSubscriptions("gap.two"));

            await using (var pubB = await ConnectPubAsync(serverB))
            {
                pubB.Publish("gap.two", "2"u8);
                pubB.Flush();
            }
            await WaitUntil(() => runtime.Ingested >= 2, "gap.two ingested after reconnect");
            Assert.Equal(3UL, log.LastSeq);
            Assert.Equal("gap.two", log.ReadRecordAt(3)!.SubjectText);
            await runtime.WaitForCommitAsync("GAP", 3).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(log.LastCommittedSeq >= 3);
            Assert.Null(runtime.WriterFault);
        }
        finally
        {
            if (client is not null) await client.DisposeAsync();
            if (serverA is not null) await serverA.DisposeAsync();
            if (serverB is not null) await serverB.DisposeAsync();
            Cleanup(dir);
        }
    }
}
