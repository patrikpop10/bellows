using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.IO;
using Bellows.Client;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// M3 router tests: cross-connection fan-out via the COW snapshot + trie, NATS-comparable
/// wildcard semantics, queue-group balance, tail-unsub, duplicate-sid closes, and conservation
/// under churn (DESIGN.md §7 M3 gate).
/// </summary>
public class RouterTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(8);

    private static async Task<(Server Server, BellowsClient[] Clients)> SpawnAsync(int clients, ServerConfig? cfg = null)
    {
        var server = new Server(cfg ?? new ServerConfig());
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        var list = new BellowsClient[clients];
        for (int i = 0; i < clients; i++)
            list[i] = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience, RequestTimeout = Patience });
        return (server, list);
    }

    private static async Task CleanupAsync(Server server, BellowsClient[] clients)
    {
        foreach (var c in clients)
            await c.DisposeAsync();
        await server.DisposeAsync();
    }

    [Fact]
    public async Task CrossConnection_Delivery_Works()
    {
        var (server, clients) = await SpawnAsync(2);
        try
        {
            var got = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            clients[1].Subscribe("news.sports", m => got.TrySetResult(m));
            await WaitUntil(() => server.HasMatchingSubscriptions("news.sports"), "sports sub never visible", 2000);
            clients[0].Publish("news.sports", "game on"u8);
            var msg = await got.Task.WaitAsync(Patience);
            Assert.Equal("news.sports", msg.Subject);
            Assert.Equal("game on"u8, msg.Payload);
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Theory]
    [InlineData("a.b", "a.b", true)]
    [InlineData("a.b", "a.*", true)]
    [InlineData("a.b", "a.*.c", false)]
    [InlineData("a.b.c", "a.*.c", true)]
    [InlineData("a.b", "*", false)]
    [InlineData("a", "*", true)]
    [InlineData("a.b", "a.>", true)]
    [InlineData("a.b.c", "a.>", true)]
    [InlineData("a", "a.>", false)]   // '>' requires ≥1 trailing token
    [InlineData("a.b", ">", true)]
    [InlineData("a.c", "*.c", true)]
    [InlineData("a.b.c", "*.c", false)]
    [InlineData("a.b.c", "a.*", false)]
    [InlineData("a.b", "A.B", false)] // byte-exact tokens
    public async Task WildcardSemantics(string publishSubject, string subscribeSubject, bool shouldMatch)
    {
        var (server, clients) = await SpawnAsync(2);
        try
        {
            bool hit = false;
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            clients[1].Subscribe(subscribeSubject, _ => { hit = true; tcs.TrySetResult(); });
            await WaitUntil(() => server.HasMatchingSubscriptions(subscribeSubject), "subscribe target never registered", 2000); // precise: no SUB ack on the wire
            clients[0].Publish(publishSubject, "x"u8);

            if (shouldMatch)
            {
                await tcs.Task.WaitAsync(Patience);
                Assert.True(hit);
            }
            else
            {
                var winner = await Task.WhenAny(tcs.Task, Task.Delay(300));
                Assert.False(hit && winner == tcs.Task, $"{publishSubject} unexpectedly matched {subscribeSubject}");
            }
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Fact]
    public async Task QueueGroups_Balance_And_NoDuplicates()
    {
        const int members = 3, total = 600;
        var (server, clients) = await SpawnAsync(1 + members);
        try
        {
            var perWorker = new int[members];
            var seen = 0;
            var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var unique = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>();
            for (int w = 0; w < members; w++)
            {
                int idx = w;
                clients[1 + w].Subscribe("jobs.>", m =>
                {
                    unique.TryAdd($"{idx}:{Convert.ToBase64String(m.Payload)}", 0);
                    Interlocked.Increment(ref perWorker[idx]);
                    if (Interlocked.Increment(ref seen) == total)
                        all.TrySetResult();
                }, queue: "workers");
            }
            // COUNT gate, not HasMatching: all members' SUBs must be in the snapshot before the
            // flood — HasMatching goes true on the FIRST member, letting RR starve late joiners
            // (M6 Windows CI: "queue member starved: 0")
            await WaitUntil(() => server.LiveSubscriptions >= members, "queue members never all registered", 2000);

            for (int i = 0; i < total; i++)
            {
                byte[] p = Encoding.UTF8.GetBytes($"job-{i:D8}");
                clients[0].Publish("jobs.build", p);
            }

            await all.Task.WaitAsync(Patience);
            int sum = 0;
            foreach (int c in perWorker)
            {
                Assert.True(c >= total / members / 2, $"queue member starved: {c}");
                sum += c;
            }
            Assert.Equal(total, sum);          // conservation: no loss
            Assert.Equal(total, unique.Count); // no duplicates (one (worker,payload) pair each)
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    /// <summary>
    /// Regression (found by M9's mesh tests, but it is NOT a mesh bug): a subject whose trie walk ends
    /// on an INTERIOR node — i.e. a strict prefix of some wildcard subscription — dereferenced a default
    /// `SubjectBlock`, whose arrays are null because PublishLocked only assigns blocks to nodes that
    /// actually hold subscriptions. In the delivery path that throw is caught by the connection loop and
    /// turned into CLOSE(ProtocolViolation), so a client publishing "a" while anyone anywhere subscribed
    /// "a.*" got its connection killed. Correct answer: no match, connection alive.
    /// </summary>
    [Fact]
    public async Task Publish_To_Prefix_Of_A_Wildcard_Sub_Is_Not_Fatal()
    {
        var (server, clients) = await SpawnAsync(2);
        try
        {
            int hits = 0;
            clients[1].Subscribe("pref.*", _ => Interlocked.Increment(ref hits));
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("pref.a"),
                "wildcard never registered", 5_000));

            // The prefix itself: must NOT match "pref.*", and must not kill the publisher.
            clients[0].Publish("pref");
            Assert.True(await clients[0].PingAsync(), "publisher conn died on a prefix publish");
            Assert.Equal(0, Volatile.Read(ref hits));

            // ...and the trie stays usable afterwards (the throw used to poison the session).
            clients[0].Publish("pref.deep");
            Assert.True(await WaitUntil(() => Volatile.Read(ref hits) == 1,
                "wildcard lost its own legitimate match", 5_000));
            // Probing (ops/tests) walks the same interior node as publishing does.
            Assert.False(server.HasMatchingSubscriptions("pref"));
            Assert.True(server.HasMatchingSubscriptions("pref.x"));
            Assert.Equal(0, Volatile.Read(ref server.Stats.ProtocolErrorCloses));
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Fact]
    public async Task TailUnsub_StopsAfterMaxDeliveries()
    {
        var (server, clients) = await SpawnAsync(2);
        try
        {
            int got = 0;
            uint sid = clients[1].Subscribe("tail.topic2", _ => Interlocked.Increment(ref got));
            await WaitUntil(() => server.HasMatchingSubscriptions("tail.topic2"), "tail sub never visible before UNSUB", 5000);
            clients[1].Unsubscribe(sid, maxMsgs: 2);
            for (int i = 0; i < 5; i++)
                clients[0].Publish("tail.topic2");
            // Correct invariant (§6): PUB and UNSUB ride DIFFERENT sessions, so any number of the
            // five can legally beat the tail's start — total ∈ [2,5]. The guarantee is TERMINATION:
            // once the tail is spent the sub disappears and delivery freezes. The old snapshot
            // assert (got==2 under a 250 ms sleep) raced the sessions and flaked on loaded runners.
            // Note the observation order: retirement is SERVER state, got is CLIENT-side pump lag —
            // never snapshot before the in-flight tail deliveries have landed.
            Assert.True(await WaitUntil(() => Volatile.Read(ref got) >= 2, "tail deliveries (>=2) never landed", 10_000),
                "tail delivered nothing — maxMsgs deliveries never arrived");
            Assert.True(await WaitUntil(() => !server.HasMatchingSubscriptions("tail.topic2"), "tail-unsub never retired", 10_000),
                "tail-unsub subscription never retired");
            await Task.Delay(200); // drain margin: frames already on the socket at retirement
            int settled = Volatile.Read(ref got);
            await Task.Delay(300);
            Assert.True(settled >= 2 && settled <= 5,
                $"tail count out of protocol range [2,5]: {settled}");
            Assert.Equal(settled, Volatile.Read(ref got)); // nothing after retirement — never silent, never extra
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Fact]
    public async Task DuplicateSid_Raw_ClosesConnection()
    {
        var (server, clients) = await SpawnAsync(1);
        try
        {
            using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port));
            byte[] io = new byte[512];
            var buf = new WireBuffer();

            // HELLO
            int n = await sock.ReceiveAsync(io, SocketFlags.None);
            io.AsSpan(0, n).CopyTo(buf.Writable(n));
            buf.CommitRead(n);
            Assert.True(buf.TryNextFrame(FrameLimits.Default, out RawFrame h, out _, out _));
            Assert.Equal(FrameKind.Hello, h.Kind);

            // START → WELCOME
            var w = new BinWriter(io);
            Frames.WriteStart(ref w, Caps.None, "dup-test"u8, [], [], []);
            await sock.SendAsync(io.AsMemory(0, (int)w.Position));
            n = await sock.ReceiveAsync(io, SocketFlags.None);
            io.AsSpan(0, n).CopyTo(buf.Writable(n));
            buf.CommitRead(n);
            Assert.True(buf.TryNextFrame(FrameLimits.Default, out RawFrame wf, out _, out _));
            Assert.Equal(FrameKind.Welcome, wf.Kind);

            // same sid twice
            for (int attempt = 0; attempt < 2; attempt++)
            {
                w = new BinWriter(io);
                Frames.WriteSub(ref w, 7, SubjectRef.OfInline("dup.a"u8), SubjectRef.None);
                await sock.SendAsync(io.AsMemory(0, (int)w.Position));
            }
            CloseReason? reason = null;
            var deadline = DateTime.UtcNow + Patience;
            while (DateTime.UtcNow < deadline && reason is null)
            {
                n = await sock.ReceiveAsync(io, SocketFlags.None);
                if (n == 0) break;
                io.AsSpan(0, n).CopyTo(buf.Writable(n));
                buf.CommitRead(n);
                while (buf.TryNextFrame(FrameLimits.Default, out RawFrame f, out _, out _))
                    if (f.Kind == FrameKind.Close)
                        reason = Frames.ReadClose(f.Body).Reason;
            }
            Assert.Equal(CloseReason.DuplicateSid, reason);
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Fact]
    public async Task Conservation_Survives_Churn_And_Leaves_NoDebt()
    {
        var (server, clients) = await SpawnAsync(3);
        try
        {
            const int rounds = 100;
            int got = 0, expected = 0;
            for (int r = 0; r < rounds; r++)
            {
                uint s0 = clients[1].Subscribe($"churn.{r}.a", _ => Interlocked.Increment(ref got));
                uint s1 = clients[2].Subscribe($"churn.{r}.a", _ => Interlocked.Increment(ref got));
                bool wild = r % 3 == 0;
                uint s2 = 0;
                if (wild)
                    s2 = clients[1].Subscribe($"churn.{r}.>", _ => Interlocked.Increment(ref got));
                // NOT HasMatchingSubscriptions("churn.{r}.a") — the WILDCARD sub matches the same
                // subject, so that probe goes true before the '>' SUB lands, and the round
                // fans out 2/3 forever after (M6 CI: off-by-one + 8s deadline storms)
                int liveTarget = wild ? 3 : 2;
                await WaitUntil(() => server.LiveSubscriptions >= liveTarget, "churn round: live subs never reached target", 4000);

                clients[0].Publish($"churn.{r}.a", new byte[32]);
                expected += wild ? 3 : 2;
                var roundDeadline = Environment.TickCount64 + 8000;
                while (Volatile.Read(ref got) < expected && Environment.TickCount64 < roundDeadline)
                    await Task.Delay(2);
                Assert.True(Volatile.Read(ref got) <= expected, $"round {r}: OVER-delivery got={got} expected={expected} (conservation violation: duplicates)");

                clients[1].Unsubscribe(s0);
                clients[2].Unsubscribe(s1);
                if (wild)
                    clients[1].Unsubscribe(s2);
                // drain the count to a known baseline: stale subs inflate the next round's gate
                await WaitUntil(() => server.LiveSubscriptions == 0, "churn: subscriptions never drained to zero", 4000);
            }
            // last round's straggler may still be in flight on a starved runner — converge
            // BEFORE the exactness check; the <= expected invariant already guards duplicates
            var exactDeadline = Environment.TickCount64 + 15_000;
            while (Volatile.Read(ref got) < expected && Environment.TickCount64 < exactDeadline)
                await Task.Delay(5);
            Assert.Equal(expected, Volatile.Read(ref got)); // exact conservation across churn
            await WaitUntil(() => !server.HasMatchingSubscriptions($"churn.{rounds - 1}.a"), "last churn round never retired", 5000);
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    [Fact]
    public async Task WildcardFanout_Conservation()
    {
        const int total = 3000;
        var (server, clients) = await SpawnAsync(3);
        try
        {
            int[] counts = new int[2];
            var both = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            clients[1].Subscribe("metrics.*", _ => { counts[0]++; check(); });
            clients[2].Subscribe("metrics.cpu", _ => { counts[1]++; check(); });
            // both subscriptions must be live before publishing (count gate — the two subs are
            // different patterns; HasMatching on one subject could pass with the other missing)
            Assert.True(await WaitUntil(() => server.LiveSubscriptions >= 2, "fan-out subs never both registered", 2000), "fan-out subs never both registered");
            for (int i = 0; i < total; i++)
                clients[0].Publish(i % 2 == 0 ? "metrics.cpu" : "metrics.mem");
            await both.Task.WaitAsync(Patience);
            Assert.Equal(total, counts[0]);
            Assert.Equal(total / 2, counts[1]);

            void check()
            {
                if (counts[0] == total && counts[1] == total / 2)
                    both.TrySetResult();
            }
        }
        finally
        {
            await CleanupAsync(server, clients);
        }
    }

    // Every convergence gate must be NAMED, and the name must survive the failure. Call sites used
    // to pass their description to Assert.True — which never runs, because this helper THROWS on
    // timeout: the human-readable intent was dead code exactly when it was needed (an isa-matrix
    // TailUnsub timeout cost a source read to attribute at all, M8). Same lesson as AotSmoke §24.
    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 2000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(5);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }
}
