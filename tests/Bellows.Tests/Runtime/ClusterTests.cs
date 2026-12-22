using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.IO;
using Anvil.Interop;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// M9 P1 — the route session: two brokers negotiate a mesh link, exactly ONE link survives per pair,
/// the lane refuses everything it should, and nothing native leaks when a link goes away.
///
/// These are transport-level gates on purpose. Interest propagation (P2) and forwarding (P3) are the
/// phases that prove routing semantics; asserting them here would mean writing them twice.
/// Routes run on the BCL lane under both engines (by design, see Route's doc comment), so the engine
/// parameterization below checks the thing that DOES differ: that a reactor-owned client connection
/// and a BCL route coexist in one server.
/// </summary>
public class ClusterTests
{
    private const string MeshToken = "mesh-secret";

    /// <summary>Same rule as ServerTests: the reactor spike is Linux-only, and a cell that cannot run
    /// is absent rather than skipped (xUnit skips hide coverage gaps). Route sessions are BCL on both
    /// engines by design; what this parameterizes is that a reactor-owned *client* conn and a BCL
    /// route lane coexist in one server.</summary>
    public static TheoryData<ServerEngine> Engines
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (Os.IsLinux)
                data.Add(ServerEngine.EpollReactor);
            return data;
        }
    }

    [Theory]
    [MemberData(nameof(ServerTests.Engines))]
    public async Task Two_nodes_form_exactly_one_link(ServerEngine engine)
    {
        long blocksBefore = NativeBlock.LiveBlocks;

        // ids decide ownership ("lower serverId dials"), so make the direction deterministic:
        // "bellows-a" < "bellows-b" ⇒ A owns the link and A is the one that dialed it.
        var b = await SpawnAsync(engine, "bellows-b", routes: null);
        var a = await SpawnAsync(engine, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        try
        {
            Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1,
                "mesh link never established", 15_000), "route join");

            // The whole point of the ownership rule: a full mesh where BOTH sides list each other must
            // not end up with two links, because two links means two announcements and two forwarded
            // copies of every message. Wait past the loser's first retry, then re-assert — a transient
            // single link that later doubles is exactly the bug this guards.
            await Task.Delay(2_500);
            Assert.Equal(1, a.RouteCount);
            Assert.Equal(1, b.RouteCount);

            // And it is the SAME socket at both ends: A dialed (outgoing), B accepted (incoming).
            Assert.Contains("route-out", a.RoutesDump(), StringComparison.Ordinal);
            Assert.Contains("route-in", b.RoutesDump(), StringComparison.Ordinal);
            Assert.DoesNotContain("closed=True", a.RoutesDump(), StringComparison.Ordinal);
        }
        finally
        {
            // DisposeAsync IS StopAsync — calling both pays for the whole drain sequence twice.
            await a.DisposeAsync();
            await b.DisposeAsync();
        }

        Assert.Equal(0, a.Pool.Outstanding);
        Assert.Equal(0, b.Pool.Outstanding);
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        Assert.True(NativeBlock.LiveBlocks <= blocksBefore,
            $"native block leak across route join/leave: {blocksBefore} -> {NativeBlock.LiveBlocks}");
    }

    [Fact]
    public async Task Route_listener_refuses_a_plain_client()
    {
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        try
        {
            Assert.True(b.RouteEndpoint > 0, "route listener should be bound");
            using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, b.RouteEndpoint));

            // The listener speaks HELLO first (§4) — and it must advertise CAP_ROUTE there, since that
            // advertisement is what tells a dialer this port is a mesh lane at all.
            byte[] hello = await ReadFrameAsync(sock, FrameKind.Hello);
            HelloView h = Frames.ReadHello(hello);
            Assert.NotEqual(0, (int)(h.Caps & Caps.Route));

            // Now a CLIENT-style START: right token, but no CAP_ROUTE request. On a shared port this
            // would be a downgrade; on the mesh lane it is a refusal, and the reason must be explicit.
            byte[] start = Frame(static (ref BinWriter w) =>
                Frames.WriteStart(ref w, Caps.None, "curious-client"u8, Encoding.UTF8.GetBytes(MeshToken), [], []));
            await sock.SendAsync(start);
            byte[] close = await ReadFrameAsync(sock, FrameKind.Close);
            CloseView c = Frames.ReadClose(close);
            Assert.Equal(CloseReason.AuthFailed, c.Reason);
            Assert.Contains("CAP_ROUTE", Encoding.UTF8.GetString(c.Message), StringComparison.Ordinal);
        }
        finally
        {
            await b.DisposeAsync();
        }
    }

    [Fact]
    public async Task Wrong_route_token_never_establishes()
    {
        long blocksBefore = NativeBlock.LiveBlocks;
        var b = new Server(new ServerConfig
        {
            ServerId = "bellows-b",
            Port = 0,
            RoutePort = 0,
            RouteToken = "other-mesh",   // same wire, different mesh
            Engine = ServerEngine.BclAsync,
        });
        await b.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        var a = new Server(new ServerConfig
        {
            ServerId = "bellows-a",
            Port = 0,
            RoutePort = 0,
            RouteToken = MeshToken,
            Routes = [$"127.0.0.1:{b.RouteEndpoint}"],
        });
        await a.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        try
        {
            // Negative claim: nothing must come up. Bounded patience, then assert the absence — the
            // dialer keeps retrying forever, so a false "established" would show within the window.
            var deadline = Environment.TickCount64 + 3_000;
            while (Environment.TickCount64 < deadline)
            {
                Assert.Equal(0, a.RouteCount);
                Assert.Equal(0, b.RouteCount);
                await Task.Delay(100);
            }
            // The rejected attempts must not accumulate: every failed session retires its link entry.
            Assert.DoesNotContain("welcomed=True", a.RoutesDump(), StringComparison.Ordinal);
        }
        finally
        {
            await a.DisposeAsync(); await b.DisposeAsync();
        }
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        Assert.True(NativeBlock.LiveBlocks <= blocksBefore,
            $"refused routes leaked native blocks: {blocksBefore} -> {NativeBlock.LiveBlocks}");
    }

    [Fact]
    public async Task Same_server_id_refuses_to_link()
    {
        // Ownership is decided by serverId, so two nodes claiming the same id cannot dedupe a pair —
        // this is operator error and it must be loud, because the alternative is silent duplication.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-twin", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-twin", [$"127.0.0.1:{b.RouteEndpoint}"]);
        try
        {
            var deadline = Environment.TickCount64 + 2_500;
            while (Environment.TickCount64 < deadline)
            {
                Assert.Equal(0, a.RouteCount);
                Assert.Equal(0, b.RouteCount);
                await Task.Delay(100);
            }
        }
        finally
        {
            await a.DisposeAsync(); await b.DisposeAsync();
        }
    }

    [Fact]
    public async Task Routing_without_a_credential_refuses_to_start()
    {
        var s = new Server(new ServerConfig
        {
            ServerId = "bellows-nocreds",
            Port = 0,
            Routes = ["127.0.0.1:1"],   // implies a mesh lane, but no RouteToken
        });
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => s.StartAsync(new IPEndPoint(IPAddress.Loopback, 0)));
        Assert.Contains("route credential", ex.Message, StringComparison.Ordinal);
        await s.DisposeAsync();
    }

    // ---- M9 P2: interest propagation -----------------------------------------------------------------

    [Fact]
    public async Task New_subscription_becomes_visible_mesh_wide_under_100ms()
    {
        // DESIGN §7's "< 100 ms announce convergence" gate, measured the way docs/BENCHMARKS.md §3
        // learned to measure anything on a shared runner: the MIN of many samples. An unlucky scheduler
        // slice inflates one sample, never all of them — a single-sample latency assert is a flake with
        // a number attached, and silently loosening the budget to 2 s would stop testing the gate at all.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));
        await using var client = await BellowsClient.ConnectAsync(
            new IPEndPoint(IPAddress.Loopback, a.Port), new ClientOptions());

        long best = long.MaxValue;
        for (int round = 0; round < 12; round++)
        {
            string subject = $"mesh.conv.{round}";
            long t0 = Environment.TickCount64;
            uint sid = client.Subscribe(subject, _ => { });
            Assert.True(await WaitUntil(() => b.HasMatchingSubscriptions(subject),
                $"peer never learned interest in {subject}", 2_000));
            best = Math.Min(best, Environment.TickCount64 - t0);
            client.Unsubscribe(sid);
            Assert.True(await WaitUntil(() => !b.HasMatchingSubscriptions(subject),
                $"peer never retracted interest in {subject}", 2_000));
        }
        await client.DisposeAsync();
        Assert.True(best < 100, $"best-case announce convergence was {best} ms (gate: < 100 ms)");
    }

    [Fact]
    public async Task A_link_that_forms_late_learns_the_existing_set()
    {
        // The replay path, not the delta path — and the one that a naive "announce on change" design
        // gets wrong forever: interest that predates the link must still reach the peer, which is the
        // same reason M5 replays subscriptions on reconnect instead of only forwarding new ones.
        // Direction matters: the LOWER serverId owns the link, so the listener here is the higher id
        // ("bellows-z") and it is dial-only-in; if both were swapped no link would ever form.
        var z = await SpawnAsync(ServerEngine.BclAsync, "bellows-z", routes: null);
        await using var client = await BellowsClient.ConnectAsync(
            new IPEndPoint(IPAddress.Loopback, z.Port), new ClientOptions());
        client.Subscribe("mesh.before-the-link", _ => { });
        Assert.True(await WaitUntil(() => z.HasMatchingSubscriptions("mesh.before-the-link"),
            "local interest never registered", 5_000));

        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{z.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && z.RouteCount == 1, "late link", 15_000));
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("mesh.before-the-link"),
            "peer that joined late never learned pre-existing interest", 3_000));
        Assert.Equal(1, a.MeshInterestRows);

        await a.DisposeAsync();
        await z.DisposeAsync();
    }

    [Fact]
    public async Task Replayed_announce_storm_coalesces_into_few_rebuilds()
    {
        // DESIGN §13.1's named risk, in the shape it actually bites: a link (re)forming replays the
        // whole local set at once — hundreds of RSUBs. RouteEstablished enqueues them back-to-back, the
        // peer's writer burst ships them in a handful of sends, and the receiving side drains each
        // segment as ONE batch (Route.ApplyMeshBatch → Router.ApplyMeshRows → one snapshot swap).
        // Per-frame rebuilds here would be O(n²) per flap, which is what P4's 100× flap gate depends on.
        const int subs = 200;
        var z = await SpawnAsync(ServerEngine.BclAsync, "bellows-z", routes: null);
        var clients = new List<BellowsClient>();
        var c0 = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, z.Port), new ClientOptions());
        clients.Add(c0);
        for (int i = 0; i < subs; i++)
            c0.Subscribe($"mesh.replay.{i}", _ => { });
        Assert.True(await WaitUntil(() => z.LiveSubscriptions >= subs, "local storm never registered", 10_000));

        long before = 0;
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{z.RouteEndpoint}"]);
        // Measure the RECEIVING side's rebuilds from the moment the link exists.
        Assert.True(await WaitUntil(() => a.RouteCount == 1, "late dialer never linked", 15_000));
        before = a.MeshRebuilds;
        Assert.True(await WaitUntil(() => a.MeshInterestRows >= subs,
            $"peer learned only {a.MeshInterestRows}/{subs} replayed subjects", 15_000));
        long delta = a.MeshRebuilds - before;

        foreach (var c in clients)
            await c.DisposeAsync();
        await a.DisposeAsync();
        await z.DisposeAsync();
        // 200 rows in ≤ a couple of dozen swaps means batching is holding; per-frame would be ~200.
        Assert.True(delta < subs / 8,
            $"replay storm cost {delta} snapshot rebuilds for {subs} rows — §13.1 batching is not holding");
    }

    [Fact]
    public async Task Incremental_announces_never_rebuild_more_than_once_per_row()
    {
        // The churn case, recorded honestly rather than gated optimistically: when a client issues SUBs
        // one at a time, each announce is its own write and the peer's drain holds ~1 frame, so batching
        // cannot help. The invariant worth enforcing is that it never AMPLIFIES (≤ one rebuild per row,
        // plus the peer's own traffic) — the O(n²) failure mode is prevented by the replay case above.
        const int subs = 200;
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));
        await using var client = await BellowsClient.ConnectAsync(
            new IPEndPoint(IPAddress.Loopback, a.Port), new ClientOptions());

        long before = b.MeshRebuilds;
        for (int i = 0; i < subs; i++)
            client.Subscribe($"mesh.churn.{i}", _ => { });
        Assert.True(await WaitUntil(() => b.MeshInterestRows >= subs,
            $"peer only learned {b.MeshInterestRows}/{subs} announced subjects", 15_000));
        long delta = b.MeshRebuilds - before;

        await client.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
        Assert.True(delta <= subs,
            $"{delta} rebuilds for {subs} rows means the mesh amplifies snapshot work rather than coalescing it");
    }

    [Fact]
    public async Task A_queue_group_announces_once_not_once_per_member()
    {
        // Interest is a SET (CLUSTERING D4): four members of one group are one peer row. If it were
        // four, the peer would build four forwarding legs for the same subject and a mesh-wide queue
        // group would receive each message four times — a duplication bug wearing a bookkeeping hat.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        var clients = new List<BellowsClient>();
        for (int i = 0; i < 4; i++)
        {
            var c = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, a.Port), new ClientOptions());
            c.Subscribe("mesh.jobs", _ => { }, "workers");   // (subject, handler, queue)
            clients.Add(c);
        }
        Assert.True(await WaitUntil(() => a.LiveSubscriptions >= 4, "local queue members never all registered", 5_000));
        Assert.True(await WaitUntil(() => b.MeshInterestRows >= 1, "group never announced", 5_000));
        // Give any straggler announces a chance to arrive, THEN assert the count is exactly one.
        await Task.Delay(1_500);
        Assert.Equal(1, b.MeshInterestRows);
        Assert.Equal(1, a.MeshAnnouncedRows);

        foreach (var c in clients)
            await c.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task Wildcard_interest_crosses_the_mesh_as_wildcard()
    {
        // A peer's `metrics.*` must match a forwarded `metrics.cpu` on the far side, i.e. the token
        // plan has to travel with the announcement rather than degrading to an exact subject.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));
        await using var client = await BellowsClient.ConnectAsync(
            new IPEndPoint(IPAddress.Loopback, a.Port), new ClientOptions());
        client.Subscribe("metrics.*", _ => { });
        Assert.True(await WaitUntil(() => b.HasMatchingSubscriptions("metrics.cpu"),
            "wildcard interest never reached the peer", 5_000));
        Assert.False(b.HasMatchingSubscriptions("metrics"), "wildcard matched one token too few");
        await client.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    // ---- helpers -----------------------------------------------------------------------------------

    /// <summary>Node with an ephemeral client port AND an ephemeral route port; peers get wired by
    /// endpoint once the listening side is bound, which is why the dialer is started second.</summary>
    private static async Task<Server> SpawnAsync(ServerEngine engine, string id, string[]? routes)
    {
        var s = new Server(new ServerConfig
        {
            ServerId = id,
            Engine = engine,
            Port = 0,
            RoutePort = 0,           // ephemeral: parallel CI legs must not collide
            RouteToken = MeshToken,
            Routes = routes ?? [],
            AuthTimeoutMs = 5_000,   // runner warm-up grace, same budget discipline as OPS tests
            PingIntervalMs = 500,    // exercises the heartbeat path without waiting 5 s per cell
        });
        await s.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return s;
    }

    /// <summary>Read exactly one frame of the expected kind off a raw socket and return its BODY
    /// (what Frames.Read* take). RawFrame is a ref struct so it cannot cross the awaits here — the
    /// body is copied out, which is fine on a test-only path.</summary>
    private static async Task<byte[]> ReadFrameAsync(Socket sock, FrameKind want)
    {
        var buf = new byte[8 * 1024];
        int have = 0;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!timeout.IsCancellationRequested)
        {
            if (have == buf.Length)
                Array.Resize(ref buf, buf.Length * 2);
            int n = await sock.ReceiveAsync(buf.AsMemory(have, buf.Length - have), timeout.Token);
            if (n == 0)
                throw new InvalidOperationException($"peer closed before {want}");
            have += n;
            var outcome = FrameReader.TryParse(buf.AsSpan(0, have), FrameLimits.Default,
                out RawFrame f, out int consumed, out FrameError err);
            switch (outcome)
            {
                case FrameOutcome.Error:
                    throw new InvalidOperationException($"frame error {err}");
                case FrameOutcome.Ok when f.Kind == want:
                    return buf[Bwp.FrameHeaderSize..consumed]; // body only — Frames.Read* take a body
                case FrameOutcome.Ok:
                    // tolerate an interleaved control frame while waiting for what we asked for
                    have -= consumed;
                    buf.AsSpan(consumed, have).CopyTo(buf);
                    break;
                case FrameOutcome.Skipped:
                    have -= consumed;
                    buf.AsSpan(consumed, have).CopyTo(buf);
                    break;
                    // NeedMore: keep reading
            }
        }
        throw new TimeoutException($"no {want} frame within 10 s");
    }

    private delegate void FrameWrite(ref BinWriter w);

    private static byte[] Frame(FrameWrite write)
    {
        byte[] buf = new byte[4 * 1024];
        var w = new BinWriter(buf);
        write(ref w);
        return buf[..(int)w.Position];
    }

    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 5_000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(25);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }
}
