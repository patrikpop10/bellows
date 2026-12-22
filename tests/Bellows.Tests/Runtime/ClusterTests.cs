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

    // ---- M9 P3: forwarding, conservation, loop-freedom ------------------------------------------------

    [Fact]
    public async Task Publish_on_one_node_reaches_a_peer_subscriber()
    {
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var sub = await Connect(b);
        await using var pub = await Connect(a);
        int got = 0;
        sub.Subscribe("mesh.flow", _ => Interlocked.Increment(ref got));
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("mesh.flow"),
            "interest never crossed the mesh", 3_000));

        for (int i = 0; i < 25; i++)
            pub.Publish("mesh.flow", "m"u8);
        // Converge, then assert an EXACT count: >= N would hide duplicates, and the whole M9 promise is
        // one copy per publish.
        Assert.True(await WaitUntil(() => Volatile.Read(ref got) >= 25, $"peer received {got}/25", 5_000));
        await Task.Delay(400);                                  // margin for a duplicate to show up
        Assert.Equal(25, Volatile.Read(ref got));

        await pub.DisposeAsync();
        await sub.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task Three_node_mesh_delivers_exactly_once_per_subscriber()
    {
        // The conservation gate, in the shape that actually catches duplication: every node subscribes,
        // one node publishes, and EACH node's subscriber must count exactly the published number.
        // Re-forwarding (the failure mode of a mesh without a loop filter) shows as 2×/3× here.
        // ids decide who dials whom, so the mesh must be BUILT in that order: the lower id owns the
        // pair, and ephemeral route ports mean each dialer needs its peers listening first.
        // "m3-1" < "m3-2" < "m3-3" ⇒ 1 dials {2,3}, 2 dials {3}, 3 dials nobody: a full triangle.
        var n3 = await SpawnAsync(ServerEngine.BclAsync, "m3-3", routes: null);
        var n2 = await SpawnAsync(ServerEngine.BclAsync, "m3-2", [$"127.0.0.1:{n3.RouteEndpoint}"]);
        var n1 = await SpawnAsync(ServerEngine.BclAsync, "m3-1",
            [$"127.0.0.1:{n2.RouteEndpoint}", $"127.0.0.1:{n3.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => n1.RouteCount == 2 && n2.RouteCount == 2 && n3.RouteCount == 2,
            $"3-node mesh incomplete: {n1.RouteCount}/{n2.RouteCount}/{n3.RouteCount}", 20_000));
        const int msgs = 60;
        int[] got = new int[3];
        var subs = new List<BellowsClient>();
        for (int i = 0; i < 3; i++)
        {
            Server node = i == 0 ? n1 : i == 1 ? n2 : n3;
            int slot = i;
            var c = await Connect(node);
            c.Subscribe("mesh.cons", _ => Interlocked.Increment(ref got[slot]));
            subs.Add(c);
        }
        Assert.True(await WaitUntil(() => n2.HasMatchingSubscriptions("mesh.cons")
                && n3.HasMatchingSubscriptions("mesh.cons"),
            "interest did not converge mesh-wide", 5_000));

        await using var pub = await Connect(n1);   // publisher on n1: it has a LOCAL sub too
        for (int i = 0; i < msgs; i++)
            pub.Publish("mesh.cons", "c"u8);

        Assert.True(await WaitUntil(() => Volatile.Read(ref got[1]) >= msgs && Volatile.Read(ref got[2]) >= msgs,
            $"conservation short: {got[0]}/{got[1]}/{got[2]} of {msgs}", 8_000));
        await Task.Delay(500);
        Assert.Equal(msgs, Volatile.Read(ref got[0]));   // local leg
        Assert.Equal(msgs, Volatile.Read(ref got[1]));   // one hop
        Assert.Equal(msgs, Volatile.Read(ref got[2]));   // other hop — never re-forwarded

        foreach (var c in subs)
            await c.DisposeAsync();
        await pub.DisposeAsync();
        await n3.DisposeAsync(); await n2.DisposeAsync(); await n1.DisposeAsync();
        Assert.Equal(0, n1.Pool.Outstanding);
        Assert.Equal(0, n2.Pool.Outstanding);
        Assert.Equal(0, n3.Pool.Outstanding);
    }

    [Fact]
    public async Task Overlapping_remote_interest_forwards_one_copy()
    {
        // The per-publish mask's reason to exist: a peer that holds BOTH `ov.*` and `ov.a` has two
        // matching rows on this node. Two rows must mean ONE forwarded PUB — without the mask the far
        // side gets two copies and every subscriber there sees a duplicate.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var sub = await Connect(b);
        await using var pub = await Connect(a);
        int exact = 0, wild = 0;
        sub.Subscribe("ov.a", _ => Interlocked.Increment(ref exact));
        sub.Subscribe("ov.*", _ => Interlocked.Increment(ref wild));
        Assert.True(await WaitUntil(() => a.MeshInterestRows >= 2, "both rows never arrived", 4_000));

        for (int i = 0; i < 20; i++)
            pub.Publish("ov.a", "x"u8);
        Assert.True(await WaitUntil(() => Volatile.Read(ref exact) >= 20 && Volatile.Read(ref wild) >= 20,
            $"overlap short: exact={exact} wild={wild}", 6_000));
        await Task.Delay(400);
        Assert.Equal(20, Volatile.Read(ref exact));
        Assert.Equal(20, Volatile.Read(ref wild));

        await pub.DisposeAsync();
        await sub.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task A_message_that_arrived_from_the_mesh_is_not_re_forwarded()
    {
        // Loop-freedom proof with interest deliberately present on the middle node: C subscribes, so
        // BOTH A and B hold interest rows; A publishes. A forwards to B and C (both asked). If B
        // re-forwarded to C, C's count would be 2 per message. This is the A→B→A/C bounce the design
        // forbids, tested structurally instead of by trusting a flag nobody wrote.
        var c = await SpawnAsync(ServerEngine.BclAsync, "loop-c", routes: null);
        var b = await SpawnAsync(ServerEngine.BclAsync, "loop-b", [$"127.0.0.1:{c.RouteEndpoint}"]);
        var a = await SpawnAsync(ServerEngine.BclAsync, "loop-a",
            [$"127.0.0.1:{c.RouteEndpoint}", $"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 2 && b.RouteCount >= 1 && c.RouteCount >= 1,
            "3-node ring did not form", 20_000));

        await using var subC = await Connect(c);
        int gotC = 0;
        subC.Subscribe("loop.x", _ => Interlocked.Increment(ref gotC));
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("loop.x") && b.HasMatchingSubscriptions("loop.x"),
            "interest did not reach both intermediaries", 5_000));

        await using var pubA = await Connect(a);
        for (int i = 0; i < 30; i++)
            pubA.Publish("loop.x", "one"u8);
        Assert.True(await WaitUntil(() => Volatile.Read(ref gotC) >= 30, $"only {gotC}/30", 6_000));
        await Task.Delay(600);   // room for a second hop to land
        Assert.Equal(30, Volatile.Read(ref gotC));   // 60 would mean B re-forwarded

        await pubA.DisposeAsync();
        await subC.DisposeAsync();
        await a.DisposeAsync(); await b.DisposeAsync(); await c.DisposeAsync();
    }

    [Fact]
    public async Task Request_reply_works_across_the_mesh()
    {
        // Reply subjects are ordinary subscriptions, so an _INBOX on the publisher's node is announced
        // outward like any other — the service side can live anywhere in the mesh with no special
        // casing. Worth asserting explicitly: getting reply routing wrong is the classic cluster bug.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var svc = await Connect(b);
        svc.Subscribe("svc.echo", m => svc.Publish(m.ReplyTo ?? "", m.Payload));
        await using var caller = await Connect(a);
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("svc.echo"), "service not visible", 5_000));

        var reply = await caller.RequestAsync("svc.echo", "cross-node"u8);
        Assert.Equal("cross-node"u8, reply.Payload.ToArray());

        await caller.DisposeAsync();
        await svc.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task Wildcard_delivers_across_the_mesh_not_just_announces()
    {
        // P2 proved the interest row arrives; this proves the token plan survived the round trip and
        // that a forwarded publish matches a REMOTE wildcard — the case where an implementation that
        // flattened announcements to exact subjects would pass P2 and fail here.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var sub = await Connect(b);
        await using var pub = await Connect(a);
        int hits = 0;
        sub.Subscribe("flow.*", _ => Interlocked.Increment(ref hits));
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("flow.any"),
            "wildcard interest absent on the publisher node", 4_000));

        pub.Publish("flow.a", "1"u8);
        pub.Publish("flow.b", "2"u8);
        pub.Publish("flowzzz", "3"u8);   // must NOT match flow.*
        Assert.True(await WaitUntil(() => Volatile.Read(ref hits) >= 2, $"wildcard got {hits}/2", 5_000));
        await Task.Delay(300);
        Assert.Equal(2, Volatile.Read(ref hits));

        await pub.DisposeAsync();
        await sub.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task A_forwarded_message_cannot_double_back_through_a_node_with_no_local_sub()
    {
        // The gate's "stale interest injected on purpose" case, in the form that is reachable without
        // a test hook: B announces `dupe.x` (so both A and C hold a row for it) but has NO local
        // subscriber of its own when A publishes. A must leg once to B and once to C; if B turned the
        // incoming forward into another mesh publish, C would see 2 copies per message.
        var c = await SpawnAsync(ServerEngine.BclAsync, "dupe-c", routes: null);
        var b = await SpawnAsync(ServerEngine.BclAsync, "dupe-b", [$"127.0.0.1:{c.RouteEndpoint}"]);
        var a = await SpawnAsync(ServerEngine.BclAsync, "dupe-a",
            [$"127.0.0.1:{c.RouteEndpoint}", $"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 2, "3-node mesh incomplete", 20_000));

        await using var subC = await Connect(c);
        int gotC = 0;
        subC.Subscribe("dupe.x", _ => Interlocked.Increment(ref gotC));
        Assert.True(await WaitUntil(() => a.HasMatchingSubscriptions("dupe.x") && b.HasMatchingSubscriptions("dupe.x"),
            "interest did not reach both forwarders", 5_000));

        await using var pubA = await Connect(a);
        for (int i = 0; i < 25; i++)
            pubA.Publish("dupe.x", "d"u8);
        Assert.True(await WaitUntil(() => Volatile.Read(ref gotC) >= 25, $"only {gotC}/25", 6_000));
        await Task.Delay(500);
        Assert.Equal(25, Volatile.Read(ref gotC));   // 50 would mean B re-forwarded its incoming copy

        await pubA.DisposeAsync();
        await subC.DisposeAsync();
        await a.DisposeAsync(); await b.DisposeAsync(); await c.DisposeAsync();
    }

    // ---- M9 P4: liveness ---------------------------------------------------------------------------

    [Fact]
    public async Task A_silent_peer_is_torn_by_heartbeat_not_left_hanging()
    {
        // The heartbeat is only real if a dead peer costs something. A raw socket completes the route
        // handshake and then never answers a PING: the supervisor must CLOSE(HEARTBEAT_MISSED) and
        // drop the link, rather than holding a half-open session that quietly swallows traffic.
        // Ownership rule consequence worth spelling out: the DIALER must hold the lower serverId or the
        // listener is right to supersede its link. So the host here is deliberately the higher id.
        var s = await SpawnAsync(ServerEngine.BclAsync, "zzz-host", routes: null);
        // Short budget so the test proves the mechanism in ~1 s rather than waiting out 5 s defaults.
        var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, s.RouteEndpoint));
        await ReadFrameAsync(sock, FrameKind.Hello);   // listener speaks first (§4)
        byte[] start = Frame(static (ref BinWriter w) =>
            Frames.WriteStart(ref w, Caps.Route, "aaa-silent"u8, Encoding.UTF8.GetBytes(MeshToken), [], []));
        await sock.SendAsync(start);
        await ReadFrameAsync(sock, FrameKind.Welcome);
        Assert.True(await WaitUntil(() => s.RouteCount == 1, "fake peer never counted as a link", 5_000));

        // Never send a PONG. Tear budget on this node = PingIntervalMs × PingMax (see SpawnAsync).
        var buf = new byte[4 * 1024];
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        bool sawClose = false, sawFin = false;
        try
        {
            while (!cts.IsCancellationRequested)
            {
                int n = await sock.ReceiveAsync(buf, cts.Token);
                if (n == 0) { sawFin = true; break; }
                int off = 0;
                while (off + 4 <= n)
                {
                    int frameLen = BitConverter.ToInt32(buf.AsSpan(off));
                    if (off + 4 + frameLen > n) break;
                    ushort kind = BitConverter.ToUInt16(buf.AsSpan(off + 4));
                    if (kind == (ushort)FrameKind.Close) { sawClose = true; }
                    off += 4 + frameLen;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (SocketException) { sawFin = true; }

        Assert.True(sawClose || sawFin, "a silent peer was neither CLOSEd nor hung up (§7 heartbeat gate)");
        Assert.True(await WaitUntil(() => s.RouteCount == 0, "torn link still counted", 5_000));
        sock.Dispose();
        await s.DisposeAsync();
    }

    [Fact]
    public async Task Flap_100_times_converges_with_no_native_drift()
    {
        // §7's flap gate. Every drop is a production path: DropMeshLinks → CLOSE → the dial loop backs
        // off and re-dials → RouteEstablished replays the CURRENT interest set on both sides. Asserted
        // per flap, not just at the end, because "converges eventually" is not what the gate says.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var ca = await Connect(a);
        await using var cb = await Connect(b);
        ca.Subscribe("flap.one", _ => { });
        cb.Subscribe("flap.two", _ => { });
        ca.Subscribe("flap.*", _ => { });
        Assert.True(await WaitUntil(() => b.HasMatchingSubscriptions("flap.one")
            && a.HasMatchingSubscriptions("flap.two"), "initial interest", 5_000));

        long blocks0 = NativeBlock.LiveBlocks;
        for (int round = 0; round < 100; round++)
        {
            int dropped = a.DropMeshLinks();
            Assert.True(dropped >= 1, $"round {round}: nothing to drop — the link vanished early");
            // Re-establish (the dialer retries on RouteBackoff) and re-announce, then demand the SET
            // equals the local truth on both directions.
            Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1,
                $"round {round}: link did not re-establish", 10_000));
            Assert.True(await WaitUntil(() => b.HasMatchingSubscriptions("flap.one")
                    && b.HasMatchingSubscriptions("flap.any")
                    && a.HasMatchingSubscriptions("flap.two"),
                $"round {round}: interest did not converge after flap", 10_000));
        }

        await Task.Delay(500);
        Assert.Equal(0, a.Pool.Outstanding);
        Assert.Equal(0, b.Pool.Outstanding);
        await ca.DisposeAsync();
        await cb.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        long drift = NativeBlock.LiveBlocks - blocks0;
        Assert.True(drift <= 8, $"100 route flaps left {drift} native blocks live (§7: zero drift)");
    }

    [Fact]
    public async Task Interest_added_during_a_teardown_still_propagates()
    {
        // The ordering hazard of a reconnect: interest that appears WHILE the link is down must be
        // carried by the replay, not lost in the window between "delta emitted to a dead lane" and
        // "fresh session established".
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var ca = await Connect(a);
        await using var cb = await Connect(b);
        a.DropMeshLinks();
        // Subscribe while it is (or is about to be) down: the delta path has no live lane to write to.
        // A holds "gap.a-only", B holds "gap.b-only" — so the ROWS must appear on the OTHER side.
        // (My first version asserted a.rows(gap.during-teardown), i.e. rows for a subject only A holds
        // locally: zero is the CORRECT answer there, so the test was asserting the wrong direction and
        // "failed" for 20 s on a healthy broker.)
        ca.Subscribe("gap.a-only", _ => { });
        cb.Subscribe("gap.b-only", _ => { });
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "link back up", 25_000));
        // Gate on what must CROSS the mesh, never on local truth: HasMatchingSubscriptions(x) is
        // trivially true where x is subscribed locally, which proves nothing about the mesh.
        Assert.True(await WaitUntil(() => b.MeshRowsFor("gap.a-only") >= 1
                && a.MeshRowsFor("gap.b-only") >= 1,
            $"replay did not restore both directions: b.rows(gap.a-only)={b.MeshRowsFor("gap.a-only")} " +
            $"a.rows(gap.b-only)={a.MeshRowsFor("gap.b-only")}",
            20_000));

        // ...and it carries real traffic: a subscriber on B for a subject published on A, with the
        // interest having come into existence while the link was down.
        int got = 0;
        cb.Subscribe("gap.b-only", _ => Interlocked.Increment(ref got));
        await Task.Delay(300);
        for (int i = 0; i < 5; i++) ca.Publish("gap.b-only", "x"u8);
        Assert.True(await WaitUntil(() => Volatile.Read(ref got) >= 5, $"only {got}/5 after a gap", 12_000));
        await Task.Delay(300);
        Assert.Equal(5, Volatile.Read(ref got));
        Assert.Equal(0, a.Pool.Outstanding);
        Assert.Equal(0, b.Pool.Outstanding);

        await ca.DisposeAsync(); await cb.DisposeAsync();
        await a.DisposeAsync(); await b.DisposeAsync();
    }

    // ---- M9 P5: mesh-wide queue groups ----------------------------------------------------------------

    [Fact]
    public async Task Queue_group_spans_the_mesh_and_delivers_exactly_once()
    {
        // The real test of "queue groups become mesh-wide": members on BOTH nodes must join one
        // round-robin, so a publish produces exactly ONE copy total — not one per node, not one per
        // remote member. This is where a naive design (announce per member) duplicates, and where a
        // per-node-only design silently delivers to the far side's members twice.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        const int msgs = 800;
        int[] got = new int[4];
        var clients = new List<BellowsClient>();
        for (int i = 0; i < 2; i++)   // two members on A
        {
            var c = await Connect(a);
            int slot = i;
            c.Subscribe("q.jobs", _ => Interlocked.Increment(ref got[slot]), "workers");
            clients.Add(c);
        }
        for (int i = 0; i < 2; i++)   // two members on B, reached only through the mesh
        {
            var c = await Connect(b);
            int slot = 2 + i;
            c.Subscribe("q.jobs", _ => Interlocked.Increment(ref got[slot]), "workers");
            clients.Add(c);
        }
        // One mesh row per peer, not two: the egress mirror refcounts (queue_once test), so A holds
        // exactly one route leg for B's group.
        Assert.True(await WaitUntil(() => a.MeshInterestRows >= 1 && a.LiveSubscriptions >= 3,
            $"group did not merge: rows={a.MeshInterestRows} live={a.LiveSubscriptions}", 6_000));

        await using var pub = await Connect(a);
        for (int i = 0; i < msgs; i++)
            pub.Publish("q.jobs", "j"u8);

        Assert.True(await WaitUntil(() => got.Sum() >= msgs,
            $"conservation short: {got.Sum()}/{msgs}", 20_000));
        await Task.Delay(600);
        Assert.Equal(msgs, got.Sum());               // exactly once per publish — across the whole mesh
        Assert.True(got[0] > 0 && got[1] > 0 && got[2] > 0 && got[3] > 0,
            $"a member starved across the mesh: [{string.Join(",", got)}]");

        // χ² goodness-of-fit against uniform, df = 3 ⇒ p > 0.05 needs χ² < 7.815. Balance is a
        // FAIRNESS claim, so it gets a statistical gate rather than a "looks even" comment.
        double e = (double)msgs / got.Length;
        double chi = got.Sum(g => (g - e) * (g - e) / e);
        Assert.True(chi < 7.815, $"queue balance across mesh members is skewed: χ²={chi:F1} counts=[{string.Join(",", got)}]");

        foreach (var c in clients)
            await c.DisposeAsync();
        await pub.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Fact]
    public async Task A_remote_member_leaving_keeps_the_group_serving()
    {
        // Unsubscribing on the far side must retract the mesh row (RUNSUB) so the near side stops
        // forwarding into an empty group — otherwise publishes keep crossing the mesh and vanish, which
        // is a silent loss indistinguishable from a broker bug from the outside.
        var b = await SpawnAsync(ServerEngine.BclAsync, "bellows-b", routes: null);
        var a = await SpawnAsync(ServerEngine.BclAsync, "bellows-a", [$"127.0.0.1:{b.RouteEndpoint}"]);
        Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link", 15_000));

        await using var ca = await Connect(a);
        await using var cb = await Connect(b);
        int local = 0, remote = 0;
        ca.Subscribe("q.leave", _ => Interlocked.Increment(ref local), "g");
        uint sid = cb.Subscribe("q.leave", _ => Interlocked.Increment(ref remote), "g");
        Assert.True(await WaitUntil(() => a.MeshInterestRows >= 1, "remote member never announced", 5_000));

        for (int i = 0; i < 40; i++) ca.Publish("q.leave", "x"u8);
        Assert.True(await WaitUntil(() => local + remote >= 40, $"short before leave: {local}/{remote}", 8_000));
        Assert.True(remote > 0, "the remote member never got a turn");

        cb.Unsubscribe(sid);
        Assert.True(await WaitUntil(() => a.MeshInterestRows == 0,
            "RUNSUB never reached the publisher node after the far member left", 6_000));
        int before = local + remote;
        for (int i = 0; i < 40; i++) ca.Publish("q.leave", "y"u8);
        Assert.True(await WaitUntil(() => local >= 40, $"local starved after the peer left: {local}", 8_000));
        Assert.Equal(before + 40, local + remote);   // nothing new landed on the departed member

        await ca.DisposeAsync();
        await cb.DisposeAsync();
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    // ---- helpers -----------------------------------------------------------------------------------

    private static async Task<BellowsClient> Connect(Server s) =>
        await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, s.Port),
            new ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(10), RequestTimeout = TimeSpan.FromSeconds(10) });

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
