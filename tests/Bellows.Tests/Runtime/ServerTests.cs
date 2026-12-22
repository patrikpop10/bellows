using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.Interop;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// M2 server tests: BWP handshake over real loopback sockets, ring-backed echo delivery,
/// CLOSE-path enforcement, and the leak canary (DESIGN §7 M2 gate: "bell bench round-trips,
/// leak canary green, CLOSE paths tested, auth-timeout enforced").
/// M4 (§7 checklist item 5): parameterized over BOTH engines (B5 bake-off) — protocol behavior
/// must be engine-independent. The epoll reactor is Linux-only, so its cells skip elsewhere.
/// </summary>
public class ServerTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(5);

    public static TheoryData<ServerEngine> Engines
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (Os.IsLinux) // reactor spike is Linux-only (B5b); no cells elsewhere rather than skips
                data.Add(ServerEngine.EpollReactor);
            return data;
        }
    }

    private static async Task<Server> StartServerAsync(ServerEngine engine, ServerConfig? cfg = null)
    {
        var server = new Server(cfg is null ? new ServerConfig { Engine = engine } : cfg with { Engine = engine });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return server;
    }

    private static async ValueTask<BellowsClient> ConnectAsync(Server server, string? token = null) =>
        await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
            new ClientOptions { ConnectTimeout = Patience, RequestTimeout = Patience, Token = token });

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Handshake_WelcomeAdvertisesConfig(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, new ServerConfig { ServerId = "test-node", MaxPayload = 65_536 });
        await using (server)
        {
            await using var client = await ConnectAsync(server);
            Assert.Equal("test-node", client.Server!.ServerId);
            Assert.Equal(1u << 20, client.Server.AliasMax);
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task PubSub_RoundTrips_ViaRings(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var client = await ConnectAsync(server);
            var got = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.Subscribe("orders.created", m => got.TrySetResult(m));
            client.Publish("orders.created", "order-7"u8, replyTo: "_INBOX.x");

            var msg = await got.Task.WaitAsync(Patience);
            Assert.Equal("orders.created", msg.Subject);
            Assert.Equal("order-7"u8, msg.Payload);
            Assert.Equal("_INBOX.x", msg.ReplyTo);
            // ADVISORY counter (B15): on the reactor EnqueueRemote flushes inline, so the wire
            // can beat the increment by a hair — converge, don't snapshot
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.Delivered) >= 1, "server Delivered never moved"),
                "Delivered counter never caught up");
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ManyMessages_StressTheDeliveryRing_AndLeaveNoDebt(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var client = await ConnectAsync(server);
            const int total = 2_000;
            int received = 0;
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            byte[] payload = new byte[256];
            client.Subscribe("bulk", _ => { if (Interlocked.Increment(ref received) == total) done.TrySetResult(); });

            for (int i = 0; i < total; i++)
                client.Publish("bulk", payload);

            await done.Task.WaitAsync(Patience);
            Assert.Equal(total, Volatile.Read(ref received));
            Assert.Equal(0L, server.Pool.Outstanding); // every MsgBuf released
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Unsub_StopsDelivery(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var client = await ConnectAsync(server);
            int hits = 0;
            uint sid = client.Subscribe("tail.subj", _ => Interlocked.Increment(ref hits));
            client.Publish("tail.subj");
            Assert.True(await WaitUntil(() => Volatile.Read(ref hits) == 1, "first delivery never arrived"), "first delivery never arrived");
            client.Unsubscribe(sid);
            client.Publish("tail.subj");
            await Task.Delay(150);
            Assert.Equal(1, Volatile.Read(ref hits));
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task WrongToken_Closes_AuthFailed(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, new ServerConfig { AuthToken = "hunter2" });
        await using (server)
        {
            var ex = await Assert.ThrowsAnyAsync<Exception>(
                () => ConnectAsync(server, token: "nope").AsTask());
            Assert.Contains("AuthFailed", ex.ToString());
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task NoStart_AuthTimeout_Closes(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, new ServerConfig { AuthTimeoutMs = 250 });
        await using (server)
        {
            using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port));
            byte[] rx = new byte[256];
            Assert.True(await sock.ReceiveAsync(rx, SocketFlags.None) > 0); // HELLO arrives

            var buffer = new WireBuffer();
            CloseReason? reason = null;
            var deadline = DateTime.UtcNow + Patience;
            while (DateTime.UtcNow < deadline && reason is null)
            {
                int m = await sock.ReceiveAsync(rx, SocketFlags.None);
                if (m == 0) break;
                rx.AsSpan(0, m).CopyTo(buffer.Writable(m));
                buffer.CommitRead(m);
                while (buffer.TryNextFrame(FrameLimits.Default, out RawFrame f, out _, out _))
                    if (f.Kind == FrameKind.Close)
                        reason = Frames.ReadClose(f.Body).Reason;
            }
            Assert.Equal(CloseReason.AuthTimeout, reason);
            Assert.Equal(1, Volatile.Read(ref server.Stats.AuthTimeouts));
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task ClientClose_StopsServerConnection_Cleanly(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            var client = await ConnectAsync(server);
            Assert.Equal(1, Volatile.Read(ref server.Stats.ActiveConnections));
            await client.DisposeAsync();
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.ActiveConnections) == 0, "connections never closed"),
                "server connection did not retire after client close");
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Closed_Signal_Fires_When_The_Server_Goes_Down(ServerEngine engine)
    {
        // M8 liveness primitive: every consumer that must not hang on a dead broker waits on
        // client.Closed (bell sub uses it; the CLI-side exit is tested live in tools verification).
        var server = await StartServerAsync(engine);
        await using var client = await ConnectAsync(server);
        Assert.False(client.Closed.IsCompleted);
        await server.DisposeAsync(); // graceful: CLOSE + FIN
        Exception? why = await client.Closed.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(nameof(ConnectionClosedException), why?.GetType().Name);
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task RequestAsync_Carries_Inbox_Awaits_Reply(ServerEngine engine)
    {
        // Regression gate (found by the Bellows.Messaging P2 wiring): RequestAsync subscribed
        // the inbox but published WITHOUT replyTo, so no responder could ever answer — and no
        // CI leg had awaited one, latent until a real round-trip test existed (DESIGN B2 lesson).
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var responder = await ConnectAsync(server);
            responder.Subscribe("svc.echo", m =>
            {
                Assert.NotNull(m.ReplyTo); // the v0 rule: reply ref travels inline, echoed by DELIVER
                responder.Publish(m.ReplyTo!, m.Payload);
            });
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("svc.echo"), "svc.echo sub never registered", 2000),
                "responder subscription never visible to the router");

            await using var requester = await ConnectAsync(server);
            var reply = await requester.RequestAsync("svc.echo", "ping-9"u8.ToArray());
            Assert.Equal("ping-9"u8.ToArray(), reply.Payload);
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task RingSaturation_ClosesSlowConsumer_NeverSilentDrop(ServerEngine engine)
    {
        // B10/§8 policy gate: an over-budget consumer gets CLOSE(SLOW_CONSUMER) with the
        // counter incremented — the delivery is counted, not silently swallowed.
        var server = await StartServerAsync(engine, new ServerConfig
        {
            MaxPendingMsgs = 16,
            MaxPendingBytes = 8 * 1024,
        });
        await using (server)
        {
            await using var pub = await ConnectAsync(server);
            await using var sub = await ConnectAsync(server);
            int got = 0;
            // Sleepy handler alone does NOT saturate: loopback kernel buffers absorb a small
            // flood faster than the writer drains, so ring/budget never trip and delivery is
            // merely late (M4: reactor inline-writev flaked this at ~20%). Deterministic shape:
            // flood_bytes (8 MiB) ≫ kernel socket buffers + ring + budget combined.
            sub.Subscribe("slow.test", _ => { Interlocked.Increment(ref got); Thread.Sleep(50); });
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("slow.test"), "slow.test sub never registered", 2000),
                "sub registration never visible to the router");

            var payload = new byte[4096];
            for (int i = 0; i < 2_000; i++) // ≫ ring(16): saturation guaranteed once buffers fill
                pub.Publish("slow.test", payload);

            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.SlowConsumerCloses) >= 1, "slow consumer never closed (B10)", 3000),
                "ring saturation did not trigger a slow-consumer close");
            // deliveries stop being accepted the moment the policy fires:
            int settled = Volatile.Read(ref got);
            await Task.Delay(200); // settle window for the no-more-deliveries claim
            Assert.True(settled < 1_500, $"silent-drop regression: subscriber consumed {settled}/2000 of a saturated flood");
            // Pool quiescence is an AFTER-TEARDOWN invariant, not an in-flight one: a policy-closed
            // writer legitimately holds its last staged frames until the owner thread is scheduled
            // (starved CI runners stretch that past seconds). Assert the leak claim where it lives.
            await sub.DisposeAsync();
            await pub.DisposeAsync();
            Assert.True(await WaitUntil(() => server.Pool.Outstanding == 0, "pool debt never drained", 5000),
                $"pool debt after slow-consumer teardown: {server.Pool.Outstanding}");
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task LeakCanary_EverythingReturnsToZeroAfterTeardown(ServerEngine engine)
    {
        long blocksBefore = NativeBlock.LiveBlocks;
        int port;
        long poolChunks;
        {
            var server = await StartServerAsync(engine);
            await using (server)
            {
                await using var client = await ConnectAsync(server);
                int got = 0;
                var all = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                // exact-match only until the M3 router (wildcards would silently miss here)
                client.Subscribe("canary.a", m => { if (Interlocked.Increment(ref got) == 500) all.TrySetResult(); });
                for (int i = 0; i < 500; i++)
                    client.Publish("canary.a", new byte[128]);
                await all.Task.WaitAsync(Patience);
                poolChunks = server.Pool.ChunkBytes;
                Assert.True(poolChunks > 0);
                port = server.Port;
                await client.DisposeAsync();
                await server.StopAsync(); // owns-and-disposes its pool
            }
        }
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.True(port > 0);
        // full teardown: every native chunk unmapped — the Anvil leak canary closes the loop
        Assert.True(NativeBlock.LiveBlocks <= blocksBefore,
            $"native block leak: {blocksBefore} -> {NativeBlock.LiveBlocks}");
    }

    // Named on pain of compilation (M8): every convergence gate states what it waits for. This
    // helper used to RETURN false, and several call sites awaited it without asserting — a timed-out
    // gate was therefore a silent skip whose failure surfaced later, somewhere else. Throwing with
    // the name makes both the bare awaits and the Assert.True wrappers attribute correctly on a
    // contended shared runner (the isa-matrix TailUnsub lesson, DESIGN §24).
    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 3000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(20);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }
}
