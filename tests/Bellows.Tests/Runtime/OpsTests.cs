using System.Net;
using System.Net.Sockets;
using System.Text;
using Bellows.Client;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// M5 ops surface tests: /varz snapshot (hand-rolled JSON, static fields), /healthz drain
/// reflection, graceful drain semantics (backlog first, CLOSE(Shutdown) after, both engines),
/// and client auto-reconnect with subscription replay (DESIGN §7 M5).
/// </summary>
public class OpsTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(5);

    private static async Task<Server> StartOpsServerAsync(ServerEngine engine = ServerEngine.BclAsync,
                                                          ServerConfig? cfg = null)
    {
        var baseCfg = cfg ?? new ServerConfig();
        var server = new Server(baseCfg with { Engine = engine, OpsPort = 0 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return server;
    }

    private static async ValueTask<BellowsClient> ConnectAsync(Server server, ClientOptions? opts = null) =>
        await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
            opts ?? new ClientOptions { ConnectTimeout = Patience, RequestTimeout = Patience });

    private static async Task<(int status, string body, string contentType)> HttpGetAsync(int port, string path)
    {
        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        using var connectCts = new CancellationTokenSource(Patience);
        await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port), connectCts.Token);
        await sock.SendAsync(Encoding.ASCII.GetBytes($"GET {path} HTTP/1.0\r\nHost: x\r\n\r\n"));
        var buf = new byte[32 * 1024];
        var sb = new StringBuilder();
        int total = 0;
        while (true)
        {
            int n = await sock.ReceiveAsync(buf, SocketFlags.None);
            if (n == 0) break;
            sb.Append(Encoding.ASCII.GetString(buf, 0, n));
            total += n;
            if (total > 100_000) break;
        }
        string raw = sb.ToString();
        int headEnd = raw.IndexOf("\r\n\r\n", StringComparison.Ordinal);
        string head = headEnd < 0 ? raw : raw[..headEnd];
        string body = headEnd < 0 ? "" : raw[(headEnd + 4)..];
        string[] lines = head.Split("\r\n");
        int status = int.Parse(lines[0].Split(' ')[1]);
        string type = lines.FirstOrDefault(l => l.StartsWith("Content-Type:", StringComparison.OrdinalIgnoreCase))
            ?.Split(' ')[1] ?? "";
        return (status, body, type);
    }

    [Fact]
    public async Task Varz_ServesStaticJsonSnapshot()
    {
        var server = await StartOpsServerAsync(ServerEngine.BclAsync, new ServerConfig { ServerId = "ops-node" });
        await using (server)
        {
            await using (var c = await ConnectAsync(server))
            {
                c.Subscribe("varz.probe", _ => { });
                await WaitUntil(() => server.HasMatchingSubscriptions("varz.probe"), "varz probe sub never registered");
                c.Publish("varz.probe", "hi"u8);
                c.Flush();
                await WaitUntil(() => Volatile.Read(ref server.Stats.Delivered) >= 1, "varz Delivered never moved");

                (int status, string body, string type) = await HttpGetAsync(server.OpsHttpPort, "/varz");
                Assert.Equal(200, status);
                Assert.Equal("application/json", type);
                Assert.Contains("\"server_id\":\"ops-node\"", body);
                Assert.Contains("\"engine\":\"bcl-async\"", body);
                Assert.Contains("\"delivered\":", body);
                Assert.Contains("\"slow_consumer_closes\":", body);
                Assert.Contains("\"pool_outstanding\":", body);
                Assert.Contains("\"enqueue_latency_us\":{\"buckets_us\":", body);
                Assert.Contains("\"p50_us\":", body);
                Assert.Contains("\"draining\":false", body);
                // live-session counters while the client is still connected
                Assert.DoesNotContain("\"publishes\":0", body);
                Assert.DoesNotContain("\"subscriptions\":0", body);
                Assert.DoesNotContain("\"active_connections\":0", body);
            }
        }
    }

    [Fact]
    public async Task Varz_ReflectsReactorEngine()
    {
        if (!Anvil.Interop.Os.IsLinux) return; // engine Linux-only
        var server = await StartOpsServerAsync(ServerEngine.EpollReactor);
        await using (server)
        {
            (int status, string body, _) = await HttpGetAsync(server.OpsHttpPort, "/varz");
            Assert.Equal(200, status);
            Assert.Contains("\"engine\":\"epoll-reactor\"", body);
        }
    }

    [Fact]
    public async Task Healthz_ReflectsDrain()
    {
        var server = await StartOpsServerAsync();
        await using (server)
        {
            (int up, string body, _) = await HttpGetAsync(server.OpsHttpPort, "/healthz");
            Assert.Equal(200, up);
            Assert.Equal("ok\n", body);
            server.DrainRequested = true;
            (int down, string dbody, _) = await HttpGetAsync(server.OpsHttpPort, "/healthz");
            Assert.Equal(503, down);
            Assert.Equal("draining\n", dbody);
        }
    }

    [Fact]
    public async Task OpsServer_RejectsUnknownPath()
    {
        var server = await StartOpsServerAsync();
        await using (server)
        {
            (int status, _, _) = await HttpGetAsync(server.OpsHttpPort, "/etc/shadow");
            Assert.Equal(404, status);
        }
    }

    public static TheoryData<ServerEngine> EngineData
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (Anvil.Interop.Os.IsLinux)
                data.Add(ServerEngine.EpollReactor);
            return data;
        }
    }

    [Theory]
    [MemberData(nameof(EngineData))]
    public async Task Drain_DeliversBacklogThenClosesShutdown(ServerEngine engine)
    {
        var server = await StartOpsServerAsync(engine);
        {
            var client = await ConnectAsync(server);
            int got = 0;
            client.Subscribe("drain.test", _ => Interlocked.Increment(ref got));
            await WaitUntil(() => server.HasMatchingSubscriptions("drain.test"), "drain.test sub never registered");
            for (int i = 0; i < 50; i++) client.Publish("drain.test", payload: new byte[64]);
            client.Flush();
            // "backlog first" means what the SERVER has accepted: PUBs still in the client's
            // socket write path or the server's parse stage are not yet deliveries to preserve
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.Delivered) >= 50, "server Delivered never reached 50", 3000),
                "fan-out never reached the delivery rings");
            // drain: backlog first, CLOSE(Shutdown) after — budget generous
            await server.DrainAsync(TimeSpan.FromSeconds(5));
            // server-side close != client-side receipt: on slow runners the pump still has the
            // socket backlog to chew through when DrainAsync returns. Convergence, not sleep
            // (same lesson as §22's churn quiesce, one layer higher — the ORDER guarantee is
            // that no message arrives AFTER the close; counts must settle at 50, never 51).
            Assert.True(await WaitUntil(() => Volatile.Read(ref got) >= 50, "client never received 50 before drain", 3000),
                $"drain lost deliveries: only {got}/50 reached the client");
            Assert.Equal(50, Volatile.Read(ref got));
            await Task.Delay(300); // settle window: nothing may arrive after the CLOSE
            Assert.Equal(50, Volatile.Read(ref got));
            var connectEx = await Assert.ThrowsAnyAsync<Exception>(() => ConnectAsync(server).AsTask());
            Assert.IsAssignableFrom<Exception>(connectEx); // listener gone — no new sessions
            await client.DisposeAsync();
            // the wire-level reason surfaced into the client's close detail (give the pump a
            // moment to process the CLOSE frame that preceded the FIN)
            string detail = "";
            var deadline = Environment.TickCount64 + 3000;
            while (Environment.TickCount64 < deadline)
            {
                try { client.Publish("drain.test"); await Task.Delay(50); }
                catch (Exception e)
                {
                    detail = e.ToString();
                    if (detail.Contains("Shutdown")) break;
                }
            }
            Assert.Contains("Shutdown", detail);
        }
    }

    [Fact]
    public async Task Reconnect_ResubscribesAndRecoversFlow()
    {
        int reconnected = 0;
        var ep = new IPEndPoint(IPAddress.Loopback, 0);
        var cfg = new ServerConfig { ServerId = "recon-1" };

        // pass 1: server A, client subscribes with AutoReconnect
        var serverA = new Server(cfg);
        await serverA.StartAsync(ep);
        int port = serverA.Port;
        var client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port),
            new ClientOptions
            {
                AutoReconnect = true,
                ReconnectBackoff = TimeSpan.FromMilliseconds(50),
                ReconnectMaxBackoff = TimeSpan.FromMilliseconds(200),
                OnReconnected = () => Interlocked.Increment(ref reconnected),
            });
        await using (client)
        {
            int got = 0;
            client.Subscribe("recon.flow", _ => Interlocked.Increment(ref got));
            await WaitUntil(() => serverA.HasMatchingSubscriptions("recon.flow"), "reconnect: flow sub never registered");
            await using (var pub = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port), new ClientOptions()))
            {
                pub.Publish("recon.flow", new byte[8]);
                pub.Flush();
            }
            await WaitUntil(() => Volatile.Read(ref got) == 1, "post-reconnect replay message never arrived");

            // server A goes away — client must notice and start retrying
            await serverA.StopAsync();
            await Task.Delay(150); // let the failure land + first backoffs burn

            // server B on the SAME port (retry the bind: the just-closed listener may linger);
            // publish — the replayed SUB must catch it
            Server serverB = null!;
            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    serverB = new Server(cfg with { ServerId = "recon-2" });
                    await serverB.StartAsync(new IPEndPoint(IPAddress.Loopback, port));
                    break;
                }
                catch (SocketException) when (attempt < 20)
                {
                    await Task.Delay(200);
                }
            }
            await using (serverB)
            {
                var deadline = Environment.TickCount64 + 10_000;
                int delivered = 0;
                while (Environment.TickCount64 < deadline)
                {
                    if (serverB.LiveSubscriptions >= 1)
                    {
                        await using var pub2 = await BellowsClient.ConnectAsync(
                            new IPEndPoint(IPAddress.Loopback, port), new ClientOptions());
                        pub2.Publish("recon.flow", new byte[8]);
                        pub2.Flush();
                        if (Volatile.Read(ref got) >= 2) { delivered = 1; break; }
                    }
                    await Task.Delay(50);
                }
                Assert.Equal(1, delivered);
                Assert.True(Volatile.Read(ref reconnected) >= 1, "OnReconnected never fired");
                Assert.True(Volatile.Read(ref got) >= 2, "replayed subscription never received again");
            }
        }
    }

    // Named on pain of compilation (M8): see ServerTests' helper for the rationale — a gate that
    // returns false is a gate someone will await and ignore.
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
