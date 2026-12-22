using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// post-1.0 — the NATS ingest bridge, tested the only way that means anything: raw sockets speaking
/// the text protocol a real client speaks, asserting exact bytes. A unit test of the parser would prove
/// the parser; what has to be proven is that <c>nats.go</c> can live here — that INFO parses, that MSG
/// framing is byte-exact, that -ERR is terminal, and that bridge clients are first-class citizens of
/// the router (they interoperate with BWP clients and with the M9 mesh, not merely alongside them).
/// </summary>
public class BridgeTests
{
    // ---- the smallest possible honest NATS client ----------------------------------------------------

    /// <summary>A raw text-protocol session. Deliberately NOT the Bellows client: the point is that a
    /// foreign implementation's bytes work, so nothing from this repo may touch the wire side.</summary>
    private sealed class NatsClient : IAsyncDisposable
    {
        private readonly Socket _sock;
        private static readonly ArraySegment<byte> PongBytes = new(new byte[] { (byte)'P', (byte)'O', (byte)'N', (byte)'G', (byte)'\r', (byte)'\n' });
        private readonly byte[] _buf = new byte[16 * 1024];
        private int _len;

        private NatsClient(Socket sock) => _sock = sock;

        public static async Task<NatsClient> ConnectAsync(int port, bool verbose = false, string? token = null)
        {
            var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port));
            var c = new NatsClient(sock);
            // INFO arrives unprompted; a client that ignores it is not exercising the contract.
            string info = await c.ReadLineAsync();
            if (!info.StartsWith("INFO ", StringComparison.Ordinal))
                throw new InvalidOperationException($"expected INFO first, got '{info}'");
            c.Info = info[5..];
            string comma = token is null ? "" : $"\"auth_token\":\"{token}\",";
            await c.SendAsync($"CONNECT {{{comma}\"verbose\":{(verbose ? "true" : "false")},\"lang\":\"test\",\"name\":\"bridge\"}}\r\n");
            if (verbose)
            {
                string ok = await c.ReadLineAsync();
                if (ok != "+OK")
                    throw new InvalidOperationException($"expected +OK for verbose CONNECT, got '{ok}'");
            }
            return c;
        }

        public string Info { get; private set; } = "";

        public Task SendAsync(string text) => SendRawAsync(Encoding.UTF8.GetBytes(text));

        public async Task SendRawAsync(byte[] bytes)
        {
            await _sock.SendAsync(bytes);
        }

        /// <summary>Next control line, skipping server PING/PONG (a real server pings at its advertised
        /// interval, and a test that treats a PING as the awaited frame is testing the wrong thing).</summary>
        public async Task<string> ReadLineAsync(int timeoutMs = 8_000)
        {
            // ONE cancellation source per operation: cancelling an in-flight Socket.ReceiveAsync and
            // then reusing the socket is exactly how a test helper ends up reporting a phantom failure.
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(timeoutMs));
            while (true)
            {
                int nl = IndexOfCrLf();
                if (nl >= 0)
                {
                    string line = Encoding.UTF8.GetString(_buf, 0, nl);
                    int consumed = nl + 2;
                    _len -= consumed;
                    if (_len > 0)
                        Array.Copy(_buf, consumed, _buf, 0, _len);
                    if (line == "PING")
                    {
                        // A real NATS client answers PONG immediately; one that doesn't IS stale, and
                        // the server tearing it is correct behavior, not a bug to assert around.
                        await _sock.SendAsync(PongBytes);
                        continue;
                    }
                    if (line == "PONG")
                        continue;
                    return line;
                }
                await ReceiveSomeAsync(cts.Token);
            }
        }

        /// <summary>Read a control line and then, for MSG, exactly <c>#bytes</c> of payload + CRLF.
        /// Payload is returned separately because a body containing CRLF must not be mistaken for a
        /// frame boundary.</summary>
        public async Task<(string Header, byte[] Payload, byte[] HeaderBlock)> ReadMessageAsync(int timeoutMs = 8_000)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(timeoutMs));
            string line = await ReadLineCoreAsync(cts.Token);
            if (!line.StartsWith("MSG ", StringComparison.Ordinal))
                return (line, [], []);
            string[] parts = line[4..].Split(' ', StringSplitOptions.RemoveEmptyEntries);
            int len = int.Parse(parts[^1]);
            byte[] body = await ReadExactCoreAsync(len + 2, cts.Token);
            byte[] payload = new byte[len];
            Array.Copy(body, payload, len);
            return (line, payload, []);
        }

        private async Task<string> ReadLineCoreAsync(CancellationToken ct)
        {
            while (true)
            {
                int nl = IndexOfCrLf();
                if (nl >= 0)
                {
                    string line = Encoding.UTF8.GetString(_buf, 0, nl);
                    int consumed = nl + 2;
                    _len -= consumed;
                    if (_len > 0)
                        Array.Copy(_buf, consumed, _buf, 0, _len);
                    if (line is "PING" or "PONG")
                    {
                        if (line == "PING")
                            await _sock.SendAsync(PongBytes);
                        continue;
                    }
                    return line;
                }
                await ReceiveSomeAsync(ct);
            }
        }

        private async Task<byte[]> ReadExactCoreAsync(int count, CancellationToken ct)
        {
            while (_len < count)
                await ReceiveSomeAsync(ct);
            byte[] outBuf = new byte[count];
            Array.Copy(_buf, outBuf, count);
            _len -= count;
            Array.Copy(_buf, count, _buf, 0, _len);
            return outBuf;
        }

        private async Task ReceiveSomeAsync(CancellationToken ct)
        {
            if (_len == _buf.Length)
                throw new InvalidOperationException("bridge test buffer full — frame longer than expected");
            int n;
            try
            {
                n = await _sock.ReceiveAsync(_buf.AsMemory(_len, _buf.Length - _len), ct);
            }
            catch (OperationCanceledException)
            {
                throw new TimeoutException($"no frame within the test deadline ({_len} buffered bytes)");
            }
            if (n == 0)
                throw new InvalidOperationException("server closed the connection");
            _len += n;
        }

        private async Task<byte[]> ReadExactAsync(int count, int timeoutMs)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(timeoutMs));
            return await ReadExactCoreAsync(count, cts.Token);
        }

        private int IndexOfCrLf()
        {
            for (int i = 0; i + 1 < _len; i++)
                if (_buf[i] == (byte)'\r' && _buf[i + 1] == (byte)'\n')
                    return i;
            return -1;
        }

        /// <summary>Peek whether any frame is pending, without blocking past `ms`.</summary>
        public async Task<bool> HasNothingPendingAsync(int ms = 400)
        {
            int before = _len;
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(ms));
                int n = await _sock.ReceiveAsync(_buf.AsMemory(_len, _buf.Length - _len), cts.Token);
                _len += n;
                return n == 0 && before == _len;
            }
            catch (OperationCanceledException)
            {
                return before == _len;
            }
        }

        public ValueTask DisposeAsync()
        {
            _sock.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // ---- tests ---------------------------------------------------------------------------------------

    [Fact]
    public async Task Info_advertises_only_what_the_bridge_actually_supports()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        {
            await using var c = await NatsClient.ConnectAsync(b.NatsEndpoint);
            Assert.Contains("\"server_id\":\"bridge-node\"", c.Info, StringComparison.Ordinal);
            // The honesty claim that matters: headers are NOT supported, so a conformant client will not
            // send HPUB and will not expect HMSG. Advertising true here would corrupt applications.
            Assert.Contains("\"headers\":false", c.Info, StringComparison.Ordinal);
            Assert.Contains("\"tls_required\":false", c.Info, StringComparison.Ordinal);
            Assert.Contains("\"max_payload\":1048576", c.Info, StringComparison.Ordinal);
            Assert.Contains("\"ping_interval\":", c.Info, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task A_bwp_publish_reaches_a_nats_subscriber_as_an_exact_msg_frame()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        await using (var bwp = await ConnectBwpAsync(b))
        {
            await nats.SendAsync("SUB bridge.in 1\r\n");
            await WaitUntil(() => b.LiveSubscriptions >= 1, "nats SUB never registered in the router");

            bwp.Publish("bridge.in", "hello-nats"u8);
            (string header, byte[] payload, _) = await nats.ReadMessageAsync();
            Assert.Equal("MSG bridge.in 1 10", header);     // 5-arg form absent, length exact
            Assert.Equal("hello-nats"u8.ToArray(), payload);
        }
    }

    [Fact]
    public async Task A_nats_publish_reaches_a_bwp_subscriber()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        await using (var bwp = await ConnectBwpAsync(b))
        {
            int got = 0;
            byte[]? last = null;
            bwp.Subscribe("bridge.out", m => { Interlocked.Increment(ref got); last = m.Payload.ToArray(); });
            await WaitUntil(() => b.HasMatchingSubscriptions("bridge.out"), "bwp sub not visible");

            await nats.SendAsync("PUB bridge.out 9\r\nfrom-nats\r\n");
            await WaitUntil(() => Volatile.Read(ref got) >= 1, "nats publish never reached the bwp client");
            await Task.Delay(200);
            Assert.Equal(1, Volatile.Read(ref got));
            Assert.Equal("from-nats"u8.ToArray(), last);
        }
    }

    [Fact]
    public async Task Sub_arguments_follow_the_nats_order_subject_queue_sid()
    {
        // Pinned deliberately. NATS documents `SUB <subject> [queue] <sid>` — SID LAST — and nats.go
        // formats it that way ("SUB %s %s %d"). It reads wrong to anyone used to `SUB subj sid`, and a
        // well-meaning refactor that "fixes" the order silently breaks every real client while every
        // test in this file still passes (it would only be caught by a foreign client). The parser
        // rejects the reversed form with BadNumber, and this asserts both directions.
        var b = await SpawnBridgeAsync();
        await using (b)
        {
            // Both sessions must sit INSIDE the server's using: an unbraced `await using (b)` disposes
            // at the end of the next statement, which disposed the broker before the second connect.
            await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
            {
                await nats.SendAsync("SUB order.ok workers 11\r\n");      // subject queue sid
                await WaitUntil(() => b.HasMatchingSubscriptions("order.ok"), "queue SUB never registered");
            }
            await using (var bad = await NatsClient.ConnectAsync(b.NatsEndpoint))
            {
                await bad.SendAsync("SUB order.bad 12 workers\r\n");      // subject sid queue — NOT NATS
                string line = await bad.ReadLineAsync(3_000);
                Assert.StartsWith("-ERR", line, StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public async Task Wildcards_and_reply_subjects_cross_the_bridge()
    {
        // One subject per assertion: with two overlapping wildcard subscriptions on one socket the
        // delivery order is the router's business, not the protocol's, and a test that reads "the next
        // frame" would be asserting on scheduling.
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        await using (var bwp = await ConnectBwpAsync(b))
        {
            // (a) '*' matches exactly one token.
            await nats.SendAsync("SUB m.one.* 20\r\n");
            // (b) '>' matches the rest of the tree.
            await nats.SendAsync("SUB m.deep.> 21\r\n");
            await WaitUntil(() => b.LiveSubscriptions >= 2, "both wildcards registered");

            bwp.Publish("m.one.a", "1"u8);
            (string star, byte[] p1, _) = await nats.ReadMessageAsync();
            Assert.Equal("MSG m.one.a 20 1", star);
            Assert.Equal(new byte[] { (byte)'1' }, p1);

            // A two-token tail cannot match 'm.one.*' — only sid 21 is eligible, and '>' must fire.
            bwp.Publish("m.deep.x.y", "2"u8);
            (string gt, byte[] p2, _) = await nats.ReadMessageAsync();
            Assert.Equal("MSG m.deep.x.y 21 1", gt);
            Assert.Equal(new byte[] { (byte)'2' }, p2);

            // (c) reply-to crosses the bridge in the 5-argument MSG form (subject sid reply #bytes).
            await nats.SendAsync("SUB svc.echo 22\r\n");
            await WaitUntil(() => b.HasMatchingSubscriptions("svc.echo"), "reply sub registered");
            bwp.Publish("svc.echo", "req"u8, replyTo: "_INBOX.reply.7");
            (string rpc, byte[] p3, _) = await nats.ReadMessageAsync();
            Assert.Equal("MSG svc.echo 22 _INBOX.reply.7 3", rpc);
            Assert.Equal("req"u8.ToArray(), p3);
        }
    }

    [Fact]
    public async Task A_queue_group_shares_one_delivery_across_protocols()
    {
        // One group, one member on the bridge and one on BWP: a publish must reach EXACTLY ONE of them.
        // This is the claim that breaks if the bridge registers interest twice or the round-robin
        // treats a foreign-wire member as a different group.
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        await using (var bwp = await ConnectBwpAsync(b))
        {
            int natsHits = 0, bwpHits = 0;
            await nats.SendAsync("SUB jobs workers 5\r\n");   // NATS order: subject queue sid
            bwp.Subscribe("jobs", _ => Interlocked.Increment(ref bwpHits), "workers");
            await WaitUntil(() => b.LiveSubscriptions >= 2, "both group members registered");

            const int msgs = 60;
            for (int i = 0; i < msgs; i++)
                bwp.Publish("jobs", "j"u8);

            // Drain with tolerance: WHICH member wins each round is the router's choice, so a window
            // with no NATS delivery is normal — it must not end the measurement. bwpHits is already
            // counted by the client callback, so the loop only needs to pull what the bridge has.
            var deadline = Environment.TickCount64 + 12_000;
            while (natsHits + bwpHits < msgs && Environment.TickCount64 < deadline)
            {
                try
                {
                    var (hdr, _, _) = await nats.ReadMessageAsync(1_000);
                    if (hdr.StartsWith("MSG jobs 5", StringComparison.Ordinal))
                        natsHits++;
                }
                catch (TimeoutException) { break; }   // nothing more will arrive for this member
            }
            await Task.Delay(400);
            Assert.Equal(msgs, natsHits + bwpHits);           // exactly once per publish, total
            Assert.True(natsHits > 0 && bwpHits > 0,
                $"one protocol starved the group: nats={natsHits} bwp={bwpHits}");
        }
    }

    [Fact]
    public async Task Headers_and_route_verbs_are_refused_rather_than_mangled()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        {
            // headers:true was never advertised, so a client sending HPUB gets an -ERR and a closed
            // session — never a silently truncated message.
            await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
            {
                byte[] hdr = Encoding.UTF8.GetBytes("NATS/1.0\r\nX-K: v\r\n\r\n");
                byte[] frame = new byte[hdr.Length + 3];
                hdr.CopyTo(frame, 0);
                "abc"u8.CopyTo(frame.AsSpan(hdr.Length));
                await nats.SendRawAsync(Encoding.UTF8.GetBytes($"HPUB h.sub h.reply {hdr.Length} {frame.Length}\r\n"));
                await nats.SendRawAsync(frame);
                await nats.SendAsync("\r\n");
                string line = await nats.ReadLineAsync(3_000);
                Assert.StartsWith("-ERR", line, StringComparison.Ordinal);
            }

            // MSG is what a NATS *server* says to another server. Accepting it from a client would let
            // any connection inject traffic as a routing node.
            await using (var nats2 = await NatsClient.ConnectAsync(b.NatsEndpoint))
            {
                await nats2.SendAsync("MSG r.sub 9 3\r\nzzz\r\n");
                string line = await nats2.ReadLineAsync(3_000);
                Assert.StartsWith("-ERR", line, StringComparison.Ordinal);
                Assert.Contains("Unknown Protocol Operation", line, StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public async Task Unknown_verb_is_an_err_and_is_counted()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        {
            await nats.SendAsync("FROBNICATE now\r\n");
            string line = await nats.ReadLineAsync(3_000);
            Assert.Equal("-ERR 'Unknown Protocol Operation'", line);
            Assert.True(await WaitUntil(() => b.Stats.ProtocolErrorCloses >= 1,
                "a protocol violation must reach the ops counter, not vanish", 3_000));
        }
    }

    [Fact]
    public async Task Auth_required_rejects_an_anonymous_connect()
    {
        var b = await SpawnBridgeAsync(token: "mesh-secret-bridge");
        await using (b)
        {
            await using (var anon = await NatsClient.ConnectAsync(b.NatsEndpoint, verbose: false))
            {
                // With auth_required:true a client is refused; the -ERR is terminal, so the socket dies.
                string line = await anon.ReadLineAsync(3_000);
                Assert.Equal("-ERR 'Authorization Violation'", line);
            }
            await using var ok = await NatsClient.ConnectAsync(b.NatsEndpoint, token: "mesh-secret-bridge");
            Assert.Contains("\"auth_required\":true", ok.Info, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Bridge_subscribers_are_announced_to_the_mesh()
    {
        // The integration that makes the bridge worth having: a NATS subscriber on node B is LOCAL
        // interest, so node A's mesh table learns it and a BWP publish on A crosses the mesh to it.
        // (TargetWire.Nats rows are deliberately NOT skipped by the mesh delta, unlike route rows.)
        var z = await SpawnBridgeAsync("mesh-z");
        var a = await SpawnBridgeAsync("mesh-a", routesTo: z);
        await using (z)
        await using (a)
        {
            Assert.True(await WaitUntil(() => a.RouteCount == 1 && z.RouteCount == 1, "mesh link", 20_000));

            await using var nats = await NatsClient.ConnectAsync(z.NatsEndpoint);
            await nats.SendAsync("SUB mesh.bridge 1\r\n");
            // A must learn the interest FROM THE PEER — rows, not local subscriptions.
            Assert.True(await WaitUntil(() => a.MeshRowsFor("mesh.bridge") >= 1,
                "a NATS subscriber was not announced across the mesh", 15_000));

            await using var pub = await ConnectBwpAsync(a);
            pub.Publish("mesh.bridge", "across"u8);
            (string hdr, byte[] payload, _) = await nats.ReadMessageAsync(10_000);
            Assert.Equal("MSG mesh.bridge 1 6", hdr);
            Assert.Equal("across"u8.ToArray(), payload);
        }
    }

    [Fact]
    public async Task Unsubscribe_stops_delivery_and_frees_the_row()
    {
        var b = await SpawnBridgeAsync();
        await using (b)
        await using (var nats = await NatsClient.ConnectAsync(b.NatsEndpoint))
        await using (var bwp = await ConnectBwpAsync(b))
        {
            await nats.SendAsync("SUB unsub.me 7\r\n");
            await WaitUntil(() => b.HasMatchingSubscriptions("unsub.me"), "sub not registered");
            bwp.Publish("unsub.me", "one"u8);
            (string first, _, _) = await nats.ReadMessageAsync();
            Assert.StartsWith("MSG unsub.me 7", first, StringComparison.Ordinal);

            await nats.SendAsync("UNSUB 7\r\n");
            await WaitUntil(() => !b.HasMatchingSubscriptions("unsub.me"), "row not retired after UNSUB");
            bwp.Publish("unsub.me", "two"u8);
            Assert.True(await nats.HasNothingPendingAsync(), "delivery continued after UNSUB");
        }
    }

    [Fact]
    public async Task Bridge_sessions_leave_no_native_debt()
    {
        long blocksBefore = NativeBlock.LiveBlocks;
        var b = await SpawnBridgeAsync();
        for (int round = 0; round < 25; round++)
        {
            await using var nats = await NatsClient.ConnectAsync(b.NatsEndpoint);
            await nats.SendAsync("SUB debt.> 1\r\n");
            await using var pub = await ConnectBwpAsync(b);
            for (int i = 0; i < 20; i++)
                pub.Publish("debt.x", "p"u8);
            await Task.Delay(60);
            // Client goes away mid-flow: the session must retire rows and release every lane buffer.
        }
        await b.StopAsync();
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        Assert.Equal(0, b.Pool.Outstanding);
        Assert.True(NativeBlock.LiveBlocks <= blocksBefore,
            $"bridge sessions leaked native blocks: {blocksBefore} -> {NativeBlock.LiveBlocks}");
        await b.DisposeAsync();
    }

    // ---- helpers ---------------------------------------------------------------------------------------

    /// <summary>Node with a client port, an ephemeral bridge port, and (when asked) a mesh link to
    /// <paramref name="routesTo"/>. The mesh always travels the ROUTE lane — the bridge is a client
    /// front door, never a second routing domain — so a NATS subscriber reaches the mesh because its
    /// row is local interest, not because the two listeners talk to each other.</summary>
    private static async Task<Server> SpawnBridgeAsync(string id = "bridge-node", string? token = null, Server? routesTo = null)
    {
        var s = new Server(new ServerConfig
        {
            ServerId = id,
            Port = 0,
            OpsPort = -1,
            NatsPort = 0,                                  // ephemeral: parallel CI legs must not collide
            AuthToken = token,
            PingIntervalMs = 500,
            AuthTimeoutMs = 5_000,
            RoutePort = 0,
            RouteToken = "bridge-mesh-secret",
            Routes = routesTo is null ? [] : [$"127.0.0.1:{routesTo.RouteEndpoint}"],
        });
        await s.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return s;
    }

    private static async Task<BellowsClient> ConnectBwpAsync(Server s) =>
        await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, s.Port),
            new ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(10), RequestTimeout = TimeSpan.FromSeconds(10) });

    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 8_000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(25);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }
}
