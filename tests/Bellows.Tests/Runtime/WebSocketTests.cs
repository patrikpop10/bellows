using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using Anvil.IO;
using Anvil.Interop;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Protocol.Wire;
using Bellows.Runtime;
using Xunit;
using Xunit.Sdk;

namespace Bellows.Tests.Runtime;

/// <summary>
/// post-1.0 native WebSocket lane (<c>ServerConfig.WsPort</c>): proves that BWP over RFC 6455 Binary
/// messages is the EXACT same session/router/mesh experience as BWP over TCP (same <c>Conn</c> class),
/// that HTTP upgrade and WS failure modes never pollute <c>protocol_error_closes</c> while real BWP
/// violations still do (negative control), and that native buffers/rings return to zero debt.
///
/// Like ClusterTests, no xUnit skips: engine TheoryData simply omits EpollReactor off Linux.
/// Every socket uses port 0 (ephemeral) and server lock paths are never touched (in-process Server).
/// </summary>
public class WebSocketTests
{
    private const string MeshToken = "ws-mesh-secret";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    public static TheoryData<ServerEngine> Engines
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (Os.IsLinux) data.Add(ServerEngine.EpollReactor);
            return data;
        }
    }

    // ---- config / defaults --------------------------------------------------------------------

    [Fact]
    public async Task DefaultConfig_DoesNotBindWebSocketLane_AndVarzAppendsFields()
    {
        var server = new Server(new ServerConfig { Port = 0, OpsPort = 0 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        await using (server)
        {
            Assert.Equal(-1, new ServerConfig().WsPort);
            Assert.Equal(0, server.WsEndpoint);
            Assert.Equal(0, server.WsConnections);

            string body = await HttpGetBodyAsync(server.OpsHttpPort, "/varz");
            Assert.Contains("\"ws_port\":0", body, StringComparison.Ordinal);
            Assert.Contains("\"ws_clients\":0", body, StringComparison.Ordinal);
            Assert.Contains("\"max_pending_bytes\":", body, StringComparison.Ordinal);
            Assert.EndsWith("\"ws_clients\":0}", body, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task InvalidWsPath_RefusesToStart()
    {
        var server = new Server(new ServerConfig { Port = 0, WsPort = 0, WsPath = "no-leading-slash" });
        await Assert.ThrowsAsync<InvalidOperationException>(() => server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0)));
        await server.DisposeAsync();
    }

    // ---- HTTP Upgrade handshake -----------------------------------------------------------------

    [Fact]
    public async Task HttpUpgrade_RfcVectorAndRejections()
    {
        var server = new Server(new ServerConfig
        {
            Port = 0, WsPort = 0, OpsPort = -1,
            WsAllowedOrigins = ["https://app.example"],
        });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        await using (server)
        {
            int port = server.WsEndpoint;
            const string path = "/bwp";
            string baseHeaders =
                "Host: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n" +
                "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
                "Origin: https://app.example\r\nSec-WebSocket-Protocol: chat, bwp\r\n\r\n";

            // RFC 6455 §1.3 canonical accept vector (with Origin + subprotocol negotiation).
            var ok = await RawHttpAsync(port, $"GET {path} HTTP/1.1\r\n{baseHeaders}");
            Assert.Equal(101, ok.Status);
            Assert.Equal("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", ok.Headers["Sec-WebSocket-Accept"]);
            Assert.Equal("bwp", ok.Headers["Sec-WebSocket-Protocol"]);

            string hdrs(string extra = "", string version = "13", string key = "dGhlIHNhbXBsZSBub25jZQ==") =>
                $"Host: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: {version}\r\nSec-WebSocket-Key: {key}\r\n{extra}\r\n";

            Assert.Equal(400, (await RawHttpAsync(port, $"POST /bwp HTTP/1.1\r\n{hdrs("Origin: https://app.example\r\n")}")).Status);
            Assert.Equal(404, (await RawHttpAsync(port, $"GET /wrong HTTP/1.1\r\n{baseHeaders}")).Status);
            Assert.Equal(400, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs("Origin: https://app.example\r\n").Replace("Upgrade: websocket\r\n", "")}")).Status);
            Assert.Equal(426, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs("Origin: https://app.example\r\n", version: "8")}")).Status);
            Assert.Equal(400, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs("Origin: https://app.example\r\n", key: "not-base64!!")}")).Status);
            Assert.Equal(400, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs("Origin: https://app.example\r\n", key: "aGVsbG8=")}")).Status);

            // Origin CSWSH gate: wrong or missing Origin refused, correct Origin passes without subprotocol.
            Assert.Equal(403, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs("Origin: https://evil.example\r\n")}")).Status);
            Assert.Equal(403, (await RawHttpAsync(port, $"GET /bwp HTTP/1.1\r\n{hdrs()}")).Status);

            // Oversized header block refused (431) rather than buffered unboundedly.
            string big = $"GET /bwp HTTP/1.1\r\nHost: x\r\nX-Pad: {new string('a', 20_000)}\r\n\r\n";
            Assert.Equal(431, (await RawHttpAsync(port, big)).Status);

            Assert.Equal(0, Volatile.Read(ref server.Stats.ProtocolErrorCloses));
        }
    }

    [Fact]
    public async Task HttpUpgrade_NoSubprotocolAndCustomPath_Accepts()
    {
        var server = new Server(new ServerConfig { Port = 0, WsPort = 0, WsPath = "/socket", OpsPort = -1 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        await using (server)
        {
            using var ws = new ClientWebSocket();
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/socket?token=ignored"), CancellationToken.None)
                .WaitAsync(Patience);
            Assert.Equal(WebSocketState.Open, ws.State);
            Assert.True(string.IsNullOrEmpty(ws.SubProtocol));
            await using var peer = new WsPeer(ws);
            var (kind, _) = await peer.NextAsync(FrameKind.Hello);
            Assert.Equal(FrameKind.Hello, kind);
        }
    }

    [Fact]
    public async Task SlowlorisHttpHeader_DoesNotBlockOtherWebSocketClients()
    {
        var server = new Server(new ServerConfig { Port = 0, WsPort = 0, AuthTimeoutMs = 10_000, OpsPort = -1 });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        await using (server)
        {
            using var slow = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await slow.ConnectAsync(IPAddress.Loopback, server.WsEndpoint);
            byte[] partial = "GET /bwp HTTP/1.1\r\nHost: local\r\nX-Stuck:"u8.ToArray();
            await slow.SendAsync(partial);

            await using WsPeer normal = await WsPeer.ConnectAsync(server, authTimeoutPatienceMs: 5_000);
            Assert.Equal(1, server.WsConnections);
            slow.Dispose();
        }
    }

    // ---- BWP session semantics over WebSocket ---------------------------------------------------

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Handshake_HelloStartWelcome_WithAndWithoutSubprotocol(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using (var wsBwp = await WsPeer.ConnectAsync(server, subProtocol: "bwp"))
            {
                Assert.Equal("bwp", wsBwp.WebSocket.SubProtocol);
                Assert.Equal(1, wsBwp.LastHello.ProtocolVersion);
                Assert.True(server.HasMatchingSubscriptions("never") == false);
            }
            await using (var wsPlain = await WsPeer.ConnectAsync(server, subProtocol: null))
            {
                Assert.Equal(WebSocketState.Open, wsPlain.WebSocket.State);
            }
            Assert.True(await WaitUntil(() => server.WsConnections == 0, "WS conns never cleaned after close"));
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task AuthTimeout_WhenNoBwpStartAfterWsUpgrade(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, cfg => cfg with { AuthTimeoutMs = 600 });
        await using (server)
        {
            using var ws = new ClientWebSocket();
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None).WaitAsync(Patience);
            await using var peer = new WsPeer(ws);
            await peer.NextAsync(FrameKind.Hello);
            var (kind, body) = await peer.NextAsync(FrameKind.Close, TimeSpan.FromSeconds(5));
            Assert.Equal(FrameKind.Close, kind);
            Assert.Equal(CloseReason.AuthTimeout, Frames.ReadClose(body).Reason);
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.AuthTimeouts) >= 1, "auth timeout counter never moved"));
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task AuthToken_EnforcedOnWebSocketStart(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, cfg => cfg with { AuthToken = "s3cr3t" });
        await using (server)
        {
            await AssertAuthCloseAsync(server, token: null, CloseReason.AuthFailed);
            await AssertAuthCloseAsync(server, token: "wrong", CloseReason.AuthFailed);
            await using var ok = await WsPeer.ConnectAsync(server, token: "s3cr3t");
            Assert.True(ok.Welcomed);
        }
    }

    private static async Task AssertAuthCloseAsync(Server server, string? token, CloseReason want)
    {
        using var ws = new ClientWebSocket();
        await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None).WaitAsync(Patience);
        await using var peer = new WsPeer(ws);
        await peer.ReadHandshakeFramesAsync();
        await peer.SendAsync(EncStart(token));
        var (kind, body) = await peer.NextAsync(FrameKind.Close);
        Assert.Equal(FrameKind.Close, kind);
        Assert.Equal(want, Frames.ReadClose(body).Reason);
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task TcpAndWebSocket_CrossDelivery_Wildcards_QueueGroups_RequestReply(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var tcp = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience, RequestTimeout = Patience });
            await using var ws = await WsPeer.ConnectAsync(server);

            // 1. WS wildcard sub, TCP publish -> WS receives matching subjects only.
            await ws.SubscribeAsync(1, "orders.>");
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("orders.eu.1"), "orders.> never registered"));
            tcp.Publish("orders.eu.1", "one"u8);
            tcp.Publish("orders.eu", "two"u8);
            tcp.Publish("other", "nope"u8);

            var d1 = await ws.NextDeliverAsync();
            Assert.Equal("orders.eu.1", d1.Subject);
            Assert.Equal("one", Encoding.UTF8.GetString(d1.Payload));
            var d2 = await ws.NextDeliverAsync();
            Assert.Equal("orders.eu", d2.Subject);
            Assert.Equal("two", Encoding.UTF8.GetString(d2.Payload));

            // 2. TCP sub, WS publish with REG alias hot path -> TCP receives (cross-transport).
            // REG only (publishing on an alias needs REG, not a WS SUB on the published subject — a WS
            // SUB here would echo w1/w2 into our WS reader ahead of later DELIVERs!).
            int subsBeforeStep2 = server.LiveSubscriptions;
            var tcpGot = new List<string>();
            tcp.Subscribe("from.ws", m => { lock (tcpGot) tcpGot.Add(Encoding.UTF8.GetString(m.Payload)); });
            await ws.RegisterAliasAsync(7, "from.ws");
            Assert.True(await WaitUntil(() => server.LiveSubscriptions == subsBeforeStep2 + 1,
                "TCP from.ws sub never registered", 8_000));
            await ws.PublishAliasAsync(7, "w1"u8);
            await ws.PublishAliasAsync(7, "w2"u8);
            Assert.True(await WaitUntil(() => { lock (tcpGot) return tcpGot.Count == 2; }, "TCP never got WS publishes"));
            Assert.Equal(["w1", "w2"], tcpGot);

            // 3. Queue group shared between TCP and WS members: exact conservation, no duplicates, both serve.
            var tcpQ = new List<int>();
            tcp.Subscribe("jobs.shared", m => { lock (tcpQ) tcpQ.Add(BinaryPrimitives.ReadInt32LittleEndian(m.Payload)); }, queue: "workers");
            // Both queue members deliver into wsQ / tcpQ — ws has ONE background socket reader
            // inside WsPeer feeding a thread-safe frame queue, so main thread drains wsQ without
            // ever issuing a second concurrent ReceiveAsync on the socket.
            var wsQ = new List<int>();
            void DrainWs()
            {
                foreach (var d in ws.DrainDeliveries())
                    lock (wsQ) wsQ.Add(BinaryPrimitives.ReadInt32LittleEndian(d.Payload));
            }
            await ws.SubscribeAsync(3, "jobs.shared", queue: "workers");
            // Wait for BOTH queue subs to be in the router (exact +2 delta) before publishing — a fixed
            // sleep or >= of an unknown baseline would publish before the second member joined.
            int subsBeforeQ = server.LiveSubscriptions;
            Assert.True(await WaitUntil(() => server.LiveSubscriptions == subsBeforeQ + 2,
                "both queue subs never registered"));

            for (int i = 0; i < 40; i++)
            {
                byte[] p = new byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(p, i);
                tcp.Publish("jobs.shared", p);
            }
            tcp.Flush();
            Assert.True(await WaitUntil(() =>
            {
                DrainWs();
                lock (tcpQ) lock (wsQ) return tcpQ.Count + wsQ.Count == 40;
            }, "queue group did not deliver 40 messages total", 8_000));
            DrainWs();

            var all = new List<int>();
            lock (tcpQ) all.AddRange(tcpQ);
            lock (wsQ) all.AddRange(wsQ);
            all.Sort();
            Assert.Equal(Enumerable.Range(0, 40).ToArray(), all.ToArray());
            int tcpCount, wsCount;
            lock (tcpQ) tcpCount = tcpQ.Count;
            lock (wsQ) wsCount = wsQ.Count;
            Assert.True(tcpCount > 0 && wsCount > 0, $"queue members did not share: tcp={tcpCount} ws={wsCount}");



            // 4. Request/reply: WS requests -> TCP responder answers via m.ReplyTo; and reverse.
            uint inboxSid = 4;
            await ws.SubscribeAsync(inboxSid, "_INBOX.ws.req.1");
            tcp.Subscribe("svc.echo", m => tcp.Publish(m.ReplyTo!, m.Payload));
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("svc.echo"), "svc.echo never registered"));
            await ws.PublishInlineAsync("svc.echo", "_INBOX.ws.req.1"u8, "ping-req"u8);
            var rep = await ws.NextDeliverAsync(sid: inboxSid);
            Assert.Equal("ping-req", Encoding.UTF8.GetString(rep.Payload));
            await ws.UnsubscribeAsync(inboxSid);

            var replyBox = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            tcp.Subscribe("from.ws.req", m =>
            {
                Assert.Equal("ws-originated", Encoding.UTF8.GetString(m.Payload));
                tcp.Publish(m.ReplyTo!, "tcp-answered-ws"u8);
            });
            tcp.Subscribe("_INBOX.tcp.reply", m => replyBox.TrySetResult(Encoding.UTF8.GetString(m.Payload)));
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("from.ws.req") && server.HasMatchingSubscriptions("_INBOX.tcp.reply"),
                "tcp responder / reply inbox never registered"));
            await ws.PublishInlineAsync("from.ws.req", "_INBOX.tcp.reply"u8, "ws-originated"u8);
            string gotReply = await replyBox.Task.WaitAsync(Patience);
            Assert.Equal("tcp-answered-ws", gotReply);
        }
    }

    private sealed record PeerDeliver(uint Sid, string Subject, string? ReplyTo, byte[] Payload);

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task WebSocket_Fragmentation_And_Coalescing_ReassembleByteStream(ServerEngine engine)
    {
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var tcp = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience });
            var got = new List<string>();
            tcp.Subscribe("frag.test", m => { lock (got) got.Add(Encoding.UTF8.GetString(m.Payload)); });
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("frag.test"), "frag.test never registered"));

            await using var ws = await WsPeer.ConnectAsync(server, autoHandshake: false);
            // Build 3 PUB frames and concatenate them into a single WS message, split across partial WS messages,
            // and split into 3-byte WS messages — all must reassemble identically on Conn's ByteRing.
            byte[] f1 = EncPubInline("frag.test", "alpha"u8);
            byte[] f2 = EncPubInline("frag.test", "beta-beta"u8);
            byte[] f3 = EncPubInline("frag.test", "gamma-3"u8);
            byte[] all = [.. f1, .. f2, .. f3];

            // First 5 bytes of frame 1 inside one complete WS message (partial BWP frame in a whole WS msg).
            await ws.WebSocket.SendAsync(all.AsMemory(0, 5), WebSocketMessageType.Binary, true, CancellationToken.None);
            // Middle chunk as WebSocket fragments (endOfMessage: false then true).
            await ws.WebSocket.SendAsync(all.AsMemory(5, 40), WebSocketMessageType.Binary, false, CancellationToken.None);
            // Remaining bytes including frames 2 & 3 in one final fragment.
            await ws.WebSocket.SendAsync(all.AsMemory(45, all.Length - 45), WebSocketMessageType.Binary, true, CancellationToken.None);

            Assert.True(await WaitUntil(() => { lock (got) return got.Count == 3; }, "fragmented PUBs never all arrived"));
            Assert.Equal(["alpha", "beta-beta", "gamma-3"], got);
        }
    }

    // ---- negative controls: protocol violations counted, transport closes not counted -----------

    [Fact]
    public async Task NegativeControl_ProtocolViolationsOverWs_AreCountedAndClosedWithReason()
    {
        var server = await StartServerAsync(BclAsync(), cfg => cfg with { MaxPayload = 1024 });
        await using (server)
        {
            long perr0 = Volatile.Read(ref server.Stats.ProtocolErrorCloses);

            // (a) Non-OPTIONAL unknown kind (0xffff, flags=0) -> UnknownKind close + counted (§2/§8).
            // Wire bytes: frameLen=4, kind=0xffff, flags=0, reserved=0 (mirror of golden optional_unknown
            // with OPTIONAL cleared — negative control that OPTIONAL is what makes it skippable).
            using (var ws1 = new ClientWebSocket())
            {
                await ws1.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None).WaitAsync(Patience);
                await using var p1 = new WsPeer(ws1);
                await p1.NextAsync(FrameKind.Hello);
                await p1.SendAsync([0x04, 0x00, 0x00, 0x00, 0xff, 0xff, 0x00, 0x00]);
                var (_, body) = await p1.NextAsync(FrameKind.Close);
                Assert.Equal(CloseReason.UnknownKind, Frames.ReadClose(body).Reason);
            }
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.ProtocolErrorCloses) > perr0, "unknown kind not counted"));

            // (b) reserved byte nonzero post-WELCOME -> close + counted.
            long perr1 = Volatile.Read(ref server.Stats.ProtocolErrorCloses);
            using (var ws2 = new ClientWebSocket())
            {
                await using var p2 = await WsPeer.AttachHandshakeDoneAsync(ws2, server);
                byte[] bad = EncPing(1);
                bad[7] = 1; // reserved byte MUST be 0 (§2)
                await p2.SendAsync(bad);
                await p2.NextAsync(FrameKind.Close);
            }
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.ProtocolErrorCloses) > perr1, "bad reserved byte not counted"));

            // (c) PUB payload above maxPayload -> CLOSE(PayloadTooBig=7) + counted.
            long perr2 = Volatile.Read(ref server.Stats.ProtocolErrorCloses);
            using (var ws3 = new ClientWebSocket())
            {
                await using var p3 = await WsPeer.AttachHandshakeDoneAsync(ws3, server);
                await p3.SendAsync(EncPubInline("big.one", new byte[2048]));
                var (_, body) = await p3.NextAsync(FrameKind.Close);
                Assert.Equal(CloseReason.PayloadTooBig, Frames.ReadClose(body).Reason);
            }
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.ProtocolErrorCloses) > perr2, "oversize payload not counted"));
        }
    }

    [Fact]
    public async Task CleanClose_AbruptAbort_AndTcpRst_OverWs_DoNotCountAsProtocolErrors()
    {
        var server = await StartServerAsync(BclAsync());
        await using (server)
        {
            long perr0 = Volatile.Read(ref server.Stats.ProtocolErrorCloses);

            // 1. Polite BWP CLOSE + WS close handshake.
            using (var ws1 = new ClientWebSocket())
            {
                await using var p1 = await WsPeer.AttachHandshakeDoneAsync(ws1, server);
                await p1.SubscribeAsync(1, "close.a");
                await p1.SendAsync(EncClose(CloseReason.Normal));
            }

            // 2. Abrupt WebSocket.Abort() mid-flow without BWP CLOSE.
            for (int round = 0; round < 10; round++)
            {
                using var ws2 = new ClientWebSocket();
                await using var p2 = await WsPeer.AttachHandshakeDoneAsync(ws2, server);
                await p2.SubscribeAsync(1, "close.b");
                ws2.Abort();
            }

            // 3. Forced TCP RST (LingerOption true, 0) on the underlying socket after WELCOME.
            using (var tcp = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true })
            {
                await tcp.ConnectAsync(IPAddress.Loopback, server.WsEndpoint);
                // Full raw HTTP upgrade over this socket so we can RST it at TCP layer.
                string req = "GET /bwp HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
                             "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
                byte[] raw = Encoding.ASCII.GetBytes(req);
                await tcp.SendAsync(raw);
                var (st, _, _, _) = await ReadHttpHeadFromSocketAsync(tcp);
                Assert.Equal(101, st);
                tcp.LingerState = new LingerOption(true, 0);
            }

            Assert.True(await WaitUntil(() => server.WsConnections == 0, "all WS sessions never retired"));
            Assert.True(await WaitUntil(() => server.LiveSubscriptions == 0, "WS subscriptions never removed"));
            Assert.Equal(0, Volatile.Read(ref server.Stats.ProtocolErrorCloses) - perr0);
        }
    }

    [Fact]
    public async Task TextFrame_OverWebSocket_ClosesWithWs1003_NotBwpProtocolViolation()
    {
        var server = await StartServerAsync(BclAsync());
        await using (server)
        {
            long perr0 = Volatile.Read(ref server.Stats.ProtocolErrorCloses);
            using var ws = new ClientWebSocket();
            await using var peer = await WsPeer.AttachHandshakeDoneAsync(ws, server);
            await ws.SendAsync(Encoding.UTF8.GetBytes("PING"), WebSocketMessageType.Text, true, CancellationToken.None);
            // WsPeer's single background reader consumes the WS Close frame (ManagedWebSocket records
            // CloseStatus on the WebSocket and echoes Close to complete the handshake).
            await peer.Ended.WaitAsync(Patience);
            Assert.Equal((WebSocketCloseStatus)1003, ws.CloseStatus);
            Assert.Equal(0, Volatile.Read(ref server.Stats.ProtocolErrorCloses) - perr0);
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task SlowConsumer_OverWs_ReceivesCloseSlowConsumer_AndReleasesPool(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, cfg => cfg with
        {
            MaxPendingMsgs = 16,
            MaxPendingBytes = 16 * 1024,
            WsSendTimeoutMs = 3_000,
        });
        await using (server)
        {
            await using var pub = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience });
            using var ws = new ClientWebSocket();
            // Raw WS client WITHOUT a background reader: after SUB it genuinely does not read, so the
            // server delivery ring saturates deterministically instead of racing a pump reading it dry.
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None).WaitAsync(Patience);
            await ReadRawBwpFrameAsync(ws); // HELLO
            await WsSendRawAsync(ws, EncStart(null));
            await ReadRawBwpFrameAsync(ws); // WELCOME
            await WsSendRawAsync(ws, EncSub(1, SubjectRef.OfInline("slow.ws.test"u8), SubjectRef.None));
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("slow.ws.test"), "slow sub never registered"));

            byte[] payload = new byte[16 * 1024];
            for (int i = 0; i < 4_000; i++)
                pub.Publish("slow.ws.test", payload);

            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.SlowConsumerCloses) >= 1,
                "WS slow consumer never closed (B10 policy over WebSocket)", 10_000));

            // Read buffered deliveries until the wire CLOSE arrives and assert its reason IS SlowConsumer(8)
            // (same contract TCP clients get — not a bare socket reset).
            CloseReason? wireClose = await ReadUntilBwpCloseAsync(ws, TimeSpan.FromSeconds(10));
            Assert.True(wireClose == CloseReason.SlowConsumer, $"expected wire CLOSE(SlowConsumer), got {wireClose}");

            ws.Dispose();
            await pub.DisposeAsync();
            // Pool quiescence is an AFTER-TEARDOWN invariant (ServerTests rule) — wait while pool alive.
            Assert.True(await WaitUntil(() => server.Pool.Outstanding == 0,
                "pool debt never drained after slow-consumer close", 10_000),
                $"pool_outstanding={server.Pool.Outstanding} ws_conns={server.WsConnections} live_subs={server.LiveSubscriptions}");
        }
    }

    private static async Task WsSendRawAsync(WebSocket ws, byte[] bytes)
        => await ws.SendAsync(bytes.AsMemory(), WebSocketMessageType.Binary, true, CancellationToken.None).AsTask().WaitAsync(Patience);

    private static async Task<byte[]> ReadRawBwpFrameAsync(WebSocket ws, TimeSpan? timeout = null)
    {
        byte[] rx = new byte[2 * 1024 * 1024];
        int have = 0;
        using var cts = new CancellationTokenSource(timeout ?? Patience);
        while (true)
        {
            if (have >= 8)
            {
                int fl = BinaryPrimitives.ReadInt32LittleEndian(rx.AsSpan(0, 4));
                if (fl >= 4 && fl < (1 << 21) && have >= 4 + fl)
                    return rx.AsSpan(8, fl - 4).ToArray();
            }
            var r = await ws.ReceiveAsync(rx.AsMemory(have, rx.Length - have), cts.Token).AsTask().WaitAsync(cts.Token);
            if (r.MessageType == WebSocketMessageType.Close) throw new XunitException("WS closed before next BWP frame");
            have += r.Count;
        }
    }

    private static async Task<CloseReason?> ReadUntilBwpCloseAsync(WebSocket ws, TimeSpan timeout)
    {
        byte[] rx = new byte[4 * 1024 * 1024];
        int have = 0;
        using var cts = new CancellationTokenSource(timeout);
        long deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
        try
        {
            while (Environment.TickCount64 < deadline)
            {
                if (have >= 8)
                {
                    int fl = BinaryPrimitives.ReadInt32LittleEndian(rx.AsSpan(0, 4));
                    if (fl >= 4 && fl < (1 << 21) && have >= 4 + fl)
                    {
                        ushort kind = BinaryPrimitives.ReadUInt16LittleEndian(rx.AsSpan(4, 2));
                        byte[] body = rx.AsSpan(8, fl - 4).ToArray();
                        int consumed = 4 + fl;
                        Array.Copy(rx, consumed, rx, 0, have - consumed);
                        have -= consumed;
                        if (kind == (ushort)FrameKind.Close)
                            return Frames.ReadClose(body).Reason;
                        continue;
                    }
                }
                var t = ws.ReceiveAsync(rx.AsMemory(have, rx.Length - have), CancellationToken.None).AsTask();
                var done = await Task.WhenAny(t, Task.Delay(250)).ConfigureAwait(false);
                if (done != t) continue; // loop re-checks deadline; cancellation not passed to WS read
                var r = await t;
                if (r.MessageType == WebSocketMessageType.Close) return null;
                have += r.Count;
            }
            return null;
        }
        catch { return null; }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task DrainAsync_DeliversBacklogAndClosesShutdown_ToWebSocketClients(ServerEngine engine)
    {
        var server = await StartServerAsync(engine, cfg => cfg with { OpsPort = 0 });
        await using (server)
        {
            using var ws = new ClientWebSocket();
            await using var wsPeer = await WsPeer.AttachHandshakeDoneAsync(ws, server);
            await wsPeer.SubscribeAsync(1, "drain.ws");

            await using var pub = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience });
            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("drain.ws"), "drain.ws never registered"));
            for (int i = 0; i < 25; i++)
                pub.Publish("drain.ws", Encoding.UTF8.GetBytes("m" + i));
            pub.Flush();
            // "Backlog first" means what the SERVER has accepted into delivery rings (OpsTests rule):
            // publishing before server Delivered reaches 25 would drain only what arrived in time.
            Assert.True(await WaitUntil(() => Volatile.Read(ref server.Stats.Delivered) >= 25, "25 deliveries never enqueued"),
                "server Delivered never reached 25");

            var drainTask = server.DrainAsync(TimeSpan.FromSeconds(5));
            // Read messages and terminal CLOSE(Shutdown) from the WS peer while drain runs.
            var closeView = await wsPeer.ReadUntilCloseAsync();
            Assert.Equal(CloseReason.Shutdown, closeView.Reason);
            Assert.Equal(25, closeView.DeliveredBeforeClose);
            Assert.True(drainTask.IsCompleted || await Task.WhenAny(drainTask, Task.Delay(6_000)) == drainTask,
                "DrainAsync exceeded budget");
            await drainTask; // throws if faulted

            Assert.True(server.DrainRequested);
            Assert.Equal(0, server.WsConnections);
            Assert.Equal(0, server.Pool.Outstanding);
        }
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task WsChurnAndAbruptDrops_LeaveNoNativeDebtOrLeakedSubs(ServerEngine engine)
    {
        long blocksBefore = NativeBlock.LiveBlocks;
        var server = await StartServerAsync(engine);
        await using (server)
        {
            await using var pub = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
                new ClientOptions { ConnectTimeout = Patience });
            for (int round = 0; round < 30; round++)
            {
                using var ws = new ClientWebSocket();
                await using (var peer = await WsPeer.AttachHandshakeDoneAsync(ws, server))
                {
                    await peer.SubscribeAsync(1, "debt.ws.>");
                    for (int i = 0; i < 20; i++)
                        pub.Publish("debt.ws.x", new byte[64]);
                    if (round % 2 == 0)
                    {
                        // Mid-flow abrupt abort: sessions must retire rows and release lane buffers.
                        ws.Abort();
                    }
                }
            }

            Assert.True(await WaitUntil(() => server.LiveSubscriptions == 0, "churned WS subs never left router"));
            await pub.DisposeAsync();
            await server.StopAsync();

            Assert.True(await WaitUntil(() => server.Pool.Outstanding == 0, "pool debt never drained after WS churn", 5_000), $"{server.Pool.Outstanding}");
        }

        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        Assert.True(NativeBlock.LiveBlocks <= blocksBefore,
            $"WS churn leaked native blocks: {blocksBefore} -> {NativeBlock.LiveBlocks}");
    }

    [Fact]
    public async Task WebSocketSubscriptions_RouteAcrossMesh_AndRetractInterestOnDisconnect()
    {
        var b = await StartServerAsync(BclAsync(), cfg => cfg with
        {
            ServerId = "bellows-ws-b", RoutePort = 0, RouteToken = MeshToken, WsPort = -1,
        });
        var a = await StartServerAsync(BclAsync(), cfg => cfg with
        {
            ServerId = "bellows-ws-a", RoutePort = 0, RouteToken = MeshToken,
            Routes = [$"127.0.0.1:{b.RouteEndpoint}"], WsPort = 0,
        });
        try
        {
            Assert.True(await WaitUntil(() => a.RouteCount == 1 && b.RouteCount == 1, "mesh link never formed", 15_000));

            using var ws = new ClientWebSocket();
            await using var wsPeer = await WsPeer.AttachHandshakeDoneAsync(ws, a);
            await wsPeer.SubscribeAsync(1, "ws.cross.mesh");
            Assert.True(await WaitUntil(() => b.MeshRowsFor("ws.cross.mesh") == 1,
                "WS interest never announced to mesh peer", 10_000), $"rows={b.MeshRowsFor("ws.cross.mesh")}");

            // Publish on node b -> forwarded over mesh -> delivered to WS client on node a.
            await using var pubOnB = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, b.Port),
                new ClientOptions { ConnectTimeout = Patience });
            pubOnB.Publish("ws.cross.mesh", "over-mesh"u8);
            var got = await wsPeer.NextDeliverAsync();
            Assert.Equal("over-mesh", Encoding.UTF8.GetString(got.Payload));

            // Abruptly kill WS leg: interest row on peer b must retract (no zombie mesh forwarding).
            ws.Abort();
            Assert.True(await WaitUntil(() => b.MeshRowsFor("ws.cross.mesh") == 0,
                "dead WS interest never retracted from mesh peer", 10_000));
        }
        finally
        {
            await a.DisposeAsync();
            await b.DisposeAsync();
        }
    }

    // ---- helpers ------------------------------------------------------------------------------

    private static ServerEngine BclAsync() => ServerEngine.BclAsync;

    private static async Task<Server> StartServerAsync(ServerEngine engine, Func<ServerConfig, ServerConfig>? tune = null)
    {
        var cfg = new ServerConfig
        {
            Engine = engine,
            ServerId = "ws-test-" + Guid.NewGuid().ToString("N")[..8],
            Port = 0,
            WsPort = 0,
            OpsPort = -1,
            RoutePort = -1,
            AuthTimeoutMs = 5_000,
        };
        if (tune is not null) cfg = tune(cfg);
        var s = new Server(cfg);
        await s.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        return s;
    }

    private static async Task<bool> WaitUntil(Func<bool> cond, string what, int timeoutMs = 8_000)
    {
        long end = Environment.TickCount64 + timeoutMs;
        while (!cond())
        {
            if (Environment.TickCount64 >= end) return false;
            await Task.Delay(15);
        }
        return true;
    }

    private static byte[] EncStart(string? token)
    {
        byte[] buf = new byte[512];
        var w = new BinWriter(buf);
        Frames.WriteStart(ref w, Caps.None, "ws-test"u8, token is null ? [] : Encoding.UTF8.GetBytes(token), [], []);
        return buf[..(int)w.Position];
    }

    private static byte[] EncPing(ulong opaque)
    {
        byte[] buf = new byte[64];
        var w = new BinWriter(buf);
        Frames.WritePingPong(ref w, FrameKind.Ping, opaque);
        return buf[..(int)w.Position];
    }

    private static byte[] EncClose(CloseReason reason)
    {
        byte[] buf = new byte[64];
        var w = new BinWriter(buf);
        Frames.WriteClose(ref w, reason, "bye"u8);
        return buf[..(int)w.Position];
    }

    private static byte[] EncReg(uint alias, string subject)
    {
        byte[] buf = new byte[512];
        var w = new BinWriter(buf);
        Frames.WriteReg(ref w, alias, Encoding.UTF8.GetBytes(subject));
        return buf[..(int)w.Position];
    }

    private static byte[] EncSub(uint sid, SubjectRef subject, SubjectRef queue)
    {
        byte[] buf = new byte[1024];
        var w = new BinWriter(buf);
        Frames.WriteSub(ref w, sid, subject, queue);
        return buf[..(int)w.Position];
    }

    private static byte[] EncUnsub(uint sid, uint max)
    {
        byte[] buf = new byte[64];
        var w = new BinWriter(buf);
        Frames.WriteUnsub(ref w, sid, max);
        return buf[..(int)w.Position];
    }

    private static byte[] EncPubInline(string subject, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> reply = default)
        => EncPub(SubjectRef.OfInline(Encoding.UTF8.GetBytes(subject)), payload, reply);

    private static byte[] EncPub(SubjectRef subject, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> reply = default)
    {
        byte[] buf = new byte[Frames.PubFrameMaxSize(payload.Length)];
        var w = new BinWriter(buf);
        Frames.WritePub(ref w, subject, reply.Length == 0 ? SubjectRef.None : SubjectRef.OfInline(reply), payload);
        return buf[..(int)w.Position];
    }

    private sealed record RawHttpResult(int Status, Dictionary<string, string> Headers);

    private static async Task<RawHttpResult> RawHttpAsync(int port, string request)
    {
        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await sock.ConnectAsync(IPAddress.Loopback, port).WaitAsync(Patience);
        byte[] bytes = Encoding.ASCII.GetBytes(request);
        await sock.SendAsync(bytes).WaitAsync(Patience);
        var (status, headers, _, _) = await ReadHttpHeadFromSocketAsync(sock);
        return new RawHttpResult(status, headers);
    }

    private static async Task<(int Status, Dictionary<string, string> Headers, byte[] Body, int HeaderBytes)> ReadHttpHeadFromSocketAsync(Socket sock)
    {
        byte[] buf = new byte[16 * 1024];
        int have = 0, headEnd = -1;
        using var cts = new CancellationTokenSource(Patience);
        while (headEnd < 0)
        {
            int n = await sock.ReceiveAsync(buf.AsMemory(have, buf.Length - have), SocketFlags.None, cts.Token);
            if (n == 0) throw new IOException("connection closed before HTTP response headers");
            have += n;
            for (int i = 0; i + 3 < have; i++)
            {
                if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n')
                {
                    headEnd = i + 4;
                    break;
                }
            }
        }
        string text = Encoding.ASCII.GetString(buf, 0, headEnd);
        string[] lines = text.Split("\r\n");
        int status = int.Parse(lines[0].Split(' ')[1]);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 1; i < lines.Length; i++)
        {
            int c = lines[i].IndexOf(':');
            if (c > 0) headers[lines[i][..c]] = lines[i][(c + 1)..].Trim();
        }
        byte[] body = buf[headEnd..have];
        return (status, headers, body, headEnd);
    }

    private static async Task<string> HttpGetBodyAsync(int port, string path)
        => (await HttpGetStatusAsync(port, path)).Body;

    private static async Task<(int Status, string Body)> HttpGetStatusAsync(int port, string path)
    {
        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await sock.ConnectAsync(IPAddress.Loopback, port).WaitAsync(Patience);
        await sock.SendAsync(Encoding.ASCII.GetBytes($"GET {path} HTTP/1.0\r\nHost: x\r\n\r\n")).WaitAsync(Patience);
        var ms = new MemoryStream();
        byte[] tmp = new byte[4096];
        using var cts = new CancellationTokenSource(Patience);
        while (true)
        {
            int n = await sock.ReceiveAsync(tmp, SocketFlags.None, cts.Token);
            if (n == 0) break;
            ms.Write(tmp, 0, n);
        }
        string raw = Encoding.UTF8.GetString(ms.ToArray());
        int split = raw.IndexOf("\r\n\r\n", StringComparison.Ordinal);
        string head = split < 0 ? raw : raw[..split];
        string body = split < 0 ? "" : raw[(split + 4)..];
        int status = int.Parse(head.Split('\r', '\n')[0].Split(' ')[1]);
        return (status, body);
    }

    /// <summary>BWP-over-WebSocket test peer with a single background socket reader per connection.
    /// ONE task performs every ClientWebSocket.ReceiveAsync for the connection's whole lifetime and
    /// pushes parsed BWP frames into one ordered queue; test methods only touch that queue. Cancelling
    /// ClientWebSocket reads is avoided everywhere (ManagedWebSocket aborts on cancelled reads).</summary>
    private sealed class WsPeer : IAsyncDisposable
    {
        public ClientWebSocket Client { get; }
        public WebSocket WebSocket => Client;
        public bool Welcomed { get; private set; }
        public HelloInfo LastHello { get; private set; } = new(1, 0);

        private readonly object _sync = new();
        private readonly List<(FrameKind Kind, byte[] Body)> _inbox = [];
        private readonly SemaphoreSlim _signal = new(0);
        private readonly TaskCompletionSource<string?> _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Task _readerTask;
        private string? _endReason;
        public Task<string?> Ended => _ended.Task;
        private readonly FrameLimits _limits = FrameLimits.ForPayload(Bwp.DefaultMaxPayload);

        public WsPeer(ClientWebSocket ws)
        {
            Client = ws;
            _readerTask = Task.Run(ReaderLoopAsync);
        }

        public sealed record HelloInfo(byte ProtocolVersion, uint MaxPayload);
        public sealed record PeerDeliver(uint Sid, string Subject, string? ReplyTo, byte[] Payload);
        public sealed record CloseInfoSnapshot(CloseReason Reason, int DeliveredBeforeClose);
        private sealed record DeliverSnapshot(uint Sid, string Subject, string? ReplyTo, byte[] Payload);

        public static async Task<WsPeer> ConnectAsync(Server server, string? token = null, string path = "/bwp",
            string? subProtocol = "bwp", bool autoHandshake = true, int authTimeoutPatienceMs = 5_000)
        {
            var ws = new ClientWebSocket();
            if (subProtocol is not null) ws.Options.AddSubProtocol(subProtocol);
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}{path}"), CancellationToken.None)
                .WaitAsync(TimeSpan.FromMilliseconds(authTimeoutPatienceMs));
            var peer = new WsPeer(ws);
            if (autoHandshake)
            {
                await peer.ReadHandshakeFramesAsync();
                await peer.SendAsync(EncStart(token));
                await peer.NextAsync(FrameKind.Welcome);
                peer.Welcomed = true;
            }
            return peer;
        }

        public static async Task<WsPeer> AttachHandshakeDoneAsync(ClientWebSocket connectedWs, Server server)
        {
            var ws = connectedWs;
            if (ws.State != WebSocketState.Open)
                await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None).WaitAsync(Patience);
            var peer = new WsPeer(ws);
            await peer.ReadHandshakeFramesAsync();
            await peer.SendAsync(EncStart(null));
            await peer.NextAsync(FrameKind.Welcome);
            peer.Welcomed = true;
            return peer;
        }

        private async Task ReaderLoopAsync()
        {
            byte[] rx = new byte[256 * 1024];
            int have = 0;
            try
            {
                while (true)
                {
                    if (have == rx.Length) Array.Resize(ref rx, rx.Length * 2);
                    ValueWebSocketReceiveResult r = await WebSocket.ReceiveAsync(rx.AsMemory(have, rx.Length - have), CancellationToken.None);
                    if (r.MessageType == WebSocketMessageType.Close)
                    {
                        Finish($"ws close {(int?)Client.CloseStatus} ({Client.CloseStatusDescription})");
                        return;
                    }
                    have += r.Count;
                    while (have > 0)
                    {
                        var outcome = FrameReader.TryParse(rx.AsSpan(0, have), _limits, out var f, out int consumed, out var err);
                        if (outcome == FrameOutcome.NeedMore) break;
                        if (outcome == FrameOutcome.Error)
                        {
                            Finish($"FrameReader error {err}");
                            return;
                        }
                        if (outcome == FrameOutcome.Skipped)
                        {
                            have -= consumed;
                            if (have > 0) Array.Copy(rx, consumed, rx, 0, have);
                            continue;
                        }
                        byte[] body = f.Body.ToArray();
                        FrameKind kind = f.Kind;
                        have -= consumed;
                        if (have > 0) Array.Copy(rx, consumed, rx, 0, have);
                        lock (_sync) _inbox.Add((kind, body));
                        _signal.Release();
                    }
                }
            }
            catch (Exception e)
            {
                Finish("reader end: " + e.GetType().Name + " " + e.Message);
            }
        }

        private void Finish(string why)
        {
            lock (_sync) _endReason = why;
            _ended.TrySetResult(why);
            _signal.Release();
        }

        public async Task SendAsync(byte[] frame)
            => await WebSocket.SendAsync(frame.AsMemory(), WebSocketMessageType.Binary, true, CancellationToken.None)
                .AsTask().WaitAsync(Patience);

        public async Task ReadHandshakeFramesAsync()
        {
            var (_, body) = await NextAsync(FrameKind.Hello);
            var hv = Frames.ReadHello(body);
            LastHello = new HelloInfo(hv.ProtocolVersion, hv.MaxPayload);
        }

        public async Task SubscribeAsync(uint sid, string subject, string? queue = null)
            => await SendAsync(EncSub(sid, SubjectRef.OfInline(Encoding.UTF8.GetBytes(subject)),
                queue is null ? SubjectRef.None : SubjectRef.OfInline(Encoding.UTF8.GetBytes(queue))));

        public async Task RegisterAliasAsync(uint alias, string subject)
            => await SendAsync(EncReg(alias, subject));

        public Task PublishAliasAsync(uint alias, ReadOnlySpan<byte> payload)
            => SendAsync(EncPub(SubjectRef.OfAlias(alias), payload));

        public Task PublishInlineAsync(string subject, ReadOnlySpan<byte> replyInbox, ReadOnlySpan<byte> payload)
            => SendAsync(EncPubInline(subject, payload, replyInbox));

        public Task UnsubscribeAsync(uint sid)
            => SendAsync(EncUnsub(sid, 0));

        public async Task<(FrameKind Kind, byte[] Body)> NextAsync(FrameKind expected, TimeSpan? timeout = null)
        {
            long deadline = Environment.TickCount64 + (long)(timeout ?? Patience).TotalMilliseconds;
            while (true)
            {
                string? ended;
                (FrameKind Kind, byte[] Body) item;
                lock (_sync)
                {
                    if (_inbox.Count > 0)
                    {
                        item = _inbox[0];
                        _inbox.RemoveAt(0);
                        if (item.Kind == FrameKind.Close && expected != FrameKind.Close)
                        {
                            var cv = Frames.ReadClose(item.Body);
                            throw new XunitException($"expected {expected} but got CLOSE({cv.Reason}: {Encoding.UTF8.GetString(cv.Message)})");
                        }
                        Assert.Equal(expected, item.Kind);
                        return item;
                    }
                    ended = _endReason;
                }
                if (ended is not null)
                    throw new XunitException($"expected {expected} but connection ended ({ended})");
                int remaining = (int)Math.Max(1, deadline - Environment.TickCount64);
                if (!await _signal.WaitAsync(Math.Min(remaining, 1_000)))
                {
                    if (Environment.TickCount64 >= deadline)
                        throw new XunitException($"timed out waiting for {expected}");
                }
            }
        }

        public async Task<PeerDeliver> NextDeliverAsync(uint? sid = null, TimeSpan? timeout = null)
        {
            long deadline = Environment.TickCount64 + (long)(timeout ?? Patience).TotalMilliseconds;
            while (true)
            {
                lock (_sync)
                {
                    for (int i = 0; i < _inbox.Count; i++)
                    {
                        if (_inbox[i].Kind != FrameKind.Deliver) continue;
                        DeliverSnapshot d = DecodeDeliverCopy(_inbox[i].Body);
                        if (sid is not null && d.Sid != sid) continue;
                        _inbox.RemoveAt(i);
                        return new PeerDeliver(d.Sid, d.Subject, d.ReplyTo, d.Payload);
                    }
                    if (_endReason is not null)
                        throw new XunitException($"connection ended while waiting for DELIVER ({_endReason})");
                }
                int rem = (int)Math.Max(1, deadline - Environment.TickCount64);
                if (!await _signal.WaitAsync(Math.Min(rem, 1_000)) && Environment.TickCount64 >= deadline)
                    throw new XunitException($"timed out waiting for DELIVER sid={sid}");
            }
        }

        /// <summary>Non-blocking removal of all currently queued DELIVERs (used for queue-group tests).</summary>
        public List<PeerDeliver> DrainDeliveries()
        {
            var result = new List<PeerDeliver>();
            lock (_sync)
            {
                for (int i = 0; i < _inbox.Count; i++)
                {
                    if (_inbox[i].Kind != FrameKind.Deliver) continue;
                    var d = DecodeDeliverCopy(_inbox[i].Body);
                    result.Add(new PeerDeliver(d.Sid, d.Subject, d.ReplyTo, d.Payload));
                }
                _inbox.RemoveAll(x => x.Kind == FrameKind.Deliver);
            }
            return result;
        }

        public async Task<CloseInfoSnapshot> ReadUntilCloseAsync(TimeSpan? timeout = null)
        {
            long deadline = Environment.TickCount64 + (long)(timeout ?? Patience).TotalMilliseconds;
            int delivered = 0;
            while (true)
            {
                lock (_sync)
                {
                    while (_inbox.Count > 0)
                    {
                        var item = _inbox[0];
                        _inbox.RemoveAt(0);
                        if (item.Kind == FrameKind.Deliver) { delivered++; continue; }
                        if (item.Kind == FrameKind.Close)
                            return new CloseInfoSnapshot(Frames.ReadClose(item.Body).Reason, delivered);
                        throw new XunitException($"unexpected frame {item.Kind} while waiting for CLOSE");
                    }
                    if (_endReason is not null)
                        throw new XunitException($"ended without BWP CLOSE ({_endReason}) after {delivered} deliveries");
                }
                int rem = (int)Math.Max(1, deadline - Environment.TickCount64);
                if (!await _signal.WaitAsync(Math.Min(rem, 1_000)) && Environment.TickCount64 >= deadline)
                    throw new XunitException("timed out waiting for CLOSE");
            }
        }

        private static DeliverSnapshot DecodeDeliverCopy(byte[] body)
        {
            var v = Frames.ReadDeliver(body);
            string subject = v.SubjMode == RefMode.Inline ? Encoding.UTF8.GetString(v.SubjInline) : "";
            string? reply = v.ReplyMode == RefMode.Inline ? Encoding.UTF8.GetString(v.ReplyInline)
                : v.ReplyMode == RefMode.Alias ? $"alias:{v.ReplyAlias}" : null;
            return new DeliverSnapshot(v.Sid, subject, reply, v.Payload.ToArray());
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (WebSocket.State == WebSocketState.Open)
                    await WebSocket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "done", new CancellationTokenSource(1_000).Token);
            }
            catch { }
            // Dispose closes client socket -> background reader unblocks without token cancellation.
            Client.Dispose();
            try { await _readerTask.WaitAsync(TimeSpan.FromSeconds(3)); } catch { }
        }
    }
}
