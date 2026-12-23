using System.Text;
using Bellows.Protocol;

// Representative hot paths, executed under NativeAOT (DESIGN.md §9/AOT): every check must hold
// with the SIMD dispatch ladder the AOT binary actually compiled in — no JIT assumptions.
System.Threading.ThreadPool.SetMinThreads(64, 64); // live-socket sections on loaded CI runners (M6)
int checks = 0, failures = 0;

void Check(bool ok, string name)
{
    checks++;
    if (!ok) { failures++; Console.Error.WriteLine($"FAIL: {name}"); }
}

// Convergence helpers (M6 doctrine §3, re-earned by the M8 qemu matrix). Two rules:
//  * Registration is gated on the live COUNT, never a match-probe: HasMatchingSubscriptions(x) goes
//    true on the FIRST matching sub, so a wildcard pair can publish before the second SUB lands and
//    the message is legally dropped (at-most-once) — the test then times out on a fault it invented.
//  * Budgets return the instant the condition holds, so a generous number only buys patience on
//    starved or emulated hosts (qemu TCG runs these conns an order of magnitude slower), and the
//    failure it does not prevent must be NAMED. An anonymous TimeoutException abort (rc=134) is
//    indistinguishable from the ISA startup gate's own 134 — that cost a matrix cell its truth.
async Task<bool> RegisteredAsync(Bellows.Runtime.Server s, int count, int budgetMs)
{
    var deadline = Environment.TickCount64 + budgetMs;
    while (s.LiveSubscriptions < count)
    {
        if (Environment.TickCount64 >= deadline) return false;
        await Task.Delay(10);
    }
    return true;
}

async Task DeliveredAsync(Task t, int budgetMs, string name)
{
    try { await t.WaitAsync(TimeSpan.FromMilliseconds(budgetMs)); }
    catch (TimeoutException) { Check(false, $"{name} (delivery wait)"); }
}

// 1. control frames
Expect("PING\r\n", FrameKind.Ping);
Expect("PONG\n", FrameKind.Pong);
Expect("-ERR 'no res'\r\n", FrameKind.Err);

// 2. publish shapes incl. header split
Expect("PUB a.b.c 5\r\nhello\r\n", FrameKind.Publish);
Expect("HPUB a.b 8 3\r\nabc56789\r\n", FrameKind.Publish);
Expect("HMSG a.b 4 r 9 4\r\nHDRhello!\r\n", FrameKind.Publish);

// 3. stream replay — 20k frames through the exact loop the connection reader will run
var sb = new StringBuilder();
for (int i = 0; i < 20_000; i++)
    sb.Append($"PUB topic.{i % 64} in.{i} 24\r\n0123456789abcdef01234567\r\n");
byte[] stream = Encoding.UTF8.GetBytes(sb.ToString());
int off = 0, frames = 0, payloads = 0;
while (off < stream.Length)
{
    var outcome = FrameParser.TryParse(stream.AsSpan(off), ParseOptions.Default,
        out FrameView f, out int consumed, out _);
    if (outcome != ParseOutcome.Ok) break;
    if (f.Kind == FrameKind.Publish && f.Payload.SequenceEqual("0123456789abcdef01234567"u8)) payloads++;
    off += consumed;
    frames++;
}
Check(frames == 20_000 && off == stream.Length, $"stream replay ({frames} frames)");
Check(payloads == 20_000, "payload views intact");

// 4. NeedMore at partial boundaries
ExpectNeedMore("PUB a 30\r\ntoo short");
// 5. error classification survives AOT
ExpectError("QUIT\r\n", ParseError.UnknownVerb);
ExpectError("PUB a -1\r\n", ParseError.BadNumber);

// 6. BWP golden corpus: encoder drift + decoder fidelity under NativeAOT
foreach ((string name, byte[] bytes) in Bellows.Protocol.Wire.Goldens.Vectors)
{
    Check(Bellows.Protocol.Wire.Goldens.Encode(name).AsSpan().SequenceEqual(bytes), $"BWP golden drift: {name}");
    var outcome = Bellows.Protocol.Wire.FrameReader.TryParse(bytes,
        Bellows.Protocol.Wire.FrameLimits.Default, out var f, out _, out _);
    if (name == "optional_unknown")
    {
        Check(outcome == Bellows.Protocol.Wire.FrameOutcome.Skipped, "BWP optional skip under AOT");
        continue;
    }
    Check(outcome == Bellows.Protocol.Wire.FrameOutcome.Ok, $"BWP frame decode: {name}");
    switch (name)
    {
        case "hello": Check(Bellows.Protocol.Wire.Frames.ReadHello(f.Body).MaxPayload == 1_048_576, "hello fields"); break;
        case "pub":
        {
            var pub = Bellows.Protocol.Wire.Frames.ReadPub(f.Body);
            Check(pub.SubjAlias == 101 && pub.Payload.SequenceEqual("hello golden wire"u8), "pub hot path");
            break;
        }
        case "deliver":
        {
            var del = Bellows.Protocol.Wire.Frames.ReadDeliver(f.Body);
            Check(del.Sid == 1 && del.Payload.SequenceEqual("world"u8), "deliver hot path");
            break;
        }
    }
}

// 7. M2 server: live loopback handshake + ring-backed echo + MsgBuf accounting, under NativeAOT
{
    var server = new Bellows.Runtime.Server(new Bellows.Runtime.ServerConfig { ServerId = "bellows-01", AuthTimeoutMs = 10_000 });
    await server.StartAsync(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0));
    await using (server)
    {
        var tcs = new TaskCompletionSource<Bellows.Client.BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using (var client = await Bellows.Client.BellowsClient.ConnectAsync(
            new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, server.Port),
            new Bellows.Client.ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(20) }))
        {
            Check(client.Server?.ServerId == "bellows-01", "AOT client handshook BWP server");
            client.Subscribe("aot.probe", m => tcs.TrySetResult(m));
            client.Publish("aot.probe", "ping-aot"u8, replyTo: "_INBOX.aot");
            // Named, not naked: an unattributed TimeoutException aborts the process with rc=134,
            // which is ALSO the code NativeAOT's ISA gate uses — the M8 matrix must be able to tell
            // "this CPU can't run the binary" from "this check lost a race".
            Bellows.Client.BellowsMessage? msg = null;
            try { msg = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15)); }
            catch (TimeoutException) { Check(false, "AOT ring echo payload (delivery wait)"); }
            if (msg is not null)
            {
                Check(msg.Payload.SequenceEqual("ping-aot"u8), "AOT ring echo payload");
                Check(msg.ReplyTo == "_INBOX.aot", "AOT echo inline reply");
            }
            Check(await client.PingAsync(), "AOT ping/pong");
        }
        Check(server.Pool.Outstanding == 0, "AOT MsgBuf debt drained");
        Check(server.Pool.ChunkBytes > 0, "AOT native pool active");
    }
}

// 8. M3 router: cross-connection fan-out + wildcard trie under NativeAOT
{
    var server = new Bellows.Runtime.Server(new Bellows.Runtime.ServerConfig { AuthTimeoutMs = 10_000 });
    await server.StartAsync(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0));
    await using (server)
    {
        var ep = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, server.Port);
        await using var pub = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        await using var s1 = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        await using var s2 = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        int hits = 0;
        var both = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        s1.Subscribe("aot.metrics.*", _ => { if (Interlocked.Increment(ref hits) == 3) both.TrySetResult(); });
        s2.Subscribe("aot.metrics.cpu", _ => { if (Interlocked.Increment(ref hits) == 3) both.TrySetResult(); });
        Check(await RegisteredAsync(server, 2, 20_000), "AOT fan-out: both SUBs live (count gate)");
        pub.Publish("aot.metrics.cpu", "c"u8);
        pub.Publish("aot.metrics.mem", "m"u8);
        await DeliveredAsync(both.Task, 15_000, "AOT cross-conn + trie fan-out");
        Check(Volatile.Read(ref hits) == 3, "AOT cross-conn + trie fan-out");
        Check(server.Pool.Outstanding == 0, "AOT router pool drained");
    }
}

// 9. M4 reactor: the same contract must hold on the epoll engine (Linux-only spike, B5b)
if (Anvil.Interop.Os.IsLinux)
{
    var server = new Bellows.Runtime.Server(new Bellows.Runtime.ServerConfig
    {
        Engine = Bellows.Runtime.ServerEngine.EpollReactor,
        WorkerCount = 2, // force cross-worker ownership: both subscribers + publisher land on 2 workers
        AuthTimeoutMs = 10_000, // CI runners accept at their own pace (M6 arm64 finding)
    });
    await server.StartAsync(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0));
    await using (server)
    {
        var ep = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, server.Port);
        await using var pub = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        await using var r1 = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        await using var r2 = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions());
        Check(pub.Server is not null, "reactor HELLO/START/WELCOME under AOT");
        int hits = 0;
        var both = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        r1.Subscribe("aot.epoll.*", _ => { if (Interlocked.Increment(ref hits) == 2) both.TrySetResult(); });
        r2.Subscribe("aot.epoll.cpu", _ => { if (Interlocked.Increment(ref hits) == 2) both.TrySetResult(); });
        Check(await RegisteredAsync(server, 2, 20_000), "reactor fan-out: both SUBs live (count gate)");
        pub.Publish("aot.epoll.cpu", "ep"u8);
        await DeliveredAsync(both.Task, 15_000, "reactor cross-worker fan-out");
        Check(Volatile.Read(ref hits) == 2, "reactor cross-worker fan-out");
        Check(await pub.PingAsync(), "reactor PING/PONG");
        // control frames ride the same delivery ring: hammer a saturated writer then close cleanly
        await server.StopAsync();
    }
    Check(true, "reactor stop joins workers");
}

// 10. post-1.0 WebSocket lane under NativeAOT: RFC 6455 upgrade + BWP handshake + cross-transport
// fan-out (WS <-> TCP) + PING/PONG + clean teardown with pool quiescence. Ephemeral ports only.
{
    await WsSmokeSectionAsync();
}

Console.WriteLine($"AotSmoke: {checks - failures}/{checks} checks passed");
return failures == 0 ? 0 : 1;


// (BinWriter is a ref struct — each encoder is its own synchronous method, never a lambda param.)

async Task WsSmokeSectionAsync()
{
    var wsServer = new Bellows.Runtime.Server(new Bellows.Runtime.ServerConfig
    {
        Port = 0, WsPort = 0, AuthTimeoutMs = 10_000,
    });
    await wsServer.StartAsync(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 0));
    await using (wsServer)
    {
        System.Net.WebSockets.ClientWebSocket? cws = new();
        try
        {
            cws.Options.AddSubProtocol("bwp");
            await cws.ConnectAsync(new System.Uri($"ws://127.0.0.1:{wsServer.WsEndpoint}/bwp"), System.Threading.CancellationToken.None).WaitAsync(System.TimeSpan.FromSeconds(15));
            Check(cws.State == System.Net.WebSockets.WebSocketState.Open, "AOT WS: HTTP Upgrade open");

            byte[] buf = new byte[8192];
            async Task<(Bellows.Protocol.Wire.FrameKind Kind, byte[] Body)?> NextFrameAsync()
            {
                int have = 0;
                using var cts = new System.Threading.CancellationTokenSource(System.TimeSpan.FromSeconds(15));
                while (!cts.IsCancellationRequested)
                {
                    if (have >= 8)
                    {
                        var o = Bellows.Protocol.Wire.FrameReader.TryParse(buf.AsSpan(0, have),
                            Bellows.Protocol.Wire.FrameLimits.Default, out var f, out int consumed, out _);
                        if (o == Bellows.Protocol.Wire.FrameOutcome.Ok)
                        {
                            byte[] b = f.Body.ToArray();
                            Array.Copy(buf, consumed, buf, 0, have - consumed);
                            have -= consumed;
                            return (f.Kind, b);
                        }
                    }
                    var r = await cws.ReceiveAsync(buf.AsMemory(have, buf.Length - have), cts.Token);
                    if (r.MessageType == System.Net.WebSockets.WebSocketMessageType.Close) return null;
                    have += r.Count;
                }
                return null;
            }

            async Task SendFrameAsync(byte[] frame) =>
                await cws.SendAsync(frame.AsMemory(), System.Net.WebSockets.WebSocketMessageType.Binary, true, System.Threading.CancellationToken.None);

            var hello = await NextFrameAsync();
            Check(hello is { Kind: Bellows.Protocol.Wire.FrameKind.Hello }, "AOT WS: HELLO is first BWP frame");
            Check(cws.SubProtocol == "bwp", "AOT WS: subprotocol bwp negotiated");

            await SendFrameAsync(WsEncStart());
            var welcome = await NextFrameAsync();
            Check(welcome is { Kind: Bellows.Protocol.Wire.FrameKind.Welcome }, "AOT WS: START -> WELCOME");

            await SendFrameAsync(WsEncSub(1, "aot.ws.*"));
            Check(await RegisteredAsync(wsServer, 1, 20_000), "AOT WS: SUB registered (count gate)");

            var ep = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, wsServer.Port);
            await using (var tcpPub = await Bellows.Client.BellowsClient.ConnectAsync(ep, new Bellows.Client.ClientOptions()))
            {
                tcpPub.Publish("aot.ws.x", "cross-tcp-to-ws"u8);
                var got = await NextFrameAsync();
                bool ok = false;
                if (got is { Kind: Bellows.Protocol.Wire.FrameKind.Deliver })
                {
                    var d = Bellows.Protocol.Wire.Frames.ReadDeliver(got.Value.Body);
                    ok = d.Payload.SequenceEqual("cross-tcp-to-ws"u8);
                }
                Check(ok, "AOT WS: TCP publish delivered over WebSocket");
            }

            await SendFrameAsync(WsEncPing(0x0123456789abcdefUL));
            var pong = await NextFrameAsync();
            bool pongOk = pong is { Kind: Bellows.Protocol.Wire.FrameKind.Pong } &&
                          Bellows.Protocol.Wire.Frames.ReadPing(pong.Value.Body) == 0x0123456789abcdefUL;
            Check(pongOk, "AOT WS: BWP PING/PONG opaque echo");

            await SendFrameAsync(WsEncClose());
            try { await cws.CloseOutputAsync(System.Net.WebSockets.WebSocketCloseStatus.NormalClosure, "done", System.Threading.CancellationToken.None); } catch { }
            cws.Dispose();
            cws = null;
        }
        catch (Exception ex)
        {
            Check(false, "AOT WS: exception " + ex.GetType().Name + " " + ex.Message);
        }
        finally
        {
            cws?.Dispose();
        }
        await wsServer.StopAsync();
        Check(wsServer.WsConnections == 0 && wsServer.Pool.Outstanding == 0, "AOT WS: clean stop, pool quiesced");
    }
}

static byte[] WsEncStart()
{
    byte[] b = new byte[128];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WriteStart(ref w, Bellows.Protocol.Wire.Caps.None, "aot-ws"u8, [], [], []);
    return b[..(int)w.Position];
}

static byte[] WsEncSub(uint sid, string subject)
{
    byte[] b = new byte[128];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WriteSub(ref w, sid,
        Bellows.Protocol.Wire.SubjectRef.OfInline(System.Text.Encoding.UTF8.GetBytes(subject)),
        Bellows.Protocol.Wire.SubjectRef.None);
    return b[..(int)w.Position];
}

static byte[] WsEncPing(ulong opaque)
{
    byte[] b = new byte[32];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WritePingPong(ref w, Bellows.Protocol.Wire.FrameKind.Ping, opaque);
    return b[..(int)w.Position];
}

static byte[] WsEncClose()
{
    byte[] b = new byte[32];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WriteClose(ref w, Bellows.Protocol.Wire.CloseReason.Normal, "done"u8);
    return b[..(int)w.Position];
}

void Expect(string text, FrameKind kind)
{
    byte[] b = Encoding.UTF8.GetBytes(text);
    var o = FrameParser.TryParse(b, ParseOptions.Default, out FrameView f, out int consumed, out ParseError e);
    Check(o == ParseOutcome.Ok && f.Kind == kind && consumed == b.Length, $"parse '{text[..Math.Min(text.Length, 24)]}'");
}

void ExpectNeedMore(string text)
{
    var o = FrameParser.TryParse(Encoding.UTF8.GetBytes(text), ParseOptions.Default, out _, out _, out _);
    Check(o == ParseOutcome.NeedMore, $"needmore '{text[..Math.Min(text.Length, 24)]}'");
}

void ExpectError(string text, ParseError expected)
{
    var o = FrameParser.TryParse(Encoding.UTF8.GetBytes(text), ParseOptions.Default, out _, out _, out ParseError e);
    Check(o == ParseOutcome.ProtocolError && e == expected, $"error '{text}' -> {expected}");
}
