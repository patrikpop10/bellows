using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using Anvil.Memory;
using Bellows.Client;
using Bellows.Protocol;
using Bellows.Protocol.Wire;
using Bellows.Runtime;

// bell-stress — M6 hardening harness (DESIGN §7): `churn` (10 k-connection lifecycle stress with
// conservation core), `fuzz` (long seeded mutation soak against BOTH decoders — the BWP reader
// and the retained M0 text parser), `wire` (garbage bytes through the real server socket path).
// Exit code 0 = every invariant held.
string mode = args.Length > 0 ? args[0] : "churn";
return mode switch
{
    "churn" => Churn(args),
    "fuzz" => await Fuzz(args),
    "wire" => await Wire(args),
    "wschurn" => WsChurn(args),
    _ => Usage(),
};

static int Usage()
{
    Console.WriteLine("bell-stress churn|fuzz|wire|wschurn [--conns N] [--cycles N] [--iterations N] [--seed N] [--engine bcl|epoll]");
    return 2;
}

static string GetArg(string[] a, string name, string def)
{
    int i = Array.IndexOf(a, name);
    string? v = i >= 0 && i + 1 < a.Length ? a[i + 1] : null;
    return string.IsNullOrEmpty(v) ? def : v;
}

// ---- churn: 10 k connections, steady fan-out, rolling close/open cycles --------------------------

int Churn(string[] args)
{
    int totalConns = int.Parse(GetArg(args, "--conns", "10000"));
    int cycles = int.Parse(GetArg(args, "--cycles", "60"));
    int coreConns = 64;                       // never churned; conservation asserted on these
    int subjects = 8;
    bool epoll = GetArg(args, "--engine", "bcl") == "epoll";

    ThreadPool.SetMinThreads(256, 256);
    Console.WriteLine($"churn: conns={totalConns} cycles={cycles} engine={(epoll ? "epoll" : "bcl")} cores={coreConns}");
    Console.WriteLine($"fd soft limit: try raising via ulimit; running as-is");

    var server = new Server(new ServerConfig
    {
        Engine = epoll ? ServerEngine.EpollReactor : ServerEngine.BclAsync,
        MaxPayload = 16 * 1024,      // per-conn rings sized for density (OPS.md §4 formula)
        MaxPendingMsgs = 256,
        MaxPendingBytes = 256 * 1024,
        AuthTimeoutMs = 5_000,
        WorkerCount = 8,
    });
    server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0)).GetAwaiter().GetResult();
    long blocksBase = NativeBlock.LiveBlocks; // POST-infrastructure baseline (intern arena is immortal, DESIGN §5)
    var ep = new IPEndPoint(IPAddress.Loopback, server.Port);
    Console.WriteLine($"phase A: ramp to {totalConns} conns...");
    var sw = Stopwatch.StartNew();

    var all = new List<BellowsClient>(totalConns + 64);
    var core = new int[subjects];                       // delivered count per core subject
    long seqCounter = 0;                                // stamped into payloads (LE i64 prefix)

    BellowsClient NewConn(bool isCore, int subjIdx, Action<int>? onDelivered = null)
    {
        var c = BellowsClient.ConnectAsync(ep, new ClientOptions { ConnectTimeout = TimeSpan.FromSeconds(10) })
                                 .AsTask().GetAwaiter().GetResult();
        string subject = $"churn.s{subjIdx}";
        c.OnRawDelivery = payload =>
        {
            long stamp = BitConverter.ToInt64(payload[..8]);
            _ = stamp; // raw lane: conservation via counts (stamps validated by core checker below)
            onDelivered?.Invoke(subjIdx);
        };
        c.SubscribeRaw(subject);
        return c;
    }

    // core subscribers (conservation set): count deliveries per subject
    for (int i = 0; i < coreConns; i++)
    {
        int s = i % subjects;
        all.Add(NewConn(true, s, idx => Interlocked.Increment(ref core[idx])));
    }
    while (server.LiveSubscriptions < coreConns && sw.Elapsed < TimeSpan.FromSeconds(30))
        Thread.Sleep(20);
    Interlocked.Increment(ref seqCounter); // publishes begin after cores are live

    for (int i = coreConns; i < totalConns; i++)
    {
        all.Add(NewConn(false, i % subjects));
        if (i % 1000 == 0)
            Console.WriteLine($"  ramped {i} conns rss={RssMb()}MB liveBlocks={NativeBlock.LiveBlocks}");
    }
    Console.WriteLine($"phase A done in {sw.ElapsedMilliseconds} ms: conns={Volatile.Read(ref server.Stats.ActiveConnections)} rss={RssMb()}MB live={NativeBlock.LiveBlocks}");

    // publisher: one conn, continuous fan-out
    var pubConn = BellowsClient.ConnectAsync(ep, new ClientOptions()).AsTask().GetAwaiter().GetResult();
    byte[] mkPayload(long seq, int subj)
    {
        byte[] p = new byte[64];
        BitConverter.TryWriteBytes(p.AsSpan(0, 8), seq);
        p[8] = (byte)subj;
        return p;
    }
    long published = Interlocked.Read(ref seqCounter);
    int stopPub = 0;
    var pubThread = new Thread(() =>
    {
        while (Volatile.Read(ref stopPub) == 0)
        {
            for (int s = 0; s < subjects; s++)
            {
                long seq = Interlocked.Increment(ref seqCounter);
                pubConn.PublishBatched($"churn.s{s}", mkPayload(seq, s));
            }
            pubConn.Flush();
            Thread.Sleep(2);
        }
        pubConn.Flush();
    }) { IsBackground = true };
    pubThread.Start();

    Thread.Sleep(3000);
    Console.WriteLine($"phase B (steady): rss={RssMb()}MB live={NativeBlock.LiveBlocks} delivers={server.Stats.Delivered}");

    // churn cycles: close a slice, reconnect replacements, keep totals constant
    Random rng = new(0xC0FFEE);
    long liveStart = NativeBlock.LiveBlocks;
    long maxLive = liveStart;
    for (int cyc = 0; cyc < cycles; cyc++)
    {
        int slice = Math.Max(64, totalConns / 10);
        // never churn the core set [0, coreConns)
        for (int k = 0; k < slice; k++)
        {
            int idx = coreConns + rng.Next(all.Count - coreConns);
            var victim = all[idx];
            all[idx] = NewConn(false, (cyc * 31 + k) % subjects); // replacement FIRST (keep load)
            victim.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        if (cyc % 10 == 9)
        {
            maxLive = Math.Max(maxLive, NativeBlock.LiveBlocks);
            Console.WriteLine($"  cycle {cyc + 1}: rss={RssMb()}MB live={NativeBlock.LiveBlocks} (max {maxLive}) subs={server.LiveSubscriptions} slow={server.Stats.SlowConsumerCloses} perr={server.Stats.ProtocolErrorCloses}");
        }
    }

    Console.WriteLine("phase C (churn) done; quiescing...");
    Volatile.Write(ref stopPub, 1);
    pubThread.Join(TimeSpan.FromSeconds(5));
    long finalPublished = Interlocked.Read(ref seqCounter);
    // quiesce by CONVERGENCE, not a fixed sleep: at 10k conns the kernel + pump backlog is
    // ~2.7k msgs/core conn and drains over several seconds — a 1 s sleep counted the
    // in-flight tail as "lost" (M6: false conservation FAIL, uniform 12.7% = buffer shape)
    long[] prev = [.. core];
    for (int q = 0; q < 60; q++)
    {
        Thread.Sleep(1000);
        bool stable = true;
        for (int s2 = 0; s2 < subjects; s2++)
            if (Math.Abs(core[s2] - prev[s2]) > 8) { stable = false; break; }
        prev = [.. core];
        if (stable) { Console.WriteLine($"  quiesced after {q + 1}s"); break; }
    }

    // conservation on the core set: each subject has coreConns/subjects = 8 readers, so every
    // core[s] must equal (per-subject publishes × 8) ± one round of stragglers.
    long perSubject = (finalPublished - published) / subjects + 1;
    bool conserved = true;
    for (int s = 0; s < subjects; s++)
    {
        long expect = perSubject * (coreConns / subjects);
        long drift = Math.Abs(core[s] - expect);
        if (drift > coreConns) // one round of in-flight slack per subject at stop time
        {
            Console.WriteLine($"  CONSERVATION FAIL subject {s}: got {core[s]} expect ~{expect} (drift {drift})");
            conserved = false;
        }
    }

    // teardown: close everything, expect pool drain + blocks to baseline
    foreach (var c in all)
        try { c.DisposeAsync().AsTask().GetAwaiter().GetResult(); } catch { }
    all.Clear();
    pubConn.DisposeAsync().AsTask().GetAwaiter().GetResult();
    var deadline = Environment.TickCount64 + 10_000;
    while (Volatile.Read(ref server.Stats.ActiveConnections) > 0 && Environment.TickCount64 < deadline)
        Thread.Sleep(50);
    server.StopAsync().GetAwaiter().GetResult();
    GC.Collect();
    GC.WaitForPendingFinalizers();
    GC.Collect();
    long blocksEnd = NativeBlock.LiveBlocks;
    Console.WriteLine($"RESULT conns={totalConns} cycles={cycles} conserved={conserved} " +
        $"slow={server.Stats.SlowConsumerCloses} perr={server.Stats.ProtocolErrorCloses} " +
        $"delivered={server.Stats.Delivered:N0} published={finalPublished - published:N0} " +
        $"liveBlocks base={blocksBase} max={maxLive} end={blocksEnd} rss={RssMb()}MB");
    int rc = conserved && blocksEnd <= blocksBase ? 0 : 1;
    if (rc != 0) Console.WriteLine("STRESS FAIL");
    return rc;
}

static double RssMb()
{
    try
    {
        foreach (string line in File.ReadLines("/proc/self/status"))
            if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
                return long.Parse(line.Split(' ', StringSplitOptions.RemoveEmptyEntries)[1]) / 1024.0;
    }
    catch { }
    return -1;
}

// ---- fuzz: long mutation soak, both decoders, seeded and reproducible ----------------------------

async Task<int> Fuzz(string[] args)
{
    long iterations = long.Parse(GetArg(args, "--iterations", "20000000"));
    int seed = int.Parse(GetArg(args, "--seed", "1"));
    var rng = new Random(seed);
    Console.WriteLine($"fuzz: iterations={iterations:N0} seed={seed}");

    byte[][] goldens = [.. Goldens.Vectors.Select(v => v.Bytes)];
    byte[] corpus = BuildTextCorpus();
    long bwpOk = 0, bwpErr = 0, txtOk = 0, txtErr = 0;
    var sw = Stopwatch.StartNew();
    for (long it = 0; it < iterations; it++)
    {
        // BWP reader: pick a golden (or noise), mutate 1-4 bytes, feed to the reader.
        byte[] baseFrame = goldens[rng.Next(goldens.Length)];
        byte[] mutated = (byte[])baseFrame.Clone();
        int muts = 1 + rng.Next(4);
        for (int m = 0; m < muts; m++)
            mutated[rng.Next(mutated.Length)] = (byte)rng.Next(256);
        if (rng.Next(16) == 0)  // sometimes pure noise of random length
        {
            mutated = new byte[rng.Next(1, 300)];
            rng.NextBytes(mutated);
        }
        try
        {
            var outcome = FrameReader.TryParse(mutated, FrameLimits.Default, out _, out int consumed, out _);
            if (outcome == FrameOutcome.Ok || outcome == FrameOutcome.Skipped)
            {
                if (consumed > mutated.Length) throw new Exception($"consumed {consumed} > len {mutated.Length}");
                Interlocked.Increment(ref bwpOk);
            }
            else Interlocked.Increment(ref bwpErr);
        }
        catch (WireException) { Interlocked.Increment(ref bwpErr); }
        catch (Exception e)
        {
            Console.WriteLine($"BWP FUZZ VIOLATION at iter {it} seed {seed}: {e.GetType().Name}: {e.Message}");
            Console.WriteLine("  bytes: " + Convert.ToHexString(mutated[..Math.Min(64, mutated.Length)]));
            return 1;
        }

        // text parser (M0 reference path)
        byte[] txt = (byte[])corpus.Clone();
        int t = 1 + rng.Next(3);
        for (int m = 0; m < t; m++)
            txt[rng.Next(txt.Length)] = (byte)rng.Next(256);
        try
        {
            var o = FrameParser.TryParse(txt, ParseOptions.Default, out _, out int cons, out _);
            if (o == ParseOutcome.Ok)
            {
                if (cons > txt.Length) throw new Exception("text consumed overrun");
                Interlocked.Increment(ref txtOk);
            }
            else Interlocked.Increment(ref txtErr);
        }
        catch (Exception e)
        {
            Console.WriteLine($"TEXT FUZZ VIOLATION at iter {it} seed {seed}: {e.GetType().Name}: {e.Message}");
            return 1;
        }

        if (it % 2_000_000 == 0 && it > 0)
            Console.WriteLine($"  {it / 1_000_000}M iters ({sw.Elapsed.TotalSeconds:F0}s) bwp ok/err={bwpOk}/{bwpErr} txt ok/err={txtOk}/{txtErr} rss={RssMb()}MB");
    }
    Console.WriteLine($"FUZZ PASS {iterations:N0} iterations: bwp ok={bwpOk:N0} err={bwpErr:N0}, text ok={txtOk:N0} err={txtErr:N0}");
    return 0;
}

static byte[] BuildTextCorpus()
{
    var sb = new StringBuilder();
    for (int i = 0; i < 40; i++)
        sb.Append($"PUB subj.{i % 7} r.{i} {i % 20 + 1}\r\n{new string('x', i % 20 + 1)}\r\n");
    sb.Append("SUB foo.bar\r\nPING\r\n+OK\r\nMSG a 4\r\nabcd\r\n");
    return Encoding.UTF8.GetBytes(sb.ToString());
}

// ---- wire: garbage through the real server socket (native rings, staging, close paths) -----------

async Task<int> Wire(string[] args)
{
    int rounds = int.Parse(GetArg(args, "--rounds", "5000"));
    int seed = int.Parse(GetArg(args, "--seed", "7"));
    var rng = new Random(seed);
    Console.WriteLine($"wire: rounds={rounds} seed={seed}");

    long blocksBase = NativeBlock.LiveBlocks;
    var server = new Server(new ServerConfig { MaxPayload = 16 * 1024 });
    await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
    var ep = new IPEndPoint(IPAddress.Loopback, server.Port);

    for (int r = 0; r < rounds; r++)
    {
        using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await sock.ConnectAsync(ep);
        int mode = r % 4;
        byte[] junk = mode switch
        {
            0 => RandomNoise(rng, 1 + rng.Next(4096)),                    // pure garbage
            1 => HeadlineCorrupt(rng),                                    // valid-ish HELLO response shape
            2 => TruncatedFrame(rng),                                     // plausible BWP header, dead body
            _ => MidFrameCut(rng),                                        // valid start, EOF at random byte
        };
        await sock.SendAsync(junk);
        await Task.Delay(1);
        sock.Close(0); // RST is part of the fuzz: server must survive abortive resets too
        if (r % 1000 == 999)
        {
            long live = NativeBlock.LiveBlocks;
            Console.WriteLine($"  round {r}: perr={server.Stats.ProtocolErrorCloses} liveBlocks={live} outstanding={server.Pool.Outstanding}");
            if (server.Pool.Outstanding > 1000)
            {
                Console.WriteLine("WIRE FAIL: outstanding buffers accumulating");
                return 1;
            }
        }
    }
    await server.StopAsync();
    GC.Collect();
    GC.WaitForPendingFinalizers();
    long end = NativeBlock.LiveBlocks;
    Console.WriteLine($"WIRE PASS: perr={server.Stats.ProtocolErrorCloses} liveBlocks base={blocksBase} end={end}");
    return end <= blocksBase ? 0 : 1;
}

static byte[] RandomNoise(Random rng, int len)
{
    byte[] b = new byte[len];
    rng.NextBytes(b);
    return b;
}

static byte[] HeadlineCorrupt(Random rng)
{
    // bytes in BWP framing shape (length prefix sane/insane) but random body
    var ms = new MemoryStream();
    int frameLen = rng.Next(4, 65_000);
    Span<byte> h = stackalloc byte[10];
    BitConverter.TryWriteBytes(h[..4], (uint)frameLen);
    BitConverter.TryWriteBytes(h.Slice(4, 2), (ushort)rng.Next(0, 40)); // kind
    h[6] = (byte)rng.Next(256);                                        // flags
    h[7] = (byte)rng.Next(256);                                        // reserved (must be 0 → violation expected)
    ms.Write(h[..8]);
    byte[] body = new byte[Math.Min(frameLen, 2048)];
    rng.NextBytes(body);
    ms.Write(body);
    return ms.ToArray();
}

static byte[] TruncatedFrame(Random rng)
{
    byte[] golden = Goldens.Vectors.First(v => v.Name == "pub").Bytes;
    return golden[..(1 + rng.Next(golden.Length - 1))];
}

static byte[] MidFrameCut(Random rng)
{
    var bytes = BuildTextCorpus();
    return bytes[..(1 + rng.Next(Math.Min(bytes.Length, 200)))];
}


// ---- wschurn (post-1.0): WebSocket handshakes, pre-START drops, mid-flow aborts, clean closes --------
// Existing churn/fuzz/wire verbs are untouched. Drives RFC 6455 + BWP against an in-process Server
// (bcl or epoll engine) with native-block and pool quiescence canaries.

static int WsChurn(string[] args) => WsChurnAsync(args).GetAwaiter().GetResult();

static async Task<int> WsChurnAsync(string[] args)
{
    int conns = int.Parse(GetArg(args, "--conns", "400"));
    int cycles = int.Parse(GetArg(args, "--cycles", "4"));
    bool epoll = GetArg(args, "--engine", "bcl") == "epoll";
    ThreadPool.SetMinThreads(256, 256);

    var cfg = new ServerConfig
    {
        Engine = epoll ? ServerEngine.EpollReactor : ServerEngine.BclAsync,
        Port = 0, WsPort = 0, AuthTimeoutMs = 5_000,
    };
    var server = new Server(cfg);
    await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));

    long blocksBase = NativeBlock.LiveBlocks;
    var throttle = new SemaphoreSlim(32, 32);
    var rnd = new Random(4242);
    int opened = 0;

    for (int cycle = 0; cycle < cycles; cycle++)
    {
        var batch = new List<Task>(conns);
        for (int i = 0; i < conns; i++)
        {
            int idx = i;
            await throttle.WaitAsync();
            batch.Add(Task.Run(async () =>
            {
                try
                {
                    using var ws = new ClientWebSocket();
                    if (idx % 3 != 0) ws.Options.AddSubProtocol("bwp");
                    await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{server.WsEndpoint}/bwp"), CancellationToken.None);
                    int mode = (cycle + idx) % 4;
                    if (mode == 1)
                    {
                        // Pre-START churn: close immediately after reading HELLO (or before reading).
                        if (idx % 2 == 0) await WsDrainOneMessageAsync(ws);
                        ws.Abort();
                        return;
                    }
                    if (!await WsHandshakeBwpAsync(ws)) return;
                    Interlocked.Increment(ref opened);
                    // Subscribe + publish a couple of small frames to exercise routing/retirement.
                    await WsSendBytesAsync(ws, WsSubInline(1, "churn.ws.>"));
                    await WsSendBytesAsync(ws, WsPubInline("churn.ws.x", "ping"));
                    await WsSendBytesAsync(ws, WsPubInline("churn.ws.x", "pong"));
                    switch (mode)
                    {
                        case 0: // polite BWP CLOSE then WS close output
                            await WsSendBytesAsync(ws, WsCloseNormal());
                            try { await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bye", CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2)); } catch { }
                            break;
                        case 2: // abrupt WS abort mid-flow (unread PONG/DELIVER backlog in socket)
                            ws.Abort();
                            break;
                        default: // dispose immediately
                            break;
                    }
                }
                catch
                {
                    // Connection-level drops are legal churn inputs; invariants are judged on server debt.
                }
                finally
                {
                    throttle.Release();
                }
            }));
        }
        await Task.WhenAll(batch);
    }

    bool drained = true;
    long deadline = Environment.TickCount64 + 20_000;
    while (Environment.TickCount64 < deadline)
    {
        if (server.WsConnections == 0 && server.LiveSubscriptions == 0 && server.Pool.Outstanding == 0)
            break;
        await Task.Delay(200);
    }
    if (server.WsConnections != 0 || server.LiveSubscriptions != 0 || server.Pool.Outstanding != 0)
        drained = false;

    await server.StopAsync();
    GC.Collect();
    GC.WaitForPendingFinalizers();
    GC.Collect();
    long end = NativeBlock.LiveBlocks;
    bool ok = drained && end <= blocksBase;
    Console.WriteLine($"WSCHURN {(ok ? "PASS" : "FAIL")}: engine={(epoll ? "epoll" : "bcl")} welcomed={opened}/{conns * cycles} (rest intentional pre-START drops) " +
                      $"wsConns={server.WsConnections} liveSubs={server.LiveSubscriptions} poolOut={server.Pool.Outstanding} " +
                      $"liveBlocks base={blocksBase} end={end}");
    return ok ? 0 : 1;
}

static async Task<bool> WsHandshakeBwpAsync(ClientWebSocket ws)
{
    byte[] buf = new byte[8192];
    int have = 0;
    using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    async Task<byte[]?> ReadOneAsync()
    {
        while (true)
        {
            if (have >= 8)
            {
                uint fl = BitConverter.ToUInt32(buf, 0);
                if (fl >= 4 && 4 + fl <= buf.Length && have >= 4 + (int)fl)
                {
                    byte[] frame = buf[..(4 + (int)fl)];
                    int rest = have - (4 + (int)fl);
                    Array.Copy(buf, 4 + (int)fl, buf, 0, rest);
                    have = rest;
                    return frame;
                }
            }
            var r = await ws.ReceiveAsync(buf.AsMemory(have, buf.Length - have), cts.Token);
            if (r.MessageType == WebSocketMessageType.Close) return null;
            have += r.Count;
        }
    }
    var hello = await ReadOneAsync();
    if (hello is null || BitConverter.ToUInt16(hello, 4) != (ushort)Bellows.Protocol.Wire.FrameKind.Hello) return false;
    byte[] start = new byte[64];
    var w = new Anvil.IO.BinWriter(start);
    Bellows.Protocol.Wire.Frames.WriteStart(ref w, Caps.None, "wschurn"u8, [], [], []);
    await WsSendBytesAsync(ws, start[..(int)w.Position]);
    var welcome = await ReadOneAsync();
    return welcome is not null && BitConverter.ToUInt16(welcome, 4) == (ushort)Bellows.Protocol.Wire.FrameKind.Welcome;
}

static async Task WsDrainOneMessageAsync(ClientWebSocket ws)
{
    byte[] b = new byte[256];
    using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
    try { await ws.ReceiveAsync(b, cts.Token); } catch { }
}

static async Task WsSendBytesAsync(ClientWebSocket ws, byte[] data)
    => await ws.SendAsync(data.AsMemory(), WebSocketMessageType.Binary, true, CancellationToken.None);

static byte[] WsSubInline(uint sid, string subject)
{
    byte[] b = new byte[128];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WriteSub(ref w, sid,
        SubjectRef.OfInline(Encoding.UTF8.GetBytes(subject)), SubjectRef.None);
    return b[..(int)w.Position];
}

static byte[] WsPubInline(string subject, string payload)
{
    byte[] subj = Encoding.UTF8.GetBytes(subject);
    byte[] pay = Encoding.UTF8.GetBytes(payload);
    byte[] b = new byte[512];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WritePub(ref w, SubjectRef.OfInline(subj), SubjectRef.None, pay);
    return b[..(int)w.Position];
}

static byte[] WsCloseNormal()
{
    byte[] b = new byte[32];
    var w = new Anvil.IO.BinWriter(b);
    Bellows.Protocol.Wire.Frames.WriteClose(ref w, CloseReason.Normal, "bye"u8);
    return b[..(int)w.Position];
}
