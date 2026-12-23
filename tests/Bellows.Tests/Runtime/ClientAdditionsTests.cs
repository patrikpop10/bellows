using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Bellows.Client;
using Bellows.Runtime;
using Xunit;

namespace Bellows.Tests.Runtime;

/// <summary>
/// M2.0 additive Bellows.Client fixes dogfooded ahead of Bellows Streams:
/// 1. <see cref="BellowsClient.PublishInline"/> writes the subject inline (no REG alias burn) —
///    server replies to one-shot inboxes must not permanently spend AliasMax slots.
/// 2. The reconnect window between TCP connect and WELCOME + subscription replay stays non-open
///    to callers; publishing inside OnReconnected works because the state flips open first.
/// </summary>
public class ClientAdditionsTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(5);

    public static TheoryData<ServerEngine> Engines
    {
        get
        {
            var data = new TheoryData<ServerEngine> { ServerEngine.BclAsync };
            if (OperatingSystem.IsLinux())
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

    private static ValueTask<BellowsClient> ConnectAsync(Server server, ClientOptions? opts = null) =>
        BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.Port),
            opts ?? new ClientOptions { ConnectTimeout = Patience, RequestTimeout = Patience });

    private static async Task<bool> WaitUntil(Func<bool> condition, string what, int timeoutMs = 5000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(20);
        if (!condition())
            throw new TimeoutException($"condition not met in {timeoutMs} ms: {what}");
        return true;
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task PublishInline_DoesNotBurnAliases_AndPreservesSubjectAndReplyTo(ServerEngine engine)
    {
        // Tiny alias budget: aliasing the inline subjects would fail within the loop (client
        // WireException, or server MaxAliases close). One alias is spent by the subscriber's SUB.
        const int total = 20;
        await using var server = await StartServerAsync(engine, new ServerConfig { AliasMax = 4 });
        await using var sub = await ConnectAsync(server);
        await using var pub = await ConnectAsync(server);
        Assert.Equal(4u, pub.Server!.AliasMax);

        var seen = new ConcurrentQueue<BellowsMessage>();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int hits = 0;
        sub.Subscribe("inline.>", m =>
        {
            seen.Enqueue(m);
            if (Interlocked.Increment(ref hits) == total) done.TrySetResult();
        });
        await WaitUntil(() => server.HasMatchingSubscriptions("inline.x0"), "inline.> sub never registered");

        for (int i = 0; i < total; i++)
            pub.PublishInline($"inline.x{i}", Encoding.UTF8.GetBytes($"payload-{i}"),
                replyTo: i == 0 ? "_INBOX.one-shot" : null);
        await done.Task.WaitAsync(Patience);

        var bySubject = seen.ToDictionary(m => m.Subject);
        Assert.Equal(total, bySubject.Count);
        for (int i = 0; i < total; i++)
        {
            BellowsMessage m = bySubject[$"inline.x{i}"];
            Assert.Equal($"payload-{i}", Encoding.UTF8.GetString(m.Payload));
            Assert.Equal(i == 0 ? "_INBOX.one-shot" : null, m.ReplyTo);
        }

        // Regular Publish still uses the alias lane (and still fits in the budget): proves the
        // inline publishes consumed zero REG slots and the existing path is intact.
        var normal = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        sub.Subscribe("inline.normal", m => normal.TrySetResult(m));
        // Count gate: HasMatchingSubscriptions would already be true via the `inline.>` wildcard.
        await WaitUntil(() => server.LiveSubscriptions >= 2, "normal sub never registered");
        pub.Publish("inline.normal", "aliased"u8, replyTo: "_INBOX.aliased");
        BellowsMessage got = await normal.Task.WaitAsync(Patience);
        Assert.Equal("inline.normal", got.Subject);
        Assert.Equal("aliased"u8.ToArray(), got.Payload);
        Assert.Equal("_INBOX.aliased", got.ReplyTo);
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task PublishInline_RepliesToMuxedInbox_WithoutAliasBurn(ServerEngine engine)
    {
        // A muxed requester inbox (subscribed once) receives 20 replies; the responder answers
        // every request with PublishInline(replyTo). With regular Publish the responder would burn
        // 20 aliases and blow the budget of 6.
        const int total = 20;
        await using var server = await StartServerAsync(engine, new ServerConfig { AliasMax = 6 });
        await using var caller = await ConnectAsync(server);
        await using var responder = await ConnectAsync(server);

        var replies = new ConcurrentDictionary<int, TaskCompletionSource<BellowsMessage>>();
        for (int i = 0; i < total; i++)
            replies[i] = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);

        caller.Subscribe("_INBOX.muxed", m =>
        {
            int id = int.Parse(Encoding.UTF8.GetString(m.Payload));
            replies[id].TrySetResult(m);
        });
        responder.Subscribe("req.inline", m => responder.PublishInline(m.ReplyTo!, m.Payload));
        await WaitUntil(() => server.HasMatchingSubscriptions("_INBOX.muxed"), "muxed inbox never registered");
        await WaitUntil(() => server.HasMatchingSubscriptions("req.inline"), "req.inline never registered");

        for (int i = 0; i < total; i++)
        {
            caller.Publish("req.inline", Encoding.UTF8.GetBytes(i.ToString()), replyTo: "_INBOX.muxed");
            BellowsMessage reply = await replies[i].Task.WaitAsync(Patience);
            Assert.Equal(i, int.Parse(Encoding.UTF8.GetString(reply.Payload)));
        }
    }

    [Fact]
    public async Task Reconnect_StaysNonOpenUntilWelcome_AndOnReconnectedCanPublish()
    {
        var ep = new IPEndPoint(IPAddress.Loopback, 0);
        var cfg = new ServerConfig { ServerId = "recon-gate-1" };
        var serverA = new Server(cfg);
        await serverA.StartAsync(ep);
        int port = serverA.Port;

        int reconnected = 0;
        int delivered = 0;
        var callbackDone = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var deliveredTcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        BellowsClient? client = null;
        Socket? listener = null;
        Socket? accepted = null;
        Server? serverB = null;
        try
        {
            client = await BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port),
                new ClientOptions
                {
                    AutoReconnect = true,
                    ReconnectBackoff = TimeSpan.FromMilliseconds(30),
                    ReconnectMaxBackoff = TimeSpan.FromMilliseconds(100),
                    ConnectTimeout = Patience,
                    RequestTimeout = Patience,
                    OnReconnected = () =>
                    {
                        Interlocked.Increment(ref reconnected);
                        try
                        {
                            // State must already be open here: publishing inside the callback works.
                            client!.Publish("gate.flow", "from-onreconnected"u8);
                            callbackDone.TrySetResult(null);
                        }
                        catch (Exception ex)
                        {
                            callbackDone.TrySetResult(ex);
                        }
                    },
                });
            client.Subscribe("gate.flow", m =>
            {
                Interlocked.Increment(ref delivered);
                deliveredTcs.TrySetResult(Encoding.UTF8.GetString(m.Payload));
            });
            Assert.True(await WaitUntil(() => serverA.HasMatchingSubscriptions("gate.flow"),
                "gate.flow sub never registered on server A"));

            await serverA.StopAsync();
            await serverA.DisposeAsync();

            // A stalling listener on the same port: accepts the reconnect TCP connect, sends no
            // HELLO/WELCOME, so the client parks in its pre-WELCOME handshake window.
            Socket bind = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    bind.Bind(new IPEndPoint(IPAddress.Loopback, port));
                    bind.Listen(16);
                    break;
                }
                catch (SocketException) when (attempt < 40)
                {
                    await Task.Delay(50);
                }
            }
            listener = bind;
            accepted = await listener.AcceptAsync().WaitAsync(Patience);

            // Let the client finish its post-connect bookkeeping (old code flipped _state = 0 here,
            // before WELCOME!). The public surface must still be non-open.
            await Task.Delay(150);
            Assert.Throws<ConnectionClosedException>(() => client.Publish("gate.flow", "during-handshake"u8));
            Assert.Throws<ConnectionClosedException>(() => client.PublishInline("gate.flow", "inline-during-handshake"u8));
            Assert.Equal(0, accepted.Available); // nothing leaked onto the socket pre-WELCOME

            // Let the real broker return on the same port; reconnect must finish and OnReconnected
            // must be able to publish (state flips open BEFORE the callback fires).
            accepted.Dispose();
            accepted = null;
            listener.Dispose();
            listener = null;

            serverB = new Server(cfg with { ServerId = "recon-gate-2" });
            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    await serverB.StartAsync(new IPEndPoint(IPAddress.Loopback, port));
                    break;
                }
                catch (SocketException) when (attempt < 40)
                {
                    await Task.Delay(50);
                }
            }

            Exception? callbackError = await callbackDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(Volatile.Read(ref reconnected) >= 1, "OnReconnected never fired");
            Assert.Null(callbackError); // publishing inside OnReconnected must succeed
            string payload = await deliveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(Volatile.Read(ref delivered) >= 1, "post-reconnect delivery never arrived");
            Assert.Equal("from-onreconnected", payload);
            Assert.True(serverB.HasMatchingSubscriptions("gate.flow"));
        }
        finally
        {
            if (client is not null) await client.DisposeAsync();
            accepted?.Dispose();
            listener?.Dispose();
            if (serverB is not null) await serverB.DisposeAsync();
        }
    }
}
