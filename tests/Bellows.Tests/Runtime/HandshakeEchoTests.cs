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
/// M1 gates: a real TCP loopback handshake between BellowsClient and EchoNode, plus the
/// protocol-state error paths (auth, timeout, pre-WELCOME frames, negotiated limits).
/// </summary>
public class HandshakeEchoTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(5);

    private static async Task<(EchoNode Node, EchoNodeOptions Opts)> StartNodeAsync(EchoNodeOptions? opts = null)
    {
        var node = new EchoNode(opts);
        await node.StartAsync();
        return (node, opts ?? new EchoNodeOptions());
    }

    [Fact]
    public async Task Connect_Handshake_Completes_WithServerInfo()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            await using var client = await BellowsClient.ConnectAsync(
                new IPEndPoint(IPAddress.Loopback, node.Port),
                new ClientOptions { ConnectTimeout = Patience });

            Assert.NotNull(client.Server);
            Assert.Equal("bellows-echo-01", client.Server!.ServerId);
            Assert.Equal(1_048_576u, client.Server.MaxPayload);
            Assert.Equal(1u << 20, client.Server.AliasMax);
        }
    }

    [Fact]
    public async Task PubSub_RoundTrips_ThroughAliasPath()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            await using var client = await BellowsClient.ConnectAsync(
                new IPEndPoint(IPAddress.Loopback, node.Port), new ClientOptions { ConnectTimeout = Patience });

            var received = new TaskCompletionSource<BellowsMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.Subscribe("orders.created", m => received.TrySetResult(m));

            client.Publish("orders.created", "order-42"u8, replyTo: "_INBOX.test1");

            var msg = await received.Task.WaitAsync(Patience);
            Assert.Equal("orders.created", msg.Subject);
            Assert.Equal("order-42"u8, msg.Payload);
            // §5 echo: inline reply comes back inline
            Assert.Equal("_INBOX.test1", msg.ReplyTo);
        }
    }

    [Fact]
    public async Task Alias_Reuse_Emits_Reg_Once_And_Multiple_Pubs_Work()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            await using var client = await BellowsClient.ConnectAsync(
                new IPEndPoint(IPAddress.Loopback, node.Port), new ClientOptions { ConnectTimeout = Patience });

            var got = 0;
            var two = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            client.Subscribe("dup.subj", _ => { if (Interlocked.Increment(ref got) == 2) two.TrySetResult(true); });

            client.Publish("dup.subj", "one"u8);
            client.Publish("dup.subj", "two"u8);
            Assert.True(await two.Task.WaitAsync(Patience));
        }
    }

    [Fact]
    public async Task Unsub_Stops_Delivery()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            await using var client = await BellowsClient.ConnectAsync(
                new IPEndPoint(IPAddress.Loopback, node.Port), new ClientOptions { ConnectTimeout = Patience });

            int count = 0;
            uint sid = client.Subscribe("unsub.me", _ => Interlocked.Increment(ref count));
            client.Publish("unsub.me");
            await WaitUntil(() => Volatile.Read(ref count) == 1);
            client.Unsubscribe(sid);
            client.Publish("unsub.me");
            await Task.Delay(150); // give the server a chance to (wrongly) deliver
            Assert.Equal(1, Volatile.Read(ref count));
        }
    }

    [Fact]
    public async Task Ping_Pongs()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            await using var client = await BellowsClient.ConnectAsync(
                new IPEndPoint(IPAddress.Loopback, node.Port), new ClientOptions { ConnectTimeout = Patience });
            Assert.True(await client.PingAsync());
        }
    }

    [Fact]
    public async Task WrongToken_Closes_With_AuthFailed()
    {
        var (node, _) = await StartNodeAsync(new EchoNodeOptions { AuthToken = "hunter2" });
        await using (node)
        {
            var ex = await Assert.ThrowsAnyAsync<Exception>(() =>
                BellowsClient.ConnectAsync(new IPEndPoint(IPAddress.Loopback, node.Port),
                    new ClientOptions { Token = "nope", ConnectTimeout = Patience }).AsTask());
            Assert.Contains("AuthFailed", ex.ToString());
        }
    }

    [Fact]
    public async Task NoStart_AuthTimeout_Closes()
    {
        var (node, _) = await StartNodeAsync(new EchoNodeOptions { AuthTimeoutMs = 250 });
        await using (node)
        {
            using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, node.Port));
            byte[] hello = new byte[256];
            int n = await sock.ReceiveAsync(hello, SocketFlags.None, CancellationToken.None);
            Assert.True(n > 0); // got HELLO
            // stay silent: server must CLOSE with AUTH_TIMEOUT
            var deadline = DateTime.UtcNow + Patience;
            byte[] rx = new byte[256];
            var buffer = new WireBuffer();
            CloseReason? reason = null;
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
        }
    }

    [Fact]
    public async Task PubBeforeWelcome_ProtocolViolation()
    {
        var (node, _) = await StartNodeAsync();
        await using (node)
        {
            using var sock = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await sock.ConnectAsync(new IPEndPoint(IPAddress.Loopback, node.Port));
            byte[] tmp = new byte[256];
            await sock.ReceiveAsync(tmp, SocketFlags.None); // swallow HELLO (server replies after START only)

            // send a PUB without ever sending START — build it via the codec
            byte[] frame;
            {
                var w = new BinWriter(tmp);
                Frames.WritePub(ref w, SubjectRef.OfInline("sneaky"u8), SubjectRef.None, "x"u8);
                frame = tmp[..(int)w.Position].ToArray();
            }
            await sock.SendAsync(frame, SocketFlags.None);

            var buffer = new WireBuffer();
            CloseReason? reason = null;
            var deadline = DateTime.UtcNow + Patience;
            while (DateTime.UtcNow < deadline && reason is null)
            {
                int m = await sock.ReceiveAsync(tmp, SocketFlags.None);
                if (m == 0) break;
                tmp.AsSpan(0, m).CopyTo(buffer.Writable(m));
                buffer.CommitRead(m);
                while (buffer.TryNextFrame(FrameLimits.Default, out RawFrame f, out _, out _))
                    if (f.Kind == FrameKind.Close)
                        reason = Frames.ReadClose(f.Body).Reason;
            }
            Assert.NotNull(reason); // EchoNode closes on PUB before WELCOME (violation or bad-alias both legal stops)
        }
    }

    private static async Task WaitUntil(Func<bool> condition, int timeoutMs = 2000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition() && Environment.TickCount64 < deadline)
            await Task.Delay(20);
    }
}
