using System.Net;
using System.Net.Sockets;

namespace Bellows.Transport;

/// <summary>
/// The per-connection I/O seam (DESIGN.md §6): the M2 server runs on <see cref="SocketTransport"/>
/// (BCL async); the M4 bake-off may add an epoll/eventfd reactor behind the same interface —
/// Conn/Server/rings/codec are identical in either world.
/// </summary>
public interface IConnTransport : IAsyncDisposable
{
    EndPoint? RemoteEndPoint { get; }

    /// <summary>Fill (part of) <paramref name="destination"/> from the peer; 0 = clean EOF.</summary>
    ValueTask<int> ReceiveAsync(Memory<byte> destination, CancellationToken ct = default);

    /// <summary>Write the whole buffer (partial sends are looped here, not by callers).</summary>
    ValueTask SendAsync(Memory<byte> source, CancellationToken ct = default);

    /// <summary>Half-close: signal EOF to the peer; pending inbound bytes are still drained.</summary>
    void ShutdownSend();

    /// <summary>Hard teardown.</summary>
    void Abort();
}

/// <summary>Phase-(a) transport: BCL Socket, NoDelay, async over the thread-pool poller (DESIGN.md B5).</summary>
public sealed class SocketTransport(Socket socket) : IConnTransport
{
    private readonly Socket _socket = socket ?? throw new ArgumentNullException(nameof(socket));

    public EndPoint? RemoteEndPoint => _socket.RemoteEndPoint;

    public ValueTask<int> ReceiveAsync(Memory<byte> destination, CancellationToken ct = default)
        => _socket.ReceiveAsync(destination, SocketFlags.None, ct);

    public async ValueTask SendAsync(Memory<byte> source, CancellationToken ct = default)
    {
        while (!source.IsEmpty)
        {
            int n = await _socket.SendAsync(source, SocketFlags.None, ct).ConfigureAwait(false);
            if (n == 0)
                throw new SocketException((int)SocketError.ConnectionAborted);
            source = source[n..];
        }
    }

    public void ShutdownSend()
    {
        try { _socket.Shutdown(SocketShutdown.Send); }
        catch (SocketException) { } // already gone — EOF path handles it
    }

    public void Abort()
    {
        try { _socket.Close(0); }
        catch (SocketException) { }
    }

    public ValueTask DisposeAsync()
    {
        _socket.Dispose();
        return ValueTask.CompletedTask;
    }
}
