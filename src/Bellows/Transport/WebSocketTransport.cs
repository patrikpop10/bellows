using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;

namespace Bellows.Transport;

/// <summary>
/// BWP byte-stream transport over an already-upgraded server-side RFC 6455 <see cref="WebSocket"/>
/// (post-1.0 native <c>--ws-port</c> lane). BWP frames are carried opaquely in WebSocket Binary
/// messages; this class adapts message-oriented <see cref="WebSocket.ReceiveAsync(Memory{byte}, CancellationToken)"/>
/// to the byte-stream contract of <see cref="IConnTransport"/> so the exact same <c>Conn</c> reader,
/// <c>ByteRing</c>, frame reassembly, auth, aliases, router interest and slow-consumer policy run
/// unchanged on WebSocket and on TCP.
///
/// Lifetime & concurrency contract (matches <c>SocketTransport</c> and <c>Conn</c>'s expectations):
/// <list type="bullet">
///   <item><c>Conn.ReadLoopAsync</c> treats <see cref="SocketException"/> as a clean peer disconnect and
///   counts any other exception as <c>protocol_error_closes</c>. Therefore peer WebSocket/network
///   failures are translated to <see cref="SocketException"/> (or <c>0</c> EOF on clean close), and
///   genuine <see cref="OperationCanceledException"/> for caller-cancelled tokens is rethrown so
///   <c>Conn</c>'s pre-WELCOME auth timeout still fires.</item>
///   <item><c>ManagedWebSocket</c> forbids overlapping sends (<c>Conn.SendCloseSync</c> bypasses
///   <c>Conn</c>'s own send lock), so every send goes through <c>_sendGate</c> and is bounded by
///   <see cref="ServerConfig.WsSendTimeoutMs"/> via <c>_sendTimeoutMs</c>. One <c>SendAsync</c> call
///   emits one Binary WS message — the server never splits a BWP frame across WS messages.</item>
///   <item><c>ShutdownSend</c> maps to a WS Close frame sent AFTER previously queued frames (mirroring
///   TCP half-close semantics), never closing the socket fd before the BWP CLOSE frame on the wire
///   has been written. Hard socket/page teardown belongs to <see cref="Abort"/> and
///   <see cref="DisposeAsync"/> (called by the server only after both <c>Conn</c> tasks join).</item>
/// </list>
/// </summary>
public sealed class WebSocketTransport : IConnTransport
{
    private readonly WebSocket _ws;
    private readonly Stream _stream;   // outermost stream (may be PushbackStream) -> NetworkStream -> Socket
    private readonly Socket _socket;
    private readonly EndPoint? _remote;
    private readonly int _sendTimeoutMs;
    private readonly SemaphoreSlim _sendGate = new(1, 1);

    private int _shutdownSent;
    private int _aborted;
    private int _disposed;
    private readonly byte[] _scratch = new byte[65_536]; // used only for cancellable pre-WELCOME reads

    public WebSocketTransport(WebSocket ws, Stream stream, Socket socket, int sendTimeoutMs = 5_000)
    {
        _ws = ws ?? throw new ArgumentNullException(nameof(ws));
        _stream = stream ?? throw new ArgumentNullException(nameof(stream));
        _socket = socket ?? throw new ArgumentNullException(nameof(socket));
        _sendTimeoutMs = Math.Max(250, sendTimeoutMs);
        try { _remote = socket.RemoteEndPoint; } catch (SocketException) { _remote = null; }
    }

    public EndPoint? RemoteEndPoint => _remote;

    public async ValueTask<int> ReceiveAsync(Memory<byte> destination, CancellationToken ct = default)
    {
        if (Volatile.Read(ref _aborted) != 0)
            return 0;

        try
        {
            if (!ct.CanBeCanceled)
            {
                // Steady-state hot path (post-WELCOME Conn passes CancellationToken.None): read straight
                // into Conn's buffer with zero extra copy or allocation.
                while (true)
                {
                    ValueWebSocketReceiveResult r = await _ws.ReceiveAsync(destination, CancellationToken.None)
                        .ConfigureAwait(false);
                    int n = await HandleResultAsync(r, destination.Length).ConfigureAwait(false);
                    if (n < 0) continue;
                    return n;
                }
            }

            // Cancellable pre-WELCOME path (Conn's authCts): NEVER pass the cancellation token into
            // ManagedWebSocket.ReceiveAsync — ManagedWebSocket treats a cancelled ReceiveAsync as a fatal
            // protocol state error and ABORTS the entire WebSocket, after which Conn's CLOSE(AuthTimeout)
            // could never be sent (and send failure would RST the socket before the peer reads CLOSE).
            // Instead race the WS read into transport-owned _scratch against cancellation and leave the
            // WS session open so Conn can still deliver CLOSE(AuthTimeout) + WS Close + FIN.
            int readLen = Math.Min(_scratch.Length, Math.Max(1, destination.Length));
            Task<ValueWebSocketReceiveResult> wsTask =
                _ws.ReceiveAsync(_scratch.AsMemory(0, readLen), CancellationToken.None).AsTask();
            Task cancelTask = Task.Delay(System.Threading.Timeout.Infinite, ct);
            Task winner = await Task.WhenAny(wsTask, cancelTask).ConfigureAwait(false);
            if (!ReferenceEquals(winner, wsTask))
            {
                // Observe eventual fault (stream/socket close in DisposeAsync unblocks it). It writes
                // only into transport-owned _scratch, never into Conn's memory after we return.
                _ = wsTask.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                throw new OperationCanceledException(ct);
            }

            while (true)
            {
                ValueWebSocketReceiveResult r = await wsTask.ConfigureAwait(false);
                int n = await HandleResultAsync(r, destination.Length).ConfigureAwait(false);
                if (n < 0)
                {
                    wsTask = _ws.ReceiveAsync(_scratch.AsMemory(0, readLen), CancellationToken.None).AsTask();
                    continue;
                }
                if (n > 0)
                    _scratch.AsMemory(0, n).CopyTo(destination);
                return n;
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw; // Conn's pre-WELCOME authCts relies on OperationCanceledException to emit CLOSE(AuthTimeout)
        }
        catch (Exception e) when (e is WebSocketException or IOException or ObjectDisposedException or InvalidOperationException)
        {
            if (Volatile.Read(ref _aborted) != 0 || Volatile.Read(ref _shutdownSent) != 0)
                return 0; // we already closed — clean local EOF, never a protocol-error close
            // Peer reset / abnormal WS drop / network fault -> clean SocketException path in Conn.
            throw new SocketException((int)SocketError.ConnectionReset);
        }
    }

    /// <summary>Applies non-byte message policy; returns -1 when caller should read again (empty
    /// binary frame), 0 on clean EOF, or the positive byte count carried by <paramref name="r"/>.</summary>
    private async Task<int> HandleResultAsync(ValueWebSocketReceiveResult r, int destinationCapacity)
    {
        if (r.MessageType == WebSocketMessageType.Close)
        {
            if (_ws.State == WebSocketState.CloseReceived)
            {
                try
                {
                    using var echoCts = new CancellationTokenSource(1_000);
                    await _ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, echoCts.Token)
                        .ConfigureAwait(false);
                }
                catch { /* best-effort close echo */ }
            }
            return 0;
        }

        if (r.MessageType != WebSocketMessageType.Binary)
        {
            try
            {
                using var closeCts = new CancellationTokenSource(1_000);
                await _ws.CloseOutputAsync(WebSocketCloseStatus.InvalidMessageType, "BWP requires binary frames", closeCts.Token)
                    .ConfigureAwait(false);
            }
            catch { }
            return 0;
        }

        return r.Count == 0 ? -1 : Math.Min(r.Count, destinationCapacity);
    }

    public async ValueTask SendAsync(Memory<byte> source, CancellationToken ct = default)
    {
        if (Volatile.Read(ref _aborted) != 0 || Volatile.Read(ref _shutdownSent) != 0)
            throw new SocketException((int)SocketError.ConnectionAborted);

        using var timeoutCts = new CancellationTokenSource(_sendTimeoutMs);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);
        bool entered = false;
        try
        {
            await _sendGate.WaitAsync(linked.Token).ConfigureAwait(false);
            entered = true;
            if (Volatile.Read(ref _aborted) != 0 || Volatile.Read(ref _shutdownSent) != 0)
                throw new SocketException((int)SocketError.ConnectionAborted);

            // source is consumed/copied into WebSocket's send operation before this await completes;
            // returning only then honours IConnTransport's buffer-lifetime contract for Conn's ring buffer.
            await _ws.SendAsync(source, WebSocketMessageType.Binary, endOfMessage: true, linked.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception e) when (e is OperationCanceledException or WebSocketException or IOException or ObjectDisposedException or InvalidOperationException)
        {
            // A stalled send that hits its budget (or a broken socket) must be forced down so every
            // parked receive/write on this connection unblocks promptly.
            Abort();
            throw new SocketException((int)SocketError.ConnectionAborted);
        }
        finally
        {
            if (entered)
                _sendGate.Release();
        }
    }

    public void ShutdownSend()
    {
        if (Interlocked.CompareExchange(ref _shutdownSent, 1, 0) != 0)
            return;

        // Synchronous half-close, mirroring Socket.Shutdown(Send): write the WS Close frame AFTER all
        // previously queued BWP frames, then TCP FIN (Shutdown(Send)), so FIN is ordered after both
        // BWP CLOSE and WS Close on the wire. Never Close(0) here — Close(0) is Linger=0 (RST), which
        // would discard unsent CLOSE bytes and make clients report an abnormal EOF before CLOSE.
        try
        {
            using var cts = new CancellationTokenSource(1_500);
            _sendGate.Wait(cts.Token);
            {
                try
                {
                    if (Volatile.Read(ref _aborted) == 0 &&
                        _ws.State is WebSocketState.Open or WebSocketState.CloseReceived)
                    {
                        _ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "bwp closed", cts.Token)
                            .ConfigureAwait(false).GetAwaiter().GetResult();
                    }
                }
                finally { _sendGate.Release(); }
            }
        }
        catch { /* peer already gone or send gate stalled — still send FIN below */ }

        try { _socket.Shutdown(SocketShutdown.Send); } catch { }
    }

    public void Abort()
    {
        if (Interlocked.Exchange(ref _aborted, 1) != 0)
            return;
        try { _ws.Abort(); } catch { }
        try { _socket.Close(0); } catch { } // hard teardown: RST, identical to SocketTransport.Abort
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return ValueTask.CompletedTask;

        // Called by Server only AFTER both Conn reader and writer tasks have joined — no thread is
        // inside _ws anymore. Complete a graceful half-close if one has not already happened, then
        // drain unread inbound bytes non-blockingly so closing the socket sends FIN, never RST.
        ShutdownSend();
        try
        {
            byte[] discard = new byte[4_096];
            while (_socket.Available > 0)
            {
                int n = _socket.Receive(discard.AsSpan(0, Math.Min(discard.Length, _socket.Available)));
                if (n <= 0) break;
            }
        }
        catch { }
        try { _ws.Dispose(); } catch { }
        try { _stream.Dispose(); } catch { }
        try { _socket.Dispose(); } catch { }
        // _sendGate is a pure managed SemaphoreSlim (AvailableWaitHandle never touched -> no OS handle);
        // leaving it undisposed avoids any ObjectDisposedException if a racing SendAsync finally releases.
        return ValueTask.CompletedTask;
    }
}
