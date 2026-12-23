using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;

namespace Bellows.Transport;

/// <summary>
/// Minimal RFC 6455 server-side HTTP/1.1 Upgrade handshake (post-1.0 <c>--ws-port</c> lane).
/// Hand-rolled in the same dependency-free style as <c>OpsServer</c>: no ASP.NET, no Kestrel, no
/// <c>System.IO.Pipelines</c> — keeps <c>bell</c>'s single-binary NativeAOT and <c>ldd</c> footprint.
/// Compression (<c>permessage-deflate</c>) is deliberately never negotiated; BWP is not text.
/// </summary>
internal static class WebSocketUpgrade
{
    private const string WsGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    public static async Task<WebSocketTransport?> TryUpgradeAsync(
        Socket socket, string wsPath, IReadOnlyList<string> allowedOrigins,
        int maxHeaderBytes, int timeoutMs, int sendTimeoutMs, CancellationToken serverCt)
    {
        // The stream owns the socket from here on: every failure/dispose path closes both.
        var stream = new NetworkStream(socket, ownsSocket: true);
        bool handedOff = false;
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(serverCt);
            cts.CancelAfter(TimeSpan.FromMilliseconds(Math.Max(500, timeoutMs)));

            byte[] buf = new byte[Math.Clamp(maxHeaderBytes, 1024, 65_536)];
            int read = 0;
            int headerEnd = -1;
            while (headerEnd < 0)
            {
                if (read == buf.Length)
                {
                    await TryWriteErrorAsync(stream, "431 Request Header Fields Too Large", null).ConfigureAwait(false);
                    // Drain already-arrived unread bytes so closing the socket sends FIN rather than RST
                    // (RST could prevent the peer from ever reading the 431 status we just wrote).
                    try
                    {
                        byte[] discard = new byte[4_096];
                        while (socket.Available > 0)
                        {
                            int d = await stream.ReadAsync(discard.AsMemory(0, Math.Min(discard.Length, socket.Available))).ConfigureAwait(false);
                            if (d <= 0) break;
                        }
                    }
                    catch { }
                    return null;
                }
                int n = await stream.ReadAsync(buf.AsMemory(read, buf.Length - read), cts.Token).ConfigureAwait(false);
                if (n == 0)
                    return null; // peer closed before completing headers
                read += n;
                headerEnd = IndexOfHeaderEnd(buf, read);
            }

            int leftoverCount = read - headerEnd;
            string headerText = Encoding.ASCII.GetString(buf, 0, headerEnd);
            string[] lines = headerText.Split("\r\n");

            // Request line: METHOD SP TARGET SP HTTP/1.1
            string[] reqParts = lines.Length > 0 ? lines[0].Split(' ') : [];
            if (reqParts.Length != 3 || !reqParts[0].Equals("GET", StringComparison.Ordinal) ||
                !reqParts[2].Equals("HTTP/1.1", StringComparison.Ordinal))
            {
                await TryWriteErrorAsync(stream, "400 Bad Request", null).ConfigureAwait(false);
                return null;
            }

            string target = reqParts[1];
            int q = target.IndexOfAny(['?', '#']);
            if (q >= 0) target = target[..q];
            if (!target.Equals(wsPath, StringComparison.Ordinal))
            {
                await TryWriteErrorAsync(stream, "404 Not Found", null).ConfigureAwait(false);
                return null;
            }

            string? upgrade = null, connection = null, version = null, key = null, origin = null, protocols = null;
            for (int i = 1; i < lines.Length; i++)
            {
                string line = lines[i];
                if (line.Length == 0) continue;
                int colon = line.IndexOf(':');
                if (colon <= 0) continue; // malformed header line — required-header checks below refuse it
                string name = line[..colon].Trim();
                string value = line[(colon + 1)..].Trim();
                if (name.Equals("Upgrade", StringComparison.OrdinalIgnoreCase))
                    upgrade = upgrade is null ? value : upgrade + "," + value;
                else if (name.Equals("Connection", StringComparison.OrdinalIgnoreCase))
                    connection = connection is null ? value : connection + "," + value;
                else if (name.Equals("Sec-WebSocket-Version", StringComparison.OrdinalIgnoreCase))
                    version = version is null ? value : version + "," + value;
                else if (name.Equals("Sec-WebSocket-Key", StringComparison.OrdinalIgnoreCase))
                    key = value;
                else if (name.Equals("Origin", StringComparison.OrdinalIgnoreCase))
                    origin = value;
                else if (name.Equals("Sec-WebSocket-Protocol", StringComparison.OrdinalIgnoreCase))
                    protocols = protocols is null ? value : protocols + "," + value;
            }

            if (!HasToken(upgrade, "websocket") || !HasToken(connection, "Upgrade") || key is null)
            {
                await TryWriteErrorAsync(stream, "400 Bad Request", null).ConfigureAwait(false);
                return null;
            }
            if (version != "13")
            {
                await TryWriteErrorAsync(stream, "426 Upgrade Required", ("Sec-WebSocket-Version", "13")).ConfigureAwait(false);
                return null;
            }

            byte[] decodedKey;
            try { decodedKey = Convert.FromBase64String(key); }
            catch (FormatException)
            {
                await TryWriteErrorAsync(stream, "400 Bad Request", null).ConfigureAwait(false);
                return null;
            }
            if (decodedKey.Length != 16)
            {
                await TryWriteErrorAsync(stream, "400 Bad Request", null).ConfigureAwait(false);
                return null;
            }

            if (allowedOrigins.Count > 0)
            {
                bool ok = false;
                if (origin is not null)
                {
                    foreach (string allowed in allowedOrigins)
                    {
                        if (string.IsNullOrEmpty(allowed)) continue;
                        if (origin.Equals(allowed.Trim(), StringComparison.OrdinalIgnoreCase))
                        {
                            ok = true;
                            break;
                        }
                    }
                }
                if (!ok)
                {
                    await TryWriteErrorAsync(stream, "403 Forbidden", null).ConfigureAwait(false);
                    return null;
                }
            }

            string? subProtocol = null;
            if (protocols is not null)
            {
                foreach (string token in protocols.Split(','))
                {
                    if (token.Trim().Equals("bwp", StringComparison.Ordinal))
                    {
                        subProtocol = "bwp";
                        break;
                    }
                }
            }

            string accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key + WsGuid)));

            string response = "HTTP/1.1 101 Switching Protocols\r\n" +
                              "Upgrade: websocket\r\n" +
                              "Connection: Upgrade\r\n" +
                              "Sec-WebSocket-Accept: " + accept + "\r\n" +
                              (subProtocol is not null ? "Sec-WebSocket-Protocol: bwp\r\n" : "") +
                              "\r\n";
            byte[] respBytes = Encoding.ASCII.GetBytes(response);
            await stream.WriteAsync(respBytes, cts.Token).ConfigureAwait(false);
            await stream.FlushAsync(cts.Token).ConfigureAwait(false);

            // Ensure server isn't draining/stopping before handing the socket to Conn.
            if (serverCt.IsCancellationRequested)
                return null;

            Stream wsStream = leftoverCount > 0
                ? new PushbackStream(buf, headerEnd, leftoverCount, stream)
                : stream;

            var options = new WebSocketCreationOptions
            {
                IsServer = true,
                SubProtocol = subProtocol,
                KeepAliveInterval = TimeSpan.Zero, // BWP PING/PONG is the single liveness mechanism
                KeepAliveTimeout = System.Threading.Timeout.InfiniteTimeSpan,
                DangerousDeflateOptions = null,
            };
            WebSocket ws = WebSocket.CreateFromStream(wsStream, options);
            handedOff = true;
            return new WebSocketTransport(ws, wsStream, socket, sendTimeoutMs);
        }
        catch (OperationCanceledException) when (serverCt.IsCancellationRequested)
        {
            return null; // server stopped while handshake was in flight
        }
        catch (OperationCanceledException)
        {
            try { await TryWriteErrorAsync(stream, "408 Request Timeout", null).ConfigureAwait(false); } catch { }
            return null;
        }
        catch (Exception)
        {
            // Malformed/hostile upgrade traffic or peer reset must never crash the accept lane.
            return null;
        }
        finally
        {
            if (!handedOff)
            {
                try { stream.Dispose(); } catch { }
            }
        }
    }

    private static bool HasToken(string? headerValue, string token)
    {
        if (headerValue is null) return false;
        foreach (string part in headerValue.Split(','))
        {
            if (part.Trim().Equals(token, StringComparison.OrdinalIgnoreCase))
                return true;
        }
        return false;
    }

    private static int IndexOfHeaderEnd(byte[] buf, int count)
    {
        for (int i = 0; i + 3 < count; i++)
        {
            if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n')
                return i + 4;
        }
        return -1;
    }

    private static async Task TryWriteErrorAsync(Stream stream, string status, (string Name, string Value)? extra)
    {
        try
        {
            string head = $"HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 0\r\n" +
                          (extra is { } e ? $"{e.Name}: {e.Value}\r\n" : "") + "\r\n";
            byte[] bytes = Encoding.ASCII.GetBytes(head);
            using var cts = new CancellationTokenSource(1_000);
            await stream.WriteAsync(bytes, cts.Token).ConfigureAwait(false);
            await stream.FlushAsync(cts.Token).ConfigureAwait(false);
        }
        catch { /* peer is already gone or refusing */ }
    }

    /// <summary>Replays bytes read past the HTTP header terminator back into the stream before the
    /// WebSocket layer sees them — ManagedWebSocket must see the exact WS frame boundary.</summary>
    private sealed class PushbackStream : Stream
    {
        private readonly byte[] _prefix;
        private readonly int _end;
        private int _pos;
        private readonly Stream _inner;

        public PushbackStream(byte[] prefix, int start, int count, Stream inner)
        {
            _prefix = prefix;
            _pos = start;
            _end = start + count;
            _inner = inner;
        }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => _inner.CanWrite;
        public override long Length => _inner.Length;
        public override long Position { get => _inner.Position; set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count)
        {
            int fromPrefix = DrainPrefix(buffer.AsSpan(offset, count));
            if (fromPrefix > 0) return fromPrefix;
            return _inner.Read(buffer, offset, count);
        }

        public override int Read(Span<byte> buffer)
        {
            int fromPrefix = DrainPrefix(buffer);
            if (fromPrefix > 0) return fromPrefix;
            return _inner.Read(buffer);
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int fromPrefix = DrainPrefix(buffer.Span);
            if (fromPrefix > 0) return fromPrefix;
            return await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        private int DrainPrefix(Span<byte> dest)
        {
            int n = Math.Min(_end - _pos, dest.Length);
            if (n <= 0) return 0;
            _prefix.AsSpan(_pos, n).CopyTo(dest);
            _pos += n;
            return n;
        }

        public override void Flush() => _inner.Flush();
        public override Task FlushAsync(CancellationToken cancellationToken) => _inner.FlushAsync(cancellationToken);
        public override void Write(byte[] buffer, int offset, int count) => _inner.Write(buffer, offset, count);
        public override void Write(ReadOnlySpan<byte> buffer) => _inner.Write(buffer);
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
            => _inner.WriteAsync(buffer, cancellationToken);
        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => _inner.WriteAsync(buffer, offset, count, cancellationToken);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) _inner.Dispose();
            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            await _inner.DisposeAsync().ConfigureAwait(false);
            await base.DisposeAsync().ConfigureAwait(false);
        }
    }
}
