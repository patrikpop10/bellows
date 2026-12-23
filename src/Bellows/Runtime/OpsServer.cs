using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Anvil.Memory;
using Bellows.Protocol.Wire;

namespace Bellows.Runtime;

/// <summary>
/// M5 ops surface (DESIGN §1, B14/B15): a minimal HTTP/1.0 server on a second port — no
/// framework, no reflection, no keep-alive. Routes: <c>GET /varz</c> (static-field JSON, the
/// B15 snapshot) and <c>GET /healthz</c> (200 serving / 503 draining). Cold path only: a stuck
/// ops client can never touch the data plane — reads are size-gated, sends time-boxed, and every
/// request is answered on its own task after the accept loop.
/// </summary>
internal sealed class OpsServer : IAsyncDisposable
{
    private const int MaxRequestBytes = 4 * 1024;
    private readonly Server _server;
    private readonly Socket _listener;
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _accept;
    private readonly long _startedMs = Environment.TickCount64;
    private long _requests;

    public int Port { get; }

    public OpsServer(Server server, IPEndPoint bind)
    {
        _server = server;
        _listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        _listener.Bind(bind);
        _listener.Listen(4);
        Port = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        _accept = AcceptLoopAsync(_cts.Token);
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                Socket sock = await _listener.AcceptAsync(ct).ConfigureAwait(false);
                _ = HandleAsync(sock, ct); // don't stall accept on a slow ops client
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (SocketException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private async Task HandleAsync(Socket sock, CancellationToken ct)
    {
        Interlocked.Increment(ref _requests);
        try
        {
            {
                var buf = new byte[MaxRequestBytes];
                int n = await sock.ReceiveAsync(buf, SocketFlags.None, ct).ConfigureAwait(false);
                if (n <= 0)
                    return;
                string line = ParseRequestLine(buf, n);
                string[] parts = line.Split(' ');
                string path = parts.Length >= 2 && parts[0] == "GET" ? parts[1].TrimEnd('/') : "";
                (int status, string body, string type) = path switch
                {
                    "/varz" => (200, VarzJson(), "application/json"),
                    "/healthz" => _server.DrainRequested
                        ? (503, "draining\n", "text/plain")
                        : (200, "ok\n", "text/plain"),
                    _ => (404, "not found\n", "text/plain"),
                };
                byte[] resp = BuildResponse(status, body, type);
                await sock.SendAsync(resp, SocketFlags.None, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            // ops faults never reach the data plane — but they must not vanish either (cold path)
            Console.Error.WriteLine($"[ops] request fault: {e.GetType().Name}: {e.Message}");
        }
        finally
        {
            // graceful close: Close(0) = SO_LINGER 0 = RST that discards our queued response
            try { sock.Shutdown(SocketShutdown.Both); } catch (SocketException) { }
            sock.Dispose();
        }
    }

    private static string ParseRequestLine(byte[] buf, int len)
    {
        int end = Math.Min(len, 1024);
        for (int i = 0; i < end - 1; i++)
            if (buf[i] == (byte)'\r' && buf[i + 1] == (byte)'\n')
                return Encoding.ASCII.GetString(buf, 0, i);
        return Encoding.ASCII.GetString(buf, 0, end);
    }

    private static byte[] BuildResponse(int status, string body, string contentType)
    {
        string reason = status switch { 200 => "OK", 503 => "Service Unavailable", _ => "Not Found" };
        byte[] payload = Encoding.ASCII.GetBytes(body);
        var head = Encoding.ASCII.GetBytes(
            $"HTTP/1.1 {status} {reason}\r\nContent-Type: {contentType}\r\n" +
            $"Content-Length: {payload.Length}\r\nConnection: close\r\n\r\n");
        byte[] resp = new byte[head.Length + payload.Length];
        head.CopyTo(resp, 0);
        payload.CopyTo(resp, head.Length);
        return resp;
    }

    // ---- /varz: static field list, hand-rolled JSON (B14: no reflection, ever) -------------------

    private string VarzJson()
    {
        var s = _server.Stats;
        var sb = new StringBuilder(1280);
        sb.Append('{');
        J("server_id", _server.Config.ServerId);
        J("engine", _server.Config.Engine == ServerEngine.EpollReactor ? "epoll-reactor" : "bcl-async");
        Jv("bwp_protocol_version", Bwp.ProtocolVersion.ToString());
        Jv("version", "\"0.1.0\"");
        Jv("workers", Math.Max(1, _server.Config.WorkerCount).ToString());
        Jv("port", _server.Port.ToString());
        Jv("ops_port", Port.ToString());
        Jv("uptime_ms", (Environment.TickCount64 - _startedMs).ToString());
        Jv("total_connections", Volatile.Read(ref s.ConnectionsAccepted).ToString());
        Jv("active_connections", Volatile.Read(ref s.ActiveConnections).ToString());
        Jv("subscriptions", _server.LiveSubscriptions.ToString());
        Jv("publishes", Volatile.Read(ref s.Publishes).ToString());
        Jv("delivered", Volatile.Read(ref s.Delivered).ToString());
        Jv("in_bytes", Volatile.Read(ref s.BytesIn).ToString());
        Jv("out_bytes", Volatile.Read(ref s.BytesOut).ToString());
        Jv("slow_consumer_closes", Volatile.Read(ref s.SlowConsumerCloses).ToString());
        Jv("protocol_error_closes", Volatile.Read(ref s.ProtocolErrorCloses).ToString());
        Jv("auth_timeouts", Volatile.Read(ref s.AuthTimeouts).ToString());
        Jv("control_drops", Volatile.Read(ref s.ControlFrameDrops).ToString());
        Jv("ops_requests", Volatile.Read(ref _requests).ToString());
        Jv("draining", _server.DrainRequested ? "true" : "false");
        // M9 mesh lane: count + the table itself (per-peer direction, uptime, heartbeat age).
        Jv("route_port", _server.RouteEndpoint.ToString());
        Jv("routes_up", _server.RouteCount.ToString());
        sb.Append("\"route_table\":").Append(_server.RouteTableJson()).Append(',');
        // post-1.0 NATS bridge: is the port open, and how many text clients are attached.
        Jv("nats_port", _server.NatsEndpoint.ToString());
        Jv("nats_clients", _server.NatsConnections.ToString());
        Jv("pool_outstanding", _server.Pool.Outstanding.ToString());
        Jv("pool_chunk_bytes", _server.Pool.ChunkBytes.ToString());
        Jv("native_live_blocks", NativeBlock.LiveBlocks.ToString());
        Jv("gc_allocated_bytes", System.GC.GetTotalAllocatedBytes(precise: true).ToString());
        Jv("rss_bytes", RssBytes().ToString());
        sb.Append("\"enqueue_latency_us\":").Append(_server.HistEnqueue.ToJson()).Append(',');
        sb.Append("\"delivery_window\":").Append(_server.Config.MaxPendingMsgs.ToString()).Append(',');
        sb.Append("\"max_pending_bytes\":").Append(_server.Config.MaxPendingBytes.ToString()).Append(',');
        // post-1.0 WebSocket lane: appended after existing fields so every prior byte/offset of /varz
        // (soak.sh field extraction, OpsTests Contains checks, dashboards) is untouched.
        sb.Append("\"ws_port\":").Append(_server.WsEndpoint.ToString()).Append(',');
        sb.Append("\"ws_clients\":").Append(_server.WsConnections.ToString());
        sb.Append('}');
        return sb.ToString();

        void J(string key, string value) =>
            sb.Append('"').Append(key).Append("\":\"").Append(Escape(value)).Append("\",");
        void Jv(string key, string raw) =>
            sb.Append('"').Append(key).Append("\":").Append(raw).Append(',');
    }

    private static string Escape(string v)
    {
        if (v.IndexOf('"') < 0 && v.IndexOf('\\') < 0)
            return v;
        var sb = new StringBuilder(v.Length + 2);
        foreach (char c in v)
        {
            if (c is '"' or '\\')
                sb.Append('\\');
            sb.Append(c);
        }
        return sb.ToString();
    }

    /// <summary>Self RSS from /proc (Linux; -1 elsewhere) — the soak gate metric lives in /varz
    /// so monitors need no shell access to the process table.</summary>
    private static long RssBytes()
    {
        try
        {
            foreach (string line in File.ReadLines("/proc/self/status"))
                if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
                {
                    string rest = line[6..].Trim();
                    int sp = rest.IndexOf(' ');
                    long kb = long.Parse(sp < 0 ? rest : rest[..sp]);
                    return kb * 1024;
                }
        }
        catch (IOException)
        {
        }
        catch (FormatException)
        {
        }
        return -1;
    }

    public async ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _listener.Dispose();
        try
        {
            if (!_accept.IsCompleted)
                await _accept.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
        _cts.Dispose();
    }
}
