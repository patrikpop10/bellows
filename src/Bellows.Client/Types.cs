namespace Bellows.Client;

/// <summary>A delivered message, copied out of the wire view (the handler may run after the
/// frame buffer is recycled — copies are the client-side boundary).</summary>
public sealed class BellowsMessage
{
    public required uint Sid { get; init; }
    public required string Subject { get; init; }
    /// <summary>Reply-to inbox if the publisher set one (request/reply); null otherwise.</summary>
    public string? ReplyTo { get; init; }
    public required byte[] Payload { get; init; }

    public ReadOnlySpan<byte> PayloadSpan => Payload;
}

/// <summary>Client connection options.</summary>
public sealed record ClientOptions
{
    public string ClientId { get; init; } = "bellows-client";
    public string? Token { get; init; }
    public string? User { get; init; }
    public string? Password { get; init; }
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(5);
    /// <summary>Per-receive grace on the pump (M6 arm64 CI: threadpool inject-rate can delay
    /// even the HELLO re-read by seconds on loaded machines; a handshake must not die there).</summary>
    public TimeSpan ReadTimeout { get; init; } = TimeSpan.FromSeconds(15);
    /// <summary>M5: after an unexpected transport loss, reconnect with exponential backoff and
    /// replay every live subscription (sid-stable). Publishes attempted while the link is down
    /// throw — at-most-once stays explicit, never silently dropped-then-queued.</summary>
    public bool AutoReconnect { get; init; }
    public TimeSpan ReconnectBackoff { get; init; } = TimeSpan.FromMilliseconds(50);
    public TimeSpan ReconnectMaxBackoff { get; init; } = TimeSpan.FromSeconds(2);
    /// <summary>0 = retry forever until disposed.</summary>
    public int ReconnectAttempts { get; init; }
    /// <summary>Invoked on the reconnect task after a successful re-handshake + replay.</summary>
    public Action? OnReconnected { get; init; }
}

/// <summary>Server handshake facts, learned from HELLO/WELCOME.</summary>
public sealed record ServerInfo(string ServerId, uint MaxPayload, uint PingIntervalMs, byte PingMax, uint AliasMax);
