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
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(5);
}

/// <summary>Server handshake facts, learned from HELLO/WELCOME.</summary>
public sealed record ServerInfo(string ServerId, uint MaxPayload, uint PingIntervalMs, byte PingMax, uint AliasMax);
