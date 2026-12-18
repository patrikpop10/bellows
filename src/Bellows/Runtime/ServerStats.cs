namespace Bellows.Runtime;

/// <summary>
/// Interlocked counters (DESIGN.md B15/§5): one padded cache line per counter so 30+ publisher
/// threads doing Add on adjacent longs never false-share a line (the M4 bake-off found exactly
/// this contention when many writers hammered one shared struct).
/// </summary>
public sealed class ServerStats
{
#pragma warning disable CS0169 // explicit cache-line padding fields
    public long ConnectionsAccepted;
    private long _pad0a, _pad0b, _pad0c, _pad0d, _pad0e, _pad0f, _pad0g;

    public long ActiveConnections;
    private long _pad1a, _pad1b, _pad1c, _pad1d, _pad1e, _pad1f, _pad1g;

    public long Publishes;
    private long _pad2a, _pad2b, _pad2c, _pad2d, _pad2e, _pad2f, _pad2g;

    public long Delivered;
    private long _pad3a, _pad3b, _pad3c, _pad3d, _pad3e, _pad3f, _pad3g;

    public long Subscriptions;
    private long _pad4a, _pad4b, _pad4c, _pad4d, _pad4e, _pad4f, _pad4g;

    public long BytesIn;
    private long _pad5a, _pad5b, _pad5c, _pad5d, _pad5e, _pad5f, _pad5g;

    public long BytesOut;
    private long _pad6a, _pad6b, _pad6c, _pad6d, _pad6e, _pad6f, _pad6g;

    public long SlowConsumerCloses;
    private long _pad7a, _pad7b, _pad7c, _pad7d, _pad7e, _pad7f, _pad7g;

    public long ProtocolErrorCloses;
    private long _pad8a, _pad8b, _pad8c, _pad8d, _pad8e, _pad8f, _pad8g;

    public long AuthTimeouts;
    private long _pad9a, _pad9b, _pad9c, _pad9d, _pad9e, _pad9f, _pad9g;

    public long ControlFrameDrops; // reactor: control frames dropped on saturated rings (bounded retry)
    private long _pad10a, _pad10b, _pad10c, _pad10d, _pad10e, _pad10f, _pad10g;
#pragma warning restore CS0169
}
