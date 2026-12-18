using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using Anvil.IO;
using Bellows.Client;

namespace Bellows.Messaging;

/// <summary>
/// The typed bus over <c>Bellows.Client</c> (docs/MESSAGING.md). P2: live wiring — one client
/// session, subscriptions issued for every endpoint plan, dispatch composed per (endpoint,
/// message type). Concurrency(1) runs on the pump thread (zero hops, §5); Concurrency(N) hands
/// the already-copied <c>BellowsMessage</c> to a bounded channel with N worker lanes (ring
/// handoff revisited at P3 against the allocation data).
/// </summary>
public sealed class BellowsBus : IAsyncDisposable
{
    private readonly MessagingConfig _config;
    private readonly IFilter[] _filters;
    private readonly CancellationTokenSource _lifetime = new();
    private readonly List<Task> _lanes = [];
    private BellowsClient? _client; // null before connect / after dispose-complete
    private int _disposed;

    // Observation counters (§3 ops story; /varz of the bus).
    private long _published, _delivered, _handlerFailures, _decodeFailures, _droppedWhenFull;

    internal BellowsBus(MessagingConfig config, IFilter[] filters)
    {
        _config = config;
        _filters = filters;
    }

    /// <summary>Validated, frozen registration.</summary>
    public MessagingConfig Configuration => _config;

    public long PublishedCount => Interlocked.Read(ref _published);
    public long DeliveredCount => Interlocked.Read(ref _delivered);
    public long HandlerFailures => Interlocked.Read(ref _handlerFailures);
    public long DecodeFailures => Interlocked.Read(ref _decodeFailures);
    /// <summary>Concurrency(N) lane overflows — slow consumers on the client side. Must stay 0
    /// under the bench contract (§5 window rules); nonzero is a report, like slow_consumer_closes.</summary>
    public long DroppedWhenFull => Interlocked.Read(ref _droppedWhenFull);

    /// <summary>Validate a registration without connecting (tooling/tests).</summary>
    public static MessagingConfig Preview(Action<BusBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var builder = new BusBuilder();
        configure(builder);
        return builder.Build();
    }

    /// <summary>Connect, wire every endpoint's subscriptions, start worker lanes. Failure closes
    /// the half-built bus (no leaked pump/socket).</summary>
    public static async ValueTask<BellowsBus> CreateAsync(Action<BusBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var builder = new BusBuilder();
        configure(builder);
        var config = builder.Build();
        var bus = new BellowsBus(config, builder.InstantiateFilters());
        try
        {
            bus._client = await BellowsClient.ConnectAsync(ResolveEndpoint(config.Connection),
                MapOptions(config.Connection)).ConfigureAwait(false);
            bus.WireSubscriptions();
            return bus;
        }
        catch
        {
            await bus.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static IPEndPoint ResolveEndpoint(ConnectionConfig c)
    {
        IPAddress? ip;
        if (c.Host is "" or "localhost")
            ip = IPAddress.Loopback;
        else if (!IPAddress.TryParse(c.Host, out ip))
        {
            ip = Dns.GetHostAddresses(c.Host)
                .FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork);
            if (ip is null)
                throw new ArgumentException($"cannot resolve '{c.Host}' to IPv4 (v1: the client is IPv4-only)");
        }
        return new IPEndPoint(ip, c.Port);
    }

    private static ClientOptions MapOptions(ConnectionConfig c) => new()
    {
        Token = c.Token,
        AutoReconnect = c.AutoReconnect,
        ReconnectAttempts = c.ReconnectMaxAttempts,
        ReconnectBackoff = c.ReconnectBackoff,
        ReconnectMaxBackoff = TimeSpan.FromTicks(c.ReconnectBackoff.Ticks * 8),
        RequestTimeout = c.RequestTimeout,
    };

    private void WireSubscriptions()
    {
        BellowsClient client = RequireClient();
        foreach (EndpointConfig ep in _config.Endpoints)
            foreach (SubscriptionPlan plan in ep.Plans)
            {
                if (plan.Compose is null)
                    throw new InvalidOperationException(
                        $"plan for {plan.MessageType.Name} carries no binding — hand-rolled SubscriptionPlans are not wireable");
                DeliveryBinding binding = plan.Compose(_filters, this, ep.OnErrorHook);
                if (ep.Concurrency == 1)
                {
                    // P3 span lane: pump-thread, live wire view, zero payload copy (§5).
                    // DeliverSpan never throws (failure-classified inside) — the pump stays safe.
                    client.SubscribeSpan(plan.TopicPattern, binding.Span, ep.QueueGroup);
                }
                else
                {
                    var lane = Channel.CreateBounded<BellowsMessage>(new BoundedChannelOptions(ep.Concurrency * 4096)
                    {
                        FullMode = BoundedChannelFullMode.Wait, // writer never blocks: TryWrite below
                        SingleReader = false,
                        // No sync continuations: with them a TryWrite could run the handler on the
                        // PUMP thread while a reader is parked — that defeats the lane isolation
                        // Concurrency(N) promises to the bench. P3 may revisit with ring handoff.
                        AllowSynchronousContinuations = false,
                    });
                    Action<BellowsMessage> enqueue = raw =>
                    {
                        if (!lane.Writer.TryWrite(raw))
                            Interlocked.Increment(ref _droppedWhenFull);
                    };
                    client.Subscribe(plan.TopicPattern, enqueue, ep.QueueGroup);
                    for (int w = 0; w < ep.Concurrency; w++)
                        _lanes.Add(Task.Run(() => DrainLaneAsync(lane.Reader, binding.Queued)));
                }
            }
    }

    private async Task DrainLaneAsync(ChannelReader<BellowsMessage> reader, Func<BellowsMessage, ValueTask> deliver)
    {
        CancellationToken ct = _lifetime.Token;
        try
        {
            while (await reader.WaitToReadAsync(ct).ConfigureAwait(false))
                while (reader.TryRead(out BellowsMessage? raw))
                    await deliver(raw).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
    }

    // ---- publish lane ---------------------------------------------------------------------------

    /// <summary>Fire-and-forget typed publish; reaches the socket before return (client contract
    /// preserved). Subject must be concrete — patterns are subscribe-side only (D-2).</summary>
    public void Publish<T>(string subject, in T message) where T : IMessageCodec<T>
    {
        BellowsClient client = RequireClient();
        RequireConcrete(subject);
        (byte[] rent, int len) = EncodeRented(in message);
        try
        {
            client.Publish(subject, rent.AsSpan(0, len));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rent, clearArray: false);
        }
        Interlocked.Increment(ref _published);
    }

    /// <summary>Staged publish into the client's pending buffer; <see cref="Flush"/> ships.
    /// Throughput loops amortize one syscall per batch (§5).</summary>
    public void PublishBatched<T>(string subject, in T message) where T : IMessageCodec<T>
    {
        BellowsClient client = RequireClient();
        RequireConcrete(subject);
        (byte[] rent, int len) = EncodeRented(in message);
        try
        {
            client.PublishBatched(subject, rent.AsSpan(0, len));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rent, clearArray: false);
        }
        Interlocked.Increment(ref _published);
    }

    public void Flush() => RequireClient().Flush();

    /// <summary>Encode framed bytes into an ArrayPool rent, doubling on capacity misses
    /// (SizeHint is a start, not a bound — IMessageCodec contract).</summary>
    private static (byte[] Buffer, int Length) EncodeRented<T>(in T message) where T : IMessageCodec<T>
    {
        int cap = Math.Max(128, T.SizeHint(in message));
        while (true)
        {
            byte[] rent = ArrayPool<byte>.Shared.Rent(cap);
            try
            {
                var w = new BinWriter(rent);
                T.Write(in message, ref w);
                return (rent, (int)w.Position);
            }
            catch (InsufficientCapacityException)
            {
                ArrayPool<byte>.Shared.Return(rent, clearArray: false);
                cap = checked(cap * 2);
            }
        }
    }

    /// <summary>Typed request/reply over the client's inbox mechanism (§4). Reply timeout is the
    /// connection's RequestTimeout; the caller's CancellationToken layers on top. Value parameter:
    /// async methods cannot take <c>in</c> (same rule as the raw client) — structs copy once.</summary>
    public async ValueTask<TReply> RequestAsync<TRequest, TReply>(string subject, TRequest request,
        CancellationToken ct = default)
        where TRequest : IMessageCodec<TRequest>
        where TReply : IMessageCodec<TReply>
    {
        BellowsClient client = RequireClient();
        RequireConcrete(subject);
        (byte[] rent, int len) = EncodeRented(in request);
        BellowsMessage raw;
        try
        {
            raw = await client.RequestAsync(subject, rent.AsSpan(0, len), ct).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rent, clearArray: false);
        }
        var reader = new BinReader(raw.PayloadSpan); // after the last await — ref-struct clean
        return TReply.Read(ref reader);
    }

    // ---- internals ----------------------------------------------------------------------------

    internal void CountDelivered() => Interlocked.Increment(ref _delivered);

    internal void CountFailure(Exception e, MessageContext? ctx, EndpointConfig ep,
        Action<Exception, MessageContext>? onError)
    {
        if (e is SchemaMismatchException)
            Interlocked.Increment(ref _decodeFailures);
        else
            Interlocked.Increment(ref _handlerFailures);
        if (ctx is not null)
        {
            try { onError?.Invoke(e, ctx); }
            catch { /* the hook is a diagnostic surface — it may not kill the dispatch lane */ }
        }
    }

    private BellowsClient RequireClient()
    {
        BellowsClient? c = _client;
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0 || c is null, this);
        return c;
    }

    private static void RequireConcrete(string subject)
    {
        if (!TopicGrammar.IsValid(subject, allowWildcard: false))
            throw new ArgumentException($"publish subject '{subject}' must be concrete (patterns are subscribe-side only, D-2)", nameof(subject));
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return; // idempotent, same discipline as the client
        _lifetime.Cancel();
        if (_client is { } client)
            await client.DisposeAsync().ConfigureAwait(false); // client sends CLOSE + drains
        _client = null;
        try
        {
            await Task.WhenAll(_lanes).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        _lifetime.Dispose();
    }
}
