using Anvil.IO;
using Bellows.Client;

namespace Bellows.Messaging;

/// <summary>Connection settings captured by <see cref="BusBuilder.Connect"/>. Maps onto
/// <c>Bellows.Client.ClientOptions</c> at P2 wiring — intentionally its own type so the client
/// surface stays byte-level (docs/MESSAGING.md §3).</summary>
public sealed record ConnectionConfig(string Host, int Port)
{
    public string? Token { get; internal set; }
    public bool AutoReconnect { get; internal set; } = true;
    public int ReconnectMaxAttempts { get; internal set; } // 0 = forever (client rule)
    public TimeSpan ReconnectBackoff { get; internal set; } = TimeSpan.FromMilliseconds(100);
    public TimeSpan RequestTimeout { get; internal set; } = TimeSpan.FromSeconds(2);
}

/// <summary>One (pattern, consumer) binding on an endpoint — recorded at registration, bound to
/// typed dispatch at P2. The factory is a compiled delegate (<c>new T()</c> or user lambda), never
/// <c>Activator</c> (§3 AOT rule). All generic resolution happens inside <see cref="Compose"/>,
/// which the bus calls once per plan at wiring time (filters + error hook are bus-level facts,
/// not registration-time ones).</summary>
public sealed record SubscriptionPlan(Type MessageType, string TopicPattern, ushort SchemaVersion)
{
    /// <summary>Set by <c>Consume&lt;TMsg,TConsumer&gt;()</c>: composes the typed filter chain and
    /// returns the closed-generic delivery binding. Null only for plans smuggled in by hand —
    /// the bus refuses to wire those with a clear error.</summary>
    internal Func<IReadOnlyList<IFilter>, BellowsBus, Action<Exception, MessageContext>?, DeliveryBinding>? Compose { get; set; }
}

/// <summary>Two entry doors to the same typed chain: the <b>Span</b> lane runs inline on the
/// pump over the live wire view (P3 client patch — no payload copy, no BellowsMessage; the span
/// dies with the call), the <b>Queued</b> lane takes the copied message for Concurrency(N)
/// workers where the view cannot legally outlive the frame loop.</summary>
internal sealed class DeliveryBinding
{
    public required BellowsClient.SpanDelivery Span { get; init; }
    public required Func<BellowsMessage, ValueTask> Queued { get; init; }
}

/// <summary>A named consumer endpoint: topic subscriptions sharing a queue group + dispatch
/// budget. Mirrors MassTransit's receive-endpoint shape over BWP primitives (§1).</summary>
public sealed record EndpointConfig
{
    public required string Name { get; init; }
    public string? QueueGroup { get; internal set; }
    public int Concurrency { get; internal set; } = 1;
    public List<SubscriptionPlan> Plans { get; } = [];
    public Action<Exception, MessageContext>? OnErrorHook { get; internal set; }
}

/// <summary>Immutable snapshot the <see cref="BellowsBus"/> runs on; public for tests/ops.</summary>
public sealed record MessagingConfig(ConnectionConfig Connection, IReadOnlyList<EndpointConfig> Endpoints, int FilterCount);

/// <summary>Fluent entry surface (docs/MESSAGING.md §4). Everything validated at build time —
/// a malformed topic or a consumer-less endpoint is a startup failure, not a silent no-op.</summary>
public sealed class BusBuilder
{
    private ConnectionConfig _connection = new("127.0.0.1", 4222);
    private readonly List<EndpointConfig> _endpoints = [];
    private readonly List<Func<IFilter>> _filters = [];

    /// <summary>Broker address as <c>host:port</c> (scheme-less, same shape as the CLI's --url).</summary>
    public BusBuilder Connect(string url, Action<ConnectionBuilder>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(url);
        int colon = url.LastIndexOf(':');
        if (colon <= 0 || colon == url.Length - 1 ||
            !int.TryParse(url.AsSpan(colon + 1), out int port) || port is < 1 or > 65535)
            throw new ArgumentException($"connect: expected host:port, got '{url}'", nameof(url));
        _connection = new ConnectionConfig(url[..colon], port);
        configure?.Invoke(new ConnectionBuilder(_connection));
        return this;
    }

    public BusBuilder Endpoint(string name, Action<EndpointBuilder> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (_endpoints.Any(e => e.Name == name))
            throw new ArgumentException($"endpoint '{name}' is registered twice", nameof(name));
        var ep = new EndpointBuilder(name);
        configure(ep);
        if (ep.Owner.Plans.Count == 0)
            throw new ArgumentException($"endpoint '{name}' has no consumers — register at least one Consume<,>()", nameof(name));
        if (ep.Owner.Concurrency < 1)
            throw new ArgumentException($"endpoint '{name}' concurrency must be >= 1", nameof(name));
        _endpoints.Add(ep.Owner);
        return this;
    }

    /// <summary>Registration-time filter factory: inline middleware on every endpoint (§5 —
    /// the chain binds once per (filter, endpoint, message type), never per message).</summary>
    public BusBuilder UseMiddleware<TFilter>() where TFilter : IFilter, new()
        => UseMiddleware(static () => new TFilter());

    public BusBuilder UseMiddleware<TFilter>(Func<TFilter> factory) where TFilter : IFilter
    {
        ArgumentNullException.ThrowIfNull(factory);
        _filters.Add(() => factory()); // lambda conversion covers value-type TFilter (Func covariance does not)
        return this;
    }

    internal MessagingConfig Build()
    {
        foreach (var ep in _endpoints)
            foreach (var plan in ep.Plans)
                if (!TopicGrammar.IsValid(plan.TopicPattern))
                    throw new ArgumentException(
                        $"endpoint '{ep.Name}': topic '{plan.TopicPattern}' violates the BWP subject grammar (TopicGrammar)");
        return new MessagingConfig(_connection, [.. _endpoints], _filters.Count);
    }

    /// <summary>Filter instances, built once at bus creation — the chain binds them per
    /// (endpoint, message type) at wire-up, never per message (§5).</summary>
    internal IFilter[] InstantiateFilters()
    {
        IFilter[] instances = new IFilter[_filters.Count];
        for (int i = 0; i < instances.Length; i++)
            instances[i] = _filters[i]();
        return instances;
    }
}

public sealed class ConnectionBuilder
{
    internal ConnectionBuilder(ConnectionConfig owner) => _owner = owner;
    private readonly ConnectionConfig _owner;

    public ConnectionBuilder Token(string? token) { _owner.Token = token; return this; }
    public ConnectionBuilder AutoReconnect(int maxAttempts = 0, TimeSpan? backoff = null)
    {
        _owner.AutoReconnect = true;
        _owner.ReconnectMaxAttempts = maxAttempts;
        if (backoff is { } b) _owner.ReconnectBackoff = b;
        return this;
    }
    public ConnectionBuilder NoAutoReconnect() { _owner.AutoReconnect = false; return this; }
    public ConnectionBuilder RequestTimeout(TimeSpan timeout) { _owner.RequestTimeout = timeout; return this; }
}

public sealed class EndpointBuilder
{
    internal EndpointConfig Owner { get; }

    internal EndpointBuilder(string name) => Owner = new EndpointConfig { Name = name };

    /// <summary>Competing consumers via BWP queue groups (§ PROTOCOL: SUB queue alias).</summary>
    public EndpointBuilder QueueGroup(string group)
    {
        if (!TopicGrammar.IsValid(group, allowWildcard: false))
            throw new ArgumentException($"queue group '{group}' must be a plain subject token", nameof(group));
        Owner.QueueGroup = group;
        return this;
    }

    /// <summary>1 = run on the pump lane, zero hops (default, §5). N &gt; 1 = ring handoff to N workers.</summary>
    public EndpointBuilder Concurrency(int workers)
    {
        Owner.Concurrency = workers;
        return this;
    }

    /// <summary>Bind <typeparamref name="TMsg"/>'s generated codec to a default-constructible
    /// consumer. Dispatch is a closed-generic delegate chain — zero reflection (§3).</summary>
    public EndpointBuilder Consume<TMsg, TConsumer>()
        where TMsg : IMessageCodec<TMsg>
        where TConsumer : IConsumer<TMsg>, new()
        => Consume<TMsg, TConsumer>(static () => new TConsumer());

    /// <summary>Factory overload for consumers with dependencies. The factory runs ONCE, at
    /// registration: the instance is the singleton for this binding (stateful consumers own
    /// their synchronization; the hot path allocates no consumer object).</summary>
    public EndpointBuilder Consume<TMsg, TConsumer>(Func<TConsumer> factory)
        where TMsg : IMessageCodec<TMsg>
        where TConsumer : IConsumer<TMsg>
    {
        TConsumer instance = factory();
        var plan = new SubscriptionPlan(typeof(TMsg), TMsg.TopicPattern, TMsg.SchemaVersion);
        EndpointConfig ep = Owner;

        plan.Compose = (filters, bus, onError) =>
        {
            // Chain woven once per (endpoint, message type) — delegate array, not per-message closures (§5).
            Downstream<TMsg> chain = (ctx, message) => instance.Consume(ctx, message);
            for (int i = filters.Count - 1; i >= 0; i--)
            {
                IFilter f = filters[i];
                Downstream<TMsg> inner = chain;
                chain = (ctx, message) => f.Invoke(ctx, message, inner);
            }

            (TMsg message, MessageContext ctx) Decode(uint sid, string subject, string? replyTo, ReadOnlySpan<byte> payload)
            {
                // Reader is a ref struct: it lives and dies inside this sync hop, never the await.
                var reader = new BinReader(payload);
                return (TMsg.Read(ref reader), new MessageContext(subject, sid, replyTo, TMsg.SchemaVersion, bus));
            }

            void DeliverSpan(uint sid, string subject, string? replyTo, ReadOnlySpan<byte> payload)
            {
                MessageContext? ctx = null;
                try
                {
                    (TMsg message, ctx) = Decode(sid, subject, replyTo, payload);
                    ValueTask vt = chain(ctx, message);
                    if (vt.IsCompletedSuccessfully)
                        bus.CountDelivered();
                    else
                        _ = AwaitDone(vt, ctx);
                }
                catch (Exception e)
                {
                    bus.CountFailure(e, ctx, ep, onError);
                }
            }

            async ValueTask DeliverQueued(BellowsMessage raw)
            {
                MessageContext? ctx = null;
                try
                {
                    (TMsg message, ctx) = Decode(raw.Sid, raw.Subject, raw.ReplyTo, raw.PayloadSpan);
                    await chain(ctx, message).ConfigureAwait(false);
                    bus.CountDelivered();
                }
                catch (Exception e)
                {
                    bus.CountFailure(e, ctx, ep, onError);
                }
            }

            async ValueTask AwaitDone(ValueTask pending, MessageContext deliveredCtx)
            {
                try { await pending.ConfigureAwait(false); bus.CountDelivered(); }
                catch (Exception e) { bus.CountFailure(e, deliveredCtx, ep, onError); }
            }

            return new DeliveryBinding { Span = DeliverSpan, Queued = DeliverQueued };
        };
        Owner.Plans.Add(plan);
        return this;
    }

    public EndpointBuilder OnError(Action<Exception, MessageContext> handler)
    {
        Owner.OnErrorHook = handler;
        return this;
    }
}
