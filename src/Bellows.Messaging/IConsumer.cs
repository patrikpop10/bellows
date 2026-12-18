namespace Bellows.Messaging;

/// <summary>
/// Per-delivery context handed to <see cref="IConsumer{T}"/>. Observation point for the
/// at-most-once contract (docs/MESSAGING.md §6): BWP has no per-message ack, so
/// <see cref="Ack"/> records completion for metrics/filters — it does NOT gate redelivery
/// (there is none until protocol acks, M9 territory). Reply-to carries the inbox subject when
/// the message arrived from a typed <c>RequestAsync</c>.
/// </summary>
public sealed class MessageContext
{
    internal MessageContext(string subject, uint sid, string? replyTo, ushort schemaVersion, BellowsBus bus)
    {
        Subject = subject;
        Sid = sid;
        ReplyTo = replyTo;
        SchemaVersion = schemaVersion;
        Bus = bus;
    }

    /// <summary>The bus this delivery arrived on — publish side-effects (error topics, fan-on) go through it.</summary>
    public BellowsBus Bus { get; }

    /// <summary>Concrete subject this delivery arrived on (not the subscribe pattern).</summary>
    public string Subject { get; }

    /// <summary>Subscription id on the underlying session (raw lane escape hatch).</summary>
    public uint Sid { get; }

    /// <summary>Inbox the publisher awaits on, if any.</summary>
    public string? ReplyTo { get; }

    /// <summary>Schema stamp observed on the wire; mismatches are surfaced, never hidden (§6).</summary>
    public ushort SchemaVersion { get; }

    /// <summary>Handler marked completion (or the filter chain did). Observation only — see above.</summary>
    public bool Acknowledged { get; private set; }

    public void Ack() => Acknowledged = true;

    /// <summary>Reply to the requesting inbox with a typed message (the responder half of
    /// <c>RequestAsync</c>). Throws when the delivery was not a request.</summary>
    public void Reply<T>(in T message) where T : IMessageCodec<T>
    {
        if (ReplyTo is null)
            throw new InvalidOperationException($"delivery on '{Subject}' carries no reply inbox");
        Bus.Publish(ReplyTo, in message);
    }
}

/// <summary>
/// MassTransit-shaped consumer. Runs on the pump thread when the endpoint has
/// <c>Concurrency(1)</c> (the zero-hop default, §5) — keep it short or hop yourself.
/// </summary>
public interface IConsumer<in T>
{
    ValueTask Consume(MessageContext ctx, T message);
}

/// <summary>Filter chain node: <c>next</c> is a pre-bound delegate created once per
/// (filter, endpoint, message type) at registration — no per-message closures, no boxing (§5).</summary>
public delegate ValueTask Downstream<T>(MessageContext ctx, T message);

/// <summary>Endpoint middleware (logging, metrics, error-topic republish). Registered via
/// <c>UseMiddleware&lt;TFilter&gt;()</c>; the chain is a fixed static array, inline-invoked.</summary>
public interface IFilter
{
    ValueTask Invoke<T>(MessageContext ctx, T message, Downstream<T> next);
}
