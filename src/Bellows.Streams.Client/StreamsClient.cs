using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bellows.Client;
using Bellows.Streams.Wire;

namespace Bellows.Streams.Client;

/// <summary>Thrown when a control endpoint replies <c>ok=false</c> (validation/authorization/state errors).</summary>
public sealed class StreamsApiException(string message) : Exception(message);

public sealed class StreamsClientOptions
{
    public string ClientId { get; init; } = "bellows-streams-client";
    public string? Token { get; init; }
    public string? ApiToken { get; init; }
    public string ApiPrefix { get; init; } = "$STREAM.";
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public bool AutoReconnect { get; init; } = true;
}

/// <summary>
/// C# Streams SDK (docs/STREAMS.md §7.1). One muxed persistent inbox subscription
/// (<c>_INBOX.streams.&lt;hex&gt;</c>) with requestId correlation in request/response bodies; control
/// requests publish to the six fixed subjects with replyTo inline (never per-request inbox
/// subscriptions / never <see cref="BellowsClient.RequestAsync"/>), so per-request calls burn zero
/// REG aliases. Server replies arrive via PublishInline.
/// </summary>
public sealed class StreamsClient : IAsyncDisposable
{
    private readonly BellowsClient _client;
    private readonly StreamsClientOptions _options;
    private readonly string _inbox;
    private readonly object _pendingGate = new();
    private readonly Dictionary<ulong, TaskCompletionSource<byte[]>> _pending = [];
    private long _nextRequestId;
    private int _disposed;

    /// <summary>Wrap an already-connected BellowsClient (subscribes the muxed inbox immediately).</summary>
    public StreamsClient(BellowsClient client, StreamsClientOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        _client = client;
        _options = options ?? new StreamsClientOptions();
        _inbox = "_INBOX.streams." + Convert.ToHexString(RandomNumberGenerator.GetBytes(8)).ToLowerInvariant();
        Attach();
    }

    public static async ValueTask<StreamsClient> ConnectAsync(System.Net.IPEndPoint endpoint,
        StreamsClientOptions? options = null)
    {
        options ??= new StreamsClientOptions();
        var clientOptions = new ClientOptions
        {
            ClientId = options.ClientId,
            Token = options.Token,
            ConnectTimeout = options.ConnectTimeout,
            RequestTimeout = options.RequestTimeout,
            AutoReconnect = options.AutoReconnect,
        };
        var client = await BellowsClient.ConnectAsync(endpoint, clientOptions).ConfigureAwait(false);
        try
        {
            return new StreamsClient(client, options);
        }
        catch
        {
            await client.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private void Attach()
    {
        _client.Subscribe(_inbox, OnInboxMessage);
    }

    private void OnInboxMessage(BellowsMessage msg)
    {
        byte[] payload = msg.Payload;
        ulong requestId;
        if (payload.Length > 0 && payload[0] == (byte)'{')
        {
            try
            {
                ResponseIdDto? resp = JsonSerializer.Deserialize(payload, ControlJsonContext.Default.ResponseIdDto);
                if (resp is null) return;
                requestId = resp.RequestId;
            }
            catch (JsonException)
            {
                return;
            }
        }
        else
        {
            try
            {
                requestId = ControlWire.ReadReplyRequestId(payload);
            }
            catch (InvalidDataException)
            {
                return;
            }
        }
        TaskCompletionSource<byte[]>? tcs;
        lock (_pendingGate)
        {
            if (!_pending.TryGetValue(requestId, out tcs)) return;
            _pending.Remove(requestId);
        }
        tcs.TrySetResult(payload);
    }

    private ulong NextId() => (ulong)Interlocked.Increment(ref _nextRequestId);

    private async ValueTask<byte[]> RequestAsync(string subject, byte[] payload, ulong requestId,
        CancellationToken ct, TimeSpan? timeout = null)
    {
        var tcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_pendingGate)
        {
            if (Volatile.Read(ref _disposed) != 0)
                throw new ObjectDisposedException(nameof(StreamsClient));
            _pending[requestId] = tcs;
        }
        try
        {
            _client.Publish(subject, payload, replyTo: _inbox);
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout ?? _options.RequestTimeout);
            return await tcs.Task.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
        }
        finally
        {
            lock (_pendingGate)
                _pending.Remove(requestId);
        }
    }

    private byte[] ApiTokenBytes() =>
        string.IsNullOrEmpty(_options.ApiToken) ? [] : Encoding.UTF8.GetBytes(_options.ApiToken);

    // ------------------------------------------------------------------ public surface
    public async ValueTask<InfoResponse> InfoAsync(CancellationToken ct = default)
    {
        ulong id = NextId();
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new InfoRequest
        {
            RequestId = id,
            Token = _options.ApiToken,
        }, ControlJsonContext.Default.InfoRequest);
        byte[] raw = await RequestAsync(_options.ApiPrefix + "INFO", payload, id, ct).ConfigureAwait(false);
        InfoResponse? response;
        try
        {
            response = JsonSerializer.Deserialize(raw, ControlJsonContext.Default.InfoResponse);
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException("malformed INFO response", ex);
        }
        if (response is null) throw new InvalidDataException("empty INFO response");
        if (!response.Ok) throw new StreamsApiException(response.Error ?? "INFO failed");
        return response;
    }

    public async ValueTask<CreateConsumerResponse> CreateConsumerAsync(string stream, string name,
        bool ephemeral = false, string? filterSubject = null, string? start = null,
        PushConfigDto? push = null, CancellationToken ct = default)
    {
        ulong id = NextId();
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new CreateConsumerRequest
        {
            RequestId = id,
            Token = _options.ApiToken,
            Stream = stream,
            Name = name,
            Ephemeral = ephemeral,
            FilterSubject = filterSubject,
            Start = start,
            Push = push,
        }, ControlJsonContext.Default.CreateConsumerRequest);
        byte[] raw = await RequestAsync(_options.ApiPrefix + "CONSUMER.CREATE", payload, id, ct).ConfigureAwait(false);
        CreateConsumerResponse? response = JsonSerializer.Deserialize(raw,
            ControlJsonContext.Default.CreateConsumerResponse);
        if (response is null) throw new InvalidDataException("empty CONSUMER.CREATE response");
        if (!response.Ok) throw new StreamsApiException(response.Error ?? "CONSUMER.CREATE failed");
        return response;
    }

    public async ValueTask<DeleteConsumerResponse> DeleteConsumerAsync(string stream, string name,
        CancellationToken ct = default)
    {
        ulong id = NextId();
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new DeleteConsumerRequest
        {
            RequestId = id,
            Token = _options.ApiToken,
            Stream = stream,
            Name = name,
        }, ControlJsonContext.Default.DeleteConsumerRequest);
        byte[] raw = await RequestAsync(_options.ApiPrefix + "CONSUMER.DELETE", payload, id, ct).ConfigureAwait(false);
        DeleteConsumerResponse? response = JsonSerializer.Deserialize(raw,
            ControlJsonContext.Default.DeleteConsumerResponse);
        if (response is null) throw new InvalidDataException("empty CONSUMER.DELETE response");
        if (!response.Ok) throw new StreamsApiException(response.Error ?? "CONSUMER.DELETE failed");
        return response;
    }

    public async ValueTask<FetchReply> FetchAsync(string stream, string consumer, int maxMessages = 100,
        ulong? ackSeq = null, bool nack = false, int expiresMs = 0, CancellationToken ct = default)
    {
        ulong id = NextId();
        byte[] payload = ControlWire.EncodeFetchRequest(new FetchRequest
        {
            Token = ApiTokenBytes(),
            RequestId = id,
            Stream = Encoding.UTF8.GetBytes(stream),
            Consumer = Encoding.UTF8.GetBytes(consumer),
            MaxMessages = maxMessages,
            HasAckSeq = ackSeq.HasValue,
            AckSeq = ackSeq ?? 0,
            Nack = nack,
            ExpiresMs = Math.Max(0, expiresMs),
        });
        TimeSpan timeout = _options.RequestTimeout + TimeSpan.FromMilliseconds(Math.Clamp(expiresMs, 0, 30_000));
        byte[] raw = await RequestAsync(_options.ApiPrefix + "CONSUMER.FETCH", payload, id, ct, timeout)
            .ConfigureAwait(false);
        FetchReply reply = ControlWire.DecodeFetchReply(raw);
        if (!reply.Ok) throw new StreamsApiException(reply.Error ?? "CONSUMER.FETCH failed");
        return reply;
    }

    public ValueTask<PubReply> PublishAsync(string stream, string subject, ReadOnlySpan<byte> payload,
        ReadOnlySpan<byte> replyTo = default, bool sync = false, ulong msgId = 0, CancellationToken ct = default)
        => PublishCoreAsync(stream, subject, payload.ToArray(), replyTo.ToArray(), sync, msgId, ct);

    private async ValueTask<PubReply> PublishCoreAsync(string stream, string subject, byte[] payload,
        byte[] replyTo, bool sync, ulong msgId, CancellationToken ct)
    {
        ulong id = NextId();
        byte[] bytes = ControlWire.EncodePubRequest(new PubRequest
        {
            Token = ApiTokenBytes(),
            Sync = sync,
            RequestId = id,
            MsgId = msgId,
            Stream = Encoding.UTF8.GetBytes(stream),
            Subject = Encoding.UTF8.GetBytes(subject),
            ReplyTo = replyTo,
            Payload = payload,
        });
        byte[] raw = await RequestAsync(_options.ApiPrefix + "PUB", bytes, id, ct).ConfigureAwait(false);
        PubReply reply = ControlWire.DecodePubReply(raw);
        if (!reply.Ok) throw new StreamsApiException(reply.Error ?? "PUB failed");
        return reply;
    }

    public ValueTask AckAsync(string stream, string consumer, ulong seq, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        SendAck(stream, consumer, seq, nack: false);
        return default;
    }

    public ValueTask NackAsync(string stream, string consumer, ulong seq, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        SendAck(stream, consumer, seq, nack: true);
        return default;
    }

    private void SendAck(string stream, string consumer, ulong seq, bool nack,
        string? subject = null)
    {
        if (Volatile.Read(ref _disposed) != 0)
            throw new ObjectDisposedException(nameof(StreamsClient));
        byte[] payload = ControlWire.EncodeAckRequest(new AckRequest
        {
            Token = ApiTokenBytes(),
            Nack = nack,
            Stream = Encoding.UTF8.GetBytes(stream),
            Consumer = Encoding.UTF8.GetBytes(consumer),
            Seq = seq,
        });
        _client.Publish(subject ?? _options.ApiPrefix + "ACK", payload);
    }

    public ValueTask<bool> PingAsync(CancellationToken ct = default) => _client.PingAsync(ct);

    /// <summary>Push-consumer helper: subscribes the deliverSubject with the underlying client's
    /// normal Subscribe (auto-reconnect replays it sid-stably), decodes the binary PushEnvelope and
    /// invokes <paramref name="handler"/>. Auto-acks after the handler task completes successfully
    /// and auto-nacks if it throws, publishing to the envelope's replyTo (the fixed ACK subject).</summary>
    public IDisposable SubscribePush(string deliverSubject, Func<PushEnvelope, Task> handler)
    {
        ArgumentException.ThrowIfNullOrEmpty(deliverSubject);
        ArgumentNullException.ThrowIfNull(handler);
        uint sid = _client.Subscribe(deliverSubject, msg =>
        {
            PushEnvelope env;
            try
            {
                env = ControlWire.DecodePushEnvelope(msg.Payload);
            }
            catch (InvalidDataException)
            {
                return;
            }
            string replySubject = msg.ReplyTo ?? _options.ApiPrefix + "ACK";
            _ = Task.Run(async () =>
            {
                bool ok = false;
                try
                {
                    await handler(env).ConfigureAwait(false);
                    ok = true;
                }
                catch
                {
                    ok = false;
                }
                try
                {
                    SendAck(env.Stream, env.Consumer, env.Seq, nack: !ok, replySubject);
                }
                catch
                {
                    // link down: broker ingress is at-most-once and server redelivery timer handles it
                }
            });
        });
        return new PushSubscription(_client, sid);
    }

    private sealed class PushSubscription(BellowsClient client, uint sid) : IDisposable
    {
        private int _disposed;
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            try { client.Unsubscribe(sid); } catch { /* already closed */ }
        }
    }

    /// <summary>Auto-ack pull iterator: fetches batches via long-poll (never busy-spins), yields
    /// records in order, and acks each record cumulatively on the next Fetch after the caller
    /// advances past the yield. Breaking out of enumeration leaves the last not-yet-advanced record
    /// unacked (at-least-once honesty).</summary>
    public async IAsyncEnumerable<FetchRecordWire> ConsumeAsync(string stream, string consumer,
        int maxMessages = 100, int longPollMs = 2000, [EnumeratorCancellation] CancellationToken ct = default)
    {
        ulong? pendingAck = null;
        while (!ct.IsCancellationRequested)
        {
            FetchReply batch = await FetchAsync(stream, consumer, maxMessages,
                ackSeq: pendingAck, nack: false, expiresMs: longPollMs, ct: ct).ConfigureAwait(false);
            pendingAck = null;
            if (batch.Records.Count == 0)
            {
                if (longPollMs <= 0)
                    await Task.Delay(10, ct).ConfigureAwait(false);
                continue;
            }
            foreach (FetchRecordWire rec in batch.Records)
            {
                yield return rec;
                // Execution resumes after the caller advanced past the yield: ack this record.
                pendingAck = rec.Seq;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        lock (_pendingGate)
        {
            foreach (var tcs in _pending.Values)
                tcs.TrySetException(new ObjectDisposedException(nameof(StreamsClient)));
            _pending.Clear();
        }
        await _client.DisposeAsync().ConfigureAwait(false);
    }
}
