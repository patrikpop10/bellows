using System.Collections.Concurrent;
using System.Text;
using Anvil.Collections;
using Bellows.Client;
using Bellows.Streams.Api;
using Bellows.Streams.Config;
using Bellows.Streams.Storage;

namespace Bellows.Streams.Runtime;

/// <summary>Runtime knobs for the ingest pipeline / health probes (docs/STREAMS.md §5). Defaults
/// are production values; tests shrink ring/pool sizes to force deterministic drops.</summary>
public sealed record StreamsRuntimeOptions
{
    public int IngestRingCapacity { get; init; } = 1024;
    public int IngestMaxBytes { get; init; } = IngestBufferPool.DefaultMaxBytes;
    /// <summary>0 = decayed default profile ([256,128,64,32,16,8,4,2] slots per size class).</summary>
    public int IngestSlotsPerClass { get; init; }
    public TimeSpan HealthProbeInterval { get; init; } = TimeSpan.FromSeconds(5);
    /// <summary>Lease deadline for a pull Fetch batch (redelivered if not acked/NACKed in time).</summary>
    public TimeSpan ConsumerLeaseDuration { get; init; } = TimeSpan.FromSeconds(30);
    /// <summary>Inactivity timeout for ephemeral consumers (durable consumers never expire).</summary>
    public TimeSpan EphemeralConsumerTimeout { get; init; } = TimeSpan.FromMinutes(1);
    /// <summary>Bounded $STREAM.PUB msgId dedupe window per stream (0 disables dedupe).</summary>
    public int PubDedupeCapacity { get; init; } = 1024;
    /// <summary>Optional --api-token checked constant-time on mutating/admin control endpoints.</summary>
    public string? ApiToken { get; init; }
}

internal sealed class PubOperation
{
    public int StreamIndex;
    public byte[] Subject = [];
    public byte[] ReplyTo = [];
    public byte[] Payload = [];
    public ulong MsgId;
    public bool SyncRequested;
    public TaskCompletionSource<PubResult> Completion = null!;
}

internal sealed record PubResult(bool Ok, ulong Seq, bool Synced, bool Deduplicated, string? Error);

/// <summary>Per-stream monotonic sequence signal: completes waiters whenever Advance moves past
/// their snapshot without holding a lock across awaits.</summary>
internal sealed class SeqSignal
{
    private readonly object _gate = new();
    private TaskCompletionSource _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ulong _seq;

    public void Advance(ulong seq)
    {
        TaskCompletionSource? wake;
        lock (_gate)
        {
            if (seq <= _seq) return;
            _seq = seq;
            wake = _tcs;
            _tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        wake.TrySetResult();
    }

    public Task WaitAsync(ulong afterSeq, CancellationToken ct)
    {
        Task wait;
        lock (_gate)
        {
            if (_seq > afterSeq) return Task.CompletedTask;
            wait = _tcs.Task;
        }
        return wait.WaitAsync(ct);
    }
}

/// <summary>
/// Streams ingest runtime (M2.2): owns open stream logs, the preallocated native buffer pool +
/// <see cref="MpMcRing{T}"/> ingest queue, the dedicated writer thread (per-stream sequence, CRC,
/// mapped copy, group commit every <c>syncMs</c>), append/commit signals for long-polls and push
/// pumps, broker reconnect gap markers and periodic PING health probes.
///
/// The broker pump calls <see cref="OnDelivery"/> via <c>SubscribeSpan</c>: no await, no file I/O,
/// no GC allocation — copy into a preallocated native slot and non-blocking TryEnqueue; anything
/// that cannot be queued is counted as <see cref="DroppedIngest"/> and never blocks the pump into
/// a broker SLOW_CONSUMER close.
/// </summary>
public sealed class StreamsRuntime : IDisposable
{
    private readonly StreamsConfig _config;
    private readonly StreamStorage _storage;
    private readonly StreamsRuntimeOptions _options;
    private readonly StreamLog[] _streams;
    private readonly Dictionary<string, int> _streamIndexByName;
    private readonly IngestBufferPool _pool;
    private readonly MpMcRing<IngestItem> _ring;
    private readonly AutoResetEvent _wake = new(false);
    private readonly Thread _writer;
    private readonly SeqSignal[] _appendSignals;
    private readonly SeqSignal[] _commitSignals;
    private readonly BellowsClient.SpanDelivery _deliveryHandler;
    private readonly object _attachGate = new();
    private int[] _sidToStream = new int[64]; // sid -> streamIndex + 1 (0 = unmapped)
    private readonly ConcurrentQueue<PubOperation> _pubOps = new();
    private readonly StreamsApiServer _api;
    private readonly FlatMap<ulong, ulong>[]? _dedupeMaps;
    private readonly Queue<ulong>[]? _dedupeOrder;
    private readonly int _dedupeCapacity;
    private readonly List<(int StreamIndex, ulong Seq, bool Deduplicated, TaskCompletionSource<PubResult> Completion)> _pendingSync = [];

    private BellowsClient? _client;
    private CancellationTokenSource? _healthCts;
    private Task? _healthTask;
    private int _accepting = 1;
    private int _stopping;
    private int _pendingGap;
    private int _disposed;
    private int _brokerHealthy;
    private long _ingested;
    private long _droppedIngest;
    private long _skippedReserved;
    private long _gapMarkers;
    private long _healthProbes;
    private long _healthFailures;
    private Exception? _writerFault;

    public StreamsConfig Config => _config;
    public IReadOnlyList<StreamLog> Streams => _streams;
    public long Ingested => Volatile.Read(ref _ingested);
    public long DroppedIngest => Volatile.Read(ref _droppedIngest);
    public long SkippedReserved => Volatile.Read(ref _skippedReserved);
    public long GapMarkers => Volatile.Read(ref _gapMarkers);
    public long HealthProbes => Volatile.Read(ref _healthProbes);
    public long HealthFailures => Volatile.Read(ref _healthFailures);
    public bool BrokerHealthy => Volatile.Read(ref _brokerHealthy) != 0;
    public Exception? WriterFault => Volatile.Read(ref _writerFault);

    internal IngestBufferPool BufferPool => _pool;

    public StreamsRuntime(StreamsConfig config, StreamStorage storage, StreamsRuntimeOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(storage);
        options ??= new StreamsRuntimeOptions();
        if (options.IngestRingCapacity < 2)
            throw new ArgumentOutOfRangeException(nameof(options), "IngestRingCapacity must be >= 2");
        if (options.HealthProbeInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "HealthProbeInterval must be > 0");

        _config = config;
        _storage = storage;
        _options = options;

        _streams = new StreamLog[config.Streams.Count];
        _appendSignals = new SeqSignal[_streams.Length];
        _commitSignals = new SeqSignal[_streams.Length];
        _streamIndexByName = new Dictionary<string, int>(StringComparer.Ordinal);

        for (int i = 0; i < _streams.Length; i++)
        {
            StreamDefinitionConfig def = config.Streams[i];
            _streams[i] = storage.OpenStream(def.Name, config.SegmentBytes);
            _streamIndexByName[def.Name] = i;
            _appendSignals[i] = new SeqSignal();
            _commitSignals[i] = new SeqSignal();
        }

        if (options.ConsumerLeaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "ConsumerLeaseDuration must be > 0");
        if (options.EphemeralConsumerTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "EphemeralConsumerTimeout must be > 0");
        if (options.PubDedupeCapacity < 0)
            throw new ArgumentOutOfRangeException(nameof(options), "PubDedupeCapacity must be >= 0");

        _pool = new IngestBufferPool(options.IngestMaxBytes, options.IngestSlotsPerClass);
        try
        {
            _ring = new MpMcRing<IngestItem>((nuint)options.IngestRingCapacity);
        }
        catch
        {
            _pool.Dispose();
            throw;
        }
        _dedupeCapacity = options.PubDedupeCapacity;
        if (_dedupeCapacity > 0 && _streams.Length > 0)
        {
            _dedupeMaps = new FlatMap<ulong, ulong>[_streams.Length];
            _dedupeOrder = new Queue<ulong>[_streams.Length];
            for (int i = 0; i < _streams.Length; i++)
            {
                _dedupeMaps[i] = new FlatMap<ulong, ulong>((nuint)Math.Min(_dedupeCapacity, 64));
                _dedupeOrder[i] = new Queue<ulong>();
            }
        }
        _api = new StreamsApiServer(this, storage, options);
        _deliveryHandler = OnDelivery;
        _writer = new Thread(WriterLoop)
        {
            IsBackground = true,
            Name = "bellows-streams-writer",
        };
        _writer.Start();
    }

    internal bool TryGetStreamIndex(string name, out int index) => _streamIndexByName.TryGetValue(name, out index);

    /// <summary>Queue a confirmed $STREAM.PUB on the writer thread; writer assigns seq, applies
    /// the bounded msgId dedupe window, and (when sync requested) waits for msync+fsync.</summary>
    internal Task<PubResult> PublishConfirmed(int streamIndex, byte[] subject, byte[] replyTo, byte[] payload,
        ulong msgId, bool syncRequested)
    {
        if (Volatile.Read(ref _stopping) != 0)
            return Task.FromResult(new PubResult(false, 0, false, false, "runtime stopping"));
        if ((uint)streamIndex >= (uint)_streams.Length)
            return Task.FromResult(new PubResult(false, 0, false, false, "unknown stream"));
        var tcs = new TaskCompletionSource<PubResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pubOps.Enqueue(new PubOperation
        {
            StreamIndex = streamIndex,
            Subject = subject,
            ReplyTo = replyTo,
            Payload = payload,
            MsgId = msgId,
            SyncRequested = syncRequested,
            Completion = tcs,
        });
        Wake();
        return tcs.Task;
    }

    // ------------------------------------------------------------------ client wiring

    /// <summary>Build the <see cref="ClientOptions"/> the runtime expects: AutoReconnect on,
    /// OnReconnected chained to the runtime's gap-marker hook. Pass the result to
    /// <see cref="BellowsClient.ConnectAsync(System.Net.IPEndPoint, ClientOptions?)"/> then call
    /// <see cref="AttachClientAsync"/>.</summary>
    public ClientOptions BindClientOptions(ClientOptions? template = null)
    {
        template ??= new ClientOptions();
        Action? previous = template.OnReconnected;
        return template with
        {
            AutoReconnect = true,
            OnReconnected = () =>
            {
                previous?.Invoke();
                OnBrokerReconnected();
            },
        };
    }

    /// <summary>Subscribe every configured subject pattern on the attached broker client (sid →
    /// stream index in the O(1) array; the client replays the same sids on reconnect so the mapping
    /// survives), then wait for a PING/PONG registration barrier before returning.</summary>
    public async ValueTask AttachClientAsync(BellowsClient client, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        lock (_attachGate)
        {
            if (_client is not null)
                throw new InvalidOperationException("a broker client is already attached");
            _client = client;
        }

        for (int si = 0; si < _streams.Length; si++)
        {
            foreach (string pattern in _config.Streams[si].Subjects)
            {
                uint sid = client.SubscribeSpan(pattern, _deliveryHandler);
                if (sid >= (uint)_sidToStream.Length)
                {
                    int newLen = _sidToStream.Length;
                    while (newLen <= sid) newLen <<= 1;
                    Array.Resize(ref _sidToStream, newLen);
                }
                _sidToStream[sid] = si + 1;
            }
        }

        _api.Attach(client);
        // SUB frames are ordered before the PING frame on the socket; a PONG proves the broker
        // processed every subscription before we report readiness (publish-before-SUB = legal drop).
        if (!await client.PingAsync(ct).ConfigureAwait(false))
            throw new TimeoutException("broker registration barrier (PING/PONG) timed out");

        Volatile.Write(ref _brokerHealthy, 1);
        StartHealthLoop(client);
    }

    private void StartHealthLoop(BellowsClient client)
    {
        var cts = new CancellationTokenSource();
        _healthCts?.Cancel();
        _healthCts?.Dispose();
        _healthCts = cts;
        _healthTask = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                try
                {
                    bool ok = await client.PingAsync(cts.Token).ConfigureAwait(false);
                    RecordProbe(ok);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch
                {
                    RecordProbe(false);
                }
                try
                {
                    await Task.Delay(_options.HealthProbeInterval, cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        });
    }

    private void RecordProbe(bool ok)
    {
        Interlocked.Increment(ref _healthProbes);
        if (ok)
        {
            Volatile.Write(ref _brokerHealthy, 1);
        }
        else
        {
            Interlocked.Increment(ref _healthFailures);
            Volatile.Write(ref _brokerHealthy, 0);
        }
    }

    /// <summary>Reconnect hook (from <see cref="BindClientOptions"/>'s OnReconnected): mark broker
    /// healthy and request one synthetic gap-marker record per stream, appended by the writer
    /// thread. Gap markers are engine-generated only — never read from the wire.</summary>
    public void OnBrokerReconnected()
    {
        if (Volatile.Read(ref _disposed) != 0) return;
        Volatile.Write(ref _brokerHealthy, 1);
        Interlocked.Exchange(ref _pendingGap, 1);
        Wake();
    }

    // ------------------------------------------------------------------ ingest callback (pump thread)

    /// <summary>Broker pump callback. Must stay allocation-free and non-blocking: O(1) sid map
    /// lookup, reserved-prefix filter, native copy, TryEnqueue, drop counter on pressure.</summary>
    private unsafe void OnDelivery(uint sid, string subject, string? replyTo, ReadOnlySpan<byte> payload)
    {
        int[] map = _sidToStream;
        if (sid >= (uint)map.Length) return;
        int streamIndex = map[sid] - 1;
        if (streamIndex < 0) return;

        if (IngestFilter.IsReserved(subject, _config.ApiPrefix))
        {
            Interlocked.Increment(ref _skippedReserved);
            return;
        }
        IngestEnvelope(streamIndex, subject, replyTo, payload);
    }

    /// <summary>Copy subject/replyTo/payload into a preallocated native slot and enqueue it.
    /// No await, no file I/O, no managed allocation on this path.</summary>
    internal unsafe bool IngestEnvelope(int streamIndex, string subject, string? replyTo, ReadOnlySpan<byte> payload)
    {
        if (Volatile.Read(ref _accepting) == 0 || (uint)streamIndex >= (uint)_streams.Length)
            return false;

        int subjectLen = Encoding.UTF8.GetByteCount(subject);
        int replyLen = string.IsNullOrEmpty(replyTo) ? 0 : Encoding.UTF8.GetByteCount(replyTo);
        long total = (long)subjectLen + replyLen + payload.Length;
        if (total <= 0 || total > _pool.MaxBytes)
        {
            Interlocked.Increment(ref _droppedIngest);
            return false;
        }
        if (!_pool.TryRent((int)total, out nint data, out int capacity, out int classIndex))
        {
            Interlocked.Increment(ref _droppedIngest);
            return false;
        }

        try
        {
            Span<byte> dest = new Span<byte>((void*)data, capacity);
            int written = Encoding.UTF8.GetBytes(subject.AsSpan(), dest);
            if (replyLen > 0)
                written += Encoding.UTF8.GetBytes(replyTo!.AsSpan(), dest.Slice(written));
            payload.CopyTo(dest.Slice(written));

            if (Volatile.Read(ref _accepting) == 0)
            {
                _pool.Return(data, classIndex);
                return false;
            }
            var item = new IngestItem
            {
                Data = data,
                StreamIndex = streamIndex,
                SubjectLen = subjectLen,
                ReplyToLen = replyLen,
                PayloadLen = payload.Length,
                ClassIndex = classIndex,
            };
            if (!_ring.TryEnqueue(item))
            {
                _pool.Return(data, classIndex);
                Interlocked.Increment(ref _droppedIngest);
                return false;
            }
            Wake();
            return true;
        }
        catch
        {
            _pool.Return(data, classIndex);
            throw;
        }
    }

    private void Wake()
    {
        try { _wake.Set(); } catch (ObjectDisposedException) { }
    }

    // ------------------------------------------------------------------ writer thread

    private unsafe void WriterLoop()
    {
        long lastCommit = Environment.TickCount64;
        bool dirty = false;
        bool forceCommit = false;
        try
        {
            while (true)
            {
                bool stopping = Volatile.Read(ref _stopping) != 0;

                if (Interlocked.Exchange(ref _pendingGap, 0) != 0 && _streams.Length > 0)
                {
                    int appended = 0;
                    for (int i = 0; i < _streams.Length; i++)
                    {
                        ulong seq = _streams[i].AppendGap();
                        _appendSignals[i].Advance(seq);
                        appended++;
                    }
                    if (appended > 0)
                    {
                        Interlocked.Add(ref _gapMarkers, appended);
                        dirty = true;
                    }
                }

                while (_ring.TryDequeue(out IngestItem item))
                {
                    bool appended = false;
                    try
                    {
                        int total = item.SubjectLen + item.ReplyToLen + item.PayloadLen;
                        if ((uint)item.StreamIndex < (uint)_streams.Length && total >= 0)
                        {
                            ReadOnlySpan<byte> buf = new ReadOnlySpan<byte>((void*)item.Data, total);
                            ReadOnlySpan<byte> subject = buf.Slice(0, item.SubjectLen);
                            ReadOnlySpan<byte> reply = buf.Slice(item.SubjectLen, item.ReplyToLen);
                            ReadOnlySpan<byte> payload = buf.Slice(item.SubjectLen + item.ReplyToLen, item.PayloadLen);
                            ulong seq = _streams[item.StreamIndex].Append(subject, reply, payload,
                                RecordFlags.None, timestampUnixMs: null);
                            _appendSignals[item.StreamIndex].Advance(seq);
                            appended = true;
                        }
                        else
                        {
                            Interlocked.Increment(ref _droppedIngest);
                        }
                    }
                    catch (RecordTooLargeException)
                    {
                        Interlocked.Increment(ref _droppedIngest);
                    }
                    catch (Exception ex)
                    {
                        _writerFault ??= ex;
                        Interlocked.Increment(ref _droppedIngest);
                    }
                    finally
                    {
                        _pool.Return(item.Data, item.ClassIndex);
                    }
                    if (appended)
                    {
                        // Count only after the native slot is recycled: observers of Ingested can
                        // safely rent the pool again without racing the writer's Return.
                        Interlocked.Increment(ref _ingested);
                        dirty = true;
                    }
                }

                while (_pubOps.TryDequeue(out PubOperation? op))
                {
                    ProcessPubOperation(op, ref dirty, ref forceCommit);
                }

                long now = Environment.TickCount64;
                if (dirty && (stopping || forceCommit || now - lastCommit >= _config.SyncMs))
                {
                    for (int i = 0; i < _streams.Length; i++)
                    {
                        _streams[i].Commit();
                        _commitSignals[i].Advance(_streams[i].LastCommittedSeq);
                    }
                    CompletePendingSyncs();
                    lastCommit = now;
                    dirty = false;
                    forceCommit = false;
                }
                if (stopping) break;

                int waitMs;
                if (dirty)
                {
                    long remain = _config.SyncMs - (Environment.TickCount64 - lastCommit);
                    waitMs = (int)Math.Clamp(remain, 1, _config.SyncMs);
                }
                else
                {
                    waitMs = 50;
                }
                _wake.WaitOne(waitMs);
            }
        }
        catch (Exception ex)
        {
            _writerFault ??= ex;
            FailPendingPubs(ex.Message);
        }
    }

    private void ProcessPubOperation(PubOperation op, ref bool dirty, ref bool forceCommit)
    {
        try
        {
            if ((uint)op.StreamIndex >= (uint)_streams.Length)
            {
                op.Completion.TrySetResult(new PubResult(false, 0, false, false, "unknown stream"));
                return;
            }
            StreamLog log = _streams[op.StreamIndex];
            if (op.MsgId != 0 && _dedupeMaps is not null)
            {
                FlatMap<ulong, ulong> map = _dedupeMaps[op.StreamIndex];
                if (map.TryGetValue(op.MsgId, out ulong existing))
                {
                    bool synced = log.LastCommittedSeq >= existing;
                    if (op.SyncRequested && !synced)
                    {
                        _pendingSync.Add((op.StreamIndex, existing, true, op.Completion));
                        forceCommit = true;
                    }
                    else
                    {
                        op.Completion.TrySetResult(new PubResult(true, existing, synced, true, null));
                    }
                    return;
                }
            }
            ulong seq;
            try
            {
                seq = log.Append(op.Subject, op.ReplyTo, op.Payload, RecordFlags.None, null);
            }
            catch (RecordTooLargeException ex)
            {
                op.Completion.TrySetResult(new PubResult(false, 0, false, false, ex.Message));
                return;
            }
            _appendSignals[op.StreamIndex].Advance(seq);
            Interlocked.Increment(ref _ingested);
            dirty = true;

            if (op.MsgId != 0 && _dedupeMaps is not null)
            {
                FlatMap<ulong, ulong> map = _dedupeMaps[op.StreamIndex];
                Queue<ulong> order = _dedupeOrder![op.StreamIndex];
                map.TryAdd(op.MsgId, seq);
                order.Enqueue(op.MsgId);
                while (order.Count > _dedupeCapacity)
                {
                    ulong old = order.Dequeue();
                    map.Remove(old);
                }
            }

            if (op.SyncRequested)
            {
                if (log.LastCommittedSeq >= seq)
                {
                    op.Completion.TrySetResult(new PubResult(true, seq, true, false, null));
                }
                else
                {
                    _pendingSync.Add((op.StreamIndex, seq, false, op.Completion));
                    forceCommit = true;
                }
            }
            else
            {
                op.Completion.TrySetResult(new PubResult(true, seq, log.LastCommittedSeq >= seq, false, null));
            }
        }
        catch (Exception ex)
        {
            _writerFault ??= ex;
            op.Completion.TrySetResult(new PubResult(false, 0, false, false, ex.Message));
        }
    }

    private void CompletePendingSyncs()
    {
        if (_pendingSync.Count == 0) return;
        for (int i = _pendingSync.Count - 1; i >= 0; i--)
        {
            var pending = _pendingSync[i];
            if (_streams[pending.StreamIndex].LastCommittedSeq >= pending.Seq)
            {
                pending.Completion.TrySetResult(new PubResult(true, pending.Seq, true, pending.Deduplicated, null));
                _pendingSync.RemoveAt(i);
            }
        }
    }

    private void FailPendingPubs(string error)
    {
        while (_pubOps.TryDequeue(out PubOperation? op))
            op.Completion.TrySetResult(new PubResult(false, 0, false, false, error));
        for (int i = 0; i < _pendingSync.Count; i++)
            _pendingSync[i].Completion.TrySetResult(new PubResult(false, 0, false, false, error));
        _pendingSync.Clear();
    }

    // ------------------------------------------------------------------ signals / accessors

    private int IndexOf(string streamName)
    {
        ArgumentNullException.ThrowIfNull(streamName);
        if (_streamIndexByName.TryGetValue(streamName, out int idx)) return idx;
        throw new KeyNotFoundException($"unknown stream '{streamName}'");
    }

    public StreamLog GetStream(string streamName) => _streams[IndexOf(streamName)];

    /// <summary>Await until the stream has a sequence greater than <paramref name="afterSeq"/>
    /// (append signal used by pull long-polls and push pumps).</summary>
    public async ValueTask WaitForAppendAsync(string streamName, ulong afterSeq, CancellationToken ct = default)
    {
        int idx = IndexOf(streamName);
        StreamLog log = _streams[idx];
        while (log.LastSeq <= afterSeq)
        {
            Task wait = _appendSignals[idx].WaitAsync(log.LastSeq, ct);
            if (log.LastSeq > afterSeq) return;
            await wait.ConfigureAwait(false);
        }
    }

    /// <summary>Await until sequence <paramref name="seq"/> is durably committed (msync+fsync).</summary>
    public async ValueTask WaitForCommitAsync(string streamName, ulong seq, CancellationToken ct = default)
    {
        int idx = IndexOf(streamName);
        StreamLog log = _streams[idx];
        while (log.LastCommittedSeq < seq)
        {
            Task wait = _commitSignals[idx].WaitAsync(log.LastCommittedSeq, ct);
            if (log.LastCommittedSeq >= seq) return;
            await wait.ConfigureAwait(false);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        Volatile.Write(ref _accepting, 0);
        Volatile.Write(ref _stopping, 1);
        _api.Dispose();
        Wake();
        try
        {
            if (_writer.IsAlive) _writer.Join();
        }
        catch { /* best effort */ }
        FailPendingPubs("runtime stopped");

        // In-flight callback that beat the accepting flag may have enqueued after the writer's
        // final drain: recycle anything left before tearing the native pool down.
        while (_ring.TryDequeue(out IngestItem item))
            _pool.Return(item.Data, item.ClassIndex);

        CancellationTokenSource? cts = _healthCts;
        _healthCts = null;
        if (cts is not null)
        {
            try { cts.Cancel(); } catch { /* ignore */ }
            try { _healthTask?.Wait(TimeSpan.FromSeconds(2)); } catch { /* ignore */ }
            cts.Dispose();
        }

        if (_dedupeMaps is not null)
        {
            for (int i = 0; i < _dedupeMaps.Length; i++)
                _dedupeMaps[i].Dispose();
        }
        _ring.Dispose();
        _pool.Dispose();
        _wake.Dispose();
    }
}
