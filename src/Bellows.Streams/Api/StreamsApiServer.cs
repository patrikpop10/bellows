using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bellows.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Bellows.Streams.Wire;

namespace Bellows.Streams.Api;

/// <summary>
/// Six-subject BWP control API (docs/STREAMS.md §6): $STREAM.INFO / CONSUMER.CREATE /
/// CONSUMER.DELETE / CONSUMER.FETCH / PUB / ACK under the configured apiPrefix. Requests arrive on
/// the broker pump thread and are dispatched off it (never blocking the pump); long-polls await the
/// runtime append signal; every reply uses BellowsClient.PublishInline so server replies never
/// burn REG alias slots. Pull consumers carry a durable ackSeq + serial lease (from,to,deadline).
/// </summary>
internal sealed class StreamsApiServer : IDisposable
{
    private sealed class ConsumerState
    {
        public required string Stream;
        public required int StreamIndex;
        public required string Name;
        public required bool Ephemeral;
        public string? FilterSubject;
        public required string Start;
        public ulong AckSeq;
        public bool LeaseActive;
        public ulong LeaseFrom;
        public ulong LeaseTo;
        public long LeaseDeadlineUnixMs;
        public bool RedeliverPending;
        public ulong PendingSkipped;
        public long LastActivityUnixMs;
        public long CreatedUnixMs;

        // push consumer state
        public bool IsPush;
        public string? DeliverSubject;
        public int MaxInFlight;
        public int MaxInFlightBytes;
        public long AckWaitMs;
        public int MaxDeliveries;
        public bool AckNone;
        public ulong AckFloor;
        public ulong PumpCursor;
        public readonly Dictionary<ulong, InFlightEntry> InFlight = [];
        public long InFlightBytes;
        public long PushParked;
        public bool DurableDirty;
        public long LastPersistMs;
        public CancellationTokenSource? PushCts;
        public Task? PushTask;
        public ulong WakeSeq;
        public readonly SeqSignal PushSignal = new();
    }

    private sealed class InFlightEntry
    {
        public long LastDeliveredMs;
        public int Attempts;
        public int PayloadLen;
    }

    private sealed class FetchOutcome
    {
        public bool Ok = true;
        public string? Error;
        public string? StreamName;
        public ulong AckSeq;
        public ulong LeaseFrom;
        public ulong LeaseTo;
        public long LeaseDeadlineUnixMs;
        public bool Redelivered;
        public bool More;
        public ulong Skipped;
        public ulong StreamLastSeq;
        public List<FetchRecordWire> Records = [];

        public static FetchOutcome Fail(string error) => new() { Ok = false, Error = error };
    }

    private sealed class FetchArgs
    {
        public ulong RequestId;
        public byte[] Token = [];
        public string Stream = "";
        public string Consumer = "";
        public int MaxMessages;
        public bool HasAckSeq;
        public ulong AckSeq;
        public bool Nack;
        public int ExpiresMs;
    }

    private readonly StreamsRuntime _runtime;
    private readonly StreamStorage _storage;
    private readonly StreamsRuntimeOptions _options;
    private readonly Dictionary<(string Stream, string Name), ConsumerState> _consumers = [];
    private readonly object _gate = new();
    private readonly byte[]? _apiTokenBytes;
    private readonly long _leaseMs;
    private readonly long _ephemeralMs;
    private readonly int _sweepMs;
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly Task _reaperTask;
    private BellowsClient? _client;
    private int _disposed;

    public StreamsApiServer(StreamsRuntime runtime, StreamStorage storage, StreamsRuntimeOptions options)
    {
        _runtime = runtime;
        _storage = storage;
        _options = options;
        _apiTokenBytes = string.IsNullOrEmpty(options.ApiToken) ? null : Encoding.UTF8.GetBytes(options.ApiToken);
        _leaseMs = Math.Max(1, (long)options.ConsumerLeaseDuration.TotalMilliseconds);
        _ephemeralMs = Math.Max(1, (long)options.EphemeralConsumerTimeout.TotalMilliseconds);
        _sweepMs = (int)Math.Clamp(_ephemeralMs / 2, 25, 1000);
        LoadDurableConsumers();
        StartLoadedPushConsumers();
        _reaperTask = Task.Run(ReaperLoop);
    }

    private async Task ReaperLoop()
    {
        while (!_disposeCts.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_sweepMs, _disposeCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            try
            {
                lock (_gate)
                    SweepExpiredLocked(NowMs());
            }
            catch
            {
                // best effort sweep
            }
        }
    }

    private static long NowMs() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private void SweepExpiredLocked(long nowMs)
    {
        List<(string, string)>? expired = null;
        foreach (var kv in _consumers)
        {
            if (kv.Value.Ephemeral && nowMs - kv.Value.LastActivityUnixMs >= _ephemeralMs)
                (expired ??= []).Add(kv.Key);
        }
        if (expired is null) return;
        foreach (var key in expired)
        {
            if (_consumers.Remove(key, out ConsumerState? state))
                state.PushCts?.Cancel();
        }
    }

    private void LoadDurableConsumers()
    {
        if (!Directory.Exists(_storage.ConsumersDirectory)) return;
        foreach (string streamDir in Directory.GetDirectories(_storage.ConsumersDirectory))
        {
            string streamName = Path.GetFileName(streamDir);
            if (!_runtime.TryGetStreamIndex(streamName, out int streamIndex))
                continue; // leftover directory from a config no longer declaring the stream
            StreamLog log = _runtime.Streams[streamIndex];
            foreach (string file in Directory.GetFiles(streamDir, "*.json"))
            {
                ConsumerDefinitionDto? dto;
                try
                {
                    dto = JsonSerializer.Deserialize(File.ReadAllBytes(file),
                        ControlJsonContext.Default.ConsumerDefinitionDto);
                }
                catch (JsonException)
                {
                    continue;
                }
                string name = dto?.Name ?? Path.GetFileNameWithoutExtension(file);
                if (!StorageFormat.IsValidName(name)) continue;
                string? filter = string.IsNullOrEmpty(dto?.FilterSubject) ? null : dto!.FilterSubject;
                if (filter is not null && !SubjectPatterns.IsValid(filter)) continue;
                string start = string.IsNullOrWhiteSpace(dto?.Start) ? "first" : dto!.Start!;
                PushSpec? pushSpec = null;
                if (dto?.Push is not null)
                {
                    try { pushSpec = ValidatePushSpec(dto.Push); }
                    catch { continue; }
                }
                string cursorPath = ConsumerCursorStore.CursorPath(_storage.DataDirectory, streamName, name);
                CursorRead cursor;
                if (File.Exists(cursorPath))
                {
                    cursor = ConsumerCursorStore.ReadCursorClamped(
                        _storage.DataDirectory, streamName, name, log.FirstSeq);
                }
                else
                {
                    // No cursor file: resolve the stored start spec from the stream's current range.
                    ulong ack;
                    try
                    {
                        ack = ResolveStart(log, start).AckSeq;
                    }
                    catch (ArgumentException)
                    {
                        ack = log.FirstSeq - 1;
                    }
                    cursor = new CursorRead(ack, 0);
                }
                if (cursor.Skipped > 0 || !File.Exists(cursorPath))
                {
                    try
                    {
                        ConsumerCursorStore.WriteCursorAtomic(_storage.DataDirectory, streamName, name, cursor.AckSeq);
                    }
                    catch (IOException)
                    {
                    }
                }
                var state = new ConsumerState
                {
                    Stream = streamName,
                    StreamIndex = streamIndex,
                    Name = name,
                    Ephemeral = false,
                    FilterSubject = filter,
                    Start = start,
                    AckSeq = cursor.AckSeq,
                    PendingSkipped = cursor.Skipped,
                    LastActivityUnixMs = NowMs(),
                    CreatedUnixMs = dto?.CreatedUnixMs ?? 0,
                };
                if (pushSpec is not null)
                {
                    state.IsPush = true;
                    state.DeliverSubject = pushSpec.DeliverSubject;
                    state.MaxInFlight = pushSpec.MaxInFlight;
                    state.MaxInFlightBytes = pushSpec.MaxInFlightBytes;
                    state.AckWaitMs = pushSpec.AckWaitMs;
                    state.MaxDeliveries = pushSpec.MaxDeliveries;
                    state.AckNone = pushSpec.AckNone;
                    state.AckFloor = cursor.AckSeq;
                    state.PumpCursor = cursor.AckSeq;
                    state.AckSeq = cursor.AckSeq;
                    state.LastPersistMs = NowMs();
                }
                _consumers[(streamName, name)] = state;
            }
        }
    }

    // ------------------------------------------------------------------ attach / dispatch
    public void Attach(BellowsClient client)
    {
        _client = client;
        string prefix = _runtime.Config.ApiPrefix;
        client.Subscribe(prefix + "INFO", m => DispatchAction(() => HandleInfo(m)));
        client.Subscribe(prefix + "CONSUMER.CREATE", m => DispatchAction(() => HandleCreate(m)));
        client.Subscribe(prefix + "CONSUMER.DELETE", m => DispatchAction(() => HandleDelete(m)));
        client.Subscribe(prefix + "CONSUMER.FETCH", m => Dispatch(() => HandleFetchAsync(m)));
        client.Subscribe(prefix + "PUB", m => Dispatch(() => HandlePubAsync(m)));
        client.Subscribe(prefix + "ACK", m => DispatchAction(() => HandleAck(m)));
    }

    private void Dispatch(Func<Task> work)
    {
        if (Volatile.Read(ref _disposed) != 0) return;
        _ = Task.Run(async () =>
        {
            try { await work().ConfigureAwait(false); }
            catch { /* API handlers never take down the process */ }
        });
    }

    private void DispatchAction(Action work)
    {
        if (Volatile.Read(ref _disposed) != 0) return;
        _ = Task.Run(() =>
        {
            try { work(); }
            catch { /* API handlers never take down the process */ }
        });
    }

    private void Reply(string? replyTo, byte[] payload)
    {
        if (string.IsNullOrEmpty(replyTo)) return;
        BellowsClient? client = _client;
        if (client is null) return;
        try { client.PublishInline(replyTo, payload); } catch { /* link down: drop reply */ }
    }

    private bool CheckToken(byte[] supplied)
    {
        if (_apiTokenBytes is null) return true;
        if (supplied.Length != _apiTokenBytes.Length) return false;
        return CryptographicOperations.FixedTimeEquals(supplied, _apiTokenBytes);
    }

    private static bool ParseJson<T>(byte[] payload, JsonTypeInfo<T> info, out T? value) where T : class
    {
        value = null;
        try
        {
            value = JsonSerializer.Deserialize(payload, info);
            return value is not null;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static byte[] JsonBytes<T>(T value, JsonTypeInfo<T> info) =>
        JsonSerializer.SerializeToUtf8Bytes(value, info);

    // ------------------------------------------------------------------ INFO
    private void HandleInfo(BellowsMessage msg)
    {
        ulong requestId = 0;
        if (msg.Payload.Length > 0)
        {
            if (!ParseJson(msg.Payload, ControlJsonContext.Default.InfoRequest, out InfoRequest? req))
            {
                Reply(msg.ReplyTo, JsonBytes(new InfoResponse
                {
                    Ok = false,
                    Error = "invalid INFO request JSON",
                    RequestId = 0,
                }, ControlJsonContext.Default.InfoResponse));
                return;
            }
            requestId = req!.RequestId;
        }
        Reply(msg.ReplyTo, JsonBytes(BuildInfo(requestId), ControlJsonContext.Default.InfoResponse));
    }

    private InfoResponse BuildInfo(ulong requestId)
    {
        var response = new InfoResponse
        {
            Ok = true,
            RequestId = requestId,
            ApiPrefix = _runtime.Config.ApiPrefix,
            BrokerHealthy = _runtime.BrokerHealthy,
            Ingested = _runtime.Ingested,
            DroppedIngest = _runtime.DroppedIngest,
            SkippedReserved = _runtime.SkippedReserved,
            GapMarkers = _runtime.GapMarkers,
            HealthProbes = _runtime.HealthProbes,
            HealthFailures = _runtime.HealthFailures,
        };
        for (int i = 0; i < _runtime.Streams.Count; i++)
        {
            StreamLog log = _runtime.Streams[i];
            StreamDefinitionConfig def = _runtime.Config.Streams[i];
            response.Streams.Add(new InfoStreamDto
            {
                Name = def.Name,
                Subjects = [.. def.Subjects],
                FirstSeq = log.FirstSeq,
                LastSeq = log.LastSeq,
                LastCommittedSeq = log.LastCommittedSeq,
                SegmentCount = log.SegmentCount,
                SegmentBytes = log.SegmentBytes,
                MaxSegments = def.MaxSegments,
                MaxBytes = def.MaxBytes,
            });
        }
        long nowMs = NowMs();
        lock (_gate)
        {
            SweepExpiredLocked(nowMs);
            foreach (ConsumerState c in _consumers.Values)
            {
                response.Consumers.Add(new InfoConsumerDto
                {
                    Stream = c.Stream,
                    Name = c.Name,
                    Ephemeral = c.Ephemeral,
                    FilterSubject = c.FilterSubject,
                    Start = c.Start,
                    AckSeq = c.AckSeq,
                    LeaseActive = c.LeaseActive,
                    LeaseFrom = c.LeaseFrom,
                    LeaseTo = c.LeaseTo,
                    LeaseDeadlineUnixMs = c.LeaseDeadlineUnixMs,
                    DeliverSubject = c.DeliverSubject,
                    AckFloor = c.IsPush ? c.AckFloor : c.AckSeq,
                    PumpCursor = c.PumpCursor,
                    InFlight = c.InFlight.Count,
                    InFlightBytes = c.InFlightBytes,
                    Parked = c.PushParked,
                    AckPolicy = c.IsPush ? (c.AckNone ? "none" : "explicit") : null,
                });
            }
        }
        return response;
    }

    // ------------------------------------------------------------------ CREATE / DELETE
    private static (ulong AckSeq, string Start) ResolveStart(StreamLog log, string? start)
    {
        string spec = string.IsNullOrWhiteSpace(start) ? "first" : start.Trim();
        ulong floor = log.FirstSeq - 1;
        if (spec is "first" or "all") return (floor, "first");
        if (spec is "last" or "new") return (log.LastSeq, "last");
        if (spec.StartsWith("seq:", StringComparison.Ordinal))
        {
            if (!ulong.TryParse(spec.AsSpan(4), NumberStyles.None, CultureInfo.InvariantCulture, out ulong seq) || seq == 0)
                throw new ArgumentException($"invalid start '{start}' (expected first|all|last|new|seq:N)");
            ulong ack = seq - 1;
            if (ack < floor) ack = floor;
            return (ack, spec);
        }
        throw new ArgumentException($"invalid start '{start}' (expected first|all|last|new|seq:N)");
    }

    private void HandleCreate(BellowsMessage msg)
    {
        if (!ParseJson(msg.Payload, ControlJsonContext.Default.CreateConsumerRequest, out CreateConsumerRequest? request))
        {
            Reply(msg.ReplyTo, JsonBytes(new CreateConsumerResponse
            {
                Ok = false,
                Error = "invalid CONSUMER.CREATE JSON",
                RequestId = 0,
            }, ControlJsonContext.Default.CreateConsumerResponse));
            return;
        }
        CreateConsumerRequest req = request!;
        if (!CheckToken(req.Token is null ? [] : Encoding.UTF8.GetBytes(req.Token)))
        {
            Reply(msg.ReplyTo, JsonBytes(new CreateConsumerResponse
            {
                Ok = false,
                Error = "unauthorized",
                RequestId = req.RequestId,
            }, ControlJsonContext.Default.CreateConsumerResponse));
            return;
        }
        CreateConsumerResponse response;
        try
        {
            string streamName = req.Stream ?? "";
            string name = req.Name ?? "";
            if (!StorageFormat.IsValidName(streamName) || !StorageFormat.IsValidName(name))
                throw new ArgumentException("invalid stream or consumer name");
            if (!_runtime.TryGetStreamIndex(streamName, out int streamIndex))
                throw new KeyNotFoundException($"unknown stream '{streamName}'");
            StreamLog log = _runtime.Streams[streamIndex];
            string? filter = string.IsNullOrEmpty(req.FilterSubject) ? null : req.FilterSubject;
            if (filter is not null) SubjectPatterns.Validate(filter);
            PushSpec? pushSpec = req.Push is null ? null : ValidatePushSpec(req.Push);
            long nowMs = NowMs();
            lock (_gate)
            {
                SweepExpiredLocked(nowMs);
                if (_consumers.ContainsKey((streamName, name)))
                    throw new InvalidOperationException($"consumer '{name}' already exists on stream '{streamName}'");
                (ulong ack, string startSpec) = ResolveStart(log, req.Start);
                var state = new ConsumerState
                {
                    Stream = streamName,
                    StreamIndex = streamIndex,
                    Name = name,
                    Ephemeral = req.Ephemeral,
                    FilterSubject = filter,
                    Start = startSpec,
                    AckSeq = ack,
                    LastActivityUnixMs = nowMs,
                    CreatedUnixMs = nowMs,
                };
                if (pushSpec is not null)
                {
                    state.IsPush = true;
                    state.DeliverSubject = pushSpec.DeliverSubject;
                    state.MaxInFlight = pushSpec.MaxInFlight;
                    state.MaxInFlightBytes = pushSpec.MaxInFlightBytes;
                    state.AckWaitMs = pushSpec.AckWaitMs;
                    state.MaxDeliveries = pushSpec.MaxDeliveries;
                    state.AckNone = pushSpec.AckNone;
                    state.AckFloor = ack;
                    state.PumpCursor = ack;
                    state.LastPersistMs = nowMs;
                }
                if (!req.Ephemeral)
                    PersistNewDurable(streamName, name, filter, startSpec, ack, nowMs, req.Push);
                _consumers[(streamName, name)] = state;
                if (state.IsPush) StartPushLoopLocked(state);
                response = new CreateConsumerResponse
                {
                    Ok = true,
                    RequestId = req.RequestId,
                    Stream = streamName,
                    Name = name,
                    Ephemeral = req.Ephemeral,
                    FilterSubject = filter,
                    Start = startSpec,
                    AckSeq = ack,
                    FirstSeq = log.FirstSeq,
                    DeliverSubject = state.DeliverSubject,
                };
            }
        }
        catch (Exception ex)
        {
            response = new CreateConsumerResponse
            {
                Ok = false,
                Error = ex.Message,
                RequestId = req.RequestId,
                Stream = req.Stream,
                Name = req.Name,
                Ephemeral = req.Ephemeral,
            };
        }
        Reply(msg.ReplyTo, JsonBytes(response, ControlJsonContext.Default.CreateConsumerResponse));
    }

    private void PersistNewDurable(string stream, string name, string? filter, string start, ulong ack,
        long createdMs, PushConfigDto? push = null)
    {
        ConsumerCursorStore.WriteCursorAtomic(_storage.DataDirectory, stream, name, ack);
        string path = ConsumerCursorStore.DefinitionPath(_storage.DataDirectory, stream, name);
        string dir = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(dir);
        byte[] bytes = JsonBytes(new ConsumerDefinitionDto
        {
            Stream = stream,
            Name = name,
            FilterSubject = filter,
            Start = start,
            CreatedUnixMs = createdMs,
            Push = push,
        }, ControlJsonContext.Default.ConsumerDefinitionDto);
        string tmp = Path.Combine(dir, "." + name + "." + Guid.NewGuid().ToString("N") + ".tmp");
        try
        {
            using (var fs = new FileStream(tmp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                fs.Write(bytes, 0, bytes.Length);
                fs.Flush(true);
            }
            File.Move(tmp, path, overwrite: true);
        }
        catch
        {
            try { File.Delete(tmp); } catch { }
            throw;
        }
    }

    private void HandleDelete(BellowsMessage msg)
    {
        if (!ParseJson(msg.Payload, ControlJsonContext.Default.DeleteConsumerRequest, out DeleteConsumerRequest? request))
        {
            Reply(msg.ReplyTo, JsonBytes(new DeleteConsumerResponse
            {
                Ok = false,
                Error = "invalid CONSUMER.DELETE JSON",
                RequestId = 0,
            }, ControlJsonContext.Default.DeleteConsumerResponse));
            return;
        }
        DeleteConsumerRequest req = request!;
        if (!CheckToken(req.Token is null ? [] : Encoding.UTF8.GetBytes(req.Token)))
        {
            Reply(msg.ReplyTo, JsonBytes(new DeleteConsumerResponse
            {
                Ok = false,
                Error = "unauthorized",
                RequestId = req.RequestId,
            }, ControlJsonContext.Default.DeleteConsumerResponse));
            return;
        }
        DeleteConsumerResponse response;
        try
        {
            string streamName = req.Stream ?? "";
            string name = req.Name ?? "";
            lock (_gate)
            {
                if (!_consumers.Remove((streamName, name), out ConsumerState? state))
                    throw new KeyNotFoundException($"no such consumer '{name}' on stream '{streamName}'");
                if (state.IsPush)
                {
                    if (state.DurableDirty && !state.Ephemeral)
                        FlushPushCursorLocked(state, NowMs());
                    state.PushCts?.Cancel();
                }
                if (!state.Ephemeral)
                {
                    string jsonPath = ConsumerCursorStore.DefinitionPath(_storage.DataDirectory, streamName, name);
                    string curPath = ConsumerCursorStore.CursorPath(_storage.DataDirectory, streamName, name);
                    try { File.Delete(jsonPath); } catch (FileNotFoundException) { }
                    try { File.Delete(curPath); } catch (FileNotFoundException) { }
                }
            }
            response = new DeleteConsumerResponse
            {
                Ok = true,
                RequestId = req.RequestId,
                Stream = streamName,
                Name = name,
                Deleted = true,
            };
        }
        catch (Exception ex)
        {
            response = new DeleteConsumerResponse
            {
                Ok = false,
                Error = ex.Message,
                RequestId = req.RequestId,
                Stream = req.Stream,
                Name = req.Name,
            };
        }
        Reply(msg.ReplyTo, JsonBytes(response, ControlJsonContext.Default.DeleteConsumerResponse));
    }

    // ------------------------------------------------------------------ FETCH (pull consumer)
    private async Task HandleFetchAsync(BellowsMessage msg)
    {
        bool json = msg.Payload.Length > 0 && msg.Payload[0] == (byte)'{';
        FetchArgs? args = null;
        if (json)
        {
            if (!ParseJson(msg.Payload, ControlJsonContext.Default.FetchJsonRequest, out FetchJsonRequest? req))
            {
                ReplyFetch(json, msg.ReplyTo, FetchOutcome.Fail("invalid FETCH JSON"), 0);
                return;
            }
            args = new FetchArgs
            {
                RequestId = req!.RequestId,
                Token = req.Token is null ? [] : Encoding.UTF8.GetBytes(req.Token),
                Stream = req.Stream ?? "",
                Consumer = req.Consumer ?? "",
                MaxMessages = req.MaxMessages ?? 0,
                HasAckSeq = req.AckSeq.HasValue,
                AckSeq = req.AckSeq ?? 0,
                Nack = req.Nack ?? false,
                ExpiresMs = req.ExpiresMs ?? 0,
            };
        }
        else
        {
            if (!ControlWire.TryDecodeFetchRequest(msg.Payload, out FetchRequest? req) || req is null)
            {
                ReplyFetch(false, msg.ReplyTo, FetchOutcome.Fail("malformed FETCH frame"), 0);
                return;
            }
            args = new FetchArgs
            {
                RequestId = req.RequestId,
                Token = req.Token,
                Stream = Encoding.UTF8.GetString(req.Stream),
                Consumer = Encoding.UTF8.GetString(req.Consumer),
                MaxMessages = req.MaxMessages,
                HasAckSeq = req.HasAckSeq,
                AckSeq = req.AckSeq,
                Nack = req.Nack,
                ExpiresMs = req.ExpiresMs,
            };
        }
        if (!CheckToken(args.Token))
        {
            ReplyFetch(json, msg.ReplyTo, FetchOutcome.Fail("unauthorized"), args.RequestId);
            return;
        }

        FetchOutcome outcome = FetchAttempt(args, applyAck: true);
        int expires = Math.Clamp(args.ExpiresMs, 0, 30_000);
        if (outcome.Ok && outcome.Records.Count == 0 && expires > 0)
        {
            long deadline = Environment.TickCount64 + expires;
            CancellationToken ct = _disposeCts.Token;
            while (true)
            {
                long remain = deadline - Environment.TickCount64;
                if (remain <= 0) break;
                Task wait = _runtime.WaitForAppendAsync(args.Stream, outcome.StreamLastSeq, ct).AsTask();
                Task delay = Task.Delay((int)Math.Min(remain, int.MaxValue), ct);
                Task done;
                try
                {
                    done = await Task.WhenAny(wait, delay).ConfigureAwait(false);
                    if (done == wait) await wait.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
                if (done != wait) break; // timeout (or canceled delay)
                FetchOutcome again = FetchAttempt(args, applyAck: false);
                outcome = again;
                if (!outcome.Ok || outcome.Records.Count > 0) break;
            }
        }

        int published = 0;
        if (Interlocked.CompareExchange(ref published, 1, 0) != 0) return; // publish exactly once
        ReplyFetch(json, msg.ReplyTo, outcome, args.RequestId);
    }

    private void ReplyFetch(bool json, string? replyTo, FetchOutcome outcome, ulong requestId)
    {
        if (json)
        {
            var response = new FetchJsonResponse
            {
                Ok = outcome.Ok,
                Error = outcome.Error,
                RequestId = requestId,
                AckSeq = outcome.AckSeq,
                LeaseFrom = outcome.LeaseFrom,
                LeaseTo = outcome.LeaseTo,
                LeaseDeadlineUnixMs = outcome.LeaseDeadlineUnixMs,
                Redelivered = outcome.Redelivered,
                More = outcome.More,
                Skipped = outcome.Skipped,
            };
            if (outcome.Ok)
            {
                foreach (FetchRecordWire rec in outcome.Records)
                {
                    response.Records.Add(new FetchJsonRecord
                    {
                        Seq = rec.Seq,
                        TimestampUnixMs = rec.TimestampUnixMs,
                        Subject = Encoding.UTF8.GetString(rec.Subject),
                        ReplyTo = rec.ReplyTo.Length == 0 ? null : Encoding.UTF8.GetString(rec.ReplyTo),
                        Flags = rec.Flags,
                        Redelivered = rec.Redelivered,
                        Payload = Convert.ToBase64String(rec.Payload),
                    });
                }
            }
            Reply(replyTo, JsonBytes(response, ControlJsonContext.Default.FetchJsonResponse));
            return;
        }
        FetchReply wire = new()
        {
            Ok = outcome.Ok,
            Error = outcome.Error,
            RequestId = requestId,
            AckSeq = outcome.AckSeq,
            LeaseFrom = outcome.LeaseFrom,
            LeaseTo = outcome.LeaseTo,
            LeaseDeadlineUnixMs = outcome.LeaseDeadlineUnixMs,
            Redelivered = outcome.Redelivered,
            More = outcome.More,
            Skipped = outcome.Skipped,
            Records = outcome.Ok ? outcome.Records : [],
        };
        Reply(replyTo, ControlWire.EncodeFetchReply(wire));
    }

    private FetchOutcome FetchAttempt(FetchArgs args, bool applyAck)
    {
        if (!_runtime.TryGetStreamIndex(args.Stream, out int streamIndex))
            return FetchOutcome.Fail($"unknown stream '{args.Stream}'");
        lock (_gate)
        {
            if (!_consumers.TryGetValue((args.Stream, args.Consumer), out ConsumerState? c))
                return FetchOutcome.Fail($"no such consumer '{args.Consumer}' on stream '{args.Stream}'");
            long nowMs = NowMs();
            c.LastActivityUnixMs = nowMs;
            StreamLog log = _runtime.Streams[streamIndex];
            ulong floor = log.FirstSeq - 1;
            ulong skipped = 0;
            bool ackChanged = false;
            if (c.AckSeq < floor)
            {
                skipped += floor - c.AckSeq;
                c.AckSeq = floor;
                ackChanged = true;
            }

            bool redeliver = false;
            if (applyAck)
            {
                bool wasLeaseActive = c.LeaseActive;
                if (c.RedeliverPending)
                {
                    redeliver = true;
                    c.RedeliverPending = false;
                    c.LeaseActive = false;
                }
                if (wasLeaseActive && nowMs >= c.LeaseDeadlineUnixMs)
                {
                    redeliver = true;
                    c.LeaseActive = false;
                }
                if (c.LeaseActive || wasLeaseActive)
                {
                    if (args.Nack)
                    {
                        redeliver = true;
                        c.LeaseActive = false;
                    }
                    else if (args.HasAckSeq)
                    {
                        ulong target = Math.Min(args.AckSeq, log.LastSeq);
                        if (target < floor) target = floor;
                        if (target > c.AckSeq)
                        {
                            c.AckSeq = target;
                            ackChanged = true;
                        }
                        if (c.LeaseActive)
                        {
                            if (c.AckSeq >= c.LeaseTo)
                                c.LeaseActive = false;
                            else
                            {
                                redeliver = true;
                                c.LeaseActive = false;
                            }
                        }
                    }
                    else
                    {
                        // Fetch again without ack/nack while a lease is outstanding: redeliver.
                        redeliver = true;
                        c.LeaseActive = false;
                    }
                }
                else if (args.Nack)
                {
                    redeliver = true;
                }
                else if (args.HasAckSeq)
                {
                    ulong target = Math.Min(args.AckSeq, log.LastSeq);
                    if (target < floor) target = floor;
                    if (target > c.AckSeq)
                    {
                        c.AckSeq = target;
                        ackChanged = true;
                    }
                }
            }
            else if (c.RedeliverPending)
            {
                redeliver = true;
                c.RedeliverPending = false;
            }

            int maxMessages = args.MaxMessages <= 0 ? 100 : Math.Min(args.MaxMessages, 10_000);
            ulong startSeq = c.AckSeq + 1;
            ulong consumedThrough = c.AckSeq;
            var records = new List<FetchRecordWire>();
            if (startSeq <= log.LastSeq)
            {
                for (ulong seq = startSeq; seq <= log.LastSeq && records.Count < maxMessages; seq++)
                {
                    StreamRecord? rec = log.ReadRecordAt(seq);
                    consumedThrough = seq;
                    if (rec is null) continue;
                    if (c.FilterSubject is string filter && !SubjectPatterns.Matches(filter, rec.SubjectText))
                        continue;
                    records.Add(new FetchRecordWire
                    {
                        Seq = rec.Seq,
                        TimestampUnixMs = rec.TimestampUnixMs,
                        Subject = rec.Subject,
                        ReplyTo = rec.ReplyTo,
                        Payload = rec.Payload,
                        Flags = rec.Flags,
                        Redelivered = redeliver,
                    });
                }
            }

            skipped += c.PendingSkipped;
            c.PendingSkipped = 0;

            if (records.Count == 0)
            {
                if (consumedThrough > c.AckSeq)
                {
                    c.AckSeq = consumedThrough; // only filter-skipped records were consumed
                    ackChanged = true;
                }
                if (ackChanged) PersistCursorLocked(c);
                return new FetchOutcome
                {
                    Ok = true,
                    StreamName = args.Stream,
                    AckSeq = c.AckSeq,
                    Skipped = skipped,
                    StreamLastSeq = log.LastSeq,
                };
            }

            ulong leaseFrom = startSeq;
            ulong leaseTo = consumedThrough;
            long deadline = nowMs + _leaseMs;
            c.LeaseActive = true;
            c.LeaseFrom = leaseFrom;
            c.LeaseTo = leaseTo;
            c.LeaseDeadlineUnixMs = deadline;
            if (ackChanged) PersistCursorLocked(c);
            return new FetchOutcome
            {
                Ok = true,
                StreamName = args.Stream,
                AckSeq = c.AckSeq,
                LeaseFrom = leaseFrom,
                LeaseTo = leaseTo,
                LeaseDeadlineUnixMs = deadline,
                Redelivered = redeliver,
                More = consumedThrough < log.LastSeq,
                Skipped = skipped,
                StreamLastSeq = log.LastSeq,
                Records = records,
            };
        }
    }

    private void PersistCursorLocked(ConsumerState c)
    {
        if (c.Ephemeral) return;
        try
        {
            ulong value = c.IsPush ? c.AckFloor : c.AckSeq;
            ConsumerCursorStore.WriteCursorAtomic(_storage.DataDirectory, c.Stream, c.Name, value);
        }
        catch (IOException)
        {
        }
    }

    // ------------------------------------------------------------------ PUB (confirmed publish)
    private async Task HandlePubAsync(BellowsMessage msg)
    {
        if (!ControlWire.TryDecodePubRequest(msg.Payload, out PubRequest? req) || req is null)
        {
            Reply(msg.ReplyTo, ControlWire.EncodePubReply(new PubReply
            {
                Ok = false,
                Error = "malformed PUB frame",
                RequestId = 0,
            }));
            return;
        }
        if (!CheckToken(req.Token))
        {
            Reply(msg.ReplyTo, ControlWire.EncodePubReply(new PubReply
            {
                Ok = false,
                Error = "unauthorized",
                RequestId = req.RequestId,
            }));
            return;
        }
        string streamName = Encoding.UTF8.GetString(req.Stream);
        PubResult result;
        if (!_runtime.TryGetStreamIndex(streamName, out int streamIndex))
        {
            result = new PubResult(false, 0, false, false, $"unknown stream '{streamName}'");
        }
        else
        {
            result = await _runtime.PublishConfirmed(streamIndex, req.Subject, req.ReplyTo, req.Payload,
                req.MsgId, req.Sync).ConfigureAwait(false);
        }
        Reply(msg.ReplyTo, ControlWire.EncodePubReply(new PubReply
        {
            Ok = result.Ok,
            Seq = result.Seq,
            Synced = result.Synced,
            Deduplicated = result.Deduplicated,
            Error = result.Error,
            RequestId = req.RequestId,
        }));
    }

    // ------------------------------------------------------------------ ACK (pull cursor / push ack)
    private void HandleAck(BellowsMessage msg)
    {
        if (!ControlWire.TryDecodeAckRequest(msg.Payload, out AckRequest? req) || req is null)
            return;
        if (!CheckToken(req.Token)) return;
        string streamName = Encoding.UTF8.GetString(req.Stream);
        string consumerName = Encoding.UTF8.GetString(req.Consumer);
        if (!_runtime.TryGetStreamIndex(streamName, out int streamIndex)) return;
        lock (_gate)
        {
            if (!_consumers.TryGetValue((streamName, consumerName), out ConsumerState? c)) return;
            long nowMs = NowMs();
            c.LastActivityUnixMs = nowMs;
            if (c.IsPush)
            {
                if (c.AckNone) return;
                if (req.Nack)
                {
                    if (c.InFlight.TryGetValue(req.Seq, out InFlightEntry? nakEntry))
                        nakEntry.LastDeliveredMs = long.MinValue / 4; // force overdue redelivery next pump pass
                }
                else if (c.InFlight.Remove(req.Seq, out InFlightEntry? acked))
                {
                    c.InFlightBytes -= acked.PayloadLen;
                    AdvancePushAckFloorLocked(c, nowMs);
                }
                c.PushSignal.Advance(++c.WakeSeq);
                return;
            }
            StreamLog log = _runtime.Streams[streamIndex];
            if (req.Nack)
            {
                c.RedeliverPending = true;
                c.LeaseActive = false;
                return;
            }
            ulong floor = log.FirstSeq - 1;
            ulong target = Math.Min(req.Seq, log.LastSeq);
            if (target < floor) target = floor;
            if (target > c.AckSeq)
            {
                c.AckSeq = target;
                if (c.LeaseActive && c.AckSeq >= c.LeaseTo)
                    c.LeaseActive = false;
                PersistCursorLocked(c);
            }
            else if (c.LeaseActive && c.AckSeq >= c.LeaseTo)
            {
                c.LeaseActive = false;
            }
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        lock (_gate)
        {
            long nowMs = NowMs();
            foreach (ConsumerState c in _consumers.Values)
            {
                if (!c.IsPush) continue;
                if (c.DurableDirty && !c.Ephemeral)
                    FlushPushCursorLocked(c, nowMs);
                c.PushCts?.Cancel();
            }
        }
        try { _disposeCts.Cancel(); } catch { }
        try { _reaperTask.Wait(TimeSpan.FromSeconds(1)); } catch { }
    }

    // ------------------------------------------------------------------ push consumers
    private sealed record PushSpec(string DeliverSubject, int MaxInFlight, int MaxInFlightBytes,
        long AckWaitMs, int MaxDeliveries, bool AckNone);

    private static PushSpec ValidatePushSpec(PushConfigDto p)
    {
        string deliver = p.DeliverSubject ?? "";
        if (deliver.Length == 0)
            throw new ArgumentException("push.deliverSubject must not be empty");
        string[] tokens = SubjectPatterns.Validate(deliver);
        foreach (string token in tokens)
            if (token is "*" or ">")
                throw new ArgumentException("push.deliverSubject must be a concrete subject (no wildcards)");
        int maxInFlight = p.MaxInFlight ?? 64;
        if (maxInFlight <= 0)
            throw new ArgumentException("push.maxInFlight must be > 0");
        int maxBytes = p.MaxInFlightBytes ?? 1_048_576;
        if (maxBytes <= 0)
            throw new ArgumentException("push.maxInFlightBytes must be > 0");
        int ackWait = p.AckWaitMs ?? 30_000;
        if (ackWait <= 0)
            throw new ArgumentException("push.ackWaitMs must be > 0");
        int maxDeliveries = p.MaxDeliveries ?? 0;
        if (maxDeliveries < 0)
            throw new ArgumentException("push.maxDeliveries must be >= 0");
        string policy = string.IsNullOrEmpty(p.AckPolicy) ? "explicit" : p.AckPolicy;
        if (policy is not ("explicit" or "none"))
            throw new ArgumentException($"push.ackPolicy must be 'explicit' or 'none' (got '{policy}')");
        return new PushSpec(deliver, maxInFlight, maxBytes, ackWait, maxDeliveries, policy == "none");
    }

    private void StartLoadedPushConsumers()
    {
        lock (_gate)
        {
            foreach (ConsumerState c in _consumers.Values)
                if (c.IsPush) StartPushLoopLocked(c);
        }
    }

    private void StartPushLoopLocked(ConsumerState c)
    {
        if (c.PushCts is not null) return;
        var cts = new CancellationTokenSource();
        c.PushCts = cts;
        c.PushTask = Task.Run(() => PushLoopAsync(c, cts.Token));
    }

    private void AdvancePushAckFloorLocked(ConsumerState c, long nowMs)
    {
        ulong before = c.AckFloor;
        while (c.AckFloor < c.PumpCursor && !c.InFlight.ContainsKey(c.AckFloor + 1))
            c.AckFloor++;
        if (c.AckFloor != before && !c.Ephemeral)
        {
            c.DurableDirty = true;
            if (nowMs - c.LastPersistMs >= 100)
                FlushPushCursorLocked(c, nowMs);
        }
    }

    private void FlushPushCursorLocked(ConsumerState c, long nowMs)
    {
        if (c.Ephemeral || !c.IsPush) return;
        PersistCursorLocked(c);
        c.DurableDirty = false;
        c.LastPersistMs = nowMs;
    }

    private PushEnvelope BuildPushEnvelope(ConsumerState c, StreamRecord rec, bool redelivered, int attempts)
    {
        return new PushEnvelope
        {
            Redelivered = redelivered,
            Seq = rec.Seq,
            TimestampUnixMs = rec.TimestampUnixMs,
            Attempts = (uint)Math.Max(1, attempts),
            RecordFlags = rec.Flags,
            Stream = c.Stream,
            Consumer = c.Name,
            Subject = rec.SubjectText,
            ReplyTo = rec.ReplyTo.Length == 0 ? null : rec.ReplyToText,
            Payload = rec.Payload,
        };
    }

    private async Task PushLoopAsync(ConsumerState c, CancellationToken ct)
    {
        string ackSubject = _runtime.Config.ApiPrefix + "ACK";
        try
        {
            while (!ct.IsCancellationRequested)
            {
                long nowMs = NowMs();
                ulong waitLastSeq = 0;
                ulong wakeSnapshot = 0;
                int waitMs = 50;
                lock (_gate)
                {
                    if (!_consumers.TryGetValue((c.Stream, c.Name), out ConsumerState? current) ||
                        !ReferenceEquals(current, c))
                        break;
                    if (!_runtime.TryGetStreamIndex(c.Stream, out int streamIndex))
                        break;
                    StreamLog log = _runtime.Streams[streamIndex];
                    string deliverSubject = c.DeliverSubject!;

                    // 1. overdue redeliveries / maxDeliveries parking
                    List<ulong>? overdue = null;
                    foreach (var kv in c.InFlight)
                    {
                        if (nowMs - kv.Value.LastDeliveredMs >= c.AckWaitMs)
                            (overdue ??= []).Add(kv.Key);
                    }
                    if (overdue is not null)
                    {
                        overdue.Sort();
                        foreach (ulong seq in overdue)
                        {
                            if (!c.InFlight.TryGetValue(seq, out InFlightEntry? entry)) continue;
                            if (c.MaxDeliveries > 0 && entry.Attempts >= c.MaxDeliveries)
                            {
                                c.InFlight.Remove(seq);
                                c.InFlightBytes -= entry.PayloadLen;
                                c.PushParked++;
                                AdvancePushAckFloorLocked(c, nowMs);
                                continue;
                            }
                            StreamRecord? rec = log.ReadRecordAt(seq);
                            if (rec is null)
                            {
                                c.InFlight.Remove(seq);
                                c.InFlightBytes -= entry.PayloadLen;
                                AdvancePushAckFloorLocked(c, nowMs);
                                continue;
                            }
                            entry.Attempts++;
                            entry.LastDeliveredMs = nowMs;
                            byte[] env = ControlWire.EncodePushEnvelope(
                                BuildPushEnvelope(c, rec, redelivered: true, entry.Attempts));
                            try
                            {
                                BellowsClient? cli = _client;
                                if (cli is not null)
                                    cli.PublishInline(deliverSubject, env, replyTo: ackSubject);
                            }
                            catch
                            {
                                // link down: entry stays in flight and will retry on a later tick
                            }
                        }
                    }

                    // 2. new deliveries inside the bounded window
                    int burst = 0;
                    int burstLimit = c.AckNone ? c.MaxInFlight : int.MaxValue;
                    while (c.PumpCursor < log.LastSeq && burst < burstLimit)
                    {
                        if (!c.AckNone && (c.InFlight.Count >= c.MaxInFlight || c.InFlightBytes >= c.MaxInFlightBytes))
                            break;
                        ulong next = c.PumpCursor + 1;
                        StreamRecord? rec = log.ReadRecordAt(next);
                        if (rec is null)
                        {
                            c.PumpCursor = next;
                            continue;
                        }
                        if (c.FilterSubject is string filter && !SubjectPatterns.Matches(filter, rec.SubjectText))
                        {
                            c.PumpCursor = next;
                            continue;
                        }
                        if (!c.AckNone && c.InFlight.Count > 0 &&
                            c.InFlightBytes + rec.Payload.Length > c.MaxInFlightBytes)
                            break;
                        byte[] env = ControlWire.EncodePushEnvelope(
                            BuildPushEnvelope(c, rec, redelivered: false, attempts: 1));
                        bool published = false;
                        try
                        {
                            BellowsClient? cli = _client;
                            if (cli is not null)
                            {
                                cli.PublishInline(deliverSubject, env, replyTo: ackSubject);
                                published = true;
                            }
                        }
                        catch
                        {
                            published = false;
                        }
                        if (!published) break;
                        c.PumpCursor = next;
                        burst++;
                        c.LastActivityUnixMs = nowMs;
                        if (c.AckNone)
                        {
                            c.AckFloor = c.PumpCursor;
                            if (!c.Ephemeral)
                            {
                                c.DurableDirty = true;
                                if (nowMs - c.LastPersistMs >= 100)
                                    FlushPushCursorLocked(c, nowMs);
                            }
                        }
                        else
                        {
                            c.InFlight[next] = new InFlightEntry
                            {
                                LastDeliveredMs = nowMs,
                                Attempts = 1,
                                PayloadLen = rec.Payload.Length,
                            };
                            c.InFlightBytes += rec.Payload.Length;
                        }
                    }
                    AdvancePushAckFloorLocked(c, nowMs);
                    if (c.DurableDirty && nowMs - c.LastPersistMs >= 100)
                        FlushPushCursorLocked(c, nowMs);

                    waitLastSeq = log.LastSeq;
                    wakeSnapshot = c.WakeSeq;
                    long nextDue = long.MaxValue;
                    foreach (var kv in c.InFlight)
                    {
                        long due = kv.Value.LastDeliveredMs + c.AckWaitMs;
                        if (due < nextDue) nextDue = due;
                    }
                    waitMs = 50;
                    if (nextDue != long.MaxValue)
                    {
                        long remain = nextDue - nowMs;
                        waitMs = (int)Math.Clamp(remain, 1, 50);
                    }
                    if (c.AckNone && burst >= burstLimit) waitMs = 1;
                }

                try
                {
                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    Task delay = Task.Delay(waitMs, linked.Token);
                    Task appendWait = _runtime.WaitForAppendAsync(c.Stream, waitLastSeq, linked.Token).AsTask();
                    Task wakeWait = c.PushSignal.WaitAsync(wakeSnapshot, linked.Token);
                    await Task.WhenAny(delay, appendWait, wakeWait).ConfigureAwait(false);
                    linked.Cancel();
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch
        {
            // push pump stops on unexpected fault; API state remains queryable
        }
    }
}
