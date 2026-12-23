using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Bellows.Client;
using Bellows.Streams.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;
using Bellows.Streams.Wire;

string command = args.Length > 0 ? args[0] : "";
if (args.Length == 0)
{
    PrintUsage();
    return 2;
}
if (command is "--version" or "version")
{
    string info = typeof(Program).Assembly
                      .GetCustomAttribute<System.Reflection.AssemblyInformationalVersionAttribute>()?.InformationalVersion
                  ?? typeof(Program).Assembly.GetName().Version?.ToString(3) ?? "dev";
    Console.WriteLine($"bstreams {info} ({RuntimeInformation.RuntimeIdentifier})");
    return 0;
}

ParsedArgs parsed;
try
{
    parsed = ParseArgs(args[1..]);
}
catch (UsageException ex)
{
    Console.Error.WriteLine($"bstreams {command}: {ex.Message}");
    return 2;
}

try
{
    return command switch
    {
        "serve" => await ServeAsync(parsed),
        "info" => await InfoAsync(parsed),
        "pub" => await PubAsync(parsed),
        "tail" => await TailAsync(parsed),
        "consumers" => await ConsumersAsync(parsed),
        _ => Usage(),
    };
}
catch (UsageException ex)
{
    Console.Error.WriteLine($"bstreams {command}: {ex.Message}");
    return 2;
}
catch (StreamsConfigException ex)
{
    Console.Error.WriteLine($"bstreams {command}: {ex.Message}");
    return 2;
}
catch (DataDirectoryLockedException ex)
{
    Console.Error.WriteLine($"bstreams {command}: {ex.Message}");
    return 3;
}
catch (Exception ex) when (ex is StreamsApiException)
{
    Console.Error.WriteLine($"bstreams {command}: {ex.Message}");
    return 1;
}
catch (Exception ex) when (ex is SocketException or OperationCanceledException or TimeoutException
                               or ConnectionClosedException)
{
    Console.Error.WriteLine($"bstreams {command}: cannot reach broker — {ex.Message}");
    return 2;
}
catch (Exception ex)
{
    Console.Error.WriteLine($"bstreams {command}: fatal — {ex}");
    return 1;
}

static int Usage()
{
    PrintUsage();
    return 2;
}

static void PrintUsage()
{
    Console.WriteLine("""
        bstreams — Bellows Streams CLI (BWP sidecar + admin helpers)
          bstreams --version | version
          bstreams serve    --data <dir> --connect host:port [--config streams.json]
                            [--token T] [--api-token T] [--api-prefix P] [--sync-ms N]
                            [--segment-bytes N] [--lease-ms N] [--ephemeral-ms N]
          bstreams info     [--connect host:port] [--token T] [--api-token T] [--api-prefix P]
          bstreams pub      SUBJECT [PAYLOAD...] [--subject S] [--payload P] [--payload-file F]
                            [--stream NAME] [--reply-to R] [--msg-id N] [--sync]
                            [--connect host:port] [--token T] [--api-token T] [--api-prefix P]
          bstreams tail     --stream NAME [--consumer N] [--start first|last|seq:N]
                            [--filter PATTERN] [--count N] [--durable] [--long-poll-ms N]
                            [--push-deliver SUBJECT] [--max-in-flight N] [--max-in-flight-bytes N]
                            [--ack-wait-ms N] [--max-deliveries N] [--ack-policy explicit|none]
                            [--delay-ms N]
                            [--connect host:port] [--token T] [--api-token T] [--api-prefix P]
          bstreams consumers [--connect host:port] [--token T] [--api-token T] [--api-prefix P]

        Flag > env (BSTREAMS_*) > default. Exit codes: 0 drain/success, 1 fatal, 2 usage/config/
        unreachable, 3 data-directory lock held.
        """);
}

// ---------------------------------------------------------------------------- arg parsing

static ParsedArgs ParseArgs(string[] argv)
{
    HashSet<string> booleanFlags = ["sync", "durable", "pretty"];
    var map = new Dictionary<string, string?>(StringComparer.Ordinal) { ["__bool__"] = "" };
    var positional = new List<string>();
    for (int i = 0; i < argv.Length; i++)
    {
        string arg = argv[i];
        if (arg.StartsWith("--", StringComparison.Ordinal))
        {
            string body = arg[2..];
            string key;
            string? value;
            int eq = body.IndexOf('=');
            if (eq >= 0)
            {
                key = body[..eq];
                value = body[(eq + 1)..];
            }
            else
            {
                key = body;
                if (booleanFlags.Contains(key))
                {
                    value = "1";
                }
                else if (i + 1 < argv.Length && !argv[i + 1].StartsWith("--", StringComparison.Ordinal))
                {
                    value = argv[++i];
                }
                else
                {
                    value = "";
                }
            }
            map[key] = value;
        }
        else
        {
            positional.Add(arg);
        }
    }
    var flags = new Dictionary<string, string?>(StringComparer.Ordinal);
    foreach ((string k, string? v) in map)
        if (k != "__bool__") flags[k] = v;
    return new ParsedArgs(flags, positional);
}

static string? Flag(ParsedArgs parsed, string name, string? defaultValue = null)
{
    if (parsed.Flags.TryGetValue(name, out string? v) && v is not null)
        return v;
    string envKey = "BSTREAMS_" + name.ToUpperInvariant().Replace('-', '_');
    string? env = Environment.GetEnvironmentVariable(envKey);
    if (!string.IsNullOrEmpty(env)) return env;
    return defaultValue;
}

static string Required(ParsedArgs parsed, string name)
{
    string? v = Flag(parsed, name);
    if (string.IsNullOrEmpty(v))
        throw new UsageException($"--{name} is required (or BSTREAMS_{name.ToUpperInvariant().Replace('-', '_')})");
    return v;
}

static bool BoolFlag(ParsedArgs parsed, string name)
{
    string? flag = parsed.Flags.TryGetValue(name, out string? v) ? v : null;
    if (flag is not null)
        return flag is "" or "1" or "true" or "yes";
    string envKey = "BSTREAMS_" + name.ToUpperInvariant().Replace('-', '_');
    string? env = Environment.GetEnvironmentVariable(envKey);
    return env is "1" or "true" or "yes";
}

static int IntFlag(ParsedArgs parsed, string name, int defaultValue)
{
    string? v = Flag(parsed, name);
    if (string.IsNullOrEmpty(v)) return defaultValue;
    if (!int.TryParse(v, NumberStyles.Integer, CultureInfo.InvariantCulture, out int n))
        throw new UsageException($"--{name}: invalid integer '{v}'");
    return n;
}

static ulong? UlongFlag(ParsedArgs parsed, string name)
{
    string? v = Flag(parsed, name);
    if (string.IsNullOrEmpty(v)) return null;
    if (!ulong.TryParse(v, NumberStyles.None, CultureInfo.InvariantCulture, out ulong n))
        throw new UsageException($"--{name}: invalid integer '{v}'");
    return n;
}

static IPEndPoint ParseEndpoint(string connect)
{
    if (!IPEndPoint.TryParse(connect, out IPEndPoint? endpoint))
        throw new UsageException($"invalid --connect endpoint '{connect}' (expected host:port)");
    return endpoint;
}

static string ApiPrefix(ParsedArgs parsed) => Flag(parsed, "api-prefix") ?? "$STREAM.";

static async Task CloseClientAsync(BellowsClient client)
{
    try { client.Close("bstreams cli done"); } catch { }
    await client.DisposeAsync().ConfigureAwait(false);
}

static async Task<(BellowsClient Client, StreamsClient Streams)> ConnectStreamsAsync(ParsedArgs parsed)
{
    IPEndPoint endpoint = ParseEndpoint(Flag(parsed, "connect") ?? "127.0.0.1:4222");
    string? token = Flag(parsed, "token");
    string? apiToken = Flag(parsed, "api-token");
    BellowsClient client = await BellowsClient.ConnectAsync(endpoint, new ClientOptions
    {
        ClientId = "bstreams-cli",
        Token = token,
        ConnectTimeout = TimeSpan.FromSeconds(5),
        RequestTimeout = TimeSpan.FromSeconds(5),
    }).ConfigureAwait(false);
    var streams = new StreamsClient(client, new StreamsClientOptions
    {
        ApiPrefix = ApiPrefix(parsed),
        ApiToken = apiToken,
        ConnectTimeout = TimeSpan.FromSeconds(5),
        RequestTimeout = TimeSpan.FromSeconds(5),
    });
    return (client, streams);
}

// ---------------------------------------------------------------------------- serve

static async Task<int> ServeAsync(ParsedArgs parsed)
{
    string dataDir = Required(parsed, "data");
    string connect = Flag(parsed, "connect") ?? "127.0.0.1:4222";
    IPEndPoint endpoint = ParseEndpoint(connect);
    string? token = Flag(parsed, "token");
    string? apiToken = Flag(parsed, "api-token");
    string? configPath = Flag(parsed, "config");

    StreamsConfig config = configPath is null ? StreamsConfig.Default : StreamsConfig.LoadFile(configPath);
    string? apiPrefixOverride = Flag(parsed, "api-prefix");
    int? syncMsOverride = Flag(parsed, "sync-ms") is not null ? IntFlag(parsed, "sync-ms", 0) : null;
    int? segmentBytesOverride = Flag(parsed, "segment-bytes") is not null ? IntFlag(parsed, "segment-bytes", 0) : null;
    if (apiPrefixOverride is not null || syncMsOverride is not null || segmentBytesOverride is not null)
    {
        config = StreamsConfig.Create(
            apiPrefixOverride ?? config.ApiPrefix,
            segmentBytesOverride ?? config.SegmentBytes,
            syncMsOverride ?? config.SyncMs,
            config.Streams);
    }

    var storageOptions = new StorageOptions { SegmentBytes = config.SegmentBytes };
    StreamStorage storage;
    try
    {
        storage = StreamStorage.Open(dataDir, storageOptions);
    }
    catch (DataDirectoryLockedException)
    {
        throw;
    }
    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
    {
        throw new StreamsConfigException($"cannot open data directory '{dataDir}': {ex.Message}", ex);
    }

    var runtimeOptions = new StreamsRuntimeOptions
    {
        ApiToken = apiToken,
        ConsumerLeaseDuration = TimeSpan.FromMilliseconds(Math.Max(1, IntFlag(parsed, "lease-ms", 30_000))),
        EphemeralConsumerTimeout = TimeSpan.FromMilliseconds(Math.Max(1, IntFlag(parsed, "ephemeral-ms", 60_000))),
    };

    var cts = new CancellationTokenSource();
    using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
    {
        ctx.Cancel = true;
        cts.Cancel();
    });
    using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, ctx =>
    {
        ctx.Cancel = true;
        cts.Cancel();
    });

    StreamsRuntime? runtime = null;
    BellowsClient? client = null;
    try
    {
        // Engine/disk recovery starts before the broker dial so the log is usable even while the
        // broker is briefly unreachable; AutoReconnect handles later link loss/gap markers.
        runtime = new StreamsRuntime(config, storage, runtimeOptions);
        while (!cts.IsCancellationRequested && client is null)
        {
            try
            {
                ClientOptions options = runtime.BindClientOptions(new ClientOptions
                {
                    ClientId = "bstreams-serve",
                    Token = token,
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    RequestTimeout = TimeSpan.FromSeconds(5),
                    ReconnectBackoff = TimeSpan.FromMilliseconds(100),
                    ReconnectMaxBackoff = TimeSpan.FromSeconds(1),
                });
                BellowsClient candidate = await BellowsClient.ConnectAsync(endpoint, options).ConfigureAwait(false);
                try
                {
                    await runtime.AttachClientAsync(candidate, cts.Token).ConfigureAwait(false);
                    client = candidate;
                }
                catch
                {
                    await candidate.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception)
            {
                try
                {
                    await Task.Delay(200, cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
        if (client is not null)
        {
            Console.WriteLine($"bstreams serve: connected to {endpoint}");
            Console.Out.Flush();
            try
            {
                await Task.Delay(Timeout.Infinite, cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
        return 0;
    }
    finally
    {
        if (client is not null)
        {
            try { client.Close("bstreams stopped"); } catch { }
            await client.DisposeAsync().ConfigureAwait(false);
        }
        runtime?.Dispose();
        storage.Dispose();
    }
}

// ---------------------------------------------------------------------------- info / consumers

static async Task<int> InfoAsync(ParsedArgs parsed)
{
    (BellowsClient client, StreamsClient streams) = await ConnectStreamsAsync(parsed);
    try
    {
        InfoResponse info = await streams.InfoAsync().ConfigureAwait(false);
        await WriteJsonAsync(info, ControlJsonContext.Default.InfoResponse, parsed).ConfigureAwait(false);
        return 0;
    }
    finally
    {
        await CloseClientAsync(client).ConfigureAwait(false);
    }
}

static async Task<int> ConsumersAsync(ParsedArgs parsed)
{
    (BellowsClient client, StreamsClient streams) = await ConnectStreamsAsync(parsed);
    try
    {
        InfoResponse info = await streams.InfoAsync().ConfigureAwait(false);
        var response = new ConsumerListResponse { Ok = true, Consumers = info.Consumers };
        await WriteJsonAsync(response, ControlJsonContext.Default.ConsumerListResponse, parsed).ConfigureAwait(false);
        return 0;
    }
    finally
    {
        await CloseClientAsync(client).ConfigureAwait(false);
    }
}

static async Task WriteJsonAsync<T>(T value, System.Text.Json.Serialization.Metadata.JsonTypeInfo<T> info,
    ParsedArgs parsed)
{
    using var ms = new MemoryStream();
    using (var writer = new Utf8JsonWriter(ms, new JsonWriterOptions { Indented = BoolFlag(parsed, "pretty") }))
        JsonSerializer.Serialize(writer, value, info);
    Console.WriteLine(Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length));
    await Console.Out.FlushAsync().ConfigureAwait(false);
}

// ---------------------------------------------------------------------------- pub

static async Task<int> PubAsync(ParsedArgs parsed)
{
    string subject = Flag(parsed, "subject") ?? (parsed.Positional.Count > 0 ? parsed.Positional[0] : "");
    if (string.IsNullOrEmpty(subject))
        throw new UsageException("pub requires a subject (positional or --subject)");
    string? payloadFile = Flag(parsed, "payload-file");
    string payloadText = Flag(parsed, "payload") ?? (parsed.Positional.Count > 1 ? parsed.Positional[1] : "");
    byte[] payload = payloadFile is not null ? File.ReadAllBytes(payloadFile) : Encoding.UTF8.GetBytes(payloadText);
    string? replyTo = Flag(parsed, "reply-to");
    string? stream = Flag(parsed, "stream");

    (BellowsClient client, StreamsClient streams) = await ConnectStreamsAsync(parsed);
    try
    {
        if (stream is not null)
        {
            bool sync = BoolFlag(parsed, "sync");
            ulong msgId = UlongFlag(parsed, "msg-id") ?? 0;
            PubReply reply = await streams.PublishAsync(stream, subject, payload,
                replyTo is null ? ReadOnlySpan<byte>.Empty : Encoding.UTF8.GetBytes(replyTo),
                sync, msgId).ConfigureAwait(false);
            Console.WriteLine(reply.Seq.ToString(CultureInfo.InvariantCulture));
            return 0;
        }
        client.Publish(subject, payload, replyTo);
        return 0;
    }
    finally
    {
        await CloseClientAsync(client).ConfigureAwait(false);
    }
}

// ---------------------------------------------------------------------------- tail

static async Task<int> TailAsync(ParsedArgs parsed)
{
    string stream = Required(parsed, "stream");
    bool durable = BoolFlag(parsed, "durable");
    string consumer = Flag(parsed, "consumer") ?? $"tail-{Environment.ProcessId}-{Guid.NewGuid().ToString("N")[..8]}";
    string start = Flag(parsed, "start") ?? "first";
    string? filter = Flag(parsed, "filter");
    int count = IntFlag(parsed, "count", 0);
    int delayMs = IntFlag(parsed, "delay-ms", 0);
    string? pushDeliver = Flag(parsed, "push-deliver");
    int longPollMs = IntFlag(parsed, "long-poll-ms", 1000);

    PushConfigDto? pushConfig = pushDeliver is null
        ? null
        : new PushConfigDto
        {
            DeliverSubject = pushDeliver,
            MaxInFlight = IntFlag(parsed, "max-in-flight", 64),
            MaxInFlightBytes = IntFlag(parsed, "max-in-flight-bytes", 1_048_576),
            AckWaitMs = IntFlag(parsed, "ack-wait-ms", 30_000),
            MaxDeliveries = IntFlag(parsed, "max-deliveries", 0),
            AckPolicy = Flag(parsed, "ack-policy") ?? "explicit",
        };

    var cts = new CancellationTokenSource();
    using var sigterm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
    {
        ctx.Cancel = true;
        cts.Cancel();
    });
    using var sigint = PosixSignalRegistration.Create(PosixSignal.SIGINT, ctx =>
    {
        ctx.Cancel = true;
        cts.Cancel();
    });

    (BellowsClient client, StreamsClient streams) = await ConnectStreamsAsync(parsed);
    bool exists = false;
    try
    {
        if (pushDeliver is not null)
        {
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int seen = 0;
            using IDisposable sub = streams.SubscribePush(pushDeliver, async env =>
            {
                Console.WriteLine($"seq={env.Seq} subject={env.Subject} redelivered={Lower(env.Redelivered)} attempts={env.Attempts} payload={Encoding.UTF8.GetString(env.Payload)}");
                await Console.Out.FlushAsync().ConfigureAwait(false);
                if (delayMs > 0)
                    await Task.Delay(delayMs, cts.Token).ConfigureAwait(false);
                if (count > 0 && Interlocked.Increment(ref seen) >= count)
                    done.TrySetResult();
            });
            await streams.PingAsync(cts.Token).ConfigureAwait(false);
            try
            {
                await streams.CreateConsumerAsync(stream, consumer, ephemeral: !durable, filterSubject: filter,
                    start: start, push: pushConfig, ct: cts.Token).ConfigureAwait(false);
            }
            catch (StreamsApiException ex) when (durable && ex.Message.Contains("already exists", StringComparison.Ordinal))
            {
                // resuming an existing durable consumer
            }
            exists = true;
            try
            {
                if (count > 0)
                    await done.Task.WaitAsync(cts.Token).ConfigureAwait(false);
                else
                    await Task.Delay(Timeout.Infinite, cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
            // Give the SDK's auto-ack continuation a moment before deleting an ephemeral consumer.
            await Task.Delay(150).ConfigureAwait(false);
            return 0;
        }
        else
        {
            try
            {
                await streams.CreateConsumerAsync(stream, consumer, ephemeral: !durable, filterSubject: filter,
                    start: start, ct: cts.Token).ConfigureAwait(false);
            }
            catch (StreamsApiException ex) when (durable && ex.Message.Contains("already exists", StringComparison.Ordinal))
            {
                // resuming an existing durable consumer
            }
            exists = true;
            int seen = 0;
            try
            {
                await foreach (FetchRecordWire rec in streams.ConsumeAsync(stream, consumer,
                                   maxMessages: 100, longPollMs: longPollMs, ct: cts.Token).ConfigureAwait(false))
                {
                    Console.WriteLine($"seq={rec.Seq} subject={Encoding.UTF8.GetString(rec.Subject)} redelivered={Lower(rec.Redelivered)} payload={Encoding.UTF8.GetString(rec.Payload)}");
                    await Console.Out.FlushAsync().ConfigureAwait(false);
                    seen++;
                    if (count > 0 && seen >= count) break;
                }
            }
            catch (OperationCanceledException)
            {
            }
            return 0;
        }
    }
    finally
    {
        if (exists && !durable)
        {
            using var cleanupCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            try
            {
                await streams.DeleteConsumerAsync(stream, consumer, cleanupCts.Token).ConfigureAwait(false);
            }
            catch
            {
                // best effort ephemeral cleanup on exit
            }
        }
        await CloseClientAsync(client).ConfigureAwait(false);
    }
}

static string Lower(bool value) => value ? "true" : "false";

internal sealed record ParsedArgs(
    Dictionary<string, string?> Flags,
    List<string> Positional);

internal sealed class UsageException(string message) : Exception(message);
