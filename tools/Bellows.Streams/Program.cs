using System.Net;
using System.Runtime.InteropServices;
using Bellows.Client;
using Bellows.Streams.Config;
using Bellows.Streams.Runtime;
using Bellows.Streams.Storage;

string command = args.Length > 0 ? args[0] : "";
if (command != "serve")
{
    Console.Error.WriteLine("usage: bstreams serve --data <dir> --connect host:port [--config streams.json] [--token ...] [--api-token ...]");
    return 2;
}

string? dataDir = null;
string? connect = null;
string? configPath = null;
string? token = null;
string? apiToken = null;
for (int i = 1; i < args.Length; i++)
{
    string flag = args[i];
    string? value = i + 1 < args.Length ? args[i + 1] : null;
    switch (flag)
    {
        case "--data": dataDir = value; i++; break;
        case "--connect": connect = value; i++; break;
        case "--config": configPath = value; i++; break;
        case "--token": token = value; i++; break;
        case "--api-token": apiToken = value; i++; break;
        default:
            Console.Error.WriteLine($"bstreams serve: unknown flag '{flag}'");
            return 2;
    }
}
if (string.IsNullOrEmpty(dataDir) || string.IsNullOrEmpty(connect))
{
    Console.Error.WriteLine("bstreams serve: --data and --connect are required");
    return 2;
}
if (!IPEndPoint.TryParse(connect, out IPEndPoint? endpoint))
{
    Console.Error.WriteLine($"bstreams serve: invalid --connect endpoint '{connect}' (expected host:port)");
    return 2;
}

StreamsConfig config;
try
{
    config = configPath is null ? StreamsConfig.Default : StreamsConfig.LoadFile(configPath);
}
catch (StreamsConfigException ex)
{
    Console.Error.WriteLine($"bstreams serve: {ex.Message}");
    return 2;
}

StreamStorage storage;
try
{
    storage = StreamStorage.Open(dataDir, new StorageOptions { SegmentBytes = config.SegmentBytes });
}
catch (DataDirectoryLockedException ex)
{
    Console.Error.WriteLine($"bstreams serve: {ex.Message}");
    return 3;
}
catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
{
    Console.Error.WriteLine($"bstreams serve: cannot open data directory: {ex.Message}");
    return 2;
}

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
    runtime = new StreamsRuntime(config, storage, new StreamsRuntimeOptions { ApiToken = apiToken });

    // Engine/storage recovery runs before the broker dial; retry until the broker is reachable or
    // shutdown is requested. On reconnect the client's AutoReconnect keeps replays/gap markers alive.
    while (!cts.IsCancellationRequested && client is null)
    {
        try
        {
            ClientOptions options = runtime.BindClientOptions(new ClientOptions
            {
                Token = token,
                ConnectTimeout = TimeSpan.FromSeconds(2),
                RequestTimeout = TimeSpan.FromSeconds(5),
                ReconnectBackoff = TimeSpan.FromMilliseconds(100),
                ReconnectMaxBackoff = TimeSpan.FromSeconds(1),
            });
            BellowsClient c = await BellowsClient.ConnectAsync(endpoint, options).ConfigureAwait(false);
            try
            {
                await runtime.AttachClientAsync(c, cts.Token).ConfigureAwait(false);
                client = c;
            }
            catch
            {
                await c.DisposeAsync().ConfigureAwait(false);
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
