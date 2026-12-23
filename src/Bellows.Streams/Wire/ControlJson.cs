using System.Text.Json;
using System.Text.Json.Serialization;

namespace Bellows.Streams.Wire;

// JSON control-plane DTOs + source-generated context (docs/STREAMS.md §6). Shared source file
// compiled into both the engine and the C# SDK; no reflection serialization anywhere.

public sealed class InfoRequest
{
    public ulong RequestId { get; set; }
    public string? Token { get; set; }
}

public sealed class InfoResponse
{
    public bool Ok { get; set; } = true;
    public string? Error { get; set; }
    public ulong RequestId { get; set; }
    public string ApiPrefix { get; set; } = "$STREAM.";
    public bool BrokerHealthy { get; set; }
    public long Ingested { get; set; }
    public long DroppedIngest { get; set; }
    public long SkippedReserved { get; set; }
    public long GapMarkers { get; set; }
    public long HealthProbes { get; set; }
    public long HealthFailures { get; set; }
    public List<InfoStreamDto> Streams { get; set; } = [];
    public List<InfoConsumerDto> Consumers { get; set; } = [];
}

public sealed class InfoStreamDto
{
    public string Name { get; set; } = "";
    public List<string> Subjects { get; set; } = [];
    public ulong FirstSeq { get; set; }
    public ulong LastSeq { get; set; }
    public ulong LastCommittedSeq { get; set; }
    public int SegmentCount { get; set; }
    public int SegmentBytes { get; set; }
    public int? MaxSegments { get; set; }
    public long? MaxBytes { get; set; }
}

public sealed class InfoConsumerDto
{
    public string Stream { get; set; } = "";
    public string Name { get; set; } = "";
    public bool Ephemeral { get; set; }
    public string? FilterSubject { get; set; }
    public string Start { get; set; } = "first";
    public ulong AckSeq { get; set; }
    public bool LeaseActive { get; set; }
    public ulong LeaseFrom { get; set; }
    public ulong LeaseTo { get; set; }
    public long LeaseDeadlineUnixMs { get; set; }
    public string? DeliverSubject { get; set; }
    public ulong AckFloor { get; set; }
    public ulong PumpCursor { get; set; }
    public int InFlight { get; set; }
    public long InFlightBytes { get; set; }
    public long Parked { get; set; }
    public string? AckPolicy { get; set; }
}

public sealed class PushConfigDto
{
    public string? DeliverSubject { get; set; }
    public int? MaxInFlight { get; set; }
    public int? MaxInFlightBytes { get; set; }
    public int? AckWaitMs { get; set; }
    public int? MaxDeliveries { get; set; }
    public string? AckPolicy { get; set; }
}

public sealed class CreateConsumerRequest
{
    public ulong RequestId { get; set; }
    public string? Token { get; set; }
    public string? Stream { get; set; }
    public string? Name { get; set; }
    public bool Ephemeral { get; set; }
    public string? FilterSubject { get; set; }
    public string? Start { get; set; }
    public PushConfigDto? Push { get; set; }
}

public sealed class CreateConsumerResponse
{
    public bool Ok { get; set; }
    public string? Error { get; set; }
    public ulong RequestId { get; set; }
    public string? Stream { get; set; }
    public string? Name { get; set; }
    public bool Ephemeral { get; set; }
    public string? FilterSubject { get; set; }
    public string? Start { get; set; }
    public ulong AckSeq { get; set; }
    public ulong FirstSeq { get; set; }
    public string? DeliverSubject { get; set; }
}

public sealed class DeleteConsumerRequest
{
    public ulong RequestId { get; set; }
    public string? Token { get; set; }
    public string? Stream { get; set; }
    public string? Name { get; set; }
}

public sealed class DeleteConsumerResponse
{
    public bool Ok { get; set; }
    public string? Error { get; set; }
    public ulong RequestId { get; set; }
    public string? Stream { get; set; }
    public string? Name { get; set; }
    public bool Deleted { get; set; }
}

public sealed class FetchJsonRequest
{
    public ulong RequestId { get; set; }
    public string? Token { get; set; }
    public string? Stream { get; set; }
    public string? Consumer { get; set; }
    public int? MaxMessages { get; set; }
    public ulong? AckSeq { get; set; }
    public bool? Nack { get; set; }
    public int? ExpiresMs { get; set; }
}

public sealed class FetchJsonResponse
{
    public bool Ok { get; set; }
    public string? Error { get; set; }
    public ulong RequestId { get; set; }
    public ulong AckSeq { get; set; }
    public ulong LeaseFrom { get; set; }
    public ulong LeaseTo { get; set; }
    public long LeaseDeadlineUnixMs { get; set; }
    public bool Redelivered { get; set; }
    public bool More { get; set; }
    public ulong Skipped { get; set; }
    public List<FetchJsonRecord> Records { get; set; } = [];
}

public sealed class FetchJsonRecord
{
    public ulong Seq { get; set; }
    public long TimestampUnixMs { get; set; }
    public string Subject { get; set; } = "";
    public string? ReplyTo { get; set; }
    public uint Flags { get; set; }
    public bool Redelivered { get; set; }
    /// <summary>Base64 of the raw payload bytes.</summary>
    public string Payload { get; set; } = "";
}

/// <summary>Minimal response envelope for muxed-inbox correlation of JSON replies.</summary>
public sealed class ResponseIdDto
{
    public ulong RequestId { get; set; }
}

/// <summary>Durable consumer definition stored as <c>consumers/&lt;STREAM&gt;/&lt;NAME&gt;.json</c>.</summary>
public sealed class ConsumerListResponse
{
    public bool Ok { get; set; } = true;
    public List<InfoConsumerDto> Consumers { get; set; } = [];
}

public sealed class ConsumerDefinitionDto
{
    public string? Stream { get; set; }
    public string? Name { get; set; }
    public string? FilterSubject { get; set; }
    public string? Start { get; set; }
    public long CreatedUnixMs { get; set; }
    public PushConfigDto? Push { get; set; }
}

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    ReadCommentHandling = JsonCommentHandling.Skip,
    AllowTrailingCommas = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(InfoRequest))]
[JsonSerializable(typeof(InfoResponse))]
[JsonSerializable(typeof(CreateConsumerRequest))]
[JsonSerializable(typeof(CreateConsumerResponse))]
[JsonSerializable(typeof(DeleteConsumerRequest))]
[JsonSerializable(typeof(DeleteConsumerResponse))]
[JsonSerializable(typeof(FetchJsonRequest))]
[JsonSerializable(typeof(FetchJsonResponse))]
[JsonSerializable(typeof(ResponseIdDto))]
[JsonSerializable(typeof(ConsumerDefinitionDto))]
[JsonSerializable(typeof(PushConfigDto))]
[JsonSerializable(typeof(ConsumerListResponse))]
internal partial class ControlJsonContext : JsonSerializerContext;
