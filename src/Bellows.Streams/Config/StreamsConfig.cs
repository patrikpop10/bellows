using System.Text.Json;
using System.Text.Json.Serialization;
using Bellows.Streams.Storage;

namespace Bellows.Streams.Config;

/// <summary>Thrown when <c>streams.json</c> is unreadable, malformed, or fails validation.</summary>
public sealed class StreamsConfigException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>Normalized, validated definition of one stream (docs/STREAMS.md §5.1).</summary>
public sealed class StreamDefinitionConfig
{
    public required string Name { get; init; }
    public required IReadOnlyList<string> Subjects { get; init; }
    public int? MaxSegments { get; init; }
    public long? MaxBytes { get; init; }
}

/// <summary>Validated Streams configuration. Built by <see cref="Parse"/> /
/// <see cref="LoadFile"/> through the System.Text.Json source-gen context (no reflection);
/// defaults follow docs/STREAMS.md §5.1 and CLI flags/env may override before construction.</summary>
public sealed class StreamsConfig
{
    public const string DefaultApiPrefix = "$STREAM.";
    public const int DefaultSyncMs = 50;

    public string ApiPrefix { get; }
    public int SegmentBytes { get; }
    public int SyncMs { get; }
    public IReadOnlyList<StreamDefinitionConfig> Streams { get; }

    public static StreamsConfig Default { get; } = new(
        DefaultApiPrefix, StorageFormat.DefaultSegmentBytes, DefaultSyncMs, Array.Empty<StreamDefinitionConfig>());

    private StreamsConfig(string apiPrefix, int segmentBytes, int syncMs, IReadOnlyList<StreamDefinitionConfig> streams)
    {
        ApiPrefix = apiPrefix;
        SegmentBytes = segmentBytes;
        SyncMs = syncMs;
        Streams = streams;
    }

    /// <summary>Parse and validate a <c>streams.json</c> document. Comments and trailing commas are
    /// accepted (operators annotate configs); camelCase names match the documented example.</summary>
    public static StreamsConfig Parse(string json)
    {
        if (string.IsNullOrWhiteSpace(json))
            throw new StreamsConfigException("streams config is empty");
        StreamsFileDto? dto;
        try
        {
            dto = JsonSerializer.Deserialize(json, StreamsJsonContext.Default.StreamsFileDto);
        }
        catch (JsonException ex)
        {
            throw new StreamsConfigException($"invalid streams config JSON: {ex.Message}", ex);
        }
        catch (NotSupportedException ex)
        {
            throw new StreamsConfigException($"unsupported streams config JSON: {ex.Message}", ex);
        }
        if (dto is null)
            throw new StreamsConfigException("streams config deserialized to null");
        return FromDto(dto);
    }

    public static StreamsConfig LoadFile(string path)
    {
        string json;
        try
        {
            json = File.ReadAllText(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException
                                       or NotSupportedException)
        {
            throw new StreamsConfigException($"cannot read streams config '{path}': {ex.Message}", ex);
        }
        return Parse(json);
    }

    /// <summary>Validate an explicit in-code config (used by tests / CLI flag overrides).</summary>
    public static StreamsConfig Create(string apiPrefix, int segmentBytes, int syncMs,
        IEnumerable<StreamDefinitionConfig> streams)
    {
        var dto = new StreamsFileDto
        {
            ApiPrefix = apiPrefix,
            SegmentBytes = segmentBytes,
            SyncMs = syncMs,
            Streams = new List<StreamDto?>(),
        };
        foreach (StreamDefinitionConfig s in streams)
        {
            var subjects = new List<string?>();
            foreach (string subject in s.Subjects) subjects.Add(subject);
            dto.Streams.Add(new StreamDto
            {
                Name = s.Name,
                Subjects = subjects,
                MaxSegments = s.MaxSegments,
                MaxBytes = s.MaxBytes,
            });
        }
        return FromDto(dto);
    }

    private static StreamsConfig FromDto(StreamsFileDto dto)
    {
        string apiPrefix = dto.ApiPrefix ?? DefaultApiPrefix;
        if (string.IsNullOrWhiteSpace(apiPrefix))
            throw new StreamsConfigException("apiPrefix must not be empty");
        if (apiPrefix.Any(char.IsWhiteSpace))
            throw new StreamsConfigException($"apiPrefix must not contain whitespace: '{apiPrefix}'");

        int segmentBytes = dto.SegmentBytes ?? StorageFormat.DefaultSegmentBytes;
        try
        {
            StorageFormat.ValidateSegmentBytes(segmentBytes);
        }
        catch (ArgumentOutOfRangeException ex)
        {
            throw new StreamsConfigException(ex.Message, ex);
        }

        int syncMs = dto.SyncMs ?? DefaultSyncMs;
        if (syncMs <= 0)
            throw new StreamsConfigException($"syncMs must be > 0 (got {syncMs})");

        var normalized = new List<StreamDefinitionConfig>();
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (dto.Streams is not null)
        {
            foreach (StreamDto? stream in dto.Streams)
            {
                if (stream is null)
                    throw new StreamsConfigException("streams entry must not be null");
                string name = stream.Name ?? "";
                if (!StorageFormat.IsValidName(name))
                    throw new StreamsConfigException($"stream name must match ^[A-Za-z0-9_-]{{1,64}}$ (got '{name}')");
                if (!names.Add(name))
                    throw new StreamsConfigException($"duplicate stream name '{name}' (names are case-insensitive)");

                if (stream.Subjects is null || stream.Subjects.Count == 0)
                    throw new StreamsConfigException($"stream '{name}': subjects must be a non-empty list");
                var subjects = new List<string>(stream.Subjects.Count);
                foreach (string? subject in stream.Subjects)
                {
                    try
                    {
                        SubjectPatterns.Validate(subject);
                    }
                    catch (ArgumentException ex)
                    {
                        throw new StreamsConfigException($"stream '{name}': {ex.Message}", ex);
                    }
                    subjects.Add(subject!);
                }
                // Pairwise non-overlap within the stream: a publish matches at most one pattern,
                // so one append per publish per stream needs no payload dedupe heuristics.
                for (int i = 0; i < subjects.Count; i++)
                {
                    for (int j = i + 1; j < subjects.Count; j++)
                    {
                        if (SubjectPatterns.Overlaps(subjects[i], subjects[j]))
                            throw new StreamsConfigException(
                                $"stream '{name}': subject patterns '{subjects[i]}' and '{subjects[j]}' overlap within the same stream");
                    }
                }

                if (stream.MaxSegments is int maxSegments && maxSegments < 1)
                    throw new StreamsConfigException($"stream '{name}': maxSegments must be >= 1 (got {maxSegments})");
                if (stream.MaxBytes is long maxBytes && maxBytes <= 0)
                    throw new StreamsConfigException($"stream '{name}': maxBytes must be > 0 (got {maxBytes})");

                normalized.Add(new StreamDefinitionConfig
                {
                    Name = name,
                    Subjects = subjects,
                    MaxSegments = stream.MaxSegments,
                    MaxBytes = stream.MaxBytes,
                });
            }
        }
        return new StreamsConfig(apiPrefix, segmentBytes, syncMs, normalized);
    }

    internal sealed class StreamsFileDto
    {
        public string? ApiPrefix { get; set; }
        public int? SegmentBytes { get; set; }
        public int? SyncMs { get; set; }
        public List<StreamDto?>? Streams { get; set; }
    }

    internal sealed class StreamDto
    {
        public string? Name { get; set; }
        public List<string?>? Subjects { get; set; }
        public int? MaxSegments { get; set; }
        public long? MaxBytes { get; set; }
    }
}

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    ReadCommentHandling = JsonCommentHandling.Skip,
    AllowTrailingCommas = true)]
[JsonSerializable(typeof(StreamsConfig.StreamsFileDto))]
internal partial class StreamsJsonContext : JsonSerializerContext;
