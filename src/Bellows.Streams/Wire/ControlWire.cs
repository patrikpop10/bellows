using System.Buffers.Binary;
using System.Text;

namespace Bellows.Streams.Wire;

// Binary control-plane wire codecs (docs/STREAMS.md §6). Pure BCL (no Anvil/reflection) so the
// same source file compiles into both the sidecar engine and the C# SDK (linked source).
// Layouts are little-endian; all request bodies start with a u16-length token prefix, then a
// version byte; all replies start with [version, ok, flags, reserved] + u64 requestId at offset 4
// so the muxed inbox can correlate replies without knowing their endpoint.

public sealed class PubRequest
{
    public byte[] Token { get; set; } = [];
    public bool Sync { get; set; }
    public ulong RequestId { get; set; }
    public ulong MsgId { get; set; }
    public byte[] Stream { get; set; } = [];
    public byte[] Subject { get; set; } = [];
    public byte[] ReplyTo { get; set; } = [];
    public byte[] Payload { get; set; } = [];
}

public sealed class PubReply
{
    public bool Ok { get; set; }
    public bool Synced { get; set; }
    public bool Deduplicated { get; set; }
    public ulong RequestId { get; set; }
    public ulong Seq { get; set; }
    public string? Error { get; set; }
}

public sealed class FetchRequest
{
    public byte[] Token { get; set; } = [];
    public ulong RequestId { get; set; }
    public byte[] Stream { get; set; } = [];
    public byte[] Consumer { get; set; } = [];
    public int MaxMessages { get; set; }
    public bool HasAckSeq { get; set; }
    public ulong AckSeq { get; set; }
    public bool Nack { get; set; }
    public int ExpiresMs { get; set; }
}

public sealed class FetchRecordWire
{
    public ulong Seq { get; set; }
    public long TimestampUnixMs { get; set; }
    public byte[] Subject { get; set; } = [];
    public byte[] ReplyTo { get; set; } = [];
    public byte[] Payload { get; set; } = [];
    public uint Flags { get; set; }
    public bool Redelivered { get; set; }
}

public sealed class FetchReply
{
    public bool Ok { get; set; }
    public bool Redelivered { get; set; }
    public bool More { get; set; }
    public ulong RequestId { get; set; }
    public ulong AckSeq { get; set; }
    public ulong LeaseFrom { get; set; }
    public ulong LeaseTo { get; set; }
    public long LeaseDeadlineUnixMs { get; set; }
    public ulong Skipped { get; set; }
    public string? Error { get; set; }
    public List<FetchRecordWire> Records { get; set; } = [];
}

public sealed class AckRequest
{
    public byte[] Token { get; set; } = [];
    public bool Nack { get; set; }
    public byte[] Stream { get; set; } = [];
    public byte[] Consumer { get; set; } = [];
    public ulong Seq { get; set; }
}

public sealed class PushEnvelope
{
    public bool Redelivered { get; set; }
    public ulong Seq { get; set; }
    public long TimestampUnixMs { get; set; }
    public uint Attempts { get; set; }
    public uint RecordFlags { get; set; }
    public string Stream { get; set; } = "";
    public string Consumer { get; set; } = "";
    public string Subject { get; set; } = "";
    public string? ReplyTo { get; set; }
    public byte[] Payload { get; set; } = [];
}

public static class ControlWire
{
    public const byte Version = 1;
    private const int ReplyHeaderPrefix = 4; // version, ok, flags, reserved

    // ------------------------------------------------------------------ readers/writers
    private ref struct W
    {
        private readonly Span<byte> _s;
        public int Pos;
        public W(Span<byte> s) { _s = s; Pos = 0; }
        public void U8(byte v) { _s[Pos++] = v; }
        public void U16(ushort v) { BinaryPrimitives.WriteUInt16LittleEndian(_s.Slice(Pos, 2), v); Pos += 2; }
        public void U32(uint v) { BinaryPrimitives.WriteUInt32LittleEndian(_s.Slice(Pos, 4), v); Pos += 4; }
        public void U64(ulong v) { BinaryPrimitives.WriteUInt64LittleEndian(_s.Slice(Pos, 8), v); Pos += 8; }
        public void I64(long v) { BinaryPrimitives.WriteInt64LittleEndian(_s.Slice(Pos, 8), v); Pos += 8; }
        public void Bytes(ReadOnlySpan<byte> b) { b.CopyTo(_s.Slice(Pos, b.Length)); Pos += b.Length; }
        public void StrPrefix(ReadOnlySpan<byte> b) { U16((ushort)b.Length); Bytes(b); }
    }

    private ref struct R
    {
        private readonly ReadOnlySpan<byte> _s;
        public int Pos;
        public R(ReadOnlySpan<byte> s) { _s = s; Pos = 0; }
        public bool AtEnd => Pos == _s.Length;
        private void Need(int n)
        {
            if (n < 0 || Pos + n > _s.Length) throw new InvalidDataException("truncated control frame");
        }
        public byte U8() { Need(1); return _s[Pos++]; }
        public ushort U16() { Need(2); ushort v = BinaryPrimitives.ReadUInt16LittleEndian(_s.Slice(Pos, 2)); Pos += 2; return v; }
        public uint U32() { Need(4); uint v = BinaryPrimitives.ReadUInt32LittleEndian(_s.Slice(Pos, 4)); Pos += 4; return v; }
        public ulong U64() { Need(8); ulong v = BinaryPrimitives.ReadUInt64LittleEndian(_s.Slice(Pos, 8)); Pos += 8; return v; }
        public long I64() { Need(8); long v = BinaryPrimitives.ReadInt64LittleEndian(_s.Slice(Pos, 8)); Pos += 8; return v; }
        public byte[] Bytes(int n) { Need(n); byte[] b = _s.Slice(Pos, n).ToArray(); Pos += n; return b; }
        public byte[] TokenPrefix() { ushort n = U16(); return Bytes(n); }
        public int Len32(int max) { uint n = U32(); if (n > (uint)max || n > int.MaxValue) throw new InvalidDataException("length out of bounds"); return (int)n; }
    }

    private static byte[] NewBuf(long size, string what)
    {
        if (size < 0 || size > 64 * 1024 * 1024)
            throw new InvalidDataException($"{what}: frame too large");
        return new byte[size];
    }

    // ------------------------------------------------------------------ $STREAM.PUB
    public static byte[] EncodePubRequest(PubRequest r)
    {
        byte[] body = new byte[38 + r.Token.Length + r.Stream.Length + r.Subject.Length + r.ReplyTo.Length + r.Payload.Length];
        var w = new W(body);
        w.StrPrefix(r.Token);
        w.U8(Version);
        w.U8((byte)(r.Sync ? 1 : 0));
        w.U16(0);
        w.U64(r.RequestId);
        w.U64(r.MsgId);
        w.U32((uint)r.Stream.Length);
        w.U32((uint)r.Subject.Length);
        w.U32((uint)r.ReplyTo.Length);
        w.U32((uint)r.Payload.Length);
        w.Bytes(r.Stream);
        w.Bytes(r.Subject);
        w.Bytes(r.ReplyTo);
        w.Bytes(r.Payload);
        return body;
    }

    public static bool TryDecodePubRequest(ReadOnlySpan<byte> data, out PubRequest? request)
    {
        request = null;
        try
        {
            var r = new R(data);
            byte[] token = r.TokenPrefix();
            byte ver = r.U8();
            byte flags = r.U8();
            r.U16();
            ulong requestId = r.U64();
            ulong msgId = r.U64();
            int streamLen = r.Len32(256);
            int subjLen = r.Len32(1 << 20);
            int replyLen = r.Len32(1 << 20);
            int payloadLen = r.Len32(64 << 20);
            byte[] stream = r.Bytes(streamLen);
            byte[] subject = r.Bytes(subjLen);
            byte[] replyTo = r.Bytes(replyLen);
            byte[] payload = r.Bytes(payloadLen);
            if (ver != Version || !r.AtEnd) return false;
            request = new PubRequest
            {
                Token = token,
                Sync = (flags & 1) != 0,
                RequestId = requestId,
                MsgId = msgId,
                Stream = stream,
                Subject = subject,
                ReplyTo = replyTo,
                Payload = payload,
            };
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    public static byte[] EncodePubReply(PubReply reply)
    {
        byte[] err = reply.Error is null ? [] : Encoding.UTF8.GetBytes(reply.Error);
        byte[] buf = NewBuf(24 + err.Length, "PUB reply");
        var w = new W(buf);
        w.U8(Version);
        w.U8((byte)(reply.Ok ? 1 : 0));
        w.U8((byte)((reply.Synced ? 1 : 0) | (reply.Deduplicated ? 2 : 0)));
        w.U8(0);
        w.U64(reply.RequestId);
        w.U64(reply.Seq);
        w.U32((uint)err.Length);
        w.Bytes(err);
        return buf;
    }

    public static PubReply DecodePubReply(ReadOnlySpan<byte> data)
    {
        var r = new R(data);
        byte ver = r.U8();
        byte ok = r.U8();
        byte flags = r.U8();
        r.U8();
        if (ver != Version) throw new InvalidDataException("bad PUB reply version");
        ulong requestId = r.U64();
        ulong seq = r.U64();
        int errLen = r.Len32(1 << 20);
        string? error = errLen == 0 ? null : Encoding.UTF8.GetString(r.Bytes(errLen));
        if (!r.AtEnd) throw new InvalidDataException("trailing bytes in PUB reply");
        return new PubReply
        {
            Ok = ok != 0,
            Synced = (flags & 1) != 0,
            Deduplicated = (flags & 2) != 0,
            RequestId = requestId,
            Seq = seq,
            Error = error,
        };
    }

    // ------------------------------------------------------------------ $STREAM.CONSUMER.FETCH
    public static byte[] EncodeFetchRequest(FetchRequest r)
    {
        byte[] buf = new byte[2 + r.Token.Length + 36 + r.Stream.Length + r.Consumer.Length];
        var w = new W(buf);
        w.StrPrefix(r.Token);
        w.U8(Version);
        w.U8((byte)((r.HasAckSeq ? 1 : 0) | (r.Nack ? 2 : 0)));
        w.U16(0);
        w.U64(r.RequestId);
        w.U32((uint)r.Stream.Length);
        w.U32((uint)r.Consumer.Length);
        w.U32((uint)r.MaxMessages);
        w.U64(r.AckSeq);
        w.U32((uint)r.ExpiresMs);
        w.Bytes(r.Stream);
        w.Bytes(r.Consumer);
        return buf;
    }

    public static bool TryDecodeFetchRequest(ReadOnlySpan<byte> data, out FetchRequest? request)
    {
        request = null;
        try
        {
            var r = new R(data);
            byte[] token = r.TokenPrefix();
            byte ver = r.U8();
            byte flags = r.U8();
            r.U16();
            ulong requestId = r.U64();
            int streamLen = r.Len32(256);
            int consumerLen = r.Len32(256);
            uint maxMessages = r.U32();
            ulong ackSeq = r.U64();
            uint expiresMs = r.U32();
            byte[] stream = r.Bytes(streamLen);
            byte[] consumer = r.Bytes(consumerLen);
            if (ver != Version || !r.AtEnd) return false;
            request = new FetchRequest
            {
                Token = token,
                RequestId = requestId,
                Stream = stream,
                Consumer = consumer,
                MaxMessages = maxMessages > int.MaxValue ? int.MaxValue : (int)maxMessages,
                HasAckSeq = (flags & 1) != 0,
                Nack = (flags & 2) != 0,
                AckSeq = ackSeq,
                ExpiresMs = expiresMs > int.MaxValue ? int.MaxValue : (int)expiresMs,
            };
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    public static byte[] EncodeFetchReply(FetchReply reply)
    {
        byte[] err = reply.Error is null ? [] : Encoding.UTF8.GetBytes(reply.Error);
        long total = 64 + err.Length;
        foreach (FetchRecordWire rec in reply.Records)
            total += 36 + rec.Subject.Length + rec.ReplyTo.Length + rec.Payload.Length;
        byte[] buf = NewBuf(total, "FETCH reply");
        var w = new W(buf);
        w.U8(Version);
        w.U8((byte)(reply.Ok ? 1 : 0));
        w.U8((byte)((reply.Redelivered ? 1 : 0) | (reply.More ? 2 : 0)));
        w.U8(0);
        w.U64(reply.RequestId);
        w.U32((uint)err.Length);
        w.U32((uint)reply.Records.Count);
        w.U64(reply.AckSeq);
        w.U64(reply.LeaseFrom);
        w.U64(reply.LeaseTo);
        w.I64(reply.LeaseDeadlineUnixMs);
        w.U64(reply.Skipped);
        w.U32(0);
        w.Bytes(err);
        foreach (FetchRecordWire rec in reply.Records)
        {
            w.U64(rec.Seq);
            w.I64(rec.TimestampUnixMs);
            w.U32((uint)rec.Subject.Length);
            w.U32((uint)rec.ReplyTo.Length);
            w.U32((uint)rec.Payload.Length);
            w.U32(rec.Flags);
            w.U32(rec.Redelivered ? 1u : 0u);
            w.Bytes(rec.Subject);
            w.Bytes(rec.ReplyTo);
            w.Bytes(rec.Payload);
        }
        return buf;
    }

    public static FetchReply DecodeFetchReply(ReadOnlySpan<byte> data)
    {
        var r = new R(data);
        byte ver = r.U8();
        byte ok = r.U8();
        byte flags = r.U8();
        r.U8();
        if (ver != Version) throw new InvalidDataException("bad FETCH reply version");
        ulong requestId = r.U64();
        int errLen = r.Len32(1 << 20);
        uint recordCount = r.U32();
        if (recordCount > 1_000_000) throw new InvalidDataException("FETCH record count out of bounds");
        ulong ackSeq = r.U64();
        ulong leaseFrom = r.U64();
        ulong leaseTo = r.U64();
        long deadline = r.I64();
        ulong skipped = r.U64();
        r.U32();
        string? error = errLen == 0 ? null : Encoding.UTF8.GetString(r.Bytes(errLen));
        var reply = new FetchReply
        {
            Ok = ok != 0,
            Redelivered = (flags & 1) != 0,
            More = (flags & 2) != 0,
            RequestId = requestId,
            AckSeq = ackSeq,
            LeaseFrom = leaseFrom,
            LeaseTo = leaseTo,
            LeaseDeadlineUnixMs = deadline,
            Skipped = skipped,
            Error = error,
            Records = new List<FetchRecordWire>((int)Math.Min(recordCount, 1024)),
        };
        for (uint i = 0; i < recordCount; i++)
        {
            var rec = new FetchRecordWire
            {
                Seq = r.U64(),
                TimestampUnixMs = r.I64(),
            };
            int subjLen = r.Len32(1 << 20);
            int replyLen = r.Len32(1 << 20);
            int payloadLen = r.Len32(64 << 20);
            rec.Flags = r.U32();
            rec.Redelivered = (r.U32() & 1) != 0;
            rec.Subject = r.Bytes(subjLen);
            rec.ReplyTo = r.Bytes(replyLen);
            rec.Payload = r.Bytes(payloadLen);
            reply.Records.Add(rec);
        }
        if (!r.AtEnd) throw new InvalidDataException("trailing bytes in FETCH reply");
        return reply;
    }

    // ------------------------------------------------------------------ $STREAM.ACK
    public static byte[] EncodeAckRequest(AckRequest r)
    {
        byte[] buf = new byte[2 + r.Token.Length + 20 + r.Stream.Length + r.Consumer.Length];
        var w = new W(buf);
        w.StrPrefix(r.Token);
        w.U8(Version);
        w.U8((byte)(r.Nack ? 1 : 0));
        w.U16(0);
        w.U32((uint)r.Stream.Length);
        w.U32((uint)r.Consumer.Length);
        w.U64(r.Seq);
        w.Bytes(r.Stream);
        w.Bytes(r.Consumer);
        return buf;
    }

    public static bool TryDecodeAckRequest(ReadOnlySpan<byte> data, out AckRequest? request)
    {
        request = null;
        try
        {
            var r = new R(data);
            byte[] token = r.TokenPrefix();
            byte ver = r.U8();
            byte flags = r.U8();
            r.U16();
            int streamLen = r.Len32(256);
            int consumerLen = r.Len32(256);
            ulong seq = r.U64();
            byte[] stream = r.Bytes(streamLen);
            byte[] consumer = r.Bytes(consumerLen);
            if (ver != Version || !r.AtEnd) return false;
            request = new AckRequest
            {
                Token = token,
                Nack = (flags & 1) != 0,
                Stream = stream,
                Consumer = consumer,
                Seq = seq,
            };
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    // ------------------------------------------------------------------ push delivery envelope
    public static byte[] EncodePushEnvelope(PushEnvelope e)
    {
        byte[] stream = Encoding.UTF8.GetBytes(e.Stream);
        byte[] consumer = Encoding.UTF8.GetBytes(e.Consumer);
        byte[] subject = Encoding.UTF8.GetBytes(e.Subject);
        byte[] replyTo = e.ReplyTo is null ? [] : Encoding.UTF8.GetBytes(e.ReplyTo);
        byte[] buf = NewBuf(48 + stream.Length + consumer.Length + subject.Length + replyTo.Length + e.Payload.Length,
            "push envelope");
        var w = new W(buf);
        w.U8(Version);
        w.U8((byte)(e.Redelivered ? 1 : 0));
        w.U16(0);
        w.U64(e.Seq);
        w.I64(e.TimestampUnixMs);
        w.U32(e.Attempts);
        w.U32(e.RecordFlags);
        w.U32((uint)stream.Length);
        w.U32((uint)consumer.Length);
        w.U32((uint)subject.Length);
        w.U32((uint)replyTo.Length);
        w.U32((uint)e.Payload.Length);
        w.Bytes(stream);
        w.Bytes(consumer);
        w.Bytes(subject);
        w.Bytes(replyTo);
        w.Bytes(e.Payload);
        return buf;
    }

    public static PushEnvelope DecodePushEnvelope(ReadOnlySpan<byte> data)
    {
        var r = new R(data);
        byte ver = r.U8();
        byte flags = r.U8();
        r.U16();
        if (ver != Version) throw new InvalidDataException("bad push envelope version");
        ulong seq = r.U64();
        long ts = r.I64();
        uint attempts = r.U32();
        uint recordFlags = r.U32();
        int streamLen = r.Len32(256);
        int consumerLen = r.Len32(256);
        int subjectLen = r.Len32(1 << 20);
        int replyLen = r.Len32(1 << 20);
        int payloadLen = r.Len32(64 << 20);
        string stream = Encoding.UTF8.GetString(r.Bytes(streamLen));
        string consumer = Encoding.UTF8.GetString(r.Bytes(consumerLen));
        string subject = Encoding.UTF8.GetString(r.Bytes(subjectLen));
        byte[] reply = r.Bytes(replyLen);
        byte[] payload = r.Bytes(payloadLen);
        if (!r.AtEnd) throw new InvalidDataException("trailing bytes in push envelope");
        return new PushEnvelope
        {
            Redelivered = (flags & 1) != 0,
            Seq = seq,
            TimestampUnixMs = ts,
            Attempts = attempts,
            RecordFlags = recordFlags,
            Stream = stream,
            Consumer = consumer,
            Subject = subject,
            ReplyTo = replyLen == 0 ? null : Encoding.UTF8.GetString(reply),
            Payload = payload,
        };
    }

    // ------------------------------------------------------------------ muxed-inbox correlation
    /// <summary>Extract the requestId from a binary control reply (all replies place requestId at
    /// offset 4 after [version, ok, flags, reserved]).</summary>
    public static ulong ReadReplyRequestId(ReadOnlySpan<byte> data)
    {
        if (data.Length < 12 || data[0] != Version)
            throw new InvalidDataException("bad control reply header");
        return BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(4, 8));
    }
}
