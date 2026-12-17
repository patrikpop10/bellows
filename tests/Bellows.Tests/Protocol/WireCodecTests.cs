using System.Text;
using Bellows.Protocol.Wire;
using Xunit;

namespace Bellows.Tests.Protocol;

/// <summary>
/// BWP codec tests against the frozen golden corpus (PROTOCOL.md §12). Three independent
/// directions of verification: encoder drift (inputs → bytes == frozen), decoder fidelity
/// (bytes → fields == inputs), and stream behavior under TCP-like segmentation + mutation.
/// </summary>
public class WireCodecTests
{
    private static readonly FrameLimits Limits = FrameLimits.Default;

    [Theory]
    [MemberData(nameof(VectorNames))]
    public void Encoder_ProducesFrozenBytes(string name)
    {
        (_, byte[] frozen) = Vector(name);
        Assert.Equal(frozen, Goldens.Encode(name));
    }

    [Fact]
    public void FixedHeaders_HaveSpecSizes()
    {
        // PROTOCOL.md §3: these sizes are spec — a G2 regression changes the wire
        Assert.Equal(16, HelloFixed.WireSize);
        Assert.Equal(8, StartFixed.WireSize);
        Assert.Equal(24, WelcomeFixed.WireSize);
        Assert.Equal(8, PingFixed.WireSize);
        Assert.Equal(4, CloseFixed.WireSize);
        Assert.Equal(4, RegFixed.WireSize);
        Assert.Equal(16, SubFixed.WireSize);
        Assert.Equal(8, UnsubFixed.WireSize);
        Assert.Equal(12, PubFixed.WireSize);
        Assert.Equal(16, DeliverFixed.WireSize);
    }

    [Fact]
    public void Decode_Hello_Welcome_Close()
    {
        var h = Frames.ReadHello(Frame("hello").Body);
        Assert.Equal(Bwp.ProtocolVersion, h.ProtocolVersion);
        Assert.Equal(Goldens.PingMax, h.PingMax);
        Assert.Equal(Goldens.MaxPayload, h.MaxPayload);
        Assert.Equal(Goldens.PingIntervalMs, h.PingIntervalMs);
        Assert.Equal(Goldens.AuthTimeoutMs, h.AuthTimeoutMs);
        Assert.Equal(Goldens.ServerId, Encoding.UTF8.GetString(h.ServerId));
        Assert.Equal(Caps.None, h.Caps);

        var w = Frames.ReadWelcome(Frame("welcome").Body);
        Assert.Equal(Goldens.AliasMax, w.AliasMax);
        Assert.Equal(Goldens.ConnId, w.ConnId);
        Assert.Equal(Goldens.ServerTimeMs, w.ServerTimeMs);
        Assert.Equal(Goldens.ServerId, Encoding.UTF8.GetString(w.ServerId));

        var c = Frames.ReadClose(Frame("close").Body);
        Assert.Equal(CloseReason.SlowConsumer, c.Reason);
        Assert.Equal(Goldens.CloseMessage, Encoding.UTF8.GetString(c.Message));
    }

    [Fact]
    public void Decode_Start_Pings()
    {
        var s = Frames.ReadStart(Frame("start").Body);
        Assert.Equal(Bwp.ProtocolVersion, s.ProtocolVersion);
        Assert.Equal(Goldens.ClientId, Encoding.UTF8.GetString(s.ClientId));
        Assert.Equal(Goldens.Token, Encoding.UTF8.GetString(s.Token));
        Assert.Equal(0, s.User.Length);
        Assert.Equal(0, s.Password.Length);

        Assert.Equal(Goldens.PingOpaque, Frames.ReadPing(Frame("ping").Body));
        Assert.Equal(Goldens.PongOpaque, Frames.ReadPing(Frame("pong").Body));
    }

    [Fact]
    public void Decode_Reg_Sub_Unsub()
    {
        var r = Frames.ReadReg(Frame("reg").Body);
        Assert.Equal(Goldens.RegAlias, r.Alias);
        Assert.Equal(Goldens.RegSubject, Encoding.UTF8.GetString(r.Subject));

        var sub = Frames.ReadSub(Frame("sub").Body);
        Assert.Equal(1u, sub.Sid);
        Assert.Equal(RefMode.Alias, sub.SubjMode);
        Assert.Equal(Goldens.RegAlias, sub.SubjAlias);
        Assert.Equal(RefMode.Alias, sub.QueueMode);
        Assert.Equal(Goldens.QueueAlias, sub.QueueAlias);
        Assert.Equal(0, sub.SubjInline.Length);

        var subInline = Frames.ReadSub(Frame("sub_inline").Body);
        Assert.Equal(2u, subInline.Sid);
        Assert.Equal(RefMode.Inline, subInline.SubjMode);
        Assert.Equal(Goldens.InlineSubject, Encoding.UTF8.GetString(subInline.SubjInline));
        Assert.Equal(RefMode.None, subInline.QueueMode);

        var (sid, max) = Frames.ReadUnsub(Frame("unsub").Body);
        Assert.Equal(2u, sid);
        Assert.Equal(3u, max);
    }

    [Fact]
    public void Decode_Pub_Deliver_HotPath()
    {
        var pub = Frames.ReadPub(Frame("pub").Body);
        Assert.Equal(RefMode.Alias, pub.SubjMode);
        Assert.Equal(Goldens.RegAlias, pub.SubjAlias);
        Assert.Equal(RefMode.Inline, pub.ReplyMode);
        Assert.Equal(Goldens.InlineReply, Encoding.UTF8.GetString(pub.ReplyInline));
        Assert.Equal(Goldens.PubPayload, Encoding.UTF8.GetString(pub.Payload));

        var pubEmpty = Frames.ReadPub(Frame("pub_empty").Body);
        Assert.Equal(0, pubEmpty.Payload.Length);
        Assert.Equal(RefMode.None, pubEmpty.ReplyMode);

        var del = Frames.ReadDeliver(Frame("deliver").Body);
        Assert.Equal(1u, del.Sid);
        Assert.Equal(Goldens.RegAlias, del.SubjAlias);
        Assert.Equal("world"u8, del.Payload.ToArray());
    }

    [Fact]
    public void OptionalUnknownKind_IsSkipped()
    {
        var outcome = FrameReader.TryParse(Vector("optional_unknown").Bytes, Limits,
            out _, out int consumed, out FrameError error);
        Assert.Equal(FrameOutcome.Skipped, outcome);
        Assert.Equal(FrameError.None, error);
        Assert.Equal(Vector("optional_unknown").Bytes.Length, consumed);
    }

    [Fact]
    public void MandatoryUnknownKind_IsError()
    {
        byte[] frame = [0x04, 0x00, 0x00, 0x00, 0x77, 0x12, 0x00, 0x00]; // kind 0x1277, no OPTIONAL
        var outcome = FrameReader.TryParse(frame, Limits, out _, out _, out FrameError error);
        Assert.Equal(FrameOutcome.Error, outcome);
        Assert.Equal(FrameError.UnknownKind, error);
    }

    [Theory]
    [InlineData(new byte[] { 0x04, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x01 }, FrameError.BadReserved)]
    [InlineData(new byte[] { 0x03, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00 }, FrameError.BadLen)]
    [InlineData(new byte[] { 0x04, 0x00, 0x00, 0x00, 0x04, 0x00, 0x20, 0x00 }, FrameError.BadFlags)]
    [InlineData(new byte[] { 0x04, 0x00, 0x00, 0x00, 0x99, 0x00, 0xA0, 0x00 }, FrameError.None)] // optional ⇒ skip-eligible despite unknown kind+bits
    public void FrameReader_EnforcesHeaderRules(byte[] frame, FrameError expected)
    {
        var outcome = FrameReader.TryParse(frame, Limits, out _, out _, out FrameError error);
        if (expected == FrameError.None)
            Assert.Equal(FrameOutcome.Skipped, outcome); // OPTIONAL rescues unknown kinds, never bad reserved/len
        else
        {
            Assert.Equal(FrameOutcome.Error, outcome);
            Assert.Equal(expected, error);
        }
    }

    [Fact]
    public void Stream_ReplaysUnderRandomChunkSizes()
    {
        byte[] all = [.. Vector("hello").Bytes, .. Vector("start").Bytes, .. Vector("welcome").Bytes,
                      .. Vector("reg").Bytes, .. Vector("sub").Bytes, .. Vector("pub").Bytes,
                      .. Vector("optional_unknown").Bytes, .. Vector("deliver").Bytes, .. Vector("close").Bytes];
        var expectedKinds = new[]
        {
            FrameKind.Hello, FrameKind.Start, FrameKind.Welcome, FrameKind.Reg,
            FrameKind.Sub, FrameKind.Pub, FrameKind.Deliver, FrameKind.Close,
        };

        var rng = new Random(0xB0A);
        var buffer = new WireBuffer(initialBytes: 64, maxBytes: 1 << 20);
        int off = 0, idx = 0;
        while (idx < expectedKinds.Length)
        {
            int chunk = Math.Min(all.Length - off, 1 + rng.Next(9));
            all.AsSpan(off, chunk).CopyTo(buffer.Writable(chunk));
            buffer.CommitRead(chunk);
            off += chunk;

            while (buffer.TryNextFrame(Limits, out RawFrame f, out _, out _))
                Assert.Equal(expectedKinds[idx++], f.Kind);
            Assert.True(off < all.Length || idx == expectedKinds.Length);
        }
        Assert.Equal(all.Length, off);
    }

    [Fact]
    public void Truncations_NeverThrow_NeedMoreOnly()
    {
        foreach ((string name, byte[] bytes) in Goldens.Vectors)
        {
            for (int cut = 0; cut < bytes.Length; cut++)
            {
                var outcome = FrameReader.TryParse(bytes.AsSpan(0, cut), Limits, out _, out _, out _);
                Assert.True(outcome is FrameOutcome.NeedMore or FrameOutcome.Skipped or FrameOutcome.Ok,
                    $"{name}[:{cut}] gave {outcome}");
            }
        }
    }

    [Fact]
    public void MutationFuzz_FramingNeverUnsafe_DecodersFailViaWireExceptionOnly()
    {
        byte[] all = [.. Vector("hello").Bytes, .. Vector("pub").Bytes, .. Vector("sub").Bytes,
                      .. Vector("deliver").Bytes, .. Vector("reg").Bytes];
        var rng = new Random(0x5EED);
        int okCount = 0;
        for (int iter = 0; iter < 100_000; iter++)
        {
            byte[] buffer = (byte[])all.Clone();
            int mutations = 1 + rng.Next(4);
            for (int m = 0; m < mutations; m++)
                buffer[rng.Next(buffer.Length)] = (byte)rng.Next(256);

            var outcome = FrameReader.TryParse(buffer, Limits, out RawFrame f, out int consumed, out _);
            switch (outcome)
            {
                case FrameOutcome.Ok:
                    Assert.InRange(consumed, 8, buffer.Length);
                    try
                    {
                        DecodeByKind(f);
                        okCount++;
                    }
                    catch (WireException)
                    {
                        // the sanctioned failure channel → CLOSE
                    }
                    break;
                case FrameOutcome.NeedMore:
                case FrameOutcome.Skipped:
                case FrameOutcome.Error:
                    break; // all legal classifications
            }
        }
        Assert.True(okCount > 0, "sanity: fuzz should still produce some valid frames");
    }

    private static void DecodeByKind(RawFrame f)
    {
        switch (f.Kind)
        {
            case FrameKind.Hello: Frames.ReadHello(f.Body); break;
            case FrameKind.Start: Frames.ReadStart(f.Body); break;
            case FrameKind.Welcome: Frames.ReadWelcome(f.Body); break;
            case FrameKind.Ping:
            case FrameKind.Pong: Frames.ReadPing(f.Body); break;
            case FrameKind.Close: Frames.ReadClose(f.Body); break;
            case FrameKind.Reg: Frames.ReadReg(f.Body); break;
            case FrameKind.Sub: Frames.ReadSub(f.Body); break;
            case FrameKind.Unsub: Frames.ReadUnsub(f.Body); break;
            case FrameKind.Pub: Frames.ReadPub(f.Body); break;
            case FrameKind.Deliver: Frames.ReadDeliver(f.Body); break;
        }
    }

    private static (string Name, byte[] Bytes) Vector(string name) =>
        Goldens.Vectors.First(v => v.Name == name);

    public static TheoryData<string> VectorNames =>
        new(Goldens.Vectors.Select(v => v.Name).ToArray());

    private static RawFrame Frame(string name)
    {
        var outcome = FrameReader.TryParse(Vector(name).Bytes, Limits,
            out RawFrame f, out _, out FrameError error);
        Assert.Equal(FrameOutcome.Ok, outcome);
        Assert.Equal(FrameError.None, error);
        return f;
    }
}
