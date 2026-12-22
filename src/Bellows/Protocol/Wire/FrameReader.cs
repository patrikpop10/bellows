using System.Buffers.Binary;

namespace Bellows.Protocol.Wire;

/// <summary>
/// Stream-level frame framing (PROTOCOL.md §2): locate and validate the 8-byte header, enforce the
/// §9 size rules BEFORE the body is exposed, and hand out a borrowed <see cref="RawFrame"/>.
/// Pure span logic — works over the M1 <see cref="WireBuffer"/> today and the M2 ByteRing
/// contiguous window later. <paramref name="consumed"/> is meaningful on Ok/Skipped only.
/// </summary>
public static class FrameReader
{
    public static FrameOutcome TryParse(
        ReadOnlySpan<byte> buffer,
        in FrameLimits limits,
        out RawFrame frame,
        out int consumed,
        out FrameError error)
    {
        frame = default;
        consumed = 0;
        error = FrameError.None;

        if (buffer.Length < Bwp.FrameHeaderSize)
            return FrameOutcome.NeedMore;

        uint frameLen = BinaryPrimitives.ReadUInt32LittleEndian(buffer);
        ushort kindRaw = BinaryPrimitives.ReadUInt16LittleEndian(buffer[4..]);
        byte flags = buffer[6];
        byte reserved = buffer[7];

        if (reserved != 0)
        {
            error = FrameError.BadReserved;
            return FrameOutcome.Error;
        }
        if (frameLen < 4)
        {
            error = FrameError.BadLen;
            return FrameOutcome.Error;
        }
        // unsigned gate FIRST: (int) of a huge u32 goes negative and sneaks past signed comparisons
        if (frameLen > (uint)limits.MaxFrameBytes + 4)
        {
            error = FrameError.FrameTooBig; // §9: reject before any buffering/allocation
            return FrameOutcome.Error;
        }
        int bodyLen = (int)frameLen - 4;
        bool isData = kindRaw is (ushort)FrameKind.Pub or (ushort)FrameKind.Deliver;
        if (!isData && bodyLen > limits.MaxControlBody)
        {
            error = FrameError.FrameTooBig;
            return FrameOutcome.Error;
        }
        if ((flags & ~FrameFlags.Optional) != 0)
        {
            // unknown flag bits: only skippable frames may carry them (§2)
            if ((flags & FrameFlags.Optional) == 0)
            {
                error = FrameError.BadFlags;
                return FrameOutcome.Error;
            }
        }

        int whole = 4 + (int)frameLen;
        if (buffer.Length < whole)
            return FrameOutcome.NeedMore; // body still arriving — do not classify the kind yet

        if (!IsKnownKind(kindRaw))
        {
            if ((flags & FrameFlags.Optional) != 0)
            {
                consumed = whole;
                return FrameOutcome.Skipped; // forward-compat skip rule (§2)
            }
            error = FrameError.UnknownKind;
            return FrameOutcome.Error;
        }

        consumed = whole;
        frame = new RawFrame((FrameKind)kindRaw, flags, buffer.Slice(Bwp.FrameHeaderSize, bodyLen));
        return FrameOutcome.Ok;
    }

    private static bool IsKnownKind(ushort kindRaw) => kindRaw switch
    {
        (ushort)FrameKind.Hello or (ushort)FrameKind.Start or (ushort)FrameKind.Welcome
        or (ushort)FrameKind.Ping or (ushort)FrameKind.Pong or (ushort)FrameKind.Close
        or (ushort)FrameKind.Reg or (ushort)FrameKind.Sub or (ushort)FrameKind.Unsub
        or (ushort)FrameKind.Pub or (ushort)FrameKind.Deliver
        // M9: known here, but only a CAP_ROUTE session may ACT on them — the client session loops
        // (Conn/ReactorConn) reject these kinds as a violation. Leaving them out would make the
        // route's own reader SKIP them, and that rule is for a peer that has not learned the kind,
        // not for one that has.
        or (ushort)FrameKind.Rsub or (ushort)FrameKind.Runsub => true,
        _ => false, // Mpub stays 'reserved kind' in v0
    };
}
