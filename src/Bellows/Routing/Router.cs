using System.Linq;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Runtime;

namespace Bellows.Routing;

/// <summary>One active subscription (canonical object; snapshots reference it). Tail and Active
/// are interlocked because the delivery path mutates them from arbitrary publisher threads.</summary>
internal sealed class Subscription
{
    public readonly IDeliveryTarget Target;
    public readonly uint Sid;
    public readonly ulong SubjectId;
    public readonly long[]? Tokens;      // non-null only for wildcard subscriptions
    public readonly string SubjectKey;
    public readonly ulong QueueId;       // 0 = unqueued
    public readonly QueueGroup? Group;
    /// <summary>M9: this row's target is a mesh route, not a local client. Two consequences, both
    /// structural: the encoded frame is a PUB (a peer is not a subscriber with an sid — it is another
    /// routing domain), and a message that ARRIVED from a route must not traverse route rows again,
    /// which is what makes the mesh loop-free without a per-message origin tag (§11 correction: the
    /// "reserved MessageRef.origin slot" was never materialized — the MsgBuf header's 16 bytes are all
    /// spent on capacity/refs/len/class, and carrying origin there would tax the hot path for a check
    /// this flag makes unnecessary). A bool field, not `is Route`, to keep the fan-out loop type-free.</summary>
    public readonly bool IsRoute;
    public int Tail;                     // -1 = unbounded; else remaining deliveries
    public int Active = 1;

    public Subscription(IDeliveryTarget target, uint sid, ulong subjectId, long[]? tokens, string subjectKey,
        ulong queueId, QueueGroup? group, uint maxMsgs, bool isRoute = false)
    {
        Target = target;
        Sid = sid;
        SubjectId = subjectId;
        Tokens = tokens;
        SubjectKey = subjectKey;
        QueueId = queueId;
        Group = group;
        IsRoute = isRoute;
        Tail = maxMsgs == 0 ? -1 : (int)Math.Min(maxMsgs, int.MaxValue - 1);
    }
}

/// <summary>Queue-group identity is stable across snapshot rebuilds (fairness cursor survives);
/// the member array is swapped by the writer and read lock-free by publishers.</summary>
internal sealed class QueueGroup
{
    private Subscription[] _members = [];
    private int _cursor;

    public Subscription? Pick()
    {
        Subscription[] members = Volatile.Read(ref _members);
        if (members.Length == 0)
            return null;
        uint start = (uint)Interlocked.Increment(ref _cursor) % (uint)members.Length;
        for (int k = 0; k < members.Length; k++)
        {
            var s = members[(start + k) % members.Length];
            if (Volatile.Read(ref s.Active) == 1)
                return s;
        }
        return null;
    }

    public void SetMembers(Subscription[] members) => Volatile.Write(ref _members, members);
    public int MemberCount => Volatile.Read(ref _members).Length;
}

/// <summary>Immutable delivery plan for one subject position.</summary>
internal struct SubjectBlock
{
    public Subscription[] Plain;
    public QueueGroup[] Groups;
}

/// <summary>Immutable wildcard trie node (writer-built, publisher-read).</summary>
internal sealed class WNode
{
    public WNode? Star;
    public WNode? Gt;                    // '>' child: matches any ≥1 remaining tokens
    public long[] Keys = [];
    public WNode[] Kids = [];
    public SubjectBlock Block;           // one block per node (plain + groups merged)
}

/// <summary>Published routing state (DESIGN.md B7): exact SwissTable + trie + stable group objects.
/// Native FlatMap is reclaimed by Anvil's finalizer backstop once the snapshot dies — M3 avoids
/// epoch machinery deliberately (toolkit phase-2 rule); the ring-reclamation grace below is the
/// only lifetime protocol we need.</summary>
internal sealed unsafe class RoutingSnapshot
{
    public static readonly RoutingSnapshot Empty = new();

    public readonly Anvil.Collections.FlatMap<ulong, int, Anvil.Collections.U64> Exact;
    public readonly SubjectBlock[] Blocks;
    public readonly WNode? WildRoot;
    public readonly int SubCount;

    public RoutingSnapshot()
    {
        Exact = new Anvil.Collections.FlatMap<ulong, int, Anvil.Collections.U64>(16);
        Blocks = [];
        WildRoot = null;
        SubCount = 0;
    }

    public RoutingSnapshot(Anvil.Collections.FlatMap<ulong, int, Anvil.Collections.U64> exact,
        SubjectBlock[] blocks, WNode? wildRoot, int subCount)
        => (Exact, Blocks, WildRoot, SubCount) = (exact, blocks, wildRoot, subCount);
}

/// <summary>
/// The M3 router (DESIGN.md §7): read-mostly COW routing with global subject interning. Readers
/// (every PUB on every conn thread) walk the published snapshot with zero locks; writers
/// (SUB/UNSUB/conn-close — connection-rate events) serialize under one lock and swap the root.
///
/// Cross-thread delivery: the publisher encodes an inline-ref DELIVER frame into a MsgBuf and
/// enqueues into the target conn's ring via a sequence-gated handoff (Conn.EnqueueRemote) —
/// retired rings are reclaimed by a sweeper only after in-flight enqueues drain. That mini-epoch
/// is the entire reclamation machinery; no hazard pointers needed.
/// </summary>
internal sealed class Router
{
    private readonly Server _server;
    private readonly InternTable _intern;
    private readonly Lock _write = new();
    private readonly List<Subscription> _subs = [];
    private readonly Dictionary<(string, ulong), QueueGroup> _groups = [];
    private readonly List<(IDeliveryTarget Conn, DateTime RetiredUtc)> _retiring = [];
    private RoutingSnapshot _snap = RoutingSnapshot.Empty;

    public Router(Server server)
    {
        _server = server;
        _intern = new InternTable();
    }

    public InternTable Intern => _intern;

    /// <summary>Snapshot read for the hot path: tokens of a published subject (cached per
    /// alias on the conn, so publishers pay tokenize only once per subject).</summary>
    public long[] Tokenize(ReadOnlySpan<byte> subject) => _intern.Tokenize(subject);
    public ulong InternSubject(ReadOnlySpan<byte> subject) => _intern.Intern(subject);
    public int ActiveSubscriptions => Volatile.Read(ref _snap).SubCount;

    // ---- writer side -----------------------------------------------------------------------------

    public bool Subscribe(IDeliveryTarget target, uint sid, ulong subjectId, long[]? tokens, string subjectKey,
        ulong queueId, byte[]? queueBytes, uint maxMsgs, bool isRoute = false)
    {
        lock (_write)
        {
            // spec §6: sid unique per connection while active — replace-at-register keeps semantics.
            // For routes the sid is a per-(subject,queue) slot allocated by Route, so a re-announce
            // replaces its own row instead of adding a second delivery leg to the same peer (which
            // would duplicate every message the mesh forwards).
            RemoveCoreLocked(target, sid);

            QueueGroup? group = null;
            if (queueId != 0)
            {
                if (!_groups.TryGetValue((subjectKey, queueId), out group))
                {
                    group = new QueueGroup();
                    _groups[(subjectKey, queueId)] = group;
                }
            }
            _subs.Add(new Subscription(target, sid, subjectId, tokens, subjectKey, queueId, group, maxMsgs, isRoute));
            PublishLocked();
            return true;
        }
    }

    /// <summary>UNSUB: maxMsgs == 0 removes now; &gt; 0 arms a delivery tail (§6) that the delivery
    /// path counts down and then removes itself.</summary>
    public void Unsubscribe(IDeliveryTarget target, uint sid, uint maxMsgs)
    {
        lock (_write)
        {
            if (maxMsgs == 0)
            {
                if (RemoveCoreLocked(target, sid))
                    PublishLocked();
                return;
            }
            foreach (var sub in _subs)
                if (sub.Target == target && sub.Sid == sid)
                {
                    Interlocked.Exchange(ref sub.Tail, (int)Math.Min(maxMsgs, int.MaxValue - 1));
                    return; // sid stays active until the tail flushes — no snapshot change needed
                }
        }
    }

    /// <summary>Conn teardown: drop all subs, retire the delivery ring for the sweeper.</summary>
    public void RemoveConn(IDeliveryTarget conn)
    {
        lock (_write)
        {
            int removed = 0;
            for (int i = _subs.Count - 1; i >= 0; i--)
            {
                if (_subs[i].Target != conn)
                    continue;
                _subs[i].Active = 0;
                _subs.RemoveAt(i);
                removed++;
            }
            if (removed > 0)
            {
                DropEmptyGroupsLocked();
                PublishLocked();
            }
            _retiring.Add((conn, DateTime.UtcNow));
        }
    }

    /// <summary>Retired-conn sweep: release stranded deliveries + dispose rings once no in-flight
    /// enqueue can exist (Conn ring is dead-flagged through its own sequence gate).</summary>
    public void SweepRetired()
    {
        IDeliveryTarget[] due;
        lock (_write)
        {
            DateTime cutoff = DateTime.UtcNow - TimeSpan.FromSeconds(2); // settle window ≫ publish work
            due = [.. _retiring.Where(e => e.RetiredUtc < cutoff).Select(e => e.Conn)];
            if (due.Length > 0)
                _retiring.RemoveAll(e => e.RetiredUtc < cutoff);
        }
        foreach (var conn in due)
            conn.RetireDelivery();
    }

    private bool RemoveCoreLocked(IDeliveryTarget target, uint sid)
    {
        for (int i = 0; i < _subs.Count; i++)
        {
            var s = _subs[i];
            if (s.Target == target && s.Sid == sid)
            {
                s.Active = 0;
                _subs.RemoveAt(i);
                DropEmptyGroupsLocked();
                return true;
            }
        }
        return false;
    }

    /// <summary>Server-stop flush: retire everything pending (joins already done, gate drains
    /// are trivially complete).</summary>
    public void DisposeRetired()
    {
        IDeliveryTarget[] all;
        lock (_write)
        {
            all = [.. _retiring.Select(e => e.Conn)];
            _retiring.Clear();
        }
        foreach (var conn in all)
            conn.RetireDelivery();
    }

    /// <summary>Ops/test probe: would a publish on this subject deliver right now? (exact
    /// map + trie walk, no allocation beyond tokenization)</summary>
    public bool HasMatchingSubscriptions(ReadOnlySpan<byte> subject)
    {
        RoutingSnapshot snap = Volatile.Read(ref _snap);
        ulong id = _intern.Intern(subject);
        if (snap.Exact.ContainsKey(id))
            return true;
        long[] tokens = _intern.Tokenize(subject);
        return snap.WildRoot is not null && ProbeNode(snap.WildRoot, tokens, 0);
    }

    private static bool ProbeNode(WNode node, long[] tokens, int i)
    {
        int m = tokens.Length;
        if (node.Gt is not null && i < m && (node.Gt.Block.Plain.Length > 0 || node.Gt.Block.Groups.Length > 0))
            return true;
        if (i == m)
            return node.Block.Plain.Length > 0 || node.Block.Groups.Length > 0;
        if (node.Star is not null && ProbeNode(node.Star, tokens, i + 1))
            return true;
        int idx = Array.IndexOf(node.Keys, tokens[i]);
        return idx >= 0 && ProbeNode(node.Kids[idx], tokens, i + 1);
    }

    public void Dispose()
    {
        // release the live snapshot's native map; retired generations go with GC/finalizers
        lock (_write)
        {
            DisposeRetiredCoreLocked();
            Volatile.Read(ref _snap).Exact.Dispose();
            _snap = RoutingSnapshot.Empty;
            _subs.Clear();
        }
        _intern.Dispose();
    }

    private void DisposeRetiredCoreLocked()
    {
        foreach (var (conn, _) in _retiring)
            conn.RetireDelivery();
        _retiring.Clear();
    }

    private void DropEmptyGroupsLocked()
    {
        using var en = _groups.GetEnumerator();
        var dead = new List<(string, ulong)>();
        foreach (var (key, g) in _groups)
            if (g.MemberCount == 0)
                dead.Add(key);
        foreach (var key in dead)
            _groups.Remove(key);
    }

    private void PublishLocked()
    {
        // canonical → immutable projection (O(total subs); documented ceiling ~10⁴, DESIGN §13.1)
        var exactBuilders = new Dictionary<ulong, (List<Subscription> Plain, List<QueueGroup> Groups)?>();
        var wildBuilders = new Dictionary<WNode, (List<Subscription> Plain, List<QueueGroup> Groups)>();
        WNode? wildRoot = null;
        var groupMembers = new Dictionary<QueueGroup, List<Subscription>>();

        foreach (var s in _subs)
        {
            if (s.Group is not null)
            {
                if (!groupMembers.TryGetValue(s.Group, out var ms))
                    groupMembers[s.Group] = ms = [];
                ms.Add(s);
            }
            if (s.Tokens is null)
            {
                ref var bucket = ref System.Runtime.InteropServices.CollectionsMarshal.GetValueRefOrAddDefault(exactBuilders, s.SubjectId, out _);
                bucket ??= (new List<Subscription>(), new List<QueueGroup>());
                if (s.Group is not null)
                {
                    if (!bucket.Value.Groups.Contains(s.Group))
                        bucket.Value.Groups.Add(s.Group);
                }
                else bucket.Value.Plain.Add(s);
            }
            else
            {
                wildRoot ??= new WNode();
                WNode node = wildRoot;
                foreach (long t in s.Tokens)
                {
                    switch (t)
                    {
                        case InternTable.TokenStar:
                            node.Star ??= new WNode();
                            node = node.Star;
                            break;
                        case InternTable.TokenGt:
                            node.Gt ??= new WNode();
                            node = node.Gt;
                            break;
                        default:
                            int idx = Array.IndexOf(node.Keys, t);
                            if (idx < 0)
                            {
                                idx = node.Keys.Length;
                                Array.Resize(ref node.Keys, idx + 1);
                                Array.Resize(ref node.Kids, idx + 1);
                                node.Keys[idx] = t;
                                node.Kids[idx] = new WNode();
                            }
                            node = node.Kids[idx];
                            break;
                    }
                }
                if (!wildBuilders.TryGetValue(node, out var wb))
                    wildBuilders[node] = wb = (new List<Subscription>(), new List<QueueGroup>());
                if (s.Group is not null)
                {
                    if (!wb.Groups.Contains(s.Group))
                        wb.Groups.Add(s.Group);
                }
                else wb.Plain.Add(s);
            }
        }

        foreach (var (group, members) in groupMembers)
            group.SetMembers([.. members]);
        // groups whose members all vanished this build must not appear in blocks:
        foreach (var kv in exactBuilders.ToArray())
            if (kv.Value.HasValue)
                exactBuilders[kv.Key] = (kv.Value.Value.Plain, [.. kv.Value.Value.Groups.Where(g => g.MemberCount > 0)]);
        foreach (var kv in wildBuilders.ToArray())
            wildBuilders[kv.Key] = (kv.Value.Plain, [.. kv.Value.Groups.Where(g => g.MemberCount > 0)]);

        var blocks = new List<SubjectBlock>();
        var map = new Anvil.Collections.FlatMap<ulong, int, Anvil.Collections.U64>((nuint)Math.Max(64, exactBuilders.Count * 2));
        foreach (var (id, bucket) in exactBuilders)
        {
            if (bucket is null) continue;
            int idx = blocks.Count;
            blocks.Add(new SubjectBlock { Plain = [.. bucket.Value.Plain], Groups = [.. bucket.Value.Groups] });
            map.TryAdd(id, idx);
        }

        foreach (var (node, wb) in wildBuilders)
            node.Block = new SubjectBlock { Plain = [.. wb.Plain], Groups = [.. wb.Groups] };

        Volatile.Write(ref _snap, new RoutingSnapshot(map, [.. blocks], wildRoot, _subs.Count));
    }

    // ---- reader side -----------------------------------------------------------------------------

    /// <summary>Hot path: lock-free snapshot read, exact probe + (if any) trie walk, inline-ref
    /// DELIVER encoding, per-target ring handoff. Publisher thread pays: one map probe, one encode
    /// and one enqueue per matching subscription — the M3 fan-out budget.</summary>
    public void Publish(ulong subjectId, long[] tokens, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, bool forwardRoutes = true)
    {
        RoutingSnapshot snap = Volatile.Read(ref _snap);
        if (snap.Exact.TryGetValue(subjectId, out int blockIdx))
            DeliverBlock(snap.Blocks[blockIdx], subjectBytes, replyBytes, payload, forwardRoutes);

        if (snap.WildRoot is not null && tokens.Length > 0)
            MatchNode(snap.WildRoot, tokens, 0, subjectBytes, replyBytes, payload, forwardRoutes);
    }

    private void MatchNode(WNode node, long[] tokens, int i,
        ReadOnlySpan<byte> subjectBytes, ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload,
        bool forwardRoutes)
    {
        int m = tokens.Length;
        if (node.Gt is not null && i < m)
            DeliverBlock(node.Gt.Block, subjectBytes, replyBytes, payload, forwardRoutes); // '>' eats ≥1 remaining tokens
        if (i == m)
        {
            DeliverBlock(node.Block, subjectBytes, replyBytes, payload, forwardRoutes);
            return;
        }
        if (node.Star is not null)
            MatchNode(node.Star, tokens, i + 1, subjectBytes, replyBytes, payload, forwardRoutes);
        int idx = Array.IndexOf(node.Keys, tokens[i]);
        if (idx >= 0)
            MatchNode(node.Kids[idx], tokens, i + 1, subjectBytes, replyBytes, payload, forwardRoutes);
    }

    private void DeliverBlock(in SubjectBlock block, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, bool forwardRoutes)
    {
        foreach (var s in block.Plain)
            Deliver(s, subjectBytes, replyBytes, payload, forwardRoutes);
        foreach (var g in block.Groups)
        {
            var member = g.Pick();
            if (member is not null)
                Deliver(member, subjectBytes, replyBytes, payload, forwardRoutes);
        }
    }

    private void Deliver(Subscription s, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, bool forwardRoutes)
    {
        if (Volatile.Read(ref s.Active) == 0)
            return;
        if (s.IsRoute && !forwardRoutes)
            return; // M9 loop filter: traffic that arrived from the mesh is never re-forwarded
        if (s.Tail >= 0)
        {
            int remaining = Interlocked.Decrement(ref s.Tail);
            if (remaining < 0)
                return;
            if (remaining == 0)
            {
                Unsubscribe(s.Target, s.Sid, 0); // tail flush complete — rare writer event
                // still deliver THIS message (tail counted it)
            }
        }

        // M9: a peer is a routing domain, not a subscriber — the mesh carries PUBs (there is no sid
        // to address). Header width differs by exactly one u32, so the size math branches too.
        int fixedBytes = s.IsRoute ? PubFixed.WireSize : DeliverFixed.WireSize;
        int frameSize = Bwp.FrameHeaderSize + fixedBytes
                        + 2 + subjectBytes.Length
                        + (replyBytes.IsEmpty ? 0 : 2 + replyBytes.Length)
                        + payload.Length;
        long buf;
        try
        {
            buf = _server.Pool.Acquire(frameSize);
            var w = new BinWriter(MsgBuf.AsSpan(buf, frameSize));
            SubjectRef subject = SubjectRef.OfInline(subjectBytes);
            SubjectRef reply = replyBytes.IsEmpty ? SubjectRef.None : SubjectRef.OfInline(replyBytes);
            if (s.IsRoute)
                Frames.WritePub(ref w, subject, reply, payload);
            else
                Frames.WriteDeliver(ref w, s.Sid, subject, reply, payload);
            MsgBuf.SetLength(buf, (int)w.Position);
        }
        catch (Exception)
        {
            return; // pool pressure: drop this fan-out leg (slow-consumer policy covers rings)
        }

        MsgBuf.AddRef(buf); // refs before handoff (B6)
        if (s.Target.EnqueueRemote(buf))
            Interlocked.Add(ref _server.Stats.Delivered, 1);
        else
            _server.Pool.Release(buf);
    }
}
