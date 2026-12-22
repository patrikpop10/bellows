using System.Linq;
using Anvil.IO;
using Bellows.Protocol.Wire;
using Bellows.Runtime;

namespace Bellows.Routing;

/// <summary>The wire format a matched subscription must be encoded for (M9 route mesh, post-1.0 NATS
/// bridge). <see cref="Route"/> is the only value whose rows are remote interest: they are excluded
/// from the mesh delta (never re-announced) and from the per-publish mask's "local" meaning.</summary>
internal enum TargetWire : byte
{
    /// <summary>A local BWP client connection: encode DELIVER.</summary>
    Client = 0,
    /// <summary>A mesh peer: encode PUB, and treat as remote interest.</summary>
    Route = 1,
    /// <summary>A NATS text-protocol client accepted by the ingest bridge: encode MSG. It is LOCAL
    /// interest for the mesh — the bridge is a front door, not a second routing domain.</summary>
    Nats = 2,
}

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
    /// <summary>Queue group name (null = unqueued). M9 needs the bytes, not just the interned id:
    /// an RSUB carries the group name to a peer that has never seen our alias space.</summary>
    public readonly string? QueueKey;
    public readonly QueueGroup? Group;
    /// <summary>Which wire this row's frame must be encoded for, and what the fan-out rules say about
    /// it. A field, not `is Route`/`is Nats`, so the hot fan-out loop stays type-free.
    ///
    /// M9's plan put loop detection on "the reserved 16-byte MessageRef.origin slot"; that slot never
    /// existed (§11 corrected, DESIGN §25), and loop-freedom is structural instead: a message that
    /// arrived from a peer never traverses Route rows again. Post-1.0 note: a NATS bridge subscriber is
    /// LOCAL interest for mesh purposes — it is announced to peers like any BWP subscriber — so
    /// "route-ness" (delta skip, mask, ingress filter) and "wire kind" (which encoder) had to stop
    /// being the same boolean.</summary>
    public readonly TargetWire Wire;
    /// <summary>Bit index (0..63) of this route in the per-publish mesh mask, or -1 for a local row.
    /// Allocated per live link by Server so two links never share a bit; -1 means the fan-out loop
    /// skips the mask entirely — that is the whole non-mesh cost of the feature.</summary>
    public readonly int MeshSlot;
    /// <summary>Queue-group weight: 1 for a local subscriber, or the number of subscribers a mesh leg
    /// stands for (carried by RSUB). Read by publishers with a plain volatile access — changing it must
    /// never require a snapshot rebuild, or every refcount move would cost a COW projection.</summary>
    public int MeshWeight = 1;
    public int Tail;                     // -1 = unbounded; else remaining deliveries
    public int Active = 1;

    public Subscription(IDeliveryTarget target, uint sid, ulong subjectId, long[]? tokens, string subjectKey,
        ulong queueId, QueueGroup? group, uint maxMsgs, TargetWire wire = TargetWire.Client, string? queueKey = null,
        int meshSlot = -1)
    {
        Target = target;
        Sid = sid;
        SubjectId = subjectId;
        Tokens = tokens;
        SubjectKey = subjectKey;
        QueueId = queueId;
        QueueKey = queueKey;
        Group = group;
        Wire = wire;
        MeshSlot = wire == TargetWire.Route ? meshSlot : -1;   // only mesh legs consult the mask
        Tail = maxMsgs == 0 ? -1 : (int)Math.Min(maxMsgs, int.MaxValue - 1);
    }
}

/// <summary>Queue-group identity is stable across snapshot rebuilds (fairness cursor survives);
/// the member array is swapped by the writer and read lock-free by publishers.</summary>
internal sealed class QueueGroup
{
    private Subscription[] _members = [];
    private int _cursor;

    /// <summary>Round-robin one member. <c>allowRemote=false</c> restricts the choice to local
    /// subscribers, which M9 needs on the mesh-ingress path: if a forwarded message's group pick lands
    /// on the row pointing BACK to the origin, the loop filter would mask it and the message would be
    /// dropped for everyone (measured: 166/200 delivered before this existed). Skipping route members
    /// instead of masking them keeps "exactly one copy per publish" true across the mesh.</summary>
    public Subscription? Pick(bool allowRemote = true)
    {
        Subscription[] members = Volatile.Read(ref _members);
        if (members.Length == 0)
            return null;

        // Weighted round-robin over ELIGIBLE members. Two separate biases this has to avoid, both
        // measured rather than guessed: (1) skipping an ineligible member by scanning forward hands it
        // the next pick too, which produced 89/178 between two peers of the same node; (2) treating a
        // mesh leg as one subscriber starves the node behind it (533/267 across nodes). So the cursor
        // advances over total weight, and weights are summed only over members allowed this pass.
        int total = 0;
        for (int i = 0; i < members.Length; i++)
        {
            var s = members[i];
            if (Volatile.Read(ref s.Active) != 1)
                continue;
            if (!allowRemote && s.MeshSlot >= 0)
                continue;
            total += Math.Max(1, Volatile.Read(ref s.MeshWeight));
        }
        if (total == 0)
            return null;
        int r = (int)((uint)Interlocked.Increment(ref _cursor) % (uint)total);
        for (int i = 0; i < members.Length; i++)
        {
            var s = members[i];
            if (Volatile.Read(ref s.Active) != 1)
                continue;
            if (!allowRemote && s.MeshSlot >= 0)
                continue;
            r -= Math.Max(1, Volatile.Read(ref s.MeshWeight));
            if (r < 0)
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

    /// <summary>Shared empty plan. A `default(SubjectBlock)` has NULL arrays, and the trie only builds
    /// blocks for nodes that actually hold subscriptions — so an INTERIOR node (a strict prefix of some
    /// wildcard, e.g. the "a" in "a.>") left `Block` default and every walk that terminated there
    /// dereferenced nulls: publishing "a" killed the publisher with CLOSE(ProtocolViolation), and
    /// HasMatchingSubscriptions threw the same way. Found by M9's mesh tests, fixed structurally rather
    /// than by null-checking each call site (RouterTests.Publish_To_Prefix_Of_A_Wildcard_Sub_Is_Not_Fatal).</summary>
    public static readonly SubjectBlock Empty = new() { Plain = [], Groups = [] };
}

/// <summary>Immutable wildcard trie node (writer-built, publisher-read).</summary>
internal sealed class WNode
{
    public WNode? Star;
    public WNode? Gt;                    // '>' child: matches any ≥1 remaining tokens
    public long[] Keys = [];
    public WNode[] Kids = [];
    public SubjectBlock Block = SubjectBlock.Empty;   // one block per node (plain + groups merged)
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
        ulong queueId, byte[]? queueBytes, uint maxMsgs, TargetWire wire = TargetWire.Client)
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
            _subs.Add(new Subscription(target, sid, subjectId, tokens, subjectKey, queueId, group, maxMsgs,
                wire, queueBytes is null ? null : System.Text.Encoding.UTF8.GetString(queueBytes)));
            PublishLocked();
        }
        // AFTER the lock: dispatching to the mesh takes the route-table lock, and route teardown takes
        // that lock before calling back in here (PublishLocked's note). Same rule on every writer.
        FlushMesh();
        return true;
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
            }
            else
            {
                foreach (var sub in _subs)
                    if (sub.Target == target && sub.Sid == sid)
                    {
                        // sid stays active until the tail flushes — no snapshot change needed. Interest
                        // is NOT retracted here on purpose: the peer must keep receiving the tail's
                        // remaining messages, and the flush calls Unsubscribe(...,0) when it ends.
                        Interlocked.Exchange(ref sub.Tail, (int)Math.Min(maxMsgs, int.MaxValue - 1));
                        break;
                    }
            }
        }
        FlushMesh();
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
        FlushMesh();   // a dead conn's interest must be retracted from the mesh, outside the lock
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

        _ = Interlocked.Increment(ref _rebuilds);

        // ---- M9 mesh delta: what this node's LOCAL subscriptions now are, vs what we announced ----
        // Computed HERE from the canonical set after the mutation, never at the SUB/UNSUB call sites.
        // Two reasons, one correctness and one cost:
        //  * Subscribe() replace-at-registers (RemoveCore + add) and tail-unsub retire both come
        //    through this door. A site-level hook would emit RUNSUB+RSUB for a subscription that never
        //    actually disappeared — and a peer that briefly retracts interest drops messages the mesh
        //    could have delivered. Diffing the settled set makes that impossible by construction.
        //  * Route rows are SKIPPED, which is the "never re-announce remote interest" loop rule
        //    (docs/CLUSTERING.md §5) expressed as one line instead of a protocol mechanism.
        // Batching (DESIGN §13.1, the named risk): this is O(local subs) inside an already O(subs)
        // rebuild, so an inbound announce storm costs one swap per drained frame batch, not per frame
        // — _rebuilds is exactly the counter ClusterTests asserts on.
        // ABSOLUTE member counts, not presence bits: a queue group growing from 1 to 2 members on this
        // node must re-announce, or the peer keeps weighting our leg as a single subscriber and the
        // group's traffic skews 2:1 per node (measured 533/267 before this existed).
        var next = new Dictionary<(string Subject, string? Queue), int>(_meshInterest.Count);
        foreach (var s in _subs)
        {
            if (s.Wire == TargetWire.Route)
                continue;   // remote interest is never re-announced (mesh loop rule)
            (string, string?) key = (s.SubjectKey, s.QueueKey);
            next.TryGetValue(key, out int n);
            if (n < ushort.MaxValue) n++;   // saturating: "at least this many" is all the peer needs
            next[key] = n;
        }
        List<(string Subject, string? Queue)>? added = null, removed = null;
        List<(string Subject, string? Queue, int Count)>? resized = null;
        foreach (var (key, n) in next)
        {
            if (!_meshInterest.TryGetValue(key, out int old))
                (added ??= []).Add(key);
            else if (old != n)
                (resized ??= []).Add((key.Subject, key.Queue, n));
        }
        foreach (var (key, n) in _meshInterest)
            if (n > 0 && !next.ContainsKey(key))
                (removed ??= []).Add(key);
        _meshInterest = next;
        Volatile.Write(ref _snap, new RoutingSnapshot(map, [.. blocks], wildRoot, _subs.Count));
        // Ordered, but NOT dispatched from here: PublishLocked runs holding _write, and the mesh
        // dispatch takes the route-table lock — while route teardown takes the route lock and then
        // calls RemoveConn (which wants _write). That is an AB-BA deadlock waiting to fire under a
        // flap test. So the delta is queued here and FlushMesh() sends it after _write is released.
        if (added is not null)
            foreach (var k in added)
                _meshPending.Add((true, k.Subject, k.Queue, next[(k.Subject, k.Queue)]));
        if (resized is not null)
            foreach (var k in resized)
                _meshPending.Add((true, k.Subject, k.Queue, k.Count));
        if (removed is not null)
            foreach (var k in removed)
                _meshPending.Add((false, k.Subject, k.Queue, 0));
    }

    /// <summary>Send the interest deltas accumulated by rebuilds since the last call. MUST be invoked
    /// outside <c>_write</c> (see the lock-order note in PublishLocked).</summary>
    public void FlushMesh()
    {
        List<(bool Present, string Subject, string? Queue, int Count)>? batch = null;
        lock (_write)
        {
            if (_meshPending.Count == 0)
                return;
            batch = _meshPending;
            _meshPending = [];
        }
        foreach (var op in batch!)
            _server.AnnounceMesh(op.Present, op.Subject, op.Queue, op.Count);
    }

    // ---- M9 mesh interest surface -------------------------------------------------------------------

    private long _rebuilds;
    private Dictionary<(string Subject, string? Queue), int> _meshInterest = [];
    private List<(bool Present, string Subject, string? Queue, int Count)> _meshPending = [];

    /// <summary>Snapshot rebuild count — the §13.1 risk made measurable.</summary>
    public long SnapshotRebuilds => Volatile.Read(ref _rebuilds);

    /// <summary>Current LOCAL mesh interest (subject, queue) pairs. A route that comes up mid-life (or
    /// after a flap, P4) replays exactly this, so the peer's mirror converges to the truth rather than
    /// to whatever churn happened since boot.</summary>
    public (string Subject, string? Queue)[] LocalInterest()
    {
        lock (_write)
            return [.. _meshInterest.Keys];
    }

    /// <summary>Members behind one (subject, queue) pair on THIS node — the weight a replayed RSUB
    /// must carry so the peer's leg counts for what it stands for.</summary>
    public int LocalInterestCount(string subject, string? queue)
    {
        lock (_write)
            return _meshInterest.GetValueOrDefault((subject, queue));
    }

    /// <summary>Apply a drained batch of peer announcements in ONE snapshot swap (§13.1 batching).
    /// Returns the number of rows changed; per-frame Subscribe() would cost N rebuilds for N frames.</summary>
    public int ApplyMeshRows(IDeliveryTarget route, int meshSlot,
        List<(uint Sid, ulong SubjectId, long[]? Tokens, string SubjectKey, ulong QueueId, byte[]? QueueBytes, string? QueueKey, int Weight)> rows,
        List<uint> retracted)
    {
        if (rows.Count == 0 && retracted.Count == 0)
            return 0;
        lock (_write)
        {
            foreach (var r in rows)
            {
                QueueGroup? group = null;
                if (r.QueueId != 0)
                {
                    if (!_groups.TryGetValue((r.SubjectKey, r.QueueId), out group))
                    {
                        group = new QueueGroup();
                        _groups[(r.SubjectKey, r.QueueId)] = group;
                    }
                }
                RemoveCoreLocked(route, r.Sid);
                var row = new Subscription(route, r.Sid, r.SubjectId, r.Tokens, r.SubjectKey,
                    r.QueueId, group, 0, TargetWire.Route, r.QueueKey, meshSlot);
                Volatile.Write(ref row.MeshWeight, Math.Max(1, r.Weight));
                _subs.Add(row);
            }
            foreach (uint sid in retracted)
                RemoveCoreLocked(route, sid);
            PublishLocked();
        }
        // A route applying peer announcements must not echo them back out (§5 skip in PublishLocked
        // already keeps the SET stable); flushing here is what lets a *local* delta that rode the same
        // rebuild go out without holding _write across the route dispatch.
        FlushMesh();
        return rows.Count + retracted.Count;
    }

    /// <summary>Re-weight an existing mesh leg when the peer re-announces the same interest with a
    /// different member count. Deliberately does NOT rebuild the snapshot: the row identity is
    /// unchanged, publishers read the weight volatile, and a COW swap per refcount move would put
    /// §13.1's cost back exactly where the batching removed it.</summary>
    public void UpdateMeshWeight(IDeliveryTarget route, uint sid, int weight)
    {
        weight = Math.Max(1, weight);
        lock (_write)
        {
            for (int i = 0; i < _subs.Count; i++)
            {
                var s = _subs[i];
                if (s.Target == route && s.Sid == sid)
                {
                    if (Volatile.Read(ref s.MeshWeight) == weight)
                        return;
                    Volatile.Write(ref s.MeshWeight, weight);
                    return;
                }
            }
        }
    }

    // ---- reader side -----------------------------------------------------------------------------

    /// <summary>Hot path: lock-free snapshot read, exact probe + (if any) trie walk, inline-ref
    /// DELIVER encoding, per-target ring handoff. Publisher thread pays: one map probe, one encode
    /// and one enqueue per matching subscription — the M3 fan-out budget.</summary>
    public void Publish(ulong subjectId, long[] tokens, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, bool forwardRoutes = true)
    {
        // One mechanism does both M9 jobs. `meshSeen` is a per-publish bitmask of which peers this
        // message has already been legged to:
        //  * seeded ALL-ONES for a message that arrived FROM the mesh → every route leg is "already
        //    seen" → local-only delivery, which is the loop filter (§5) with no extra parameter;
        //  * seeded zero otherwise, and each route leg sets its peer's bit — so a peer that announced
        //    BOTH `x` and `x.*` gets ONE forwarded copy instead of two. Two rows for one message is the
        //    duplicate-delivery bug, and it is reachable from ordinary overlapping subscriptions.
        // No allocation, no cross-thread state: the mask lives on the publishing thread's stack and is
        // exact by construction (a shared stamp would race and lose messages between concurrent publishers).
        ulong meshSeen = forwardRoutes ? 0UL : ~0UL;
        RoutingSnapshot snap = Volatile.Read(ref _snap);
        if (snap.Exact.TryGetValue(subjectId, out int blockIdx))
            DeliverBlock(snap.Blocks[blockIdx], subjectBytes, replyBytes, payload, ref meshSeen, forwardRoutes);

        if (snap.WildRoot is not null && tokens.Length > 0)
            MatchNode(snap.WildRoot, tokens, 0, subjectBytes, replyBytes, payload, ref meshSeen, forwardRoutes);
    }

    private void MatchNode(WNode node, long[] tokens, int i,
        ReadOnlySpan<byte> subjectBytes, ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload,
        ref ulong meshSeen, bool allowRemote)
    {
        int m = tokens.Length;
        if (node.Gt is not null && i < m)
            DeliverBlock(node.Gt.Block, subjectBytes, replyBytes, payload, ref meshSeen, allowRemote); // '>' eats ≥1 tokens
        if (i == m)
        {
            DeliverBlock(node.Block, subjectBytes, replyBytes, payload, ref meshSeen, allowRemote);
            return;
        }
        if (node.Star is not null)
            MatchNode(node.Star, tokens, i + 1, subjectBytes, replyBytes, payload, ref meshSeen, allowRemote);
        int idx = Array.IndexOf(node.Keys, tokens[i]);
        if (idx >= 0)
            MatchNode(node.Kids[idx], tokens, i + 1, subjectBytes, replyBytes, payload, ref meshSeen, allowRemote);
    }

    private void DeliverBlock(in SubjectBlock block, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, ref ulong meshSeen, bool allowRemote)
    {
        foreach (var s in block.Plain)
            Deliver(s, subjectBytes, replyBytes, payload, ref meshSeen);
        foreach (var g in block.Groups)
        {
            // allowRemote=false on the mesh-ingress path: choosing a route member there would be
            // masked away and the message would vanish instead of reaching a local subscriber.
            var member = g.Pick(allowRemote);
            if (member is not null)
                Deliver(member, subjectBytes, replyBytes, payload, ref meshSeen);
        }
    }

    private void Deliver(Subscription s, ReadOnlySpan<byte> subjectBytes,
        ReadOnlySpan<byte> replyBytes, ReadOnlySpan<byte> payload, ref ulong meshSeen)
    {
        if (Volatile.Read(ref s.Active) == 0)
            return;
        if (s.MeshSlot >= 0)
        {
            // Mesh leg: consult/claim this peer's bit. Covers both the local-only publish above and
            // overlapping interest from the same peer. -1 (every local client row) skips this entirely,
            // so a non-mesh node pays nothing for the mechanism.
            ulong bit = 1UL << s.MeshSlot;
            if ((meshSeen & bit) != 0)
                return;
            meshSeen |= bit;
        }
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

        // One place decides "which wire, how many bytes, which encoder" — sizing and encoding must
        // agree exactly, so they live together rather than in two conditionals a refactor can desync.
        int frameSize = s.Wire switch
        {
            // Bridge subscriber: text MSG. subject/reply travel inline (NATS has no alias space), and
            // the sid is the one the NATS client chose in its SUB.
            TargetWire.Nats => Protocol.Nats.NatsFrames.MsgSize(subjectBytes, replyBytes, s.Sid, payload.Length),
            // Mesh peer: a peer is a routing domain, not a subscriber with an sid — so a PUB. One u32
            // narrower than DELIVER, which is the whole hot-path difference.
            TargetWire.Route => Bwp.FrameHeaderSize + PubFixed.WireSize + 2 + subjectBytes.Length
                                + (replyBytes.IsEmpty ? 0 : 2 + replyBytes.Length) + payload.Length,
            _ => Bwp.FrameHeaderSize + DeliverFixed.WireSize + 2 + subjectBytes.Length
                 + (replyBytes.IsEmpty ? 0 : 2 + replyBytes.Length) + payload.Length,
        };
        long buf;
        try
        {
            buf = _server.Pool.Acquire(frameSize);
            var w = new BinWriter(MsgBuf.AsSpan(buf, frameSize));
            SubjectRef subject = SubjectRef.OfInline(subjectBytes);
            SubjectRef reply = replyBytes.IsEmpty ? SubjectRef.None : SubjectRef.OfInline(replyBytes);
            switch (s.Wire)
            {
                case TargetWire.Nats:
                    Protocol.Nats.NatsFrames.WriteMsg(ref w, subjectBytes, s.Sid, replyBytes, payload);
                    break;
                case TargetWire.Route:
                    Frames.WritePub(ref w, subject, reply, payload);
                    break;
                default:
                    Frames.WriteDeliver(ref w, s.Sid, subject, reply, payload);
                    break;
            }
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
