using System.Net;
using Bellows.Messaging;
using Bellows.Runtime;
using MemoryPack;
using Xunit;

namespace Bellows.Messaging.Tests;

/// <summary>32 × long = 256 B of scalars: payload-size chosen so a boundary-copy regression
/// (BellowsMessage + ToArray, +~310 B/msg) can never hide inside the budget headroom.</summary>
[Message("gates.blob")]
[MemoryPackable]
internal partial struct Blob256
{
    public long A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P;
    public long Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD, AE, AF;

    public static Blob256 Sample => new()
    {
        A = 1, B = 2, C = 3, D = 4, E = 5, F = 6, G = 7, H = 8,
        I = 9, J = 10, K = 11, L = 12, M = 13, N = 14, O = 15, P = 16,
        Q = 17, R = 18, S = 19, T = 20, U = 21, V = 22, W = 23, X = 24,
        Y = 25, Z = 26, AA = 27, AB = 28, AC = 29, AD = 30, AE = 31, AF = 32,
    };
}

/// <summary>
/// P3 CI allocation gate (docs/MESSAGING.md §5/§7): steady-state bytes per message on the live
/// bus loop, warm pools, flat struct — the span lane's contract is "no payload copy, no
/// BellowsMessage, one MessageContext per delivery" (process-wide counter includes the embedded
/// server's routing share). Allocation (unlike timing) is stable enough for a per-PR assert;
/// measure the truth with tools/Bellows.BusBench before touching the budget.
/// </summary>
public class PerfGateTests
{
    /// <summary>Quiet-machine value ~430 B/msg with parallelism disabled (ctx + pump-side echo +
    /// server routing, process-wide); 800 B catches a re-introduced boundary copy (+~310) with
    /// headroom for shared-runner pool effects. CI iterated: the original 700 measured 982 because
    /// class-parallelism charged foreign startup allocation to the window (see AssemblyInfo).</summary>
    public const double AllocBudgetPerMsg = 800;

    [Fact]
    public async Task Bus_SteadyState_Allocation_Per_Message_Is_Bounded()
    {
        var server = new Server(new ServerConfig { Engine = ServerEngine.BclAsync });
        await server.StartAsync(new IPEndPoint(IPAddress.Loopback, 0));
        try
        {
            long hits = 0;
            Blob256 blob = Blob256.Sample;
            await using var sub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("blob", e => e.Consume<Blob256, Sink>(() => new Sink(() => Interlocked.Increment(ref hits)))));
            await using var pub = await BellowsBus.CreateAsync(o => o
                .Connect($"127.0.0.1:{server.Port}")
                .Endpoint("p", e => e.Consume<Blob256, Sink>(() => new Sink(() => { }))));

            Assert.True(await WaitUntil(() => server.HasMatchingSubscriptions("gates.blob")), "sub never visible");

            const int n = 20_000;
            // warm: JIT + ArrayPool + alias caches
            for (int i = 0; i < 2_000; i++)
                pub.Publish("gates.blob", in blob);
            Assert.True(await WaitUntil(() => Volatile.Read(ref hits) >= 2_000, 10_000));
            Interlocked.Exchange(ref hits, 0);
            GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();

            long before = GC.GetTotalAllocatedBytes(true); // process-wide: covers the pump thread too
            long beforeSelf = GC.GetAllocatedBytesForCurrentThread(); // caller-thread only: the publish path itself
            for (int i = 0; i < n; i++)
            {
                pub.Publish("gates.blob", in blob);
                while (i - Volatile.Read(ref hits) > 512)
                    Thread.SpinWait(20); // alloc-free pacing (Task.Yield would allocate continuations)
            }
            Assert.True(await WaitUntil(() => Volatile.Read(ref hits) >= n, 30_000),
                $"only {hits}/{n} delivered");
            double allocPerMsg = (GC.GetTotalAllocatedBytes(true) - before) / (double)n;
            double publishAllocPerMsg = (GC.GetAllocatedBytesForCurrentThread() - beforeSelf) / (double)n;

            // Caller-thread gate: the publish path (encode rents + client staging) must stay
            // pool-warm. 160 B is measured ~99 on the quietest runner with headroom for shared
            // ArrayPool buckets — a naive per-publish `new byte[]` (+272) would blow straight
            // through it. Process-wide delivery gate below catches the copy-lane regressions.
            Assert.True(publishAllocPerMsg <= 160,
                $"publish-path allocation {publishAllocPerMsg:F1} B/msg on the caller thread (budget 160)");
            Assert.True(allocPerMsg <= AllocBudgetPerMsg,
                $"bus steady-state allocation {allocPerMsg:F1} B/msg exceeds the {AllocBudgetPerMsg:F0} B budget (span-lane regression?)");
            Assert.Equal(0, sub.DecodeFailures + sub.HandlerFailures + sub.DroppedWhenFull);
        }
        finally
        {
            await server.DisposeAsync();
        }
    }

    private sealed class Sink(Action onMessage) : IConsumer<Blob256>
    {
        public ValueTask Consume(MessageContext ctx, Blob256 message)
        {
            onMessage();
            return default;
        }
    }

    private static async Task<bool> WaitUntil(Func<bool> condition, int timeoutMs = 5000)
    {
        for (int waited = 0; waited < timeoutMs; waited += 20)
        {
            if (condition())
                return true;
            await Task.Delay(20);
        }
        return condition();
    }
}
