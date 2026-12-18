# Bellows — Application Memory Model (M6 review)

> The addendum DESIGN §6 promised for the reactor, extended to every cross-thread edge in the
> app. Companion to Anvil's `docs/memory-model.md` (toolkit primitives: MpMcRing, SpscRing,
> LockFreeStack, ByteRing ownership); this document covers what Bellows *builds on* those
> primitives and claims for itself. Machine-readable rules the code enforces, plus the
> per-edge `hb` (happens-before) argument.
>
> Current proof standard: **x86-64 (TSO) empirically + analytically clean** (126→133-test suite,
> 10 k-conn churn, 80 M-iter fuzz, multi-hour soaks). **ARM64/weak-ordering: analyzed by pattern,
> NOT yet executed** — §8 lists what must run before the reactor may default-on non-x86.

## 0. Rules

R1. All cross-thread message flow goes through a primitive with a documented publication order
    (`MpMcRing` cells, `LockFreeStack` tagged CAS, `Interlocked`, or the COW root word). Plain
    fields are owner-thread-private; `volatile`/`Volatile` marks the *exception* slots listed here.
R2. No pointer arithmetic crosses an `await` (stable-C# rules, DESIGN §18): traffic is `long`
    handles; native work is in sync helpers.
R3. Anything the GC can move is never referenced from native memory. MsgBuf headers/payloads are
    `NativeBlock` (immortal while allocated); handles are absolute addresses valid between
    `Acquire`…last `Release`.
R4. Every lost-wake risk is a **Dekker pattern** (§3) and must have the both-sides fence table
    filled in; a new one without a table row does not merge.

## 1. Shared-state inventory

| state | writer(s) | reader(s) | publication | x86 basis | weak-order basis |
|---|---|---|---|---|---|
| delivery ring cells (`MpMcRing<nuint>`) | router on any conn's owner thread | owner's writer/flush | cell seq: claim CAS → payload store → release seq store | lock + ordered stores | Vyukov queue, seq uses release/acquire (Anvil §3) — **audited** |
| `_notified` (reactor wake dedup) | foreign producers (`Interlocked.Exchange→1`) | owner (`Exchange→0` at drain-complete) | full fences both sides (§3b) | lock xchg | xchg = seq_cst both sides ✓ |
| `_gate` (mini-epoch, both engines) | remote enqueuers (foreign-only since M4 fix) | owner in `Die()` (spin `Volatile.Read`) | increment/recheck; drain waits for zero | LOCK inc + Volatile reads | inc = RMW fence; drain loop needs acquire — `Volatile.Read` ✓ |
| `_ringDead` | owner (`Volatile.Write` in `Die`) | remote enqueuers (recheck after gate inc) | store→publish ordering | TSO store order | writer side needs release BEFORE gate-zero… §4 |
| `_wake` (BCL park) | writer thread (`Interlocked.Exchange`, M4 fix) | producers (`Volatile.Read` + `TrySetResult`) | §3a | xchg full fence | xchg seq_cst ✓ |
| `_policyDead`, `_pendingCloseReason` | any thread (intent) | owner only (acts) | `volatile` / `Interlocked.CompareExchange` | — | store visibility: plain volatile may lag but **cannot be lost**; owner re-runs check on every wake → eventual ✓ (documented in §5) |
| stats counters (`ServerStats`) | all threads | ops/monitor tasks | `Interlocked.Add` writes, `Volatile.Read` snapshots | lock | RMW = release; readers advisory — counters are **advisory by design** (B15), no protocol depends on them |
| router snapshot root | writer lock holder | every publisher (`Volatile.Read`) | COW: build graph, release-store root | store order | root store must be RELEASE after all node writes — see §6 |
| intern table | stripe lock holder | readers (COW) | same pattern as router | ditto | same requirement |
| notify stack (`LockFreeStack<int>`) | foreign (`TryPush`, CAS loop) | owner single (`TryPop`) | tagged 64-bit CAS kills ABA | lock CAS | version tag is the ABA defense; push publishes fd AFTER… item is inline ✓ |
| eventfd | foreign write | owner read | kernel fd (fully ordered by syscall) | — | OS-mediated, no language fence needed |
| `MsgBuf` refcount | add: publisher (before ring store); sub: every handoff consumer | final releaser | `Interlocked` (RMW) | lock | RMW full ✓; ring release-publish orders payload-before-refs for the consumer ✓ |

## 2. Ownership map (restated; unchanged since B4)

Connection read ring (`ByteRing _rx`), `_outq`/`_held` staging (reactor), burst buffer rents
(BCL), alias/sid tables: **owner thread only**. The router is the sole foreign entry
(`IDeliveryTarget.EnqueueRemote`), and it may only: push to the delivery ring, bump
interlocked counters, write intent flags, claim+release the notify slot. Never: touch ring
`_rx`, `_outq`, `_held`, `_partial`, `_wbuf`. This invariant is why a foreign thread may never
call `FlushDeliveries()` (M4 postmortem; guard: `IsOwnerThread()` in `QueueControl`/`WakeOwner`).

## 3. The Dekker handshakes (fence tables)

### 3a. BCL writer park / producer wake

```
writer (consumer)                    producer (any router thread)
  ...drain ring to empty...
  XCHG  _wake, tcs     ── FENCE ──    enqueue (ring publish)
  recheck: Dequeue?                   LOCK  Add _pendingBytes   ── FENCE ──
  if got → work                        LOAD  _wake → TrySetResult
  else park on tcs                     (null ⇒ writer had cleared AND will see item)
```
Both sides have a full fence between their store and their peer's load (xchg / LOCK).
Weak-ordering: xchg is seq_cst, LOCK-Add is a release + the following load is acquire in the
RMW ordering — pair holds on ARM64 by ARMV8 `DMB` semantics of these instructions. ✔

### 3b. Reactor `_notified` / `DrainNotify`

```
owner flush                                 producer
  Refill… writev… empty…                     enqueue (ring publish)
  XCHG _notified, 0          ── FENCE ──    XCHG _notified, 1
  guard: TryDequeue extra?                   if saw 0 → Notify(fd) (push+eventfd)
  (extra found → re-arm + loop)
```
Same-shape proof as 3a: the xchg pair serializes; if the producer observes armed (1) it relies on
the owner's still-running loop (the guard dequeues its item, or a later iteration's does — and
if the owner EXITS that iteration it had observed an empty ring AFTER its xchg, which under the
pair means the producer's publish happened after the owner's clear, i.e. the producer's xchg
sees 0 and notifies). Closed. ✔ — This is the handshake whose *missing* fence was suspected in
M4; the actual M4 freezes were the four other layers (DESIGN §20). The guard's
`Volatile.Write(_notified, 1)` re-arm is owner-local and always followed by the owner's own
drain loop — it can never strand a wake because the same thread that sets it keeps running. ✔

### 3c. Notify stack overflow path

`TryPush` false (stack full) → `Volatile.Write _overflowScan, 1` → `DrainNotify` full-scan under
`Exchange(_overflowScan,0) != 0`. Worst case of lost store: fd never woken via stack →
eventfd write still happened (write is unconditional after push attempt) → next wake scans.
Both stores precede the eventfd syscall (ordered by the syscall itself). ✔

## 4. Mini-epoch (`_gate` ↔ `Die`/`RetireDelivery`)

Enqueue side (foreign only): `INC gate` → `LOAD ringDead/dead` → enqueue → `DEC gate`.
Retire side (owner): `STORE ringDead=1` → `spin DEC gate == 0` → drain ring/outq/held.

- An enqueuer that incremented before the store: `DEC gate == 0` waits for it; its recheck
  (after INC, ordered by the INC's RMW) sees either ringDead=1 → refuses (router releases the
  buffer) or enqueues before the drain starts… **on x86**: INC is RMW, ringDead STORE precedes
  the spin-load in program order and TSO drains stores before later loads? NO — TSO allows the
  load to pass an older store. **The gap**: store `ringDead` then load `gate`: the enqueuer's
  INC may not yet be visible, so spin passes at 0 while the enqueuer's recheck-load of
  ringDead still sees 0 → it enqueues into the (about to be) disposed ring.
  **Why it is still sound here**: `Die()` first sets `Interlocked.Exchange(_closed,1)` (an RMW =
  full fence) BEFORE reading the gate — that fence drains the ringDead/closed stores and forces
  a global ordering between the retire store and the gate loads. The enqueuer's recheck uses the
  same fence class (its INC is an RMW) → total order: either its RMW lands before the retire's
  gate-scan reads (gate≠0, retire waits) or after the retire stores (recheck sees dead, refuse).
  ✔ — On ARM64: RMW-with-`acq_rel` (what Interlocked lowers to) gives the same pairing. ✔
- Owner-thread enqueues never take the gate (M4 fix) and cannot interleave with `Die()` (same
  thread, and `Die()` is owner-only) — by construction, not by fence. ✔

## 5. Intent flags (`_policyDead`, `_pendingCloseReason`)

Any-thread set, owner-only act. Requirements: (a) eventual visibility (guaranteed; stores are
never lost, only delayed), (b) no ordering with data — policy close is idempotent (CAS) and its
consequence (teardown after drain) is re-evaluated on EVERY owner wake. A delayed store delays
the close; deliveries meanwhile are refused by ring-full — which is the same policy outcome.
Conservatively safe without a fence; documented as advisory. ✔

## 6. COW router / intern root swap

Mutators under lock: build the new snapshot graph (plain stores to fresh nodes — unreachable
by readers), then publish: `Volatile.Write(ref _root, new)`. Readers: `Volatile.Read(ref _root)`
then touch nodes. The **required** edge is release-store-after-all-node-writes: .NET's
`Volatile.Write` IS a release store (full fence semantics) — pair complete ✔ (the M3-era
`Volatile` root swap survives this review unchanged). Retired generations are reclaimed by the
settle-delay sweeper (§19): a wall-clock heuristic (2 s ≫ any in-flight read's lifetime: reads
are microsecond-scale trie walks with no blocking), not a formal epoch — accepted risk, listed
in §8; a formal per-worker epoch reclamation replaces it if ARM64 or long-pause-GC environments
demand proof.

## 7. GC-side edge (managed)

`ReactorConn._worker.OwnThread` reference-compare (`IsOwnerThread`): `Thread` object identity —
the field is `volatile`-read via property, set once at start before any foreign enqueue is
possible (workers start pre-listener). ✔

## 7b. Native-ABI footgun (M6, arm64): per-architecture struct layouts at the syscall boundary

`struct epoll_event` is NOT portable: x86-64 kernel ABI = 12 B packed (data@4); arm64/generic-ABI
ports = 16 B natural (data@8). A single `Pack=4` struct compiled for both silently zeroes the
`data` word on arm64 (kernel reads u64 at +8, beyond our +4..12 field) — the reactor's epoll
registrations then carry fd=0 and the engine "goes deaf" with healthy-looking syscalls (rc=0,
events arrive — wrong). Rule (R5): any struct crossing a SYSCALL boundary gets per-arch layout
verification (probe9 pattern: raw byte slots + `EpollAbi.Stride/DataOffset` selected from
`ProcessArchitecture`), never a single assumed packing. sizeof/offsetof asserts in unit tests
cover only the CLR's view of the struct — the kernel's view differs by architecture.

## 8. Open items (before non-x86 or reactor-default)

1. **Execute** the suite + stress harness on real ARM64 (M8 matrix includes a full `dotnet test`
   leg, not just AotSmoke). The x86-only shortcut this doc tolerates today: TSO hides any
   missing fence I did not enumerate.
2. **Settle-delay reclamation (§6)** — replace with hazard-epoch or accept with a documented
   worst-case GC-pause bound; currently a heuristic.
3. `Interlocked.CompareExchange(ref _pendingCloseReason,…,-1)` + separate `_policyDead=true`
   write: two stores, any interleaving is benign (documented, §5) — but a future "close reason"
   refinement should merge them into one packed CAS.
4. `Native.LastErr` (`Marshal.GetLastSystemError`) reads a thread-local; every call site is
   same-thread after the failing P/Invoke. Verified by audit, add a Debug assert.

## 9. Verification map

| invariant | gate |
|---|---|
| no lost wakes under saturation | 10 k-conn churn (`Bellows.Stress churn`) + M4 embedded repro × 3 exact |
| no memory leaks under protocol abuse | `Bellows.Stress wire` (garbage/RST rounds → `LiveBlocks` baseline), fuzz 80 M |
| conservation | every bench cell asserts set-equality; churn core-set convergence |
| codec memory safety | guard-region builds + mutation fuzz (unit + long soak), `PROTOCOL.md` §12 vectors |
| fence correctness (this doc) | M4 freeze postmortem (§20) = the empirical complement |
