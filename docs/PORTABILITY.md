# Bellows — Portability Matrix (M8)

> What "the shipped binary runs" actually claims, per machine class. DESIGN §9's ISA story turned
> into evidence instead of assumption: every x86-64 baseline is **built and executed**, above its
> floor and below it, and the cells we could not run are listed as gaps rather than quietly omitted
> (§6). Honesty rule from DESIGN §1 applies to coverage: name what is untested.
>
> Reproduce with `bash scripts/portability-matrix.sh` (exit 0 only if every cell matched its
> expectation). Toolchain for every number here: .NET SDK 11.0.101, `Microsoft.DotNet.ILCompiler`
> 11.0.1, host = i9-12900K (Alder Lake: AVX2 yes, **AVX-512 no**), glibc 2.44.

---

## 1. The claim

**A published `bell` linux-x64 binary needs an x86-64-v2 CPU: SSE4.2 + POPCNT, i.e. Intel Nehalem
(2008) or newer.** This is not a Bellows design decision and not a knob we could turn to be
friendlier — it is NativeAOT's own x64 floor, and the JIT path refuses identically:

| artifact | core2duo (pre-2008) | evidence |
|---|---|---|
| published AOT binary (`Bellows.Cli`, no baseline flag) | **refuses**, rc=134 | `missing one or more of the following instruction sets: SSE, SSE2, SSE3, SSSE3, SSE4.1, SSE4.2, POPCNT` |
| AOT built explicitly at `x86-64-v2` | refuses, rc=134 | same |
| **JIT** path (`dotnet Bellows.Cli.dll`, .NET 11 runtime) | refuses, rc=134 | `Fatal error.` + the same instruction-set line |

Consequence worth stating plainly: **there is no "fall back to JIT for old hardware" escape hatch.**
Below v2, neither artifact runs, and both say so before executing any vector instruction — no
SIGILL, no partial startup, no data corruption. Sizes are identical across baselines except for
codegen width (default/v2 = 7.3 MB, v3/v4 = 7.4 MB), so the floor buys nothing measurable in size.

## 2. Mechanism: what a baseline does, and what it does not

`IlcInstructionSet` is the SDK property (it becomes ilc's instruction-set argument in
`Microsoft.NETCore.Native.targets`); ilc also accepts individual sets and `-optimistic`. Three
rules that the matrix depends on:

1. **Named sets become unconditional.** `-p:IlcInstructionSet=x86-64-v3` lets the code generator emit
   AVX2 with no runtime test. That is why a v3 binary refuses on Nehalem *at startup* rather than
   faulting later — the startup gate compares CPUID against the compiled-in requirement mask.
2. **Unnamed sets may still light up behind dynamic checks** (optimistic dispatch). This is the
   property Bellows relies on: `FrameParser` scans through Anvil's `SimdSpan`, whose wider paths are
   runtime-dispatched. A v2 binary therefore still uses AVX2 when the CPU has it, and falls back when
   it does not.
3. **The groups**: v2 = SSE4.2+POPCNT · v3 = v2 + AVX/AVX2/BMI1/BMI2/FMA/LZCNT/MOVBE ·
   v4 = v3 + AVX-512 F/CD/BW/DQ/VL.

The point of the matrix is rule 2 as *measured fact about a compiled artifact*, not a belief about
source code: §3 row **Nehalem × v2** runs the entire conformance suite (live handshake, ring echo,
`MsgBuf` pool, router fan-out, epoll reactor) on a CPU that has **no AVX of any kind**. The SIMD
ladder falls back instead of faulting.

## 3. The matrix

`RUN` = startup + full AotSmoke suite pass + live `serve`→`ping`→`pub`/`sub` round-trip + SIGTERM
drain rc=0. `REFUSE` = rc=134 with the gate message present (never 132/SIGILL). Levels are measured
from CPUID (§4), not read off the model name.

| CPU cell | level | baseline: default (shipped) | v2 | v3 | v4 |
|---|---|---|---|---|---|
| **native** i9-12900K | v3 | RUN 58/58 + live | RUN 58/58 + live | RUN 58/58 + live | REFUSE |
| qemu `Haswell` | v3 | RUN 58/58 + live | RUN 58/58 + live | RUN 58/58 + live | REFUSE |
| qemu `Nehalem` | v2 | gate REFUSE¹ | **RUN 58/58 + live** | REFUSE | REFUSE |
| qemu `core2duo` | v1 | REFUSE | REFUSE | REFUSE | REFUSE |
| real AVX-512 (v4+) | v4 | **UNTESTED** (§6) | — | — | **UNTESTED** (§6) |

¹ AotSmoke's own default is `x86-64-v3` on purpose (§5 of DESIGN M6), so "default" is **per project**:
the CLI's default is v2, AotSmoke's is v3. The harness asserts expectations per (project, baseline)
pair — collapsing them into one "default level" would have been a silent lie, and it is exactly the
kind of conflation this matrix exists to catch.

AotSmoke's check count is **28 fixed + 2 per golden vector** (drift + decode), so it is a function of
the corpus, not a fixed number: this table transcribes the 2026-12-22 run, when the corpus had 15
vectors (58). M9's four route vectors (`rsub`, `rsub_weighted`, `rsub_inline`, `runsub`) took it to 19
→ **66**. A run today prints 64 in every RUN cell; the verdicts
here are unchanged, and the count derivation is recorded so a future reader does not mistake growth
for a regression (the reverse mistake also happened once — a stale build made 58 look current).

Cell totals for the run behind this table: **43 cells, 0 disagreements, 0 SIGILL, 0 leaked brokers**
(each live cell verifies the broker it pinged is the process it started — see §7). Evidence:
`portability-artifacts/matrix-20261222-1323/cells.csv` (2026-12-22, reproduced twice consecutively;
`--native` mode: 14/14).

## 4. How the masked CPUs were made, and why they are trustworthy

No old hardware on this machine, so the rungs below the host CPU come from `qemu-x86_64` user-mode
TCG with `-cpu` models. A masked CPU is only evidence if its CPUID is what you think it is, so each
cell was verified with a raw CPUID dump (`tools/cpuflags.c`, compiled with `gcc -O2`):

| model | measured features | level |
|---|---|---|
| `core2duo` | sse, sse2, sse3, ssse3 — **no** sse4.1/4.2, no popcnt, no osxsave | v1 |
| `Nehalem` | + sse4.1, sse4.2, popcnt — no avx, no osxsave | **v2** |
| `Haswell` | + avx, avx2, osxsave — no avx512 | v3 |
| `Cascadelake-Server` | + avx2 — **TCG still reports avx512f/dq/bw/vl = 0** | v3 |
| native i9-12900K | avx2, osxsave, no avx512 (Alder Lake disabled it) | v3 |

That last row is the discovery that bounds this whole matrix: **qemu TCG masks AVX-512 even on an
AVX-512 CPU model.** So the v4 cells show REFUSE everywhere — which is the *correct* behavior of the
gate (CPUID says no AVX-512) but makes it a negative-only test. A v4-positive run needs real
AVX-512 silicon. It is named in §6 rather than reported as a pass.

The probe had to be written carefully: an unguarded `xgetbv` in the first version SIGILL'd on
core2duo and Nehalem (no OSXSAVE), which is a probe bug that would have looked like a CPU finding.
Read the bit, then trust the instruction.

## 5. Findings that changed code

- **AotSmoke's ISA baseline is now a build input, not a constant.** The csproj hard-coded ilc's
  instruction-set argument as an item pair; it now sets `IlcInstructionSet` (x64-guarded, since ilc
  on arm64 rejects x86 names — the M6 lesson) with `x86-64-v3` as the default and
  `-p:IlcInstructionSet=x86-64-vN` overriding per leg. Without this the matrix cannot build a rung.
- **`bell --version` lied about jit vs aot.** It asked `RuntimeFeature.IsDynamicCodeSupported`, which
  `PublishAot` bakes to `false` at *compile* time — so running the managed dll through the host
  (`dotnet tools/Bellows.Cli/bin/Release/net11.0/Bellows.Cli.dll`, the JIT lane of the interop job and
  the documented dev workflow) printed `(linux-x64, aot)`. Verified with a minimal repro: a
  `PublishAot` project's dll reports `IsDynamicCodeSupported=False` even while JIT-executed. The label
  now probes the host process instead (`Assembly.Location` was the obvious alternative and is IL3000,
  which this repo treats as an error — the gate earned its keep).
- **A timeout and an ISA refusal share an exit code, and that is a trap.** The masked run produced an
  intermittent (1/25) `System.TimeoutException` inside AotSmoke → unhandled → SIGABRT → **rc=134, the
  same code the ISA gate uses**. A harness that keys on exit code alone would record a crash as a
  correct refusal. Two fixes: the smoke now names its waits (a lost race reports
  `FAIL: <check> (delivery wait)` instead of aborting anonymously), and registration is gated on
  `LiveSubscriptions >= N` rather than a first-match probe — a wildcard pair publishes legally into a
  void if the second SUB has not landed yet, which is a test-invented fault, not a product one
  (MEMORY-MODEL/§3 doctrine, re-earned under emulation). The matrix additionally requires the refusal
  *message*, never just the code. Retest after the fix: **0/30** on the cell that had failed 1/25.
- **Check count moved 56 → 58** (the two count-gate assertions). Historical milestone rows elsewhere
  in DESIGN keep their contemporary numbers; current-state references (README, BENCHMARKS) read 58.

## 6. Named untested cells

| cell | status | what it would take |
|---|---|---|
| **x86-64-v4 positive** (AVX-512 hardware) | **GAP — high value** | any AVX-512 box (Ice/Sapphire Lake, Zen 4/5). TCG cannot substitute (§4). Would prove the top rung *runs*, not just refuses |
| Real pre-Nehalem x86 hardware | qemu-only | a physical/VM CPUID mask; `core2duo` TCG is faithful for CPUID but is not a 2006 machine |
| win-x64 ISA-baseline ladder | not attempted | `IlcInstructionSet` on MSVC x64 + a Windows CPU mask story |
| macOS (any arch) | no asset in the release matrix | tracked in `install.sh`'s Darwin branch |
| arm64 ISA baselines (`armv8.x-a` names) | **never passed to ilc** | arm64 legs build at the toolchain default only; the group names exist in ilc but are unexercised here |
| musl / Alpine | refused by design | loader mismatch, not an ISA question; `install.sh` says so, CI does not run it |
| i386 / 32-bit ARM / RISC-V / big-endian | out of scope | no builds exist, so no claims are made |

## 7. Reading a failure in this matrix

- **rc=132 (SIGILL) anywhere is a regression, not a flake.** It means something executed an
  instruction the baseline did not declare, i.e. the gate stopped protecting the binary. Treat as a
  memory-model-class bug: suspect aliasing/assumption before CI ghost stories (DESIGN §23).
- **rc=134 without the "missing one or more…" text** is an ordinary crash wearing the gate's clothes —
  read the captured `Unhandled exception` line; the harness records it in the cell's detail column.
- **A live cell's `ours=0`** means the port's listener was not the process this harness started
  (usually a broker left by an earlier, broken run). The first version of this script credited such
  cells as PASSes — `ping=1 flow=1` while its own serve died on "Address already in use". Cells now
  verify liveness of their own pid and allocate only free ports.
- **RSS/leak questions are not this doc's**; they live in `docs/MEMORY-MODEL.md` and the M6 soak
  (`scripts/soak.sh`).

## 8. What invalidates this document

Any change to: the .NET/ILCompiler version (the v2 floor and the gate's message text are the
toolchain's, not ours), the Anvil package version that owns `SimdSpan` dispatch (0.1.3 is pinned for
the BinWriter relocation fix — DESIGN §22), the `--instruction-set` plumbing in
`tests/Bellows.AotSmoke/Bellows.AotSmoke.csproj`, or the release RID list in `release.yml`. Re-run
`scripts/portability-matrix.sh` and rewrite §3/§4 from the CSV; the tables above are a transcription
of `portability-artifacts/matrix-*/cells.csv`, which is regenerable and therefore disposable.
