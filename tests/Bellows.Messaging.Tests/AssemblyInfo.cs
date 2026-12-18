using Xunit;

// The perf gate measures process-wide GC counters; xunit's default class-parallelism would
// attribute other tests' startup allocations to it (CI: 982 B/msg vs ~430 true). The whole
// suite is ~1 s serial — determinism is worth more than wall-clock here.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
