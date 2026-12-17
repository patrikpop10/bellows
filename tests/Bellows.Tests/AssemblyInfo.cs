using Xunit;

// ServerTests/RouterTests share the process-global NativeBlock.LiveBlocks leak canary and run
// live TCP servers — assembly-wide determinism beats the few saved seconds of parallel classes.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
