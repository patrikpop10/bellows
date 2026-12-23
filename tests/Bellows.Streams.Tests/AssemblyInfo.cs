using Xunit;

// Stream tests share NativeBlock.LiveBlocks side channels when future milestones add ingest
// rings (and the toolkit's leak canary is process-wide) — serialize like Bellows.Tests.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
