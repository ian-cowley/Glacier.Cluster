namespace Glacier.Cluster.Tests;

using Glacier.Cluster.Inference.Routing;
using Xunit;

public sealed class ClusterRoutingMetadataTests
{
    [Fact]
    public void RoutingMetadata_ChecksCommitCompatibilityAndAffinityKey()
    {
        var meta = new ClusterInferenceRoutingMetadata(
            AdapterId: "repo-polarsplus",
            RepoCommitSha: "abc123def",
            ResponseFormatJson: true,
            GrammarPresetId: "flashcua-ril");

        Assert.True(meta.HasAdapterPin);
        Assert.True(meta.HasRepoCommitPin);
        Assert.True(meta.RequiresConstrainedDecoding);
        Assert.True(meta.IsCommitCompatible("ABC123DEF"));
        Assert.False(meta.IsCommitCompatible("deadbeef"));
        Assert.Equal("adapter=repo-polarsplus|sha=abc123def|json=1|grammar=flashcua-ril", meta.ToAffinityKey());
    }

    [Fact]
    public void BenchSlipPolicyGate_DetectsLatencyThroughputAndAccuracySlips()
    {
        var baseline = new ClusterBenchSample(LatencyMs: 100.0, TokensPerSecond: 50.0, AccuracyScore: 0.90);
        var ok = new ClusterBenchSample(LatencyMs: 105.0, TokensPerSecond: 47.0, AccuracyScore: 0.895);
        Assert.True(ClusterBenchSlipPolicyGate.Evaluate(baseline, ok).Passed);

        var slow = new ClusterBenchSample(LatencyMs: 120.0, TokensPerSecond: 50.0, AccuracyScore: 0.90);
        var vSlow = ClusterBenchSlipPolicyGate.Evaluate(baseline, slow);
        Assert.False(vSlow.Passed);
        Assert.StartsWith("latency-regression:", vSlow.Reason);

        var lowTps = new ClusterBenchSample(LatencyMs: 100.0, TokensPerSecond: 40.0, AccuracyScore: 0.90);
        var vTps = ClusterBenchSlipPolicyGate.Evaluate(baseline, lowTps);
        Assert.False(vTps.Passed);
        Assert.StartsWith("throughput-drop:", vTps.Reason);

        var lowAcc = new ClusterBenchSample(LatencyMs: 100.0, TokensPerSecond: 50.0, AccuracyScore: 0.85);
        var vAcc = ClusterBenchSlipPolicyGate.Evaluate(baseline, lowAcc);
        Assert.False(vAcc.Passed);
        Assert.StartsWith("accuracy-drop:", vAcc.Reason);
    }
}
