namespace Glacier.Cluster.Inference.Routing;

using System;

/// <summary>
/// Per-request routing metadata propagated across cluster hops for Pillar 25/26 parity
/// (LoRA adapter pinning, repo commit invalidation, strict JSON/grammar preset binding).
/// </summary>
public sealed record ClusterInferenceRoutingMetadata(
    string? AdapterId = null,
    string? RepoCommitSha = null,
    bool ResponseFormatJson = false,
    string? GrammarPresetId = null)
{
    public bool HasAdapterPin => !string.IsNullOrWhiteSpace(AdapterId);
    public bool HasRepoCommitPin => !string.IsNullOrWhiteSpace(RepoCommitSha);
    public bool RequiresConstrainedDecoding => ResponseFormatJson || !string.IsNullOrWhiteSpace(GrammarPresetId);

    /// <summary>
    /// Returns true when a worker hosting <paramref name="workerCommitSha"/> can serve this request
    /// without violating commit-pin freshness.
    /// </summary>
    public bool IsCommitCompatible(string? workerCommitSha)
    {
        if (!HasRepoCommitPin)
            return true;
        return string.Equals(RepoCommitSha, workerCommitSha, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Returns a compact deterministic routing affinity key for cache-aware cluster scheduling.
    /// </summary>
    public string ToAffinityKey() =>
        $"adapter={AdapterId ?? "base"}|sha={RepoCommitSha ?? "any"}|json={(ResponseFormatJson ? 1 : 0)}|grammar={GrammarPresetId ?? "none"}";
}

public sealed record ClusterBenchSample(
    double LatencyMs,
    double TokensPerSecond,
    double AccuracyScore);

public sealed record ClusterBenchSlipPolicy(
    double MaxLatencyRegressionRatio = 0.10,
    double MaxThroughputDropRatio = 0.10,
    double MaxAccuracyDropAbsolute = 0.01);

public sealed record ClusterBenchSlipVerdict(
    bool Passed,
    double LatencyRegressionRatio,
    double ThroughputDropRatio,
    double AccuracyDropAbsolute,
    string Reason);

/// <summary>
/// Deterministic regression gate comparing candidate cluster metrics against a pinned baseline.
/// </summary>
public static class ClusterBenchSlipPolicyGate
{
    public static ClusterBenchSlipVerdict Evaluate(
        ClusterBenchSample baseline,
        ClusterBenchSample candidate,
        ClusterBenchSlipPolicy? policy = null)
    {
        ArgumentNullException.ThrowIfNull(baseline);
        ArgumentNullException.ThrowIfNull(candidate);
        policy ??= new ClusterBenchSlipPolicy();

        double latReg = baseline.LatencyMs > 0.0
            ? (candidate.LatencyMs - baseline.LatencyMs) / baseline.LatencyMs
            : 0.0;
        double tpsDrop = baseline.TokensPerSecond > 0.0
            ? (baseline.TokensPerSecond - candidate.TokensPerSecond) / baseline.TokensPerSecond
            : 0.0;
        double accDrop = baseline.AccuracyScore - candidate.AccuracyScore;

        if (!double.IsFinite(latReg) || !double.IsFinite(tpsDrop) || !double.IsFinite(accDrop))
            return new ClusterBenchSlipVerdict(false, latReg, tpsDrop, accDrop, "non-finite-metric");
        if (latReg > policy.MaxLatencyRegressionRatio)
            return new ClusterBenchSlipVerdict(false, latReg, tpsDrop, accDrop, $"latency-regression:{latReg:P2}");
        if (tpsDrop > policy.MaxThroughputDropRatio)
            return new ClusterBenchSlipVerdict(false, latReg, tpsDrop, accDrop, $"throughput-drop:{tpsDrop:P2}");
        if (accDrop > policy.MaxAccuracyDropAbsolute)
            return new ClusterBenchSlipVerdict(false, latReg, tpsDrop, accDrop, $"accuracy-drop:{accDrop:F4}");

        return new ClusterBenchSlipVerdict(true, latReg, tpsDrop, accDrop, "within-budget");
    }
}
