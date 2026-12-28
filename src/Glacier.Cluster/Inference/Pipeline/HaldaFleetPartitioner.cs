namespace Glacier.Cluster.Inference.Pipeline;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

/// <summary>
/// Backing storage medium available on a cluster node for cold layer spill under
/// Prima.cpp Pipelined-Ring Parallelism (PRP).
/// </summary>
public enum HaldaStorageKind : byte
{
    /// <summary>No cold storage spill permitted on this node.</summary>
    None = 0,

    /// <summary>NVMe PCIe SSD supporting high-throughput Direct-IO PRP double-buffered prefetch.</summary>
    NvmeSsd = 1,

    /// <summary>SATA SSD (moderate sequential/random bandwidth; subject to bandwidth floor).</summary>
    SataSsd = 2,

    /// <summary>Spinning SATA HDD (~0.15 GB/s random); explicitly rejected for cold spill by default.</summary>
    SataHdd = 3
}

/// <summary>
/// Optimization objective solved exactly by <see cref="HaldaFleetPartitioner"/>.
/// </summary>
public enum HaldaObjective : byte
{
    /// <summary>
    /// Minimize total ring latency <c>sum_i (T_stage_i(L_i) + T_hop_i)</c>.
    /// Optimal for batch-size-1 autoregressive generation (<c>tok/s = 1000 / T_ring</c>).
    /// </summary>
    MinimizeRingLatency = 0,

    /// <summary>
    /// Minimize maximum bottleneck stage latency <c>max_i (T_stage_i(L_i) + T_hop_i)</c>,
    /// breaking ties by lowest total ring latency. Optimal for micro-batched pipelined rings.
    /// </summary>
    MinimizeBottleneckStage = 1
}

/// <summary>
/// Multi-tier hardware capability profile for one candidate cluster node evaluated by
/// <see cref="HaldaFleetPartitioner"/>.
/// Models dedicated VRAM/UMA, OS/Hyper-V-protected host RAM, cold NVMe/HDD storage, and LAN link metrics.
/// </summary>
public sealed record HaldaNodeProfile
{
    /// <summary>Unique logical identifier for this node.</summary>
    public string NodeId { get; init; } = string.Empty;

    /// <summary>Dedicated GPU VRAM or GPU-accessible UMA capacity available for hot model layers (GB).</summary>
    public double VramAvailableGb { get; init; }

    /// <summary>
    /// Total physical system RAM installed on the node (GB). Used to compute <see cref="EffectiveSafeRamGb"/>
    /// by subtracting <see cref="ReservedRamGb"/> when <see cref="ExplicitSafeRamGb"/> is not set.
    /// </summary>
    public double PhysicalRamGb { get; init; }

    /// <summary>
    /// Pinned RAM budget reserved for OS, compositor, and co-resident Hyper-V / VM workloads (GB).
    /// This budget is strictly protected and can never be allocated to model layers.
    /// </summary>
    public double ReservedRamGb { get; init; }

    /// <summary>
    /// Optional explicit safe RAM ceiling (GB). When non-null, overrides
    /// <c>Math.Max(0, PhysicalRamGb - ReservedRamGb)</c> and still enforces <c>&gt;= 0</c>.
    /// </summary>
    public double? ExplicitSafeRamGb { get; init; }

    /// <summary>
    /// Safe host RAM available for warm model layers after protecting <see cref="ReservedRamGb"/> (GB).
    /// </summary>
    public double EffectiveSafeRamGb =>
        ExplicitSafeRamGb.HasValue
            ? Math.Max(0.0, ExplicitSafeRamGb.Value)
            : Math.Max(0.0, PhysicalRamGb - Math.Max(0.0, ReservedRamGb));

    /// <summary>Effective active-weight decode bandwidth from VRAM/UMA in GB/s.</summary>
    public double VramBandwidthGbPerSec { get; init; }

    /// <summary>Effective active-weight decode bandwidth from host system RAM in GB/s.</summary>
    public double RamBandwidthGbPerSec { get; init; }

    /// <summary>Cold storage medium kind for layers spilling beyond VRAM + safe RAM.</summary>
    public HaldaStorageKind ColdStorageKind { get; init; } = HaldaStorageKind.None;

    /// <summary>Measured Direct-IO random expert read bandwidth for cold storage in GB/s.</summary>
    public double ColdStorageBandwidthGbPerSec { get; init; }

    /// <summary>
    /// Maximum cold storage spill capacity permitted on this node in GB.
    /// Set to <see cref="double.PositiveInfinity"/> (default when NVMe is configured) for unbounded cold spill.
    /// </summary>
    public double ColdStorageCapacityGb { get; init; } = double.PositiveInfinity;

    /// <summary>Whether cold storage spill is permitted on this node.</summary>
    public bool AllowColdSpill { get; init; } = true;

    /// <summary>Network round-trip latency (ms) incurred when this node is active in the pipeline ring.</summary>
    public double NetworkRttMs { get; init; } = 0.5;

    /// <summary>Sustained TCP link bandwidth to/from this node in MB/s (e.g. 111.4 for 1GbE, 11.3 for 100BASE-TX).</summary>
    public double NetworkLinkBandwidthMBps { get; init; } = 111.4;

    /// <summary>True when this node is the local coordinator host (0 network hop serialization overhead if RTT=0).</summary>
    public bool IsLocal { get; init; }

    /// <summary>False when the node is offline or cordoned; offline nodes receive 0 layers and are pruned.</summary>
    public bool IsOnline { get; init; } = true;
}

/// <summary>
/// Model workload parameters supplied to <see cref="HaldaFleetPartitioner"/>.
/// </summary>
public sealed record HaldaModelWorkload
{
    /// <summary>Human-readable model identifier for telemetry and diagnostics.</summary>
    public string ModelName { get; init; } = "model";

    /// <summary>Total number of transformer layers to partition across the fleet.</summary>
    public int TotalLayers { get; init; }

    /// <summary>Total resident memory footprint per transformer layer in GB.</summary>
    public double LayerMemoryGb { get; init; }

    /// <summary>Active weight bytes read per transformer layer at batch size 1, in MB.</summary>
    public double ActiveMbPerLayer { get; init; }

    /// <summary>Decode micro-batch size (default 1 for single-stream autoregressive latency).</summary>
    public int BatchSize { get; init; } = 1;

    /// <summary>Inter-stage activation payload per token in MB (default 0.020 MB = 20 KB).</summary>
    public double ActivationPayloadMb { get; init; } = 0.020;
}

/// <summary>
/// Policy knobs governing <see cref="HaldaFleetPartitioner"/>.
/// </summary>
public sealed record HaldaPartitionOptions
{
    /// <summary>Exact DP optimization objective (ring latency vs minimax bottleneck stage).</summary>
    public HaldaObjective Objective { get; init; } = HaldaObjective.MinimizeRingLatency;

    /// <summary>
    /// Enables Prima.cpp Pipelined-Ring Parallelism (PRP) double-buffered Direct-IO NVMe prefetch overlap:
    /// cold layer time becomes <c>max(io_ms, compute_ms)</c> instead of serial <c>io_ms + compute_ms</c>.
    /// </summary>
    public bool EnablePrpOverlap { get; init; } = true;

    /// <summary>
    /// Explicitly rejects spinning SATA HDD cold storage spill (empirical random 10 MB expert bandwidth ~0.156 GB/s,
    /// &lt;10% I/O hidden). Default is <c>true</c>.
    /// </summary>
    public bool RejectHddSpill { get; init; } = true;

    /// <summary>
    /// Minimum measured random Direct-IO bandwidth (GB/s) required for a cold storage tier to accept spill layers.
    /// Rejects slow disks even if misclassified. Default is 1.0 GB/s.
    /// </summary>
    public double MinColdStorageBandwidthGbPerSec { get; init; } = 1.0;

    /// <summary>MoE active-expert scaling slope for <c>BatchSize &gt; 1</c>.</summary>
    public double BatchActiveScalingFactor { get; init; } = 0.65;

    /// <summary>Upper cap on active-weight batch multiplier for MoE layers.</summary>
    public double MaxBatchActiveMultiplier { get; init; } = 4.0;
}

/// <summary>
/// Per-node layer placement and memory/latency breakdown produced by <see cref="HaldaFleetPartitioner"/>.
/// </summary>
public sealed record HaldaStagePlan
{
    public string NodeId { get; init; } = string.Empty;
    public int StageIndex { get; init; } = -1;
    public int StartLayer { get; init; } = -1;
    public int EndLayer { get; init; } = -1;
    public int LayerCount { get; init; }
    public int VramLayers { get; init; }
    public int RamLayers { get; init; }
    public int ColdNvmeLayers { get; init; }
    public double VramUsedGb { get; init; }
    public double RamUsedGb { get; init; }
    public double ColdSpillGb { get; init; }
    public double StageComputeAndIoMs { get; init; }
    public double StageSerialIoMs { get; init; }
    public double NetworkHopMs { get; init; }
    public double TotalStageMs => StageComputeAndIoMs + NetworkHopMs;
    public bool IsColdSpillRejected { get; init; }
    public string? ColdSpillRejectionReason { get; init; }
}

/// <summary>
/// Complete exact dynamic-programming partitioning solution from <see cref="HaldaFleetPartitioner"/>.
/// </summary>
public sealed record HaldaPartitionResult
{
    public string ModelName { get; init; } = string.Empty;
    public int TotalLayers { get; init; }
    public double TotalModelGb { get; init; }
    public HaldaObjective Objective { get; init; }
    public bool PrpOverlapEnabled { get; init; }
    public double TotalRingLatencyMs { get; init; }
    public double EstimatedTokensPerSec => TotalRingLatencyMs > 0.0 ? 1000.0 / TotalRingLatencyMs : 0.0;
    public double BottleneckStageMs { get; init; }
    public double SerialIoRingLatencyMs { get; init; }
    public double SerialIoTokensPerSec => SerialIoRingLatencyMs > 0.0 ? 1000.0 / SerialIoRingLatencyMs : 0.0;
    public int TotalVramLayers { get; init; }
    public int TotalRamLayers { get; init; }
    public int TotalColdNvmeLayers { get; init; }
    public IReadOnlyList<HaldaStagePlan> AllNodePlans { get; init; } = Array.Empty<HaldaStagePlan>();
    public IReadOnlyList<HaldaStagePlan> ActiveStages { get; init; } = Array.Empty<HaldaStagePlan>();
    public IReadOnlyList<string> PrunedNodeIds { get; init; } = Array.Empty<string>();
    public IReadOnlyList<string> RejectedHddSpillNodeIds { get; init; } = Array.Empty<string>();
    public string DiagnosticSummary { get; init; } = string.Empty;
}

/// <summary>
/// Prima.cpp Halda Exact Heterogeneity-Aware Dynamic Programming Layer Partitioner.
/// Computes the provably optimal integer layer assignment <c>L_0, ..., L_{N-1}</c> with
/// <c>sum(L_i) == TotalLayers</c> across heterogeneous VRAM / RAM / NVMe cluster nodes while:
/// <list type="bullet">
///   <item>Strictly protecting pinned OS and Hyper-V RAM reservations (<see cref="HaldaNodeProfile.ReservedRamGb"/>).</item>
///   <item>Explicitly rejecting spinning SATA HDD cold spill (and slow disks below bandwidth floor).</item>
///   <item>Modeling Prima.cpp Pipelined-Ring Parallelism (PRP) Direct-IO prefetch overlap on NVMe.</item>
///   <item>Accounting for asymmetric LAN link bottlenecks (e.g. 100BASE-TX vs 1GbE/2.5GbE hops).</item>
/// </list>
/// </summary>
public static class HaldaFleetPartitioner
{
    private const double FloorEpsilon = 1e-9;

    /// <summary>
    /// Computes the exact integer layer capacity bounds (VRAM, safe RAM, and eligible cold NVMe)
    /// for a single node under the given workload and policy options.
    /// </summary>
    public static int ComputeMaxLayersForNode(
        HaldaNodeProfile node,
        HaldaModelWorkload workload,
        HaldaPartitionOptions options,
        out int maxVramLayers,
        out int maxRamLayers,
        out int maxColdLayers,
        out string? coldRejectionReason)
    {
        ArgumentNullException.ThrowIfNull(node);
        ArgumentNullException.ThrowIfNull(workload);
        ArgumentNullException.ThrowIfNull(options);

        maxVramLayers = 0;
        maxRamLayers = 0;
        maxColdLayers = 0;
        coldRejectionReason = null;

        if (!node.IsOnline || workload.TotalLayers <= 0 || workload.LayerMemoryGb <= 0.0)
        {
            return 0;
        }

        if (node.VramAvailableGb > 0.0 && node.VramBandwidthGbPerSec > 0.0 && double.IsFinite(node.VramBandwidthGbPerSec))
        {
            double rawVram = (node.VramAvailableGb / workload.LayerMemoryGb) + FloorEpsilon;
            maxVramLayers = (int)Math.Min(workload.TotalLayers, Math.Floor(rawVram));
        }

        double safeRamGb = node.EffectiveSafeRamGb;
        if (safeRamGb > 0.0 && node.RamBandwidthGbPerSec > 0.0 && double.IsFinite(node.RamBandwidthGbPerSec))
        {
            double rawRam = (safeRamGb / workload.LayerMemoryGb) + FloorEpsilon;
            maxRamLayers = (int)Math.Min(workload.TotalLayers - maxVramLayers, Math.Floor(rawRam));
        }

        // Evaluate cold storage spill eligibility (explicitly rejecting SATA HDD & sub-floor storage)
        if (!node.AllowColdSpill || node.ColdStorageKind == HaldaStorageKind.None)
        {
            maxColdLayers = 0;
        }
        else if (options.RejectHddSpill && node.ColdStorageKind == HaldaStorageKind.SataHdd)
        {
            maxColdLayers = 0;
            coldRejectionReason = $"Rejected SATA HDD cold spill on '{node.NodeId}' ({node.ColdStorageBandwidthGbPerSec:F3} GB/s).";
        }
        else if (!double.IsFinite(node.ColdStorageBandwidthGbPerSec) ||
                 node.ColdStorageBandwidthGbPerSec < options.MinColdStorageBandwidthGbPerSec)
        {
            maxColdLayers = 0;
            coldRejectionReason =
                $"Rejected slow {node.ColdStorageKind} cold spill on '{node.NodeId}' " +
                $"({node.ColdStorageBandwidthGbPerSec:F3} GB/s < {options.MinColdStorageBandwidthGbPerSec:F2} GB/s floor).";
        }
        else if (node.RamBandwidthGbPerSec <= 0.0 || !double.IsFinite(node.RamBandwidthGbPerSec))
        {
            maxColdLayers = 0;
            coldRejectionReason = $"Rejected cold spill on '{node.NodeId}' due to missing positive host RAM compute bandwidth.";
        }
        else
        {
            int remaining = workload.TotalLayers - maxVramLayers - maxRamLayers;
            if (remaining > 0)
            {
                if (double.IsPositiveInfinity(node.ColdStorageCapacityGb))
                {
                    maxColdLayers = remaining;
                }
                else if (node.ColdStorageCapacityGb > 0.0)
                {
                    double rawCold = (node.ColdStorageCapacityGb / workload.LayerMemoryGb) + FloorEpsilon;
                    maxColdLayers = (int)Math.Min(remaining, Math.Floor(rawCold));
                }
            }
        }

        return Math.Min(workload.TotalLayers, maxVramLayers + maxRamLayers + maxColdLayers);
    }

    /// <summary>
    /// Solves the exact Prima.cpp Halda dynamic program over <paramref name="nodes"/> to partition
    /// <see cref="HaldaModelWorkload.TotalLayers"/> across VRAM, safe RAM, and eligible NVMe tiers.
    /// </summary>
    public static HaldaPartitionResult Partition(
        IReadOnlyList<HaldaNodeProfile> nodes,
        HaldaModelWorkload workload,
        HaldaPartitionOptions? options = null)
    {
        ValidateInputs(nodes, workload);
        options ??= new HaldaPartitionOptions();

        int n = nodes.Count;
        int totalLayers = workload.TotalLayers;

        var maxCaps = new int[n];
        var maxVram = new int[n];
        var maxRam = new int[n];
        var maxCold = new int[n];
        var coldRejectReasons = new string?[n];
        var hopCosts = new double[n];
        long fleetCapacity = 0;

        for (int i = 0; i < n; i++)
        {
            maxCaps[i] = ComputeMaxLayersForNode(
                nodes[i], workload, options,
                out maxVram[i], out maxRam[i], out maxCold[i], out coldRejectReasons[i]);
            fleetCapacity += maxCaps[i];
            hopCosts[i] = ComputeHopLatencyMs(nodes[i], workload);
        }

        if (fleetCapacity < totalLayers)
        {
            var rejectedNodes = new List<string>();
            for (int i = 0; i < n; i++)
            {
                if (coldRejectReasons[i] is not null)
                {
                    rejectedNodes.Add(coldRejectReasons[i]!);
                }
            }

            string extra = rejectedNodes.Count > 0
                ? " Cold spill rejections: " + string.Join(" ", rejectedNodes)
                : string.Empty;
            throw new InvalidOperationException(
                $"Fleet safe capacity ({fleetCapacity} layers) is insufficient for model '{workload.ModelName}' " +
                $"({totalLayers} layers x {workload.LayerMemoryGb:F3} GB = {totalLayers * workload.LayerMemoryGb:F1} GB).{extra}");
        }

        double activeMb = ComputeEffectiveActiveMb(workload, options);

        // Precompute exact stage latency table stageCost[i, l] for l in [0..maxCaps[i]]
        // DP tables: O(N * L^2) — for N=8, L=80 this is ~25K operations (< 0.2 ms, zero GC churn).
        const double Inf = 1e18;
        int stride = totalLayers + 1;
        var primaryDp = new double[(n + 1) * stride];
        var tieDp = new double[(n + 1) * stride];
        var choice = new int[(n + 1) * stride];
        Array.Fill(primaryDp, Inf);
        Array.Fill(tieDp, Inf);
        primaryDp[0] = 0.0;
        tieDp[0] = 0.0;

        bool minimizeBottleneck = options.Objective == HaldaObjective.MinimizeBottleneckStage;
        Span<double> addStageBuf = totalLayers <= 256 ? stackalloc double[totalLayers + 1] : new double[totalLayers + 1];

        for (int i = 0; i < n; i++)
        {
            var node = nodes[i];
            int cap = maxCaps[i];
            double hopMs = hopCosts[i];
            int rowPrev = i * stride;
            int rowNext = (i + 1) * stride;

            // Precompute l_add costs for node i
            Span<double> addStageMs = addStageBuf.Slice(0, cap + 1);
            addStageMs[0] = 0.0;
            for (int l = 1; l <= cap; l++)
            {
                EvaluateStageTime(
                    node, l, maxVram[i], maxRam[i], activeMb,
                    out double prpMs, out double serialMs, out _, out _, out _);
                double compIo = options.EnablePrpOverlap ? prpMs : serialMs;
                addStageMs[l] = compIo + hopMs;
            }

            for (int lPrev = 0; lPrev <= totalLayers; lPrev++)
            {
                double prevPrimary = primaryDp[rowPrev + lPrev];
                if (prevPrimary >= Inf) continue;
                double prevTie = tieDp[rowPrev + lPrev];

                int maxAdd = Math.Min(cap, totalLayers - lPrev);
                for (int lAdd = 0; lAdd <= maxAdd; lAdd++)
                {
                    double stepCost = addStageMs[lAdd];
                    double candPrimary;
                    double candTie;

                    if (!minimizeBottleneck)
                    {
                        candPrimary = prevPrimary + stepCost;
                        candTie = Math.Max(prevTie, stepCost);
                    }
                    else
                    {
                        candPrimary = Math.Max(prevPrimary, stepCost);
                        candTie = prevTie + stepCost;
                    }

                    int nextIdx = rowNext + lPrev + lAdd;
                    double curPrimary = primaryDp[nextIdx];
                    if (candPrimary < curPrimary - 1e-12 ||
                        (Math.Abs(candPrimary - curPrimary) <= 1e-12 && candTie < tieDp[nextIdx] - 1e-12))
                    {
                        primaryDp[nextIdx] = candPrimary;
                        tieDp[nextIdx] = candTie;
                        choice[nextIdx] = lAdd;
                    }
                }
            }
        }

        // Backtrack exact optimal integer allocation
        var allocation = new int[n];
        int rem = totalLayers;
        for (int i = n; i >= 1; i--)
        {
            int taken = choice[i * stride + rem];
            allocation[i - 1] = taken;
            rem -= taken;
        }

        return BuildResult(
            nodes, workload, options, allocation,
            maxVram, maxRam, coldRejectReasons, hopCosts, activeMb);
    }

    /// <summary>
    /// Evaluates a naive uniform layer split across all online nodes for direct speedup comparison
    /// against <see cref="Partition"/>. Note: if a node's safe capacity is exceeded by uniform split
    /// and cold spill is rejected, capacity is clamped and overflow is spilled to remaining eligible nodes.
    /// </summary>
    public static HaldaPartitionResult EvaluateUniformBaseline(
        IReadOnlyList<HaldaNodeProfile> nodes,
        HaldaModelWorkload workload,
        HaldaPartitionOptions? options = null)
    {
        ValidateInputs(nodes, workload);
        options ??= new HaldaPartitionOptions();

        int n = nodes.Count;
        var maxCaps = new int[n];
        var maxVram = new int[n];
        var maxRam = new int[n];
        var maxCold = new int[n];
        var coldRejectReasons = new string?[n];
        var hopCosts = new double[n];

        var onlineIndices = new List<int>(n);
        for (int i = 0; i < n; i++)
        {
            maxCaps[i] = ComputeMaxLayersForNode(
                nodes[i], workload, options,
                out maxVram[i], out maxRam[i], out maxCold[i], out coldRejectReasons[i]);
            hopCosts[i] = ComputeHopLatencyMs(nodes[i], workload);
            if (nodes[i].IsOnline && maxCaps[i] > 0)
            {
                onlineIndices.Add(i);
            }
        }

        if (onlineIndices.Count == 0)
        {
            throw new InvalidOperationException("No online nodes with positive layer capacity are available for uniform baseline.");
        }

        var alloc = new int[n];
        int baseShare = workload.TotalLayers / onlineIndices.Count;
        int remainder = workload.TotalLayers % onlineIndices.Count;
        int unassigned = 0;

        for (int k = 0; k < onlineIndices.Count; k++)
        {
            int idx = onlineIndices[k];
            int target = baseShare + (k < remainder ? 1 : 0);
            int assigned = Math.Min(target, maxCaps[idx]);
            alloc[idx] = assigned;
            unassigned += (target - assigned);
        }

        // Distribute any overflow caused by per-node safe-capacity caps round-robin to nodes with headroom
        while (unassigned > 0)
        {
            bool progressed = false;
            for (int k = 0; k < onlineIndices.Count && unassigned > 0; k++)
            {
                int idx = onlineIndices[k];
                if (alloc[idx] < maxCaps[idx])
                {
                    alloc[idx]++;
                    unassigned--;
                    progressed = true;
                }
            }

            if (!progressed)
            {
                throw new InvalidOperationException(
                    $"Fleet safe capacity is insufficient to assign {workload.TotalLayers} layers uniformly.");
            }
        }

        double activeMb = ComputeEffectiveActiveMb(workload, options);
        return BuildResult(
            nodes, workload, options, alloc,
            maxVram, maxRam, coldRejectReasons, hopCosts, activeMb);
    }

    /// <summary>
    /// Converts a <see cref="HaldaPartitionResult"/> into ordered <see cref="StageAllocation"/> entries
    /// compatible with <see cref="ClusterResourcePlanner"/> and <see cref="DistributedPipelineCoordinator"/>.
    /// </summary>
    public static List<StageAllocation> ToStageAllocations(
        HaldaPartitionResult result,
        IReadOnlyList<NodeResourceProfile> nodeProfiles)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(nodeProfiles);

        var byName = new Dictionary<string, NodeResourceProfile>(StringComparer.OrdinalIgnoreCase);
        foreach (var profile in nodeProfiles)
        {
            byName.TryAdd(profile.Name, profile);
        }

        var stages = new List<StageAllocation>(result.ActiveStages.Count);
        for (int i = 0; i < result.ActiveStages.Count; i++)
        {
            var stage = result.ActiveStages[i];
            if (!byName.TryGetValue(stage.NodeId, out var profile))
            {
                throw new KeyNotFoundException(
                    $"Active Halda stage node '{stage.NodeId}' was not found in the supplied NodeResourceProfile list.");
            }

            stages.Add(new StageAllocation
            {
                Node = profile,
                StageIndex = stage.StageIndex,
                StartLayer = stage.StartLayer,
                EndLayer = stage.EndLayer,
                IsLastStage = i == result.ActiveStages.Count - 1
            });
        }

        return stages;
    }

    private static void ValidateInputs(IReadOnlyList<HaldaNodeProfile> nodes, HaldaModelWorkload workload)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        ArgumentNullException.ThrowIfNull(workload);

        if (nodes.Count == 0)
            throw new ArgumentException("At least one candidate node profile is required.", nameof(nodes));
        if (workload.TotalLayers <= 0)
            throw new ArgumentOutOfRangeException(nameof(workload), workload.TotalLayers, "TotalLayers must be > 0.");
        if (!double.IsFinite(workload.LayerMemoryGb) || workload.LayerMemoryGb <= 0.0)
            throw new ArgumentOutOfRangeException(nameof(workload), workload.LayerMemoryGb, "LayerMemoryGb must be finite and > 0.");
        if (!double.IsFinite(workload.ActiveMbPerLayer) || workload.ActiveMbPerLayer <= 0.0)
            throw new ArgumentOutOfRangeException(nameof(workload), workload.ActiveMbPerLayer, "ActiveMbPerLayer must be finite and > 0.");
        if (workload.BatchSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(workload), workload.BatchSize, "BatchSize must be > 0.");

        var seenIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < nodes.Count; i++)
        {
            var nd = nodes[i] ?? throw new ArgumentException($"Node profile at index {i} cannot be null.", nameof(nodes));
            if (string.IsNullOrWhiteSpace(nd.NodeId))
                throw new ArgumentException($"Node profile at index {i} must have a non-empty NodeId.", nameof(nodes));
            if (!seenIds.Add(nd.NodeId))
                throw new ArgumentException($"Duplicate NodeId '{nd.NodeId}' in Halda candidate list.", nameof(nodes));
        }
    }

    private static double ComputeEffectiveActiveMb(HaldaModelWorkload workload, HaldaPartitionOptions options)
    {
        double mult = workload.BatchSize <= 1
            ? 1.0
            : Math.Min(workload.BatchSize * options.BatchActiveScalingFactor, options.MaxBatchActiveMultiplier);
        return workload.ActiveMbPerLayer * Math.Max(1.0, mult);
    }

    private static double ComputeHopLatencyMs(HaldaNodeProfile node, HaldaModelWorkload workload)
    {
        double rtt = Math.Max(0.0, node.NetworkRttMs);
        if (node.IsLocal && rtt <= 0.0)
        {
            return 0.0;
        }

        double linkMBps = node.NetworkLinkBandwidthMBps > 0.0 && double.IsFinite(node.NetworkLinkBandwidthMBps)
            ? node.NetworkLinkBandwidthMBps
            : 111.4;
        double payloadMb = Math.Max(0.0, workload.ActivationPayloadMb) * workload.BatchSize;
        double serializeMs = (payloadMb / linkMBps) * 1000.0;
        return rtt + serializeMs;
    }

    private static void EvaluateStageTime(
        HaldaNodeProfile node,
        int layers,
        int maxVramLayers,
        int maxRamLayers,
        double activeMbPerLayer,
        out double prpMs,
        out double serialMs,
        out int vramLayers,
        out int ramLayers,
        out int coldLayers)
    {
        if (layers <= 0)
        {
            prpMs = 0.0;
            serialMs = 0.0;
            vramLayers = 0;
            ramLayers = 0;
            coldLayers = 0;
            return;
        }

        vramLayers = Math.Min(layers, maxVramLayers);
        int rem = layers - vramLayers;
        ramLayers = Math.Min(rem, maxRamLayers);
        coldLayers = rem - ramLayers;

        // activeMb / GB_per_sec = (MB) / (1000 MB/s) * 1000 ms/s = exact ms!
        double tVram = vramLayers > 0 ? vramLayers * (activeMbPerLayer / node.VramBandwidthGbPerSec) : 0.0;
        double tRam = ramLayers > 0 ? ramLayers * (activeMbPerLayer / node.RamBandwidthGbPerSec) : 0.0;

        double tColdPrp = 0.0;
        double tColdSerial = 0.0;
        if (coldLayers > 0)
        {
            double ioMs = activeMbPerLayer / node.ColdStorageBandwidthGbPerSec;
            double compMs = activeMbPerLayer / node.RamBandwidthGbPerSec;
            tColdPrp = coldLayers * Math.Max(ioMs, compMs);
            tColdSerial = coldLayers * (ioMs + compMs);
        }

        prpMs = tVram + tRam + tColdPrp;
        serialMs = tVram + tRam + tColdSerial;
    }

    private static HaldaPartitionResult BuildResult(
        IReadOnlyList<HaldaNodeProfile> nodes,
        HaldaModelWorkload workload,
        HaldaPartitionOptions options,
        int[] allocation,
        int[] maxVram,
        int[] maxRam,
        string?[] coldRejectReasons,
        double[] hopCosts,
        double activeMb)
    {
        int n = nodes.Count;
        var allPlans = new List<HaldaStagePlan>(n);
        var activeStages = new List<HaldaStagePlan>(n);
        var prunedIds = new List<string>();
        var rejectedHddIds = new List<string>();

        double totalPrpRingMs = 0.0;
        double totalSerialRingMs = 0.0;
        double bottleneckMs = 0.0;
        int totalVram = 0, totalRam = 0, totalCold = 0;
        int curLayer = 0;
        int stageIdx = 0;

        var summary = new StringBuilder(256);
        summary.Append(CultureInfo.InvariantCulture,
            $"Halda({workload.ModelName}, L={workload.TotalLayers}, {workload.TotalLayers * workload.LayerMemoryGb:F1} GB, obj={options.Objective}, PRP={options.EnablePrpOverlap}): ");

        for (int i = 0; i < n; i++)
        {
            var node = nodes[i];
            int count = allocation[i];
            bool rejected = coldRejectReasons[i] is not null;
            if (rejected && node.ColdStorageKind == HaldaStorageKind.SataHdd)
            {
                rejectedHddIds.Add(node.NodeId);
            }

            if (count <= 0)
            {
                prunedIds.Add(node.NodeId);
                allPlans.Add(new HaldaStagePlan
                {
                    NodeId = node.NodeId,
                    StageIndex = -1,
                    StartLayer = -1,
                    EndLayer = -1,
                    LayerCount = 0,
                    IsColdSpillRejected = rejected,
                    ColdSpillRejectionReason = coldRejectReasons[i]
                });
                continue;
            }

            EvaluateStageTime(
                node, count, maxVram[i], maxRam[i], activeMb,
                out double prpMs, out double serialMs, out int vl, out int rl, out int cl);

            double activeCompIoMs = options.EnablePrpOverlap ? prpMs : serialMs;
            double hopMs = hopCosts[i];

            totalVram += vl;
            totalRam += rl;
            totalCold += cl;
            totalPrpRingMs += activeCompIoMs + hopMs;
            totalSerialRingMs += serialMs + hopMs;
            bottleneckMs = Math.Max(bottleneckMs, activeCompIoMs + hopMs);

            var plan = new HaldaStagePlan
            {
                NodeId = node.NodeId,
                StageIndex = stageIdx++,
                StartLayer = curLayer,
                EndLayer = curLayer + count - 1,
                LayerCount = count,
                VramLayers = vl,
                RamLayers = rl,
                ColdNvmeLayers = cl,
                VramUsedGb = Math.Round(vl * workload.LayerMemoryGb, 3),
                RamUsedGb = Math.Round(rl * workload.LayerMemoryGb, 3),
                ColdSpillGb = Math.Round(cl * workload.LayerMemoryGb, 3),
                StageComputeAndIoMs = Math.Round(activeCompIoMs, 3),
                StageSerialIoMs = Math.Round(serialMs, 3),
                NetworkHopMs = Math.Round(hopMs, 3),
                IsColdSpillRejected = rejected,
                ColdSpillRejectionReason = coldRejectReasons[i]
            };

            curLayer += count;
            allPlans.Add(plan);
            activeStages.Add(plan);

            if (activeStages.Count > 1) summary.Append(" | ");
            summary.Append(CultureInfo.InvariantCulture,
                $"{node.NodeId}:L={count}(V={vl},R={rl},NVMe={cl})={activeCompIoMs + hopMs:F2}ms");
        }

        double tokPerSec = totalPrpRingMs > 0.0 ? 1000.0 / totalPrpRingMs : 0.0;
        summary.Append(CultureInfo.InvariantCulture, $" => {totalPrpRingMs:F2}ms ({tokPerSec:F2} tok/s)");

        return new HaldaPartitionResult
        {
            ModelName = workload.ModelName,
            TotalLayers = workload.TotalLayers,
            TotalModelGb = Math.Round(workload.TotalLayers * workload.LayerMemoryGb, 2),
            Objective = options.Objective,
            PrpOverlapEnabled = options.EnablePrpOverlap,
            TotalRingLatencyMs = Math.Round(totalPrpRingMs, 3),
            BottleneckStageMs = Math.Round(bottleneckMs, 3),
            SerialIoRingLatencyMs = Math.Round(totalSerialRingMs, 3),
            TotalVramLayers = totalVram,
            TotalRamLayers = totalRam,
            TotalColdNvmeLayers = totalCold,
            AllNodePlans = allPlans,
            ActiveStages = activeStages,
            PrunedNodeIds = prunedIds,
            RejectedHddSpillNodeIds = rejectedHddIds,
            DiagnosticSummary = summary.ToString()
        };
    }
}
