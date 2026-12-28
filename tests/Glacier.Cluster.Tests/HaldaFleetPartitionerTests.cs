using System;
using System.Collections.Generic;
using System.Linq;
using Glacier.Cluster.Inference.Pipeline;
using Xunit;

namespace Glacier.Cluster.Tests;

public sealed class HaldaFleetPartitionerTests
{
    private static List<HaldaNodeProfile> BuildSixNodeHeterogeneousFleet(bool evo100MbpsTrunk = true) =>
    [
        new HaldaNodeProfile
        {
            NodeId = "node-uma-42g",
            VramAvailableGb = 42.0,
            PhysicalRamGb = 64.0,
            ReservedRamGb = 64.0, // UMA pool already accounted for in VramAvailableGb
            VramBandwidthGbPerSec = 85.0,
            RamBandwidthGbPerSec = 45.5,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 3.5,
            NetworkRttMs = 0.66,
            NetworkLinkBandwidthMBps = evo100MbpsTrunk ? 11.3 : 111.4
        },
        new HaldaNodeProfile
        {
            NodeId = "node-dgpu-12g",
            VramAvailableGb = 10.5,
            PhysicalRamGb = 64.0,
            ReservedRamGb = 14.0, // 50.0 GB safe RAM
            VramBandwidthGbPerSec = 240.0,
            RamBandwidthGbPerSec = 12.5,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 3.25,
            NetworkRttMs = 0.66,
            NetworkLinkBandwidthMBps = 111.4
        },
        new HaldaNodeProfile
        {
            NodeId = "node-apple-uma-24g",
            VramAvailableGb = 24.0,
            PhysicalRamGb = 32.0,
            ReservedRamGb = 32.0, // UMA pool already accounted for in VramAvailableGb
            VramBandwidthGbPerSec = 115.0,
            RamBandwidthGbPerSec = 60.0,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 3.0,
            NetworkRttMs = 0.40,
            NetworkLinkBandwidthMBps = 111.4
        },
        new HaldaNodeProfile
        {
            NodeId = "node-dgpu-8g",
            VramAvailableGb = 6.8,
            PhysicalRamGb = 32.0,
            ReservedRamGb = 14.0, // 18.0 GB safe RAM
            VramBandwidthGbPerSec = 200.0,
            RamBandwidthGbPerSec = 65.0,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 3.5,
            NetworkRttMs = 0.65,
            NetworkLinkBandwidthMBps = 111.4,
            IsLocal = true
        },
        new HaldaNodeProfile
        {
            NodeId = "node-cpu-hyperv",
            VramAvailableGb = 0.0,
            PhysicalRamGb = 64.0,
            ReservedRamGb = 28.0, // Strictly protects 16 GB Hyper-V VM + 12 GB OS -> 36.0 GB safe RAM
            VramBandwidthGbPerSec = 25.0,
            RamBandwidthGbPerSec = 28.0,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 4.58,
            NetworkRttMs = 0.33,
            NetworkLinkBandwidthMBps = 111.4
        },
        new HaldaNodeProfile
        {
            NodeId = "node-cpu-aux",
            VramAvailableGb = 0.0,
            PhysicalRamGb = 32.0,
            ReservedRamGb = 8.0, // 24.0 GB safe RAM
            VramBandwidthGbPerSec = 20.0,
            RamBandwidthGbPerSec = 24.0,
            ColdStorageKind = HaldaStorageKind.NvmeSsd,
            ColdStorageBandwidthGbPerSec = 2.0,
            NetworkRttMs = 1.20,
            NetworkLinkBandwidthMBps = 111.4
        }
    ];

    [Fact]
    public void Ds41_85GB_SixNodeFleet_Achieves_2_21x_Speedup_With_Zero_Nvme_Spill()
    {
        var fleet = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: true);
        var workload = new HaldaModelWorkload
        {
            ModelName = "DS4.1-Flash-HTQ2",
            TotalLayers = 40,
            LayerMemoryGb = 2.126,
            ActiveMbPerLayer = 59.7,
            BatchSize = 1
        };

        var uniform = HaldaFleetPartitioner.EvaluateUniformBaseline(fleet, workload);
        var halda = HaldaFleetPartitioner.Partition(fleet, workload);

        // Exact Wave 1 hardware-anchored targets: Uniform ~15.94 tok/s -> Halda ~35.24 tok/s (2.21x)
        Assert.InRange(uniform.EstimatedTokensPerSec, 15.80, 16.10);
        Assert.InRange(halda.EstimatedTokensPerSec, 35.05, 35.45);
        Assert.True(halda.EstimatedTokensPerSec / uniform.EstimatedTokensPerSec >= 2.18);

        Assert.Equal(40, halda.ActiveStages.Sum(s => s.LayerCount));
        Assert.Equal(0, halda.TotalColdNvmeLayers);
        AssertContiguousCoverage(halda, 40);

        // Slow CPU nodes are automatically pruned when fast VRAM+DDR5 nodes cover all 40 layers
        Assert.Contains("node-cpu-hyperv", halda.PrunedNodeIds);
        Assert.Contains("node-cpu-aux", halda.PrunedNodeIds);
    }

    [Fact]
    public void Moe236B_141GB_FourAndSixNodes_Achieves_1_69x_And_1_59x_And_Protects_HyperV_Ram()
    {
        var fleet6 = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: false);
        var fleet4 = new List<HaldaNodeProfile> { fleet6[0], fleet6[1], fleet6[3], fleet6[4] };
        fleet4[0] = fleet4[0] with { NetworkLinkBandwidthMBps = 11.3 };

        var workload = new HaldaModelWorkload
        {
            ModelName = "MoE-236B-Q4K",
            TotalLayers = 60,
            LayerMemoryGb = 2.35,
            ActiveMbPerLayer = 82.0,
            BatchSize = 1
        };

        var uniform4 = HaldaFleetPartitioner.EvaluateUniformBaseline(fleet4, workload);
        var halda4 = HaldaFleetPartitioner.Partition(fleet4, workload);

        // Exact Wave 1 verified targets: 4-node Uniform(serial)=3.40 tok/s (Uniform+PRP=3.49) -> Halda=5.74 tok/s (1.69x vs serial, 1.64x vs PRP, 0 NVMe spill)
        Assert.InRange(uniform4.SerialIoTokensPerSec, 3.35, 3.45);
        Assert.InRange(uniform4.EstimatedTokensPerSec, 3.44, 3.54);
        Assert.InRange(halda4.EstimatedTokensPerSec, 5.65, 5.85);
        Assert.True(halda4.EstimatedTokensPerSec / uniform4.SerialIoTokensPerSec >= 1.68);
        Assert.True(halda4.EstimatedTokensPerSec / uniform4.EstimatedTokensPerSec >= 1.64);
        Assert.Equal(0, halda4.TotalColdNvmeLayers);
        AssertContiguousCoverage(halda4, 60);

        // Strict Hyper-V RAM protection invariant on node-cpu-hyperv (36.0 GB ceiling)
        var hyperVPlan = halda4.AllNodePlans.Single(p => p.NodeId == "node-cpu-hyperv");
        Assert.True(hyperVPlan.RamUsedGb <= 36.0 + 1e-6, $"Hyper-V RAM budget breached: {hyperVPlan.RamUsedGb} GB > 36.0 GB");

        // 6-node scenario: 6.24 -> 9.95 tok/s (1.59x)
        var uniform6 = HaldaFleetPartitioner.EvaluateUniformBaseline(fleet6, workload);
        var halda6 = HaldaFleetPartitioner.Partition(fleet6, workload);
        Assert.InRange(uniform6.EstimatedTokensPerSec, 6.15, 6.35);
        Assert.InRange(halda6.EstimatedTokensPerSec, 9.85, 10.05);
        Assert.True(halda6.EstimatedTokensPerSec / uniform6.EstimatedTokensPerSec >= 1.55);
        Assert.Equal(0, halda6.TotalColdNvmeLayers);
    }

    [Fact]
    public void Dense70B_40GB_ThreeNodes_Achieves_1_67x_Speedup()
    {
        var fleet6 = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: false);
        var fleet3 = new List<HaldaNodeProfile> { fleet6[1], fleet6[3], fleet6[4] };

        var workload = new HaldaModelWorkload
        {
            ModelName = "Dense-70B-Q4K",
            TotalLayers = 80,
            LayerMemoryGb = 0.50,
            ActiveMbPerLayer = 500.0,
            BatchSize = 1
        };

        var uniform = HaldaFleetPartitioner.EvaluateUniformBaseline(fleet3, workload);
        var halda = HaldaFleetPartitioner.Partition(fleet3, workload);

        Assert.InRange(uniform.EstimatedTokensPerSec, 1.08, 1.16);
        Assert.InRange(halda.EstimatedTokensPerSec, 1.83, 1.92);
        Assert.True(halda.EstimatedTokensPerSec / uniform.EstimatedTokensPerSec >= 1.63);
        AssertContiguousCoverage(halda, 80);
    }

    [Fact]
    public void HeavyColdNvmeSpill_PrpOverlap_StrictlyBeats_SerialIo()
    {
        var fleet6 = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: false);
        var fleet4 = new List<HaldaNodeProfile> { fleet6[0], fleet6[1], fleet6[3], fleet6[4] };

        var workload = new HaldaModelWorkload
        {
            ModelName = "MoE-400B-320GB",
            TotalLayers = 80,
            LayerMemoryGb = 4.0,
            ActiveMbPerLayer = 120.0,
            BatchSize = 1
        };

        var haldaPrp = HaldaFleetPartitioner.Partition(fleet4, workload, new HaldaPartitionOptions { EnablePrpOverlap = true });
        var haldaSerial = HaldaFleetPartitioner.Partition(fleet4, workload, new HaldaPartitionOptions { EnablePrpOverlap = false });

        Assert.True(haldaPrp.TotalColdNvmeLayers > 0, "320 GB model across 4 nodes must trigger cold NVMe spill.");
        Assert.True(haldaPrp.TotalRingLatencyMs < haldaSerial.TotalRingLatencyMs);
        Assert.True(haldaPrp.EstimatedTokensPerSec > haldaSerial.EstimatedTokensPerSec);
        Assert.True(haldaPrp.TotalRingLatencyMs < haldaPrp.SerialIoRingLatencyMs);
        AssertContiguousCoverage(haldaPrp, 80);
    }

    [Fact]
    public void SataHddSpill_IsExplicitlyRejected_And_NeverAllocated()
    {
        var nodes = new List<HaldaNodeProfile>
        {
            new()
            {
                NodeId = "node-hdd-only",
                VramAvailableGb = 8.0,
                PhysicalRamGb = 32.0,
                ReservedRamGb = 16.0, // 16 GB safe RAM -> 8 + 16 = 24 GB = 12 layers max
                VramBandwidthGbPerSec = 200.0,
                RamBandwidthGbPerSec = 30.0,
                ColdStorageKind = HaldaStorageKind.SataHdd,
                ColdStorageBandwidthGbPerSec = 0.156,
                AllowColdSpill = true
            },
            new()
            {
                NodeId = "node-fast-nvme",
                VramAvailableGb = 8.0,
                PhysicalRamGb = 32.0,
                ReservedRamGb = 16.0,
                VramBandwidthGbPerSec = 200.0,
                RamBandwidthGbPerSec = 30.0,
                ColdStorageKind = HaldaStorageKind.NvmeSsd,
                ColdStorageBandwidthGbPerSec = 4.58,
                AllowColdSpill = true
            }
        };

        // 30 layers x 2.0 GB = 60 GB; combined VRAM+SafeRAM = 48 GB -> 12 GB (6 layers) must spill to NVMe, NEVER HDD!
        var workload = new HaldaModelWorkload
        {
            ModelName = "Spill-Test-60GB",
            TotalLayers = 30,
            LayerMemoryGb = 2.0,
            ActiveMbPerLayer = 60.0
        };

        var result = HaldaFleetPartitioner.Partition(nodes, workload);
        var hddPlan = result.AllNodePlans.Single(p => p.NodeId == "node-hdd-only");
        var nvmePlan = result.AllNodePlans.Single(p => p.NodeId == "node-fast-nvme");

        Assert.Equal(0, hddPlan.ColdNvmeLayers);
        Assert.True(hddPlan.IsColdSpillRejected);
        Assert.Contains("node-hdd-only", result.RejectedHddSpillNodeIds);
        Assert.Equal(6, nvmePlan.ColdNvmeLayers);
        AssertContiguousCoverage(result, 30);

        // If ONLY the HDD node exists and workload exceeds VRAM+SafeRAM, Partition MUST throw (fail closed)
        var ex = Assert.Throws<InvalidOperationException>(() =>
            HaldaFleetPartitioner.Partition([nodes[0]], workload));
        Assert.Contains("SATA HDD", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void PinnedHyperVRamBudget_IsStrictlyEnforced_EvenUnderHeavyPressure()
    {
        var nodes = new List<HaldaNodeProfile>
        {
            new()
            {
                NodeId = "hyperv-host",
                VramAvailableGb = 0.0,
                PhysicalRamGb = 64.0,
                ReservedRamGb = 48.0, // 16 GB safe RAM -> max 8 layers @ 2.0 GB
                VramBandwidthGbPerSec = 0.0,
                RamBandwidthGbPerSec = 40.0,
                ColdStorageKind = HaldaStorageKind.None,
                AllowColdSpill = false
            }
        };

        var fits = new HaldaModelWorkload { ModelName = "Fits", TotalLayers = 8, LayerMemoryGb = 2.0, ActiveMbPerLayer = 50.0 };
        var res = HaldaFleetPartitioner.Partition(nodes, fits);
        Assert.Equal(8, res.TotalRamLayers);
        Assert.True(res.AllNodePlans[0].RamUsedGb <= 16.0 + 1e-6);

        var exceeds = fits with { TotalLayers = 9 };
        Assert.Throws<InvalidOperationException>(() => HaldaFleetPartitioner.Partition(nodes, exceeds));
    }

    [Fact]
    public void MinimaxBottleneckObjective_BalancesSlowestStage_BetterThanOrEqualToRingLatency()
    {
        var fleet = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: false);
        var workload = new HaldaModelWorkload
        {
            ModelName = "MicroBatched-236B",
            TotalLayers = 60,
            LayerMemoryGb = 2.35,
            ActiveMbPerLayer = 82.0,
            BatchSize = 4
        };

        var ringOpt = HaldaFleetPartitioner.Partition(fleet, workload, new HaldaPartitionOptions { Objective = HaldaObjective.MinimizeRingLatency });
        var minimaxOpt = HaldaFleetPartitioner.Partition(fleet, workload, new HaldaPartitionOptions { Objective = HaldaObjective.MinimizeBottleneckStage });

        Assert.True(minimaxOpt.BottleneckStageMs <= ringOpt.BottleneckStageMs + 1e-6);
        Assert.True(ringOpt.TotalRingLatencyMs <= minimaxOpt.TotalRingLatencyMs + 1e-6);
        AssertContiguousCoverage(minimaxOpt, 60);
    }

    [Fact]
    public void OfflineNodes_ArePruned_And_ToStageAllocations_MapsCleanly()
    {
        var fleet = BuildSixNodeHeterogeneousFleet(evo100MbpsTrunk: true);
        fleet[2] = fleet[2] with { IsOnline = false }; // apple-uma offline

        var workload = new HaldaModelWorkload
        {
            ModelName = "DS4.1-OfflineCheck",
            TotalLayers = 40,
            LayerMemoryGb = 2.126,
            ActiveMbPerLayer = 59.7
        };

        var result = HaldaFleetPartitioner.Partition(fleet, workload);
        Assert.Contains("node-apple-uma-24g", result.PrunedNodeIds);
        Assert.Equal(0, result.AllNodePlans.Single(p => p.NodeId == "node-apple-uma-24g").LayerCount);
        AssertContiguousCoverage(result, 40);

        var profiles = fleet.Select(n => new NodeResourceProfile
        {
            Name = n.NodeId,
            Host = "127.0.0.1",
            Port = 5000,
            IsLocal = n.IsLocal,
            IsGpu = n.VramAvailableGb > 0
        }).ToList();

        var stages = HaldaFleetPartitioner.ToStageAllocations(result, profiles);
        Assert.Equal(result.ActiveStages.Count, stages.Count);
        Assert.Equal(40, stages.Sum(s => s.LayerCount));
        Assert.True(stages[^1].IsLastStage);
        Assert.All(stages.Take(stages.Count - 1), s => Assert.False(s.IsLastStage));
    }

    [Fact]
    public void Validation_Rejects_InvalidInputs_Cleanly()
    {
        var validNode = new HaldaNodeProfile
        {
            NodeId = "n1",
            VramAvailableGb = 12.0,
            VramBandwidthGbPerSec = 200.0
        };
        var validWorkload = new HaldaModelWorkload
        {
            ModelName = "m",
            TotalLayers = 4,
            LayerMemoryGb = 1.0,
            ActiveMbPerLayer = 20.0
        };

        Assert.Throws<ArgumentException>(() => HaldaFleetPartitioner.Partition([], validWorkload));
        Assert.Throws<ArgumentException>(() => HaldaFleetPartitioner.Partition([validNode, validNode], validWorkload));
        Assert.Throws<ArgumentOutOfRangeException>(() => HaldaFleetPartitioner.Partition([validNode], validWorkload with { TotalLayers = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => HaldaFleetPartitioner.Partition([validNode], validWorkload with { LayerMemoryGb = 0.0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => HaldaFleetPartitioner.Partition([validNode], validWorkload with { ActiveMbPerLayer = -5.0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => HaldaFleetPartitioner.Partition([validNode], validWorkload with { BatchSize = 0 }));
    }

    private static void AssertContiguousCoverage(HaldaPartitionResult result, int expectedLayers)
    {
        Assert.NotEmpty(result.ActiveStages);
        int cursor = 0;
        for (int i = 0; i < result.ActiveStages.Count; i++)
        {
            var s = result.ActiveStages[i];
            Assert.Equal(i, s.StageIndex);
            Assert.Equal(cursor, s.StartLayer);
            Assert.Equal(cursor + s.LayerCount - 1, s.EndLayer);
            Assert.Equal(s.LayerCount, s.VramLayers + s.RamLayers + s.ColdNvmeLayers);
            cursor += s.LayerCount;
        }
        Assert.Equal(expectedLayers, cursor);
    }
}
