namespace Glacier.Cluster.Simulator;

using System;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Runtime.Intrinsics.Arm;
using System.Runtime.Intrinsics.X86;
using Glacier.Cluster.Protocol;

/// <summary>
/// Factory generating realistic heterogeneous hardware profiles matching the physical hardware fleet
/// and custom cluster configurations.
/// </summary>
public static class SimulatorTopologyBuilder
{
    /// <summary>
    /// Generates hardware profile matching the physical 4-machine cluster fleet cyclically.
    /// </summary>
    public static NodeHardwareProfile CreatePhysicalFleetProfile(int nodeIndex, Guid nodeId)
    {
        return (nodeIndex % 4) switch
        {
            // Node 0: Host Laptop (AMD Zen 5, 16 cores, AVX-512, CUDA, 32GB RAM, 8GB VRAM)
            0 => new NodeHardwareProfile(
                nodeId,
                cpuLogicalCores: 16,
                simdFlags: SimdArchitectureFlags.Avx512 | SimdArchitectureFlags.Avx2 | SimdArchitectureFlags.Sse42,
                gpuFlags: GpuBackendFlags.Cuda | GpuBackendFlags.Vulkan,
                ramTotalBytes: 32UL * 1024 * 1024 * 1024,
                ramAvailableBytes: 28UL * 1024 * 1024 * 1024,
                vramTotalBytes: 8UL * 1024 * 1024 * 1024,
                vramAvailableBytes: 7UL * 1024 * 1024 * 1024),

            // Node 1: Beast (AMD Zen 3, 12 cores, AVX2, CUDA, 64GB RAM, 12GB VRAM)
            1 => new NodeHardwareProfile(
                nodeId,
                cpuLogicalCores: 12,
                simdFlags: SimdArchitectureFlags.Avx2 | SimdArchitectureFlags.Sse42,
                gpuFlags: GpuBackendFlags.Cuda | GpuBackendFlags.Vulkan,
                ramTotalBytes: 64UL * 1024 * 1024 * 1024,
                ramAvailableBytes: 58UL * 1024 * 1024 * 1024,
                vramTotalBytes: 12UL * 1024 * 1024 * 1024,
                vramAvailableBytes: 11UL * 1024 * 1024 * 1024),

            // Node 2: Fedora Linux (AMD Zen 5, 16 cores, AVX-512, Vulkan/ROCm, 32GB RAM, 16GB VRAM)
            2 => new NodeHardwareProfile(
                nodeId,
                cpuLogicalCores: 16,
                simdFlags: SimdArchitectureFlags.Avx512 | SimdArchitectureFlags.Avx2 | SimdArchitectureFlags.Sse42,
                gpuFlags: GpuBackendFlags.Vulkan | GpuBackendFlags.Rocm,
                ramTotalBytes: 32UL * 1024 * 1024 * 1024,
                ramAvailableBytes: 29UL * 1024 * 1024 * 1024,
                vramTotalBytes: 16UL * 1024 * 1024 * 1024,
                vramAvailableBytes: 14UL * 1024 * 1024 * 1024),

            // Node 3: MinisForum64 (AMD Zen 3+, 8 cores, AVX2, Vulkan, 64GB RAM, 8GB VRAM)
            _ => new NodeHardwareProfile(
                nodeId,
                cpuLogicalCores: 8,
                simdFlags: SimdArchitectureFlags.Avx2 | SimdArchitectureFlags.Sse42,
                gpuFlags: GpuBackendFlags.Vulkan,
                ramTotalBytes: 64UL * 1024 * 1024 * 1024,
                ramAvailableBytes: 60UL * 1024 * 1024 * 1024,
                vramTotalBytes: 8UL * 1024 * 1024 * 1024,
                vramAvailableBytes: 7UL * 1024 * 1024 * 1024)
        };
    }

    /// <summary>
    /// Detects the active CPU SIMD flags for the current host across x86/x64 (AVX-512, AVX2, AVX, SSE4.2)
    /// and ARM64 (NEON / AdvSimd, SVE) architectures.
    /// </summary>
    public static SimdArchitectureFlags DetectLocalSimdFlags()
    {
        var simd = SimdArchitectureFlags.None;
        if (RuntimeInformation.ProcessArchitecture is Architecture.X64 or Architecture.X86)
        {
            if (Sse42.IsSupported) simd |= SimdArchitectureFlags.Sse42;
            if (Avx.IsSupported) simd |= SimdArchitectureFlags.Avx;
            if (Avx2.IsSupported || Vector256.IsHardwareAccelerated) simd |= SimdArchitectureFlags.Avx2;
            if (Avx512F.IsSupported || Vector512.IsHardwareAccelerated) simd |= SimdArchitectureFlags.Avx512;
        }
        else if (RuntimeInformation.ProcessArchitecture == Architecture.Arm64)
        {
            if (AdvSimd.IsSupported) simd |= SimdArchitectureFlags.AdvSimd;
            if (Sve.IsSupported) simd |= SimdArchitectureFlags.Sve;
        }
        return simd;
    }

    /// <summary>
    /// Generates a simulated Apple Silicon (ARM64 NEON + Metal UMA) hardware profile.
    /// </summary>
    public static NodeHardwareProfile CreateAppleSiliconProfile(
        Guid nodeId,
        uint cpuLogicalCores = 12,
        ulong unifiedMemoryBytes = 32UL * 1024 * 1024 * 1024)
    {
        ulong availRam = (ulong)(unifiedMemoryBytes * 0.85);
        ulong metalBudget = (ulong)(unifiedMemoryBytes * 0.78);
        ulong metalAvail = (ulong)(metalBudget * 0.90);
        return new NodeHardwareProfile(
            nodeId,
            cpuLogicalCores: cpuLogicalCores,
            simdFlags: SimdArchitectureFlags.AdvSimd,
            gpuFlags: GpuBackendFlags.Metal,
            ramTotalBytes: unifiedMemoryBytes,
            ramAvailableBytes: availRam,
            vramTotalBytes: metalBudget,
            vramAvailableBytes: metalAvail);
    }

    /// <summary>
    /// Generates identical baseline profile across all nodes.
    /// </summary>
    public static NodeHardwareProfile CreateHomogeneousProfile(int nodeIndex, Guid nodeId)
    {
        return new NodeHardwareProfile(
            nodeId,
            cpuLogicalCores: 8,
            simdFlags: SimdArchitectureFlags.Avx2 | SimdArchitectureFlags.Sse42,
            gpuFlags: GpuBackendFlags.Vulkan,
            ramTotalBytes: 32UL * 1024 * 1024 * 1024,
            ramAvailableBytes: 28UL * 1024 * 1024 * 1024,
            vramTotalBytes: 8UL * 1024 * 1024 * 1024,
            vramAvailableBytes: 7UL * 1024 * 1024 * 1024);
    }

    /// <summary>
    /// Generates profile based on selected strategy.
    /// </summary>
    public static NodeHardwareProfile CreateProfile(
        TopologyAssignmentStrategy strategy,
        int nodeIndex,
        Guid nodeId,
        Func<int, Guid, NodeHardwareProfile>? customFactory = null)
    {
        return strategy switch
        {
            TopologyAssignmentStrategy.PhysicalFleetCyclic => CreatePhysicalFleetProfile(nodeIndex, nodeId),
            TopologyAssignmentStrategy.Homogeneous => CreateHomogeneousProfile(nodeIndex, nodeId),
            TopologyAssignmentStrategy.TieredHpc => CreatePhysicalFleetProfile(nodeIndex, nodeId),
            TopologyAssignmentStrategy.GpuAccelerated => (nodeIndex < 2)
                ? CreatePhysicalFleetProfile(0, nodeId)
                : CreatePhysicalFleetProfile(3, nodeId),
            TopologyAssignmentStrategy.Custom => customFactory != null
                ? customFactory(nodeIndex, nodeId)
                : CreateHomogeneousProfile(nodeIndex, nodeId),
            _ => CreateHomogeneousProfile(nodeIndex, nodeId)
        };
    }
}
