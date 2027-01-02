# Changelog

All notable changes to `Glacier.Cluster` are documented here.

## v1.7.0 (2026-12-30)

- Added `ClusterInferenceRoutingMetadata` (`AdapterId`, `RepoCommitSha`, `ResponseFormatJson`, `GrammarPresetId`, affinity key, commit freshness check) and `ClusterBenchSlipPolicyGate` for Pillar 25/26 cluster routing and regression gating (`PR #46`).
- Aligned `Glacier.Polaris 1.2.12` (`PR #44`) and `Glacier.Inference 1.18.3` (`PR #36`).

## v1.6.0 (2026-12-28)

- Added `HaldaFleetPartitioner` (`Glacier.Cluster.Inference.Pipeline`), an exact heterogeneity-aware dynamic-programming layer partitioner (Prima.cpp Halda) over multi-tier VRAM / safe RAM / NVMe nodes that strictly enforces pinned OS/Hyper-V RAM budgets, explicitly rejects SATA HDD cold spill (and slow disks below bandwidth floor), models Prima.cpp PRP Direct-IO NVMe overlap, and yields `1.59x–2.21x` cluster throughput over uniform splits (`DS4.1 85GB`: `15.94 -> 35.24 tok/s`, `236B MoE`: `3.40 -> 5.74 tok/s`).
- Includes Cross-PC Async `SaguaroFanoutCoordinator`, `128 B` `DiscoSpecFrame`, opt-in `JuDiDivergenceGate`, and `Tq3KvDisaggregationTransport` + `Tq3DisaggregationRouterPolicy` (PR #38).
- Includes vectorized ARM64 `AdvSimd` magic-bias FP8 E4M3FN quantization (`2.61x` on Apple M6, PR #40).

## v1.5.0 (2026-12-21)

- Added ARM64 NEON (`AdvSimd`/`AdvSimd.Arm64`) SIMD hot paths in `QuantizationKernels`, `NodeHardwareProfile` (`HasSse42`, `HasAdvSimd`, `HasSve`, `IsAppleSilicon`), and `SimulatorTopologyBuilder` (`DetectLocalSimdFlags`, `CreateAppleSiliconProfile`), with Apple M6 parity tests (`Arm64NeonParityTests.cs`).
- Aligned `Glacier.Codec` (`1.7.0` -> `1.8.0`), `Glacier.Formats` (`2.0.0` -> `2.1.0`), `Glacier.Inference` (`1.15.0` -> `1.16.0`), and `Glacier.Polaris` (`1.2.7` -> `1.2.11`) package dependencies.
- Apple M6 NEON benchmarks (`.NET 10.0.16`, `macOS 27.3.0`, `1M` floats / `4 MiB` FP32): `int8_quantize` at `0.1237 ms` median (`33.89 GB/s` FP32), `int8_dequantize` at `0.0557 ms` (`75.30 GB/s` FP32), `fp8_dequantize` at `0.1781 ms` (`23.55 GB/s` FP32), and `fp8_quantize` at `4.1017 ms` (`1.023 GB/s` FP32; still on scalar FP8 E4M3 quantization path).

## v1.4.5 (2026-12-15)

- Aligned `Glacier.Formats` (`2.0.0`) dependency.

## v1.4.4 (2026-12-09)

- Aligned `Glacier.Inference` `1.13.1` dependency.

## v1.4.3

- Aligned `Glacier.Inference` `1.12.0` dependency.

## v1.4.2

- Aligned `Glacier.Codec` (`1.6.0`), `Glacier.Inference` (`1.11.0`), and `Glacier.Polaris` (`1.2.7`) package dependencies.

## v1.4.1

- Updated `Glacier.Codec` (`1.5.0`) and `Glacier.Inference` (`1.10.4`) dependencies.
