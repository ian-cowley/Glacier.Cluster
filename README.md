![Glacier.Cluster Banner](assets/banner.jpg)

# Glacier.Cluster

[![License: MIT](https://img.shields.io/badge/License-MIT-0891b2.svg)](LICENSE)
[![.NET 10+](https://img.shields.io/badge/.NET-10%2B-512bd4.svg)](https://dotnet.microsoft.com/)
[![Native AOT](https://img.shields.io/badge/Native%20AOT-Ready-brightgreen.svg)](https://learn.microsoft.com/dotnet/core/deploying/native-aot/)
[![Website](https://img.shields.io/badge/Website-glaciersoftware.dev-06b6d4.svg)](https://glaciersoftware.dev/)
[![Glacier Ecosystem](https://img.shields.io/badge/Glacier-Ecosystem-06b6d4.svg)](https://github.com/ian-cowley/Glacier.Ecosystem)

`Glacier.Cluster` (`v1.5.0`) is a distributed compute runtime, DAG scheduler, and multi-node pipeline library for `.NET 10+`.

It connects worker processes over `System.IO.Pipelines` framing and hybrid post-quantum encryption (`ML-KEM-1024 + HQC-256` with `AES-256-GCM`) to run distributed `Glacier.Polaris` queries, Arrow IPC partition shuffles, Ring AllReduce collectives, SIMD INT8/FP8 activation compression (`AVX-512` / `AVX2` / `AdvSimd.Arm64`), and multi-stage model inference under Native AOT with an in-memory multi-node fault simulator (`ClusterSimulator`).

![Glacier.Cluster Architecture](assets/architecture.jpg)

## Quick Start

```powershell
dotnet add package Glacier.Cluster
```

```csharp
using System.Net;
using Glacier.Cluster.Coordinator;
using Glacier.Cluster.Polaris;
using Glacier.Cluster.Worker;

string clusterSecret = Environment.GetEnvironmentVariable("GLACIER_CLUSTER_SECRET") ?? string.Empty;

await using var coordinator = new ClusterCoordinator(new ClusterCoordinatorOptions
{
    BindAddress = IPAddress.Loopback,
    Port = 51000,
    ClusterSecret = clusterSecret
});
await coordinator.StartAsync();

await using var worker = new ClusterWorker(new ClusterWorkerOptions
{
    CoordinatorEndPoint = new IPEndPoint(IPAddress.Loopback, 51000),
    ShufflePort = 51002,
    ClusterSecret = clusterSecret
});
await worker.StartAsync();

using var ddf = DistributedDataFrameFactory.FromPartitions(partitions);
var summary = await ddf.Filter("age > 30").Select("dept", "salary").GroupBy("dept").Sum("salary").CollectAsync();
```

## Highlights

Measured in `Release` (`net10.0`) on AMD Ryzen AI 9 HX 370 (Windows 11) and Apple M6 (`macOS 27.3.0`, `.NET 10.0.16`, `AdvSimd.Arm64`):

| Capability / Benchmark | Scope / Mechanics | Measured Result / Notes | Key Types |
| :--- | :--- | :--- | :--- |
| **Hybrid PQC Transport** | `ML-KEM-1024 + HQC-256` + `Argon2id` + `AES-256-GCM` | **5.312 ms** pipe / **5.412 ms** TCP handshake; **1,740.7 MiB/s** (`1 MiB` records) | `PqcClusterTransport`, `PqcClusterAuthContext` |
| **ARM64 NEON Tensor Quantization** | Apple M6 `1M` floats (`4 MiB` FP32) INT8 & FP8 E4M3 | **32.34 / 75.44 GB/s** INT8 quant/dequant; **7.025 / 25.27 GB/s** FP8 E4M3 quant/dequant | `QuantizationKernels`, `NodeHardwareProfile` |
| **Worker Coordination & Faults** | SHA-256 secret check + hardware probing + Phi accrual | `HeartbeatAuditInterval = 500ms`; deterministic `ClusterSimulator` | `ClusterCoordinator`, `ClusterWorker`, `PhiAccrualFailureDetector` |
| **Hardware-Aware DAG Scheduling** | Capability filter + queue/SIMD affinity + XXHash3 | Lemire fast range reduction + active/standby consensus replication | `TwoPhaseScheduler`, `StageCompiler`, `PartitionRouter` |
| **Zero-Copy Arrow IPC Shuffle** | 64B-aligned ref-counted buffers + credit flow | `DiskSpillManager` NVMe spill over `Glacier.Formats` | `ArrowShuffleServer`, `ArrowShuffleClient` |
| **Distributed Queries & Inference** | `DistributedDataFrame`, K-Means, Ring AllReduce, MoE stages | `ClusterResourcePlanner` + `SpeculativeOverlapCoordinator` | `DistributedDataFrame`, `RingAllReduceCoordinator` |

See [docs/benchmarks.md](docs/benchmarks.md) for full `PqcClusterTransport` throughput tables and `Blake3HighEntropy` KDF timings.

## Go Deeper

- [Getting Started Tutorial](docs/tutorials/01_getting_started.md) — start a coordinator/worker pair and run the simulator test suite
- [User Manual](docs/manual.md) — `PqcClusterTransport`, scheduler, Arrow IPC shuffle, `DistributedDataFrame`, and `ClusterSimulator`
- [Distributed Inference Manual](docs/manual/distributed-inference.md) — stage workers, heterogeneous load balancing, and pipeline execution
- [PQC Transport Spec](docs/pqc-transport-spec.md) — `GCPQ` handshake wire layout, `Argon2id` bounds, and `AES-256-GCM` record framing
- [Architecture](docs/architecture.md) & [Benchmarks](docs/benchmarks.md) — `GCLU` wire framing, failure detection, and Release measurements
- [Changelog](CHANGELOG.md) — release history (`v1.5.0`)

## Part of the Glacier Ecosystem

`Glacier.Cluster` scales data, cryptography, and inference across the [Glacier Ecosystem](https://github.com/ian-cowley/Glacier.Ecosystem):

| Repository | Integration |
| :--- | :--- |
| **[Glacier.Ecosystem](https://github.com/ian-cowley/Glacier.Ecosystem)** | Catalog, Rosetta Stone, architecture blueprint, and multi-package tutorials across all Glacier repos |
| **[Glacier.Polaris](https://github.com/ian-cowley/Glacier.Polaris)** | Powers `DistributedDataFrame` partition queries and lazy logical plans |
| **[Glacier.Formats](https://github.com/ian-cowley/Glacier.Formats)** | Supplies zero-copy Arrow IPC and Parquet partition serialization |
| **[Glacier.Codec](https://github.com/ian-cowley/Glacier.Codec)** | Provides `ML-KEM-1024 + HQC-256`, `Argon2id`, `BLAKE3`, and `AES-256-GCM` primitives |
| **[Glacier.Inference](https://github.com/ian-cowley/Glacier.Inference)** | Local and multi-GPU LLM execution engine pairing with `Glacier.Cluster` pipeline stages |

## Credits & Support

Created by **Ian Cowley** — **[Glacier Software](https://glaciersoftware.dev/)** · MIT License ([LICENSE](LICENSE))

Developed by Ian Cowley, Antigravity (Google DeepMind), and Claude.

- **Website & Docs:** [glaciersoftware.dev](https://glaciersoftware.dev/)
- **All Repositories:** [github.com/ian-cowley](https://github.com/ian-cowley)
- **GitHub Sponsors:** [github.com/sponsors/ian-cowley](https://github.com/sponsors/ian-cowley)
- **Buy Me a Coffee:** [buymeacoffee.com/glaciersoftware](https://buymeacoffee.com/glaciersoftware)
