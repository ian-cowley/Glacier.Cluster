![Glacier.Cluster Banner](assets/banner.jpg)

# Glacier.Cluster

[![License: MIT](https://img.shields.io/badge/License-MIT-0891b2.svg)](LICENSE)
[![.NET 10+](https://img.shields.io/badge/.NET-10%2B-512bd4.svg)](https://dotnet.microsoft.com/)
[![AOT Compatible](https://img.shields.io/badge/Native%20AOT-IsAotCompatible-success.svg)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot/)
[![Website](https://img.shields.io/badge/Website-glaciersoftware.dev-06b6d4.svg)](https://glaciersoftware.dev/)

`Glacier.Cluster` is a distributed compute runtime, DAG scheduler, and multi-node pipeline library for .NET 10+. It connects worker processes over `System.IO.Pipelines` framing to run distributed `Glacier.Polaris` queries, Ring AllReduce collectives, and multi-stage model inference.

It targets distributed .NET services that need typed binary protocols, Arrow IPC partition shuffles, failure detection, and in-memory multi-node fault simulation under Native AOT without JVM or C++ runtime dependencies.

## Install

```powershell
dotnet add package Glacier.Cluster
```

## Quick Start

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

// Execute a distributed query plan across registered worker partitions:
using var ddf = DistributedDataFrameFactory.FromPartitions(partitions);
var summary = await ddf
    .Filter("age > 30")
    .Select("dept", "salary")
    .GroupBy("dept")
    .Sum("salary")
    .CollectAsync();
```

## What You Can Do

- **Encrypt cluster sockets with Hybrid PQC (`PqcClusterTransport`):** Protect coordinator, worker, Arrow shuffle, and `DuplexConnectionPool` sockets with ephemeral `ML-KEM-1024 + HQC-256` key exchange, precomputed `Argon2id` (default) or `Blake3HighEntropy` root keys (`PqcClusterAuthContext`), `BLAKE3` transcript binding, `AES-256-GCM` framed records, and opt-in `RequireEncryptedTransport` fail-closed enforcement.
- **Coordinate worker nodes (`ClusterCoordinator` & `ClusterWorker`):** Authenticate joins with constant-time SHA-256 `ClusterSecret` comparison, probe worker CPU/SIMD/GPU capabilities (`NodeHardwareProfile.ProbeLocal`), and track liveness via `PhiAccrualFailureDetector`.
- **Schedule hardware-aware DAGs (`TwoPhaseScheduler` & `StageCompiler`):** Filter nodes by memory and accelerator capability, score affinity across queue depth and SIMD tier, and hash-route partitions with XXHash3 Lemire reduction.
- **Shuffle Arrow IPC partitions (`ArrowShuffleServer` & `ArrowShuffleClient`):** Stream `Glacier.Formats` / `Glacier.Polaris` batches across workers with 64-byte aligned reference-counted buffers, credit-based flow control, and `DiskSpillManager`.
- **Run distributed queries & collectives (`DistributedDataFrame`, `DistributedKMeans`, `RingAllReduceCoordinator`):** Run `Filter`, `Select`, `GroupBy`, `Join`, `Repartition`, K-Means fitting, and ring scatter-reduce / allgather across physical sockets or the in-memory `ClusterSimulator`.
- **Pipeline inference across nodes (`DistributedPipelineCoordinator` & `DistributedClusterSession`):** Balance transformer layers across heterogeneous GPUs and warm CPU expert pools (`ClusterResourcePlanner`, `HeterogeneousLoadBalancer`, `SpeculativeOverlapCoordinator`).

## Benchmarks

Measured in `Release` (`net10.0`, Windows 11, AMD Ryzen AI 9 HX 370) for `PqcClusterTransport`:

- `PqcClusterAuthContext`: `170.45 ms` one-time startup (`Argon2id` `64 MiB`, `t=3`, `p=4`, `0` per-connection KDF cost) or `1.211 us/init` (`Blake3HighEntropy`).
- `ML-KEM-1024 + HQC-256` handshake: `5.312 ms` (in-memory pipe) / `5.412 ms` (TCP loopback).
- `AES-256-GCM` record stream (`1 MiB` records): `1,740.7 MiB/s` (`14.60 Gbps`) in-memory / `589.4 MiB/s` (`4.94 Gbps`) TCP loopback.

See [docs/benchmarks.md](docs/benchmarks.md) for full tables and reproduction details.

## Platform & Compatibility

`Glacier.Cluster` targets `.NET 10` (`net10.0`) with `<IsAotCompatible>true</IsAotCompatible>`, `<EnableTrimAnalyzer>true</EnableTrimAnalyzer>`, and source-generated `ClusterJsonContext`.

## Documentation

- [User Manual](docs/manual.md) — Coordinator/worker setup, `PqcClusterTransport`, scheduler, Arrow IPC shuffle, `DistributedDataFrame`, Ring AllReduce, and `ClusterSimulator`
- [Distributed Inference Manual](docs/manual/distributed-inference.md) — Stage workers, heterogeneous load balancing, dynamic calibration, and speculative pipeline execution
- [PQC Transport Spec](docs/pqc-transport-spec.md) — `ML-KEM-1024 + HQC-256`, `Argon2id`, `BLAKE3` transcript binding, and `AES-256-GCM` record framing
- [Architecture](docs/architecture.md) — `GCLU` wire framing, PQC encryption layer, two-phase scheduling, active-standby ledger, failure detection, and shuffle memory model
- [Benchmarks](docs/benchmarks.md) — Workstation specs and empirical `PqcClusterTransport` Release measurements
- [Changelog](CHANGELOG.md) — Version history (`v1.4.3`)

## License & Credits

Licensed under the [MIT License](LICENSE).

Developed by Ian Cowley, Antigravity (Google DeepMind) and Claude.
