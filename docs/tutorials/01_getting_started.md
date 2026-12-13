# Getting Started with Glacier.Cluster

This guide walks through installing `Glacier.Cluster`, booting an in-process `ClusterCoordinator` and `ClusterWorker` pair with PQC transport authentication, and running a distributed `Glacier.Polaris` query.

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) or newer
- Set `GLACIER_CLUSTER_SECRET` in your environment when running across physical network sockets (`PqcClusterTransport`)

## Step 1: Add the Package

```bash
dotnet new console -n ClusterQuickStart
cd ClusterQuickStart
dotnet add package Glacier.Cluster
```

## Step 2: Start a Coordinator & Worker Node

Replace `Program.cs` with the following snippet:

```csharp
using System.Net;
using Glacier.Cluster.Coordinator;
using Glacier.Cluster.Worker;

string clusterSecret = Environment.GetEnvironmentVariable("GLACIER_CLUSTER_SECRET") ?? string.Empty;

await using var coordinator = new ClusterCoordinator(new ClusterCoordinatorOptions
{
    BindAddress = IPAddress.Loopback,
    Port = 51000,
    ClusterSecret = clusterSecret,
    RequireEncryptedTransport = !string.IsNullOrEmpty(clusterSecret)
});
await coordinator.StartAsync();

await using var worker = new ClusterWorker(new ClusterWorkerOptions
{
    CoordinatorEndPoint = new IPEndPoint(IPAddress.Loopback, 51000),
    ShufflePort = 51002,
    ClusterSecret = clusterSecret,
    RequireEncryptedTransport = !string.IsNullOrEmpty(clusterSecret)
});
await worker.StartAsync();

Console.WriteLine("Coordinator and worker connected.");
```

Run it with `dotnet run -c Release`. When `GLACIER_CLUSTER_SECRET` is set, physical sockets negotiate an ephemeral `ML-KEM-1024 + HQC-256` handshake and encrypt frames with `AES-256-GCM` automatically.

## Step 3: Run the Simulator & Unit Tests

From a clone of `Glacier.Cluster`, execute the full test suite (including `ClusterSimulator` fault-injection tests, Arrow IPC shuffles, Ring AllReduce, and `PqcClusterTransport` checks):

```bash
dotnet test Glacier.Cluster.slnx -c Release
```

## Next Steps

- Read the [User Manual](../manual.md) for `DistributedDataFrame`, `DistributedKMeans`, `RingAllReduceCoordinator`, and `ClusterSimulator`.
- Read the [Distributed Inference Manual](../manual/distributed-inference.md) for multi-node LLM pipeline stages.
- Review [Architecture](../architecture.md) and the [PQC Transport Spec](../pqc-transport-spec.md) for wire layouts and scheduling invariants.
