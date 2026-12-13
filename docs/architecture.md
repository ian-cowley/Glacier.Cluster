# Glacier.Cluster Architecture

`Glacier.Cluster` organizes distributed compute around five planes: zero-copy socket framing, membership and active-standby coordination, hardware-aware DAG scheduling, reference-counted Arrow IPC shuffling, and multi-stage inference orchestration.

![Glacier.Cluster Architecture](../assets/architecture.jpg)

## 1. Component Overview

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {
  'background': '#0f1014',
  'primaryColor': '#181a20',
  'primaryTextColor': '#e5e7eb',
  'primaryBorderColor': '#06b6d4',
  'lineColor': '#8b93a3',
  'secondaryColor': '#131419',
  'tertiaryColor': '#1e2028',
  'fontFamily': 'Inter, Segoe UI, sans-serif'
}}}%%
flowchart TD
    Coord["ClusterCoordinator\n(MembershipManager + TwoPhaseScheduler + StageCompiler)"] -->|"GCLU over PqcClusterTransport\n(ML-KEM-1024+HQC-256 / AES-256-GCM)"| Worker["ClusterWorker\n(TaskExecutor + NodeHardwareProfile)"]
    Coord -. "Active/Standby" .-> Ledger["ActiveStandbyConsensusLedger"]
    Worker --> Shuffle["ArrowShuffleServer / Client\n(RefCountedPartitionBuffer + Credit Flow + DiskSpillManager)"]
    Worker --> Collective["RingAllReduceWorker\n(Scatter-Reduce + Allgather)"]
    Worker --> Pipe["DistributedPipelineCoordinator\n(AttentionRoot -> ExpertPool -> Accumulator)"]
    Sim["ClusterSimulator + FaultInjector"] --> Coord
```

## 2. Wire Protocol, Framing & PQC Transport (`Glacier.Cluster.Protocol`, `Transport` & `Security`)

Every control and transport packet begins with a fixed **32-byte 64-bit aligned `GCLU` header** (`0x47434C55`), encoding protocol version, message type, flags (`ClusterFrameFlags`), payload length, CRC-32 (`ClusterCrc32`), and a 64-bit correlation ID. `ClusterFrameReader` parses headers and frames directly out of `System.IO.Pipelines` `PipeReader` buffers (`DuplexPipeFactory`, `SocketDuplexPipe`), paired with `PinnedBatchBufferArena` / `PinnedSocketBufferPool` and optional `SimdXorDeltaCodec` XOR delta compression. Control DTOs serialize cleanly under Native AOT via `ClusterJsonContext`.

When `ClusterSecret` is set, physical sockets across `ClusterCoordinator`, `ClusterWorker`, `ArrowShuffleServer`, `ArrowShuffleClient`, and `DuplexConnectionPool` negotiate `PqcClusterTransport` (`IDuplexPipe`):

- **`PqcClusterAuthContext`:** Derives the 32-byte `ClusterRootKey` once at startup into unmanaged `SecureMemory` via `Argon2id` (`64 MiB`, `t=3`, `p=4`, enforced against RFC 9106 floors unless `AllowUnsafeWeakArgon2idForTesting = true`) or `Blake3HighEntropy`, never negotiating KDF mode over the wire.
- **Hybrid Handshake (`GCPQ`):** Bounds accept loops with a `SemaphoreSlim(64, 64)` pre-auth concurrency gate and `DefaultHandshakeTimeout` (`5s`), runs ephemeral `HybridKem.MlKem1024Hqc256`, binds nonces and public keys into a `BLAKE3` `TranscriptHash`, and authenticates directional `ClientMac` / `ServerMac`.
- **Authenticated `AES-256-GCM` Record Stream:** Segments writes into `<= 1 MiB` records with 12-byte counter nonces (`NonceSalt[4] || LE64(Counter)`), 45-byte transcript-bound AAD, tag-before-release staging scrub (`CryptographicOperations.ZeroMemory`), and authenticated `RecordFlags == 0x01` Close-Notify truncation detection. Application-layer SHA-256 `ClusterSecret` checks remain active as defense-in-depth.

## 3. Scheduling, Membership & Failure Detection

- **`TwoPhaseScheduler`:** Phase 1 filters eligible workers against hard constraints (accelerator availability, RAM headroom, SIMD tier). Phase 2 ranks surviving nodes using soft affinity across pending task depth and hardware capacity.
- **`PartitionRouter`:** Maps partition keys using XXHash3 + Lemire fast range reduction: $\text{Partition}(k) = (\text{XXHash3}(k) \times M) / 2^{64}$.
- **`PhiAccrualFailureDetector`:** Tracks inter-arrival heartbeat history (`HeartbeatHistoryWindow`) and scores node liveness via normal-distribution tail probabilities so transient network jitter does not evict healthy workers.
- **`ActiveStandbyConsensusLedger`:** Replicates job/lineage metadata to peer coordinator endpoints (`ConsensusRole`) when `EnableConsensusReplication` is enabled.

## 4. P2P Arrow IPC Shuffle & Ring AllReduce

- **First-Party Arrow IPC:** `ArrowIpcStreamSerializer` and `ArrowIpcZeroCopyReader` encode and slice `Glacier.Polaris` partitions directly via `Glacier.Formats` with zero external Arrow packages.
- **Bounded Memory & Spill:** `RefCountedPartitionBuffer` manages 64-byte aligned unmanaged blocks with atomic retain/release counts, `FlowControlCreditManager` backpressures senders, and `DiskSpillManager` evicts cold partitions to temporary NVMe storage.
- **Ring AllReduce (`RingAllReduceCoordinator`):** Orders peers by subnet (`OrderNodesTopologyAware`) and runs scatter-reduce plus allgather with bus bandwidth $\frac{2(N - 1)}{N} \cdot \frac{S}{T}$.
