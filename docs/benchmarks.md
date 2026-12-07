# Glacier.Cluster Empirical Benchmarks

All measurements on this page were executed in `Release` mode (`-c Release`, `net10.0`) after warmup iterations using `Stopwatch` and `GC.GetAllocatedBytesForCurrentThread()`.

---

## Reference Workstation

- **CPU:** AMD Ryzen AI 9 HX 370 (12C/24T Zen 5, AVX-512)
- **Discrete GPU:** NVIDIA GeForce RTX 4060 Laptop GPU (8 GB VRAM, `sm_89`)
- **Integrated GPU:** AMD Radeon 890M Graphics (RDNA 3.5)
- **RAM:** 31 GB
- **OS:** Windows 11 (`10.0.26300.0`)
- **Runtime:** `.NET 10.0.15` (`.NET SDK 11.0.100`, Release x64)

---

## Post-Quantum Encrypted Transport (`PqcClusterTransport` & `PqcClusterAuthContext`)

`PqcClusterAuthContext` derives the 32-byte `ClusterRootKey` once at node/client startup into unmanaged `SecureMemory` so per-connection handshakes incur `0` Argon2id CPU cost and `0 B` Argon2id memory allocation.

### 1. Startup Root Key Derivation (`PqcClusterAuthContext`)

| KDF Mode | Parameters | Startup Latency | Managed Allocations |
| :--- | :--- | ---: | ---: |
| `ClusterSecretKdfMode.Argon2idPrecomputed` *(default)* | `64 MiB`, `t=3`, `p=4` (`5` iters) | `170.45 ms/init` | `120 B/init` |
| `ClusterSecretKdfMode.Blake3HighEntropy` | Domain-separated BLAKE3 (`50,000` iters) | `1.211 us/init` (`825,936 inits/s`) | `2,008 B/init` |

### 2. Ephemeral Hybrid PQC Handshake (`ML-KEM-1024 + HQC-256`)

Includes ephemeral keypair generation (`8,813 B` public key), encapsulation/decapsulation (`15,989 B` ciphertext), `BLAKE3` transcript hashing, and bidirectional `ClientMac`/`ServerMac` verification across `AcceptAsync` + `ConnectAsync`:

| Transport Pipe | Iterations | Mean Handshake Latency | Throughput |
| :--- | ---: | ---: | ---: |
| In-Memory `PairDuplexPipe` | `30` | `5.312 ms/handshake` | `188.2 handshakes/s` |
| TCP Loopback `SocketDuplexPipe` (`NoDelay = true`) | `20` | `5.412 ms/handshake` | `184.8 handshakes/s` |

### 3. `AES-256-GCM` Framed Record Streaming (`IDuplexPipe`)

Continuous unidirectional stream verified for exact byte count after a `4 MiB` warmup (`12 B` deterministic counter nonce, `45 B` transcript-bound AAD, and `16 B` GCM tag per record):

| Transport & Record Size | Transfer Size | Elapsed Time | Throughput |
| :--- | ---: | ---: | ---: |
| In-Memory `PairDuplexPipe` (`64 KiB` records) | `64 MiB` | `47.04 ms` | `1,360.7 MiB/s` (`11.41 Gbps`) |
| In-Memory `PairDuplexPipe` (`1 MiB` records) | `128 MiB` | `73.53 ms` | `1,740.7 MiB/s` (`14.60 Gbps`) |
| TCP Loopback `SocketDuplexPipe` (`1 MiB` records) | `128 MiB` | `217.16 ms` | `589.4 MiB/s` (`4.94 Gbps`) |
