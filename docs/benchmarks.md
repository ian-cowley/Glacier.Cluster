# Glacier.Cluster Empirical Benchmarks

All measurements on this page were executed in `Release` mode (`-c Release`, `net10.0`) after warmup iterations using `Stopwatch` and `GC.GetAllocatedBytesForCurrentThread()`.

---

## Reference Hardware

### Workstation 1 — Windows 11 x64 (`AVX-512`)
- **CPU:** AMD Ryzen AI 9 HX 370 (12C/24T Zen 5, AVX-512)
- **Discrete GPU:** NVIDIA GeForce RTX 4060 Laptop GPU (8 GB VRAM, `sm_89`)
- **Integrated GPU:** AMD Radeon 890M Graphics (RDNA 3.5)
- **RAM:** 31 GB
- **OS:** Windows 11 (`10.0.26300.0`)
- **Runtime:** `.NET 10.0.15` (`.NET SDK 11.0.100`, Release x64)

### Workstation 2 — Apple Silicon M6 (`AdvSimd.Arm64`)
- **SoC / CPU:** Apple M6 (12 cores: 2 Super + 4 Performance + 6 Efficiency)
- **Unified Memory & OS:** `32 GiB` UMA, `macOS 27.3.0` (`Arm64`)
- **Runtime:** `.NET 10.0.16` (Release `Arm64`, `AdvSimd=True`, `AdvSimd.Arm64=True`)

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

---

## Apple Silicon M6 ARM64 NEON Tensor Quantization (`QuantizationKernels`, `v1.5.0`)

Measured in `Release` (`5` warmup / `40` timed iterations, `.NET 10.0.16` `Arm64`, `macOS 27.3.0`) over `1,000,000` `float` elements (`4 MiB` FP32 payload):

| Benchmark | Shape | Median (ms) | Mean (ms) | p95 (ms) | Throughput (FP32) | vs Base | Notes |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `int8_quantize` | `1M floats (4 MiB FP32)` | `0.1297` | `0.1304` | `0.1325` | **32.34 GB/s** | `0.95x` | Vectorized `AdvSimd` INT8 packing |
| `int8_dequantize` | `1M floats (4 MiB FP32)` | `0.0556` | `0.0558` | `0.0576` | **75.44 GB/s** | `1.00x` | Vectorized `AdvSimd` INT8 widening |
| `fp8_quantize` | `1M floats (4 MiB FP32)` | `0.5970` | `0.6001` | `0.6203` | **7.025 GB/s** | **6.87x** | Vectorized `AdvSimd` FP8 E4M3 quantization |
| `fp8_dequantize` | `1M floats (4 MiB FP32)` | `0.1660` | `0.1666` | `0.1681` | **25.27 GB/s** | `1.07x` | Unrolled LUT + `AdvSimd` FP8 E4M3 decode |
