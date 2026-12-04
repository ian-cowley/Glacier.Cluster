# Glacier.Cluster Post-Quantum Encrypted Transport (`PqcClusterTransport`) Specification

**Status:** Draft v1.0 (Stage 1 Spec Debate)  
**Target Assembly:** `Glacier.Cluster` (`net10.0`, `v1.3.6 -> v1.4.0`, `IsAotCompatible=true`, `EnableTrimAnalyzer=true`, `TreatWarningsAsErrors=true`)  
**Namespace:** `Glacier.Cluster.Security` (or `Glacier.Cluster.Transport`)

---

## 1. Design Goals & Activation Model

`Glacier.Cluster` multiplexes coordinator control/consensus frames and high-throughput Arrow IPC shuffle streams over `IDuplexPipe` (`SocketDuplexPipe` on physical TCP sockets, `PairDuplexPipe` / `InMemoryShuffleBus` in simulators).

### Activation & Backward-Compatible In-Process Testing
1. **Non-Empty `ClusterSecret` (Default Encrypted Socket Transport):** Whenever `ClusterSecret` is non-empty, ALL physical socket connections across `ClusterCoordinator` (worker accept & peer consensus replication), `ClusterWorker`, `ArrowShuffleServer`, `ArrowShuffleClient`, and `DuplexConnectionPool` MUST perform the `PqcClusterTransport` ephemeral **`HybridKem.MlKem1024Hqc256`** handshake and wrap `SocketDuplexPipe` inside an authenticated, encrypted `PqcClusterTransport : IDuplexPipe`.
2. **Secretless In-Process / Simulator Compatibility:** When `ClusterSecret` is empty AND `RequireEncryptedTransport == false`, in-process simulator tests (`ClusterSimulator`, `PairDuplexPipe`, `InMemoryShuffleBus`) and unconfigured local tests remain untouched.
3. **Explicit Fail-Closed Guard (`RequireEncryptedTransport`):**
   - `ClusterCoordinatorOptions.RequireEncryptedTransport` (default `false`), `ClusterWorkerOptions.RequireEncryptedTransport` (default `false`), and `ArrowShuffleServer`/`ArrowShuffleClient` `requireEncryptedTransport` flag (default `false`).
   - When `true`:
     - Rejects empty/whitespace `ClusterSecret` at construction/start (`ArgumentException` / `InvalidOperationException`).
     - Rejects any non-`PqcClusterTransport` `IDuplexPipe` passed to `RegisterInProcessWorkerAsync`, `RegisterInProcessPeerCoordinatorAsync`, `ClusterWorker.StartAsync(inProcessCoordinatorPipe)`, `ArrowShuffleServer.ProcessConnectionAsync`, or `ArrowShuffleClient.FetchPartitionAsync(pipe, ...)` with `UnauthorizedAccessException`.
   - Application-layer `NodeJoinRequestMessage` / `LeaderLeaseMessage` / `ShuffleAuthMessage` secret checks remain intact as defense-in-depth.

---

## 2. Build Integration & Versioning (`v1.3.6 -> v1.4.0`)

### 2.1 `Glacier.Cluster/Directory.Packages.props`
Inside `<ItemGroup Condition="'$(_RootPackagesPropsLoaded)' != 'true'">`:
```xml
<PackageVersion Include="Glacier.Codec" Version="1.3.0" />
```
*(Uses `1.3.0` APIs only: `HybridKem.MlKem1024Hqc256`, `Argon2id`, `Blake3Hasher`, `Aes256GcmCipher`, `SecureMemory`, ensuring identical compilation locally and in standalone NuGet CI builds.)*

### 2.2 `Glacier.Cluster/src/Glacier.Cluster/Glacier.Cluster.csproj`
- Bump `<Version>1.3.6</Version>` -> `<Version>1.4.0</Version>` and update `<PackageReleaseNotes>`.
- Dual reference matching existing `Glacier.Formats` / `Glacier.Polaris` / `Glacier.Inference` entries:
```xml
<ProjectReference Include="../../../Glacier.Codec/src/Glacier.Codec/Glacier.Codec.csproj" Condition="Exists('../../../Glacier.Codec/src/Glacier.Codec/Glacier.Codec.csproj') and '$(UseLocalProjectReferences)' != 'false'" />
<PackageReference Include="Glacier.Codec" Condition="!Exists('../../../Glacier.Codec/src/Glacier.Codec/Glacier.Codec.csproj') or '$(UseLocalProjectReferences)' == 'false'" />
```

---

## 3. Secret KDF Trade-Off Analysis & `PqcClusterAuthContext`

### 3.1 Trade-Off: High-Entropy Cluster Tokens vs Human Passphrases
In a distributed compute cluster, running a fresh 64 MiB `Argon2id` derivation *per TCP connection* during a 64-worker DAG stage or parallel Arrow shuffle pull would allocate `64 * 16 * 64 MiB = 64 GiB` and cause self-inflicted KDF DoS. Conversely, using single-round `SHA256(secret)` leaves human-chosen cluster secrets vulnerable to offline GPU brute-force if a handshake transcript is captured.

**Solution — Precomputed `PqcClusterAuthContext` + Explicit `ClusterSecretKdfMode`:**
1. **`PqcClusterAuthContext : IDisposable`** derives the 32-byte `ClusterRootKey` **once at node/client startup** (`ClusterCoordinator`, `ClusterWorker`, `ArrowShuffleServer`, `ArrowShuffleClient`, `DuplexConnectionPool`) into unmanaged `SecureMemory(32)` and reuses it across all connections (**0 B Argon2id RAM and 0 ms KDF CPU per connection**).
2. **`ClusterSecretKdfMode` enum & RFC 9106 Bounds (`PqcTransportOptions`):**
   - `Argon2idPrecomputed = 0` **(Default):** Derives `ClusterRootKey` once at context creation using RFC 9106 `Argon2id` (`t >= 3`, `m >= 65_536 KiB`, `p = 4`, domain salt `"Glacier.Cluster.v1.Argon2id.Salt"u8`, AD `"Glacier.Cluster.v1.Argon2id.Root"u8`), protecting human passphrases against offline brute-force with zero per-connection cost.
     - **Mandatory Floor** (when `AllowUnsafeWeakArgon2idForTesting == false`): `(MemoryKb >= 65_536 && Iterations >= 3)` OR `(MemoryKb >= 2_097_152 && Iterations >= 1)`, with `Parallelism >= 1` and `MemoryKb >= 8 * Parallelism`.
     - **Testing Floor** (only when `AllowUnsafeWeakArgon2idForTesting == true`): `Iterations >= 1`, `Parallelism >= 1`, `MemoryKb >= 8 * Parallelism`.
     - **Anti-DoS Hard Ceilings** (always enforced): `Iterations <= 32`, `MemoryKb <= 2_097_152` (2 GiB), `Parallelism <= 16`.
   - `Blake3HighEntropy = 1` **(Explicit Opt-In):** Derives `ClusterRootKey = BLAKE3("Glacier.Cluster.v1.PskRoot.Blake3" || LE32(utf8.Length) || utf8)` with zero Argon2id startup delay/RAM for deployments using high-entropy (`>= 128-bit`) machine-generated secrets or rapid ephemeral clients.
3. **No Wire KDF Downgrade:** `ClusterSecretKdfMode` is configured **locally** on `PqcTransportOptions` (never negotiated via an unauthenticated wire byte) and is bound directly into `TranscriptHash`. A peer configured for `Argon2idPrecomputed` cannot be downgraded to `Blake3HighEntropy`.

---

## 4. PQC Handshake Protocol (`PqcClusterTransport`)

Handshake runs directly over the underlying `IDuplexPipe` before any application frames are exchanged, bounded by `DefaultHandshakeTimeout = TimeSpan.FromSeconds(5)` and a pre-auth concurrency gate (`SemaphoreSlim(64, 64)`) in `ClusterCoordinator.AcceptLoopAsync` and `ArrowShuffleServer.AcceptLoopAsync` so `AcceptLoop` never blocks on slowloris peers.

### 4.1 Wire Messages (Little-Endian)

- `HandshakeMagic` = `"GCPQ"` (`0x47, 0x43, 0x50, 0x51`, 4 B)
- `ProtocolVersion` = `1` (`uint16` LE)
- `Flags` = `0x0000` (`uint16` LE; any non-zero rejected)
- `KemAlgorithm`: `HybridKem.MlKem1024Hqc256` (`Pk = 8,813 B`, `Ct = 15,989 B`, `Ss = 32 B`)

1. **`ServerHello` (Server -> Client, exact `8,853` bytes):**
   - `Magic("GCPQ")[4] || Version(1)[2] || Flags(0)[2] || ServerNonce[32] || KemPublicKey[8813]`
   - Ephemeral KEM keypair generated fresh per connection (`kemSk` in `SecureMemory(10_517)`).
   - Client validates the 8-byte header (`Magic`, `Version == 1`, `Flags == 0`) BEFORE reading the remaining `8,845` bytes.
2. **`ClientFinish` (Client -> Server, exact `16,061` bytes):**
   - `Magic("GCPQ")[4] || Version(1)[2] || Flags(0)[2] || ClientNonce[32] || KemCiphertext[15989] || ClientMac[32]`
   - Client wraps `HybridKem.MlKem1024Hqc256.Encapsulate(kemPk, kemCt, kemSs)` in `try/catch (CryptographicException)` and normalizes any malformed ML-KEM public-key rejection to uniform `UnauthorizedAccessException("Cluster transport authentication failed.")`.
   - Server validates the 8-byte header (`Magic`, `Version == 1`, `Flags == 0`) BEFORE reading the remaining `16,053` bytes.
3. **`ServerFinish` (Server -> Client, exact `41` bytes):**
   - `Magic("GCPQ")[4] || Version(1)[2] || Flags(0)[2] || Accepted(1)[1] || ServerMac[32]`
   - On rejection: `Accepted = 0`, `ServerMac = 0..0`, uniform `UnauthorizedAccessException("Cluster transport authentication failed.")`.

### 4.2 Transcript Binding & Directional Session Keys

```text
TranscriptHash = BLAKE3(
    "Glacier.Cluster.PqcTransport.v1.Transcript" || LE16(1) || LE16(0) ||
    (byte)kdfMode || ServerNonce[32] || ClientNonce[32] || KemPublicKey[8813] || KemCiphertext[15989])

CombinedIkm = BLAKE3_Keyed(
    key: ClusterRootKey[32],
    input: "Glacier.Cluster.PqcTransport.v1.HybridIkm" || KemSharedSecret[32] || TranscriptHash[32])

ClientAuthKey[32] = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.CAuth" || TranscriptHash[32])
ServerAuthKey[32] = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.SAuth" || TranscriptHash[32])
ClientMac[32]     = BLAKE3_Keyed(ClientAuthKey, "client" || TranscriptHash[32])
ServerMac[32]     = BLAKE3_Keyed(ServerAuthKey, "server" || TranscriptHash[32] || ClientMac[32])

C2SKey[32]        = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.C2SKey" || TranscriptHash[32])
S2CKey[32]        = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.S2CKey" || TranscriptHash[32])
C2SNonceSalt[4]   = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.C2SNnc" || TranscriptHash[32])[0..4]  // 32B stack buf, zeroed
S2CNonceSalt[4]   = BLAKE3_Keyed(CombinedIkm, "Glacier.Cluster.PqcTransport.v1.S2CNnc" || TranscriptHash[32])[0..4]  // 32B stack buf, zeroed
```
*(Note: `Blake3Hasher.HashKeyed` requires a `>= 32`-byte destination buffer; `C2SNonceSalt` and `S2CNonceSalt` slice the first 4 bytes from a 32-byte `stackalloc` buffer that is scrubbed via `CryptographicOperations.ZeroMemory` in `finally`.)*

All handshake secrets (`kemSk`, `kemSs`, `CombinedIkm`, `ClientAuthKey`, `ServerAuthKey`, `C2SKey`, `S2CKey`) are held in `SecureMemory` or stack buffers scrubbed with `CryptographicOperations.ZeroMemory` in `finally`.

---

## 5. Bidirectional Encrypted Record Framing (`IDuplexPipe`)

`PqcClusterTransport` exposes `PipeReader Input` and `PipeWriter Output` backed by two internal `System.IO.Pipelines.Pipe` instances and dedicated `OutboundPumpLoopAsync` / `InboundPumpLoopAsync` tasks using `Aes256GcmCipher` (pre-expanded round keys + `HTable` in `SecureMemory`, hardware VAES/AES-NI/ARM64 + bitsliced scalar parity).

### 5.1 Record Frame Layout (Little-Endian)

```text
+------------------+-------------------+------------------------+------------------+------------+
| RecordFlags (1B) | Counter (8B u64)  | CiphertextLen (4B u32) | Ciphertext (L B) | Tag (16 B) |
+------------------+-------------------+------------------------+------------------+------------+
```

- **Bounds, Truncation, & Replay/Reorder Checks (Pre-Allocation):**
  - `MaxRecordPlaintextBytes = 1_048_576` (1 MiB). Large `PipeWriter` writes are automatically segmented into `<= 1 MiB` records.
  - `RecordFlags == 0x00` (Data): **MUST** satisfy `1 <= CiphertextLen <= MaxRecordPlaintextBytes`.
  - `RecordFlags == 0x01` (Authenticated Close-Notify): **MUST** satisfy `CiphertextLen == 0`, pass full `Aes256GcmCipher.Decrypt` tag verification with expected monotonic `Counter` and 45B AAD, and is emitted automatically by `OutboundPumpLoopAsync` when `_appOutputPipe.Writer` completes cleanly.
  - Any other `RecordFlags`, out-of-range `CiphertextLen`, or `Counter != expectedRecvCounter` is rejected **immediately upon reading the 13-byte record header** before waiting for payload bytes or allocating staging memory.
  - **Strict Truncation & Post-Close Rejection:** `InboundPumpLoopAsync` MUST treat premature EOF (`result.IsCompleted`) on `_innerPipe.Input` *prior* to receiving an authenticated `RecordFlags == 0x01` Close-Notify record as a truncation attack (completing `_appInputPipe.Writer` with `CryptographicException`), and MUST reject any trailing bytes arriving *after* `RecordFlags == 0x01`.
  - Counters increment monotonically (`checked(counter + 1)`), preventing counter wrap, replay, reordering, or skipped-frame attacks.
- **Deterministic Nonce (12 B):** `NonceSalt[4] || LE64(Counter)` (strictly disjoint `C2SNonceSalt`/`C2SKey` vs `S2CNonceSalt`/`S2CKey`, preventing reflection).
- **Record AAD (45 B):** `TranscriptHash[32] || RecordFlags(1B) || LE64(Counter) || LE32(CiphertextLen)`.
- **Tag-Before-Release & Staging Scrub Invariant:** `InboundPumpLoopAsync` decrypts into an internal rented staging buffer (`ArrayPool<byte>` scrubbed via `CryptographicOperations.ZeroMemory` in `finally` before returning to pool), and ONLY copies plaintext into `_appInputPipe.Writer` **after** `Aes256GcmCipher.Decrypt` returns `true`. Any tag failure zeroes staging, completes `_appInputPipe.Writer` with `CryptographicException`, and tears down the transport.
- **Bounded `DisposeAsync` Deadlock Safety:** `PqcClusterTransport.DisposeAsync()` completes `_appOutputPipe.Writer`, waits up to a bounded timeout (`250 ms`) for `OutboundPumpLoopAsync` / `InboundPumpLoopAsync` to emit Close-Notify and drain, then cancels `_cts`, disposes `_innerPipe`, and disposes ciphers/`SecureMemory` so hung or half-open peers can never deadlock disposal.

---

## 6. Caller Wiring & Test Compatibility

1. **Socket Endpoints Upgraded:**
   - `ClusterCoordinator` (`AcceptLoopAsync` with `SemaphoreSlim(64, 64)` pre-auth gate + `5s` `DefaultHandshakeTimeout` + `ReplicateLeaderLeaseAsync`)
   - `ClusterWorker` (`StartAsync` TCP branch)
   - `ArrowShuffleServer` (`AcceptLoopAsync` with `SemaphoreSlim(64, 64)` pre-auth gate + `5s` `DefaultHandshakeTimeout`)
   - `ArrowShuffleClient` (`FetchPartitionAsync(string targetAddress, ushort shufflePort, ...)`)
   - `DuplexConnectionPool` (optional `PqcClusterAuthContext` / `clusterSecret` + `requireEncryptedTransport` parameters wrapping `DefaultSocketTransportFactory`, validating non-empty secret / `PqcClusterTransport` when `RequireEncryptedTransport == true`, and retaining each `PqcClusterTransport` per pooled `DuplexConnection` so monotonic 64-bit counters continue unbroken across pooled calls)
2. **AOT & Serialization (`ClusterJsonContext`):** `RequireEncryptedTransport` (`bool`) and `SecretKdfMode` (`ClusterSecretKdfMode` enum) are Native AOT JSON-serializable; `[JsonIgnore]` on runtime `PqcTransportOptions` if needed.
3. **Existing Test Note (`HardeningM35Tests.cs`):** Tests in `HardeningM35Tests.cs` that previously dialed `ClusterCoordinator.Port` (configured with `ClusterSecret`) using raw unencrypted `new SocketDuplexPipe(socket)` (`lines 122, 141, 155, 899, 1107, 1317, 1353, 1430, 1505`) will be updated to wrap client sockets via `PqcClusterTransport.ConnectAsync(...)` (while keeping raw-unencrypted rejection and wrong-secret tests!).
