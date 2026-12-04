namespace Glacier.Cluster.Security;

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.IO.Pipelines;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Codec.Cryptography.AesGcm;
using Glacier.Codec.Cryptography.Kdf;
using Glacier.Codec.Cryptography.PostQuantum;
using Glacier.Codec.Hashing.Blake3;
using Glacier.Codec.Memory;

/// <summary>
/// Controls how the shared cluster secret is converted into the 32-byte <c>ClusterRootKey</c>
/// once at node/client initialization.
/// </summary>
public enum ClusterSecretKdfMode : byte
{
    /// <summary>
    /// Derives <c>ClusterRootKey</c> once at <see cref="PqcClusterAuthContext"/> creation via RFC 9106 Argon2id
    /// (zero per-connection Argon2id allocations or CPU cost). Recommended default for human passphrases.
    /// </summary>
    Argon2idPrecomputed = 0,

    /// <summary>
    /// Derives <c>ClusterRootKey</c> via domain-separated BLAKE3 for high-entropy (&gt;= 128-bit)
    /// machine-generated secrets or fast ephemeral test/client startup.
    /// </summary>
    Blake3HighEntropy = 1
}

/// <summary>
/// Configuration options for <see cref="PqcClusterAuthContext"/> and <see cref="PqcClusterTransport"/>.
/// </summary>
public sealed class PqcTransportOptions
{
    public const int MinProductionArgon2Iterations = 3;
    public const int MinProductionArgon2MemoryKb = 65_536;
    public const int HighMemoryFloorArgon2MemoryKb = 2_097_152;
    public const int MaxArgon2Iterations = 32;
    public const int MaxArgon2MemoryKb = 2_097_152;
    public const int MaxArgon2Parallelism = 16;

    public static readonly TimeSpan DefaultHandshakeTimeout = TimeSpan.FromSeconds(5);

    public ClusterSecretKdfMode KdfMode { get; init; } = ClusterSecretKdfMode.Argon2idPrecomputed;
    public int Argon2Iterations { get; init; } = 3;
    public int Argon2MemoryKb { get; init; } = 65_536;
    public int Argon2Parallelism { get; init; } = 4;
    public bool AllowUnsafeWeakArgon2idForTesting { get; init; }
    public TimeSpan HandshakeTimeout { get; init; } = DefaultHandshakeTimeout;
}

/// <summary>
/// Holds the precomputed 32-byte cluster root key in unmanaged zeroed <see cref="SecureMemory"/>,
/// eliminating per-connection Argon2id overhead across coordinator/worker/shuffle sessions.
/// </summary>
public sealed class PqcClusterAuthContext : IDisposable
{
    private static ReadOnlySpan<byte> Argon2Salt => "Glacier.Cluster.v1.Argon2id.Salt"u8;
    private static ReadOnlySpan<byte> Argon2AssociatedData => "Glacier.Cluster.v1.Argon2id.Root"u8;
    private static ReadOnlySpan<byte> Blake3PskDomain => "Glacier.Cluster.v1.PskRoot.Blake3"u8;
    private static ReadOnlySpan<byte> HybridIkmDomain => "Glacier.Cluster.v1.HybridIkm"u8;

    private readonly object _gate = new();
    private SecureMemory? _rootKey;
    private int _disposed;

    public ClusterSecretKdfMode KdfMode { get; }
    public TimeSpan HandshakeTimeout { get; }

    public PqcClusterAuthContext(string clusterSecret, PqcTransportOptions? options = null)
        : this((clusterSecret ?? throw new ArgumentNullException(nameof(clusterSecret))).AsSpan(), options)
    {
    }

    public PqcClusterAuthContext(ReadOnlySpan<char> clusterSecret, PqcTransportOptions? options = null)
    {
        if (clusterSecret.IsEmpty)
        {
            throw new ArgumentException("Cluster secret cannot be empty.", nameof(clusterSecret));
        }

        PqcTransportOptions opts = options ?? new PqcTransportOptions();
        ValidateOptions(opts);

        KdfMode = opts.KdfMode;
        HandshakeTimeout = opts.HandshakeTimeout;

        var rootKey = new SecureMemory(32);
        byte[]? rentedUtf8 = null;
        int maxUtf8Bytes = Encoding.UTF8.GetMaxByteCount(clusterSecret.Length);
        Span<byte> utf8Buf = maxUtf8Bytes <= 512
            ? stackalloc byte[maxUtf8Bytes]
            : (rentedUtf8 = ArrayPool<byte>.Shared.Rent(maxUtf8Bytes));
        int written = 0;

        try
        {
            written = Encoding.UTF8.GetBytes(clusterSecret, utf8Buf);
            ReadOnlySpan<byte> secretUtf8 = utf8Buf.Slice(0, written);

            if (opts.KdfMode == ClusterSecretKdfMode.Argon2idPrecomputed)
            {
                Argon2id.DeriveKey(
                    password: secretUtf8,
                    salt: Argon2Salt,
                    secret: ReadOnlySpan<byte>.Empty,
                    associatedData: Argon2AssociatedData,
                    derivedKey: rootKey.Span,
                    iterations: opts.Argon2Iterations,
                    memoryKb: opts.Argon2MemoryKb,
                    parallelism: opts.Argon2Parallelism);
            }
            else
            {
                Span<byte> lenLe = stackalloc byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(lenLe, secretUtf8.Length);
                using var hasher = new Blake3Hasher();
                hasher.Append(Blake3PskDomain);
                hasher.Append(lenLe);
                hasher.Append(secretUtf8);
                hasher.Finalize(rootKey.Span);
            }

            _rootKey = rootKey;
            rootKey = null;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(utf8Buf.Slice(0, written));
            if (rentedUtf8 != null)
            {
                ArrayPool<byte>.Shared.Return(rentedUtf8);
            }
            rootKey?.Dispose();
        }
    }

    internal static PqcTransportOptions ResolveOptions(ClusterSecretKdfMode kdfMode, PqcTransportOptions? customOptions)
    {
        if (customOptions == null)
        {
            return new PqcTransportOptions { KdfMode = kdfMode };
        }

        return new PqcTransportOptions
        {
            KdfMode = kdfMode != ClusterSecretKdfMode.Argon2idPrecomputed
                ? kdfMode
                : customOptions.KdfMode,
            Argon2Iterations = customOptions.Argon2Iterations,
            Argon2MemoryKb = customOptions.Argon2MemoryKb,
            Argon2Parallelism = customOptions.Argon2Parallelism,
            AllowUnsafeWeakArgon2idForTesting = customOptions.AllowUnsafeWeakArgon2idForTesting,
            HandshakeTimeout = customOptions.HandshakeTimeout
        };
    }

    internal static PqcClusterAuthContext? CreateForNode(
        string? clusterSecret,
        bool requireEncryptedTransport,
        ClusterSecretKdfMode kdfMode,
        PqcTransportOptions? transportOptions,
        string paramName)
    {
        if (requireEncryptedTransport && string.IsNullOrWhiteSpace(clusterSecret))
        {
            throw new ArgumentException("RequireEncryptedTransport requires a non-empty ClusterSecret.", paramName);
        }

        if (string.IsNullOrEmpty(clusterSecret))
        {
            return null;
        }

        return new PqcClusterAuthContext(clusterSecret, ResolveOptions(kdfMode, transportOptions));
    }

    internal static void ValidateOptions(PqcTransportOptions opts)
    {
        if (opts.HandshakeTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(opts), "HandshakeTimeout must be positive.");
        }

        if (opts.KdfMode is not ClusterSecretKdfMode.Argon2idPrecomputed and not ClusterSecretKdfMode.Blake3HighEntropy)
        {
            throw new ArgumentOutOfRangeException(nameof(opts), $"Unsupported ClusterSecretKdfMode: {opts.KdfMode}.");
        }

        if (opts.KdfMode == ClusterSecretKdfMode.Argon2idPrecomputed)
        {
            if (opts.Argon2Iterations is < 1 or > PqcTransportOptions.MaxArgon2Iterations)
            {
                throw new ArgumentOutOfRangeException(nameof(opts), $"Argon2Iterations must be in [1, {PqcTransportOptions.MaxArgon2Iterations}].");
            }

            if (opts.Argon2Parallelism is < 1 or > PqcTransportOptions.MaxArgon2Parallelism)
            {
                throw new ArgumentOutOfRangeException(nameof(opts), $"Argon2Parallelism must be in [1, {PqcTransportOptions.MaxArgon2Parallelism}].");
            }

            int minMemForParallelism = checked(8 * opts.Argon2Parallelism);
            if (opts.Argon2MemoryKb < minMemForParallelism || opts.Argon2MemoryKb > PqcTransportOptions.MaxArgon2MemoryKb)
            {
                throw new ArgumentOutOfRangeException(nameof(opts), $"Argon2MemoryKb must be in [{minMemForParallelism}, {PqcTransportOptions.MaxArgon2MemoryKb}].");
            }

            if (!opts.AllowUnsafeWeakArgon2idForTesting)
            {
                bool meetsRfc9106Floor =
                    (opts.Argon2MemoryKb >= PqcTransportOptions.MinProductionArgon2MemoryKb &&
                     opts.Argon2Iterations >= PqcTransportOptions.MinProductionArgon2Iterations) ||
                    (opts.Argon2MemoryKb >= PqcTransportOptions.HighMemoryFloorArgon2MemoryKb &&
                     opts.Argon2Iterations >= 1);

                if (!meetsRfc9106Floor)
                {
                    throw new ArgumentOutOfRangeException(
                        nameof(opts),
                        "Argon2id cost falls below mandatory RFC 9106 floor (>= 64 MiB & >= 3 iterations, or >= 2 GiB & >= 1 iteration).");
                }
            }
        }
    }

    internal void DeriveCombinedIkm(
        ReadOnlySpan<byte> kemSharedSecret,
        ReadOnlySpan<byte> transcriptHash,
        Span<byte> combinedIkmDest)
    {
        if (kemSharedSecret.Length != 32)
        {
            throw new ArgumentException("KEM shared secret must be 32 bytes.", nameof(kemSharedSecret));
        }
        if (transcriptHash.Length != 32)
        {
            throw new ArgumentException("Transcript hash must be 32 bytes.", nameof(transcriptHash));
        }
        if (combinedIkmDest.Length != 32)
        {
            throw new ArgumentException("Destination must be 32 bytes.", nameof(combinedIkmDest));
        }

        Span<byte> input = stackalloc byte[28 + 32 + 32];
        try
        {
            HybridIkmDomain.CopyTo(input);
            kemSharedSecret.CopyTo(input.Slice(28, 32));
            transcriptHash.CopyTo(input.Slice(60, 32));

            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0 || _rootKey == null, this);
                Blake3Hasher.HashKeyed(input, _rootKey.ReadOnlySpan, combinedIkmDest);
            }
        }
        finally
        {
            CryptographicOperations.ZeroMemory(input);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        lock (_gate)
        {
            _rootKey?.Dispose();
            _rootKey = null;
        }
    }
}

/// <summary>
/// Post-quantum authenticated and AES-256-GCM encrypted <see cref="IDuplexPipe"/> transport.
/// Performs an ephemeral <see cref="HybridKem.MlKem1024Hqc256"/> handshake mutually authenticated
/// with <see cref="PqcClusterAuthContext"/>, followed by strictly ordered 1 MiB AEAD records and
/// authenticated Close-Notify termination.
/// </summary>
public sealed class PqcClusterTransport : IDuplexPipe, IAsyncDisposable, IDisposable
{
    public const ushort ProtocolVersion = 1;
    public const ushort SupportedFlags = 0;
    public const int MaxRecordPlaintextBytes = 1_048_576; // 1 MiB
    public const int RecordHeaderSize = 13;
    public const int RecordTagSize = 16;
    public const int RecordAadSize = 45;
    public const byte RecordFlagData = 0x00;
    public const byte RecordFlagCloseNotify = 0x01;
    public const int MaxConcurrentPreAuthHandshakes = 64;

    private const int HandshakeHeaderSize = 8;
    private const int NonceSize = 32;
    private const int MacSize = 32;
    private const int TranscriptSize = 32;
    private const int ServerHelloBodySize = NonceSize + 8_813; // ServerNonce[32] + KemPk[8813] = 8845
    private const int ServerHelloSize = HandshakeHeaderSize + ServerHelloBodySize; // 8853
    private const int ClientFinishBodySize = NonceSize + 15_989 + MacSize; // ClientNonce[32] + Ct[15989] + Mac[32] = 16053
    private const int ClientFinishSize = HandshakeHeaderSize + ClientFinishBodySize; // 16061
    private const int ServerFinishBodySize = 1 + MacSize; // Accepted[1] + ServerMac[32] = 33
    private const int ServerFinishSize = HandshakeHeaderSize + ServerFinishBodySize; // 41
    private const string AuthFailedMessage = "Cluster transport authentication failed.";

    private static readonly TimeSpan DisposeDrainTimeout = TimeSpan.FromMilliseconds(250);
    private static ReadOnlySpan<byte> HandshakeMagic => "GCPQ"u8;
    private static ReadOnlySpan<byte> TranscriptDomain => "Glacier.Cluster.PqcTransport.v1.Transcript"u8;
    private static ReadOnlySpan<byte> ClientAuthDomain => "Glacier.Cluster.PqcTransport.v1.CAuth"u8;
    private static ReadOnlySpan<byte> ServerAuthDomain => "Glacier.Cluster.PqcTransport.v1.SAuth"u8;
    private static ReadOnlySpan<byte> ClientMacTag => "client"u8;
    private static ReadOnlySpan<byte> ServerMacTag => "server"u8;
    private static ReadOnlySpan<byte> C2SKeyDomain => "Glacier.Cluster.PqcTransport.v1.C2SKey"u8;
    private static ReadOnlySpan<byte> S2CKeyDomain => "Glacier.Cluster.PqcTransport.v1.S2CKey"u8;
    private static ReadOnlySpan<byte> C2SNonceSaltDomain => "Glacier.Cluster.PqcTransport.v1.C2SNnc"u8;
    private static ReadOnlySpan<byte> S2CNonceSaltDomain => "Glacier.Cluster.PqcTransport.v1.S2CNnc"u8;

    private readonly IDuplexPipe _innerPipe;
    private readonly Pipe _appInputPipe;
    private readonly Pipe _appOutputPipe;
    private readonly Aes256GcmCipher _encryptCipher;
    private readonly Aes256GcmCipher _decryptCipher;
    private readonly SecureMemory _sendNonceSalt;
    private readonly SecureMemory _recvNonceSalt;
    private readonly byte[] _transcriptHash;
    private readonly CancellationTokenSource _cts = new();
    private readonly TaskCompletionSource _closeNotifyReceivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task _outboundPumpTask;
    private readonly Task _inboundPumpTask;
    private Exception? _pumpFailure;
    private int _disposed;

    public PipeReader Input => _appInputPipe.Reader;
    public PipeWriter Output => _appOutputPipe.Writer;
    public bool IsClient { get; }
    public ClusterSecretKdfMode KdfMode { get; }
    public ReadOnlyMemory<byte> TranscriptHash => _transcriptHash;

    private PqcClusterTransport(
        IDuplexPipe innerPipe,
        bool isClient,
        ClusterSecretKdfMode kdfMode,
        byte[] transcriptHash,
        Aes256GcmCipher encryptCipher,
        Aes256GcmCipher decryptCipher,
        SecureMemory sendNonceSalt,
        SecureMemory recvNonceSalt)
    {
        _innerPipe = innerPipe;
        IsClient = isClient;
        KdfMode = kdfMode;
        _transcriptHash = transcriptHash;
        _encryptCipher = encryptCipher;
        _decryptCipher = decryptCipher;
        _sendNonceSalt = sendNonceSalt;
        _recvNonceSalt = recvNonceSalt;

        var pipeOptions = new PipeOptions(
            pauseWriterThreshold: 2 * 1024 * 1024,
            resumeWriterThreshold: 1 * 1024 * 1024,
            useSynchronizationContext: false);
        _appInputPipe = new Pipe(pipeOptions);
        _appOutputPipe = new Pipe(pipeOptions);

        _outboundPumpTask = Task.Run(() => OutboundPumpLoopAsync(_cts.Token));
        _inboundPumpTask = Task.Run(() => InboundPumpLoopAsync(_cts.Token));
    }

    public static async ValueTask<PqcClusterTransport> ConnectAsync(
        IDuplexPipe innerPipe,
        PqcClusterAuthContext authContext,
        PqcTransportOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(innerPipe);
        ArgumentNullException.ThrowIfNull(authContext);

        TimeSpan timeout = options?.HandshakeTimeout ?? authContext.HandshakeTimeout;
        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "HandshakeTimeout must be positive.");
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeout);
        CancellationToken ct = timeoutCts.Token;

        HybridKem kem = HybridKem.MlKem1024Hqc256;
        byte[] serverHello = ArrayPool<byte>.Shared.Rent(ServerHelloSize);
        byte[] clientFinish = ArrayPool<byte>.Shared.Rent(ClientFinishSize);
        byte[] serverFinishArr = ArrayPool<byte>.Shared.Rent(ServerFinishSize);
        using var expectedServerMac = new SecureMemory(MacSize);
        using var combinedIkm = new SecureMemory(32);
        var c2sNonceSalt = new SecureMemory(4);
        var s2cNonceSalt = new SecureMemory(4);
        Aes256GcmCipher? encCipher = null;
        Aes256GcmCipher? decCipher = null;
        bool committed = false;

        try
        {
            // 1. Read ServerHello header (8 B) and validate BEFORE reading the full body.
            await ReadHandshakeExactAsync(innerPipe.Input, serverHello.AsMemory(0, HandshakeHeaderSize), ct).ConfigureAwait(false);
            if (!TryValidateHandshakeHeader(serverHello.AsSpan(0, HandshakeHeaderSize)))
            {
                throw new UnauthorizedAccessException(AuthFailedMessage);
            }

            await ReadHandshakeExactAsync(innerPipe.Input, serverHello.AsMemory(HandshakeHeaderSize, ServerHelloBodySize), ct).ConfigureAwait(false);

            // 2. Build ClientFinish synchronously (zero Span across await).
            byte[] transcriptHash = BuildClientFinishCore(
                kem,
                authContext,
                serverHello,
                clientFinish,
                combinedIkm,
                expectedServerMac.Span);

            await innerPipe.Output.WriteAsync(clientFinish.AsMemory(0, ClientFinishSize), ct).ConfigureAwait(false);
            await innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);

            // 3. Read ServerFinish (8 B header validated before remaining 33 B).
            await ReadHandshakeExactAsync(innerPipe.Input, serverFinishArr.AsMemory(0, HandshakeHeaderSize), ct).ConfigureAwait(false);
            if (!TryValidateHandshakeHeader(serverFinishArr.AsSpan(0, HandshakeHeaderSize)))
            {
                throw new UnauthorizedAccessException(AuthFailedMessage);
            }

            await ReadHandshakeExactAsync(innerPipe.Input, serverFinishArr.AsMemory(HandshakeHeaderSize, ServerFinishBodySize), ct).ConfigureAwait(false);

            // 4. Verify ServerFinish MAC and derive directional AEAD ciphers.
            VerifyServerFinishAndDeriveCiphers(
                serverFinishArr,
                expectedServerMac.ReadOnlySpan,
                combinedIkm.ReadOnlySpan,
                transcriptHash,
                c2sNonceSalt.Span,
                s2cNonceSalt.Span,
                out encCipher,
                out decCipher);

            var transport = new PqcClusterTransport(
                innerPipe,
                isClient: true,
                authContext.KdfMode,
                transcriptHash,
                encCipher,
                decCipher,
                c2sNonceSalt,
                s2cNonceSalt);

            encCipher = null;
            decCipher = null;
            committed = true;
            return transport;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            await DisposeInnerPipeAsync(innerPipe).ConfigureAwait(false);
            throw new TimeoutException($"PQC cluster transport client handshake timed out after {timeout.TotalMilliseconds:F0} ms.");
        }
        catch
        {
            await DisposeInnerPipeAsync(innerPipe).ConfigureAwait(false);
            throw;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(serverHello.AsSpan(0, ServerHelloSize));
            ArrayPool<byte>.Shared.Return(serverHello);
            CryptographicOperations.ZeroMemory(clientFinish.AsSpan(0, ClientFinishSize));
            ArrayPool<byte>.Shared.Return(clientFinish);
            CryptographicOperations.ZeroMemory(serverFinishArr.AsSpan(0, ServerFinishSize));
            ArrayPool<byte>.Shared.Return(serverFinishArr);
            encCipher?.Dispose();
            decCipher?.Dispose();
            if (!committed)
            {
                c2sNonceSalt.Dispose();
                s2cNonceSalt.Dispose();
            }
        }
    }

    public static async ValueTask<PqcClusterTransport> AcceptAsync(
        IDuplexPipe innerPipe,
        PqcClusterAuthContext authContext,
        PqcTransportOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(innerPipe);
        ArgumentNullException.ThrowIfNull(authContext);

        TimeSpan timeout = options?.HandshakeTimeout ?? authContext.HandshakeTimeout;
        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "HandshakeTimeout must be positive.");
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(timeout);
        CancellationToken ct = timeoutCts.Token;

        HybridKem kem = HybridKem.MlKem1024Hqc256;
        byte[] serverHello = ArrayPool<byte>.Shared.Rent(ServerHelloSize);
        byte[] clientFinish = ArrayPool<byte>.Shared.Rent(ClientFinishSize);
        byte[] serverFinishArr = ArrayPool<byte>.Shared.Rent(ServerFinishSize);
        using var kemSk = new SecureMemory(kem.SecretKeySizeInBytes);
        var c2sNonceSalt = new SecureMemory(4);
        var s2cNonceSalt = new SecureMemory(4);
        Aes256GcmCipher? encCipher = null;
        Aes256GcmCipher? decCipher = null;
        bool committed = false;

        try
        {
            // 1. Generate ephemeral HybridKem keypair and send ServerHello.
            BuildServerHelloCore(kem, serverHello, kemSk.Span);

            await innerPipe.Output.WriteAsync(serverHello.AsMemory(0, ServerHelloSize), ct).ConfigureAwait(false);
            await innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);

            // 2. Read ClientFinish header (8 B) and validate BEFORE reading full ciphertext.
            await ReadHandshakeExactAsync(innerPipe.Input, clientFinish.AsMemory(0, HandshakeHeaderSize), ct).ConfigureAwait(false);
            if (!TryValidateHandshakeHeader(clientFinish.AsSpan(0, HandshakeHeaderSize)))
            {
                throw new UnauthorizedAccessException(AuthFailedMessage);
            }

            await ReadHandshakeExactAsync(innerPipe.Input, clientFinish.AsMemory(HandshakeHeaderSize, ClientFinishBodySize), ct).ConfigureAwait(false);

            // 3. Decapsulate, verify ClientMac, prepare ServerFinish, and derive ciphers synchronously.
            byte[]? transcriptHash = ProcessClientFinishCore(
                kem,
                authContext,
                serverHello,
                kemSk.ReadOnlySpan,
                clientFinish,
                serverFinishArr,
                c2sNonceSalt.Span,
                s2cNonceSalt.Span,
                out encCipher,
                out decCipher);

            if (transcriptHash == null)
            {
                await TrySendRejectedServerFinishAsync(innerPipe.Output, ct).ConfigureAwait(false);
                throw new UnauthorizedAccessException(AuthFailedMessage);
            }

            await innerPipe.Output.WriteAsync(serverFinishArr.AsMemory(0, ServerFinishSize), ct).ConfigureAwait(false);
            await innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);

            var transport = new PqcClusterTransport(
                innerPipe,
                isClient: false,
                authContext.KdfMode,
                transcriptHash,
                encCipher!,
                decCipher!,
                s2cNonceSalt,
                c2sNonceSalt);

            encCipher = null;
            decCipher = null;
            committed = true;
            return transport;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            await DisposeInnerPipeAsync(innerPipe).ConfigureAwait(false);
            throw new TimeoutException($"PQC cluster transport server handshake timed out after {timeout.TotalMilliseconds:F0} ms.");
        }
        catch
        {
            await DisposeInnerPipeAsync(innerPipe).ConfigureAwait(false);
            throw;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(serverHello.AsSpan(0, ServerHelloSize));
            ArrayPool<byte>.Shared.Return(serverHello);
            CryptographicOperations.ZeroMemory(clientFinish.AsSpan(0, ClientFinishSize));
            ArrayPool<byte>.Shared.Return(clientFinish);
            CryptographicOperations.ZeroMemory(serverFinishArr.AsSpan(0, ServerFinishSize));
            ArrayPool<byte>.Shared.Return(serverFinishArr);
            encCipher?.Dispose();
            decCipher?.Dispose();
            if (!committed)
            {
                c2sNonceSalt.Dispose();
                s2cNonceSalt.Dispose();
            }
        }
    }

    private static byte[] BuildClientFinishCore(
        HybridKem kem,
        PqcClusterAuthContext authContext,
        byte[] serverHello,
        byte[] clientFinish,
        SecureMemory combinedIkm,
        Span<byte> expectedServerMacDest)
    {
        using var kemSharedSecret = new SecureMemory(kem.SharedSecretSizeInBytes);
        using var clientAuthKey = new SecureMemory(32);
        using var serverAuthKey = new SecureMemory(32);

        ReadOnlySpan<byte> serverNonce = serverHello.AsSpan(HandshakeHeaderSize, NonceSize);
        ReadOnlySpan<byte> kemPk = serverHello.AsSpan(HandshakeHeaderSize + NonceSize, kem.PublicKeySizeInBytes);

        Span<byte> clientFinishSpan = clientFinish.AsSpan(0, ClientFinishSize);
        WriteHandshakeHeader(clientFinishSpan.Slice(0, HandshakeHeaderSize));
        Span<byte> clientNonce = clientFinishSpan.Slice(HandshakeHeaderSize, NonceSize);
        RandomNumberGenerator.Fill(clientNonce);

        Span<byte> kemCt = clientFinishSpan.Slice(HandshakeHeaderSize + NonceSize, kem.CiphertextSizeInBytes);
        try
        {
            kem.Encapsulate(kemPk, kemCt, kemSharedSecret.Span);
        }
        catch (CryptographicException ex)
        {
            throw new UnauthorizedAccessException(AuthFailedMessage, ex);
        }

        byte[] transcriptHash = new byte[TranscriptSize];
        ComputeTranscriptHash(authContext.KdfMode, serverNonce, clientNonce, kemPk, kemCt, transcriptHash);

        authContext.DeriveCombinedIkm(kemSharedSecret.ReadOnlySpan, transcriptHash, combinedIkm.Span);
        DeriveKeyWithTranscript(combinedIkm.ReadOnlySpan, ClientAuthDomain, transcriptHash, clientAuthKey.Span);
        DeriveKeyWithTranscript(combinedIkm.ReadOnlySpan, ServerAuthDomain, transcriptHash, serverAuthKey.Span);

        Span<byte> clientMac = clientFinishSpan.Slice(HandshakeHeaderSize + NonceSize + kem.CiphertextSizeInBytes, MacSize);
        ComputeClientMac(clientAuthKey.ReadOnlySpan, transcriptHash, clientMac);
        ComputeServerMac(serverAuthKey.ReadOnlySpan, transcriptHash, clientMac, expectedServerMacDest);

        return transcriptHash;
    }

    private static void VerifyServerFinishAndDeriveCiphers(
        byte[] serverFinishArr,
        ReadOnlySpan<byte> expectedServerMac,
        ReadOnlySpan<byte> combinedIkm,
        ReadOnlySpan<byte> transcriptHash,
        Span<byte> c2sNonceSaltDest,
        Span<byte> s2cNonceSaltDest,
        out Aes256GcmCipher encCipher,
        out Aes256GcmCipher decCipher)
    {
        byte accepted = serverFinishArr[HandshakeHeaderSize];
        ReadOnlySpan<byte> actualServerMac = serverFinishArr.AsSpan(HandshakeHeaderSize + 1, MacSize);
        bool macOk = CryptographicOperations.FixedTimeEquals(expectedServerMac, actualServerMac);
        if (accepted != 1 || !macOk)
        {
            throw new UnauthorizedAccessException(AuthFailedMessage);
        }

        using var c2sKey = new SecureMemory(32);
        using var s2cKey = new SecureMemory(32);
        DeriveSessionKeys(
            combinedIkm,
            transcriptHash,
            c2sKey.Span,
            s2cKey.Span,
            c2sNonceSaltDest,
            s2cNonceSaltDest);

        encCipher = new Aes256GcmCipher(c2sKey.ReadOnlySpan);
        decCipher = new Aes256GcmCipher(s2cKey.ReadOnlySpan);
    }

    private static void BuildServerHelloCore(HybridKem kem, byte[] serverHello, Span<byte> kemSkDest)
    {
        Span<byte> serverHelloSpan = serverHello.AsSpan(0, ServerHelloSize);
        WriteHandshakeHeader(serverHelloSpan.Slice(0, HandshakeHeaderSize));
        Span<byte> serverNonce = serverHelloSpan.Slice(HandshakeHeaderSize, NonceSize);
        RandomNumberGenerator.Fill(serverNonce);
        Span<byte> kemPk = serverHelloSpan.Slice(HandshakeHeaderSize + NonceSize, kem.PublicKeySizeInBytes);
        kem.GenerateKeyPair(kemPk, kemSkDest);
    }

    private static byte[]? ProcessClientFinishCore(
        HybridKem kem,
        PqcClusterAuthContext authContext,
        byte[] serverHello,
        ReadOnlySpan<byte> kemSk,
        byte[] clientFinish,
        byte[] serverFinishArr,
        Span<byte> c2sNonceSaltDest,
        Span<byte> s2cNonceSaltDest,
        out Aes256GcmCipher? encCipher,
        out Aes256GcmCipher? decCipher)
    {
        encCipher = null;
        decCipher = null;

        using var kemSharedSecret = new SecureMemory(kem.SharedSecretSizeInBytes);
        using var combinedIkm = new SecureMemory(32);
        using var clientAuthKey = new SecureMemory(32);
        using var serverAuthKey = new SecureMemory(32);
        using var c2sKey = new SecureMemory(32);
        using var s2cKey = new SecureMemory(32);

        ReadOnlySpan<byte> serverNonce = serverHello.AsSpan(HandshakeHeaderSize, NonceSize);
        ReadOnlySpan<byte> kemPk = serverHello.AsSpan(HandshakeHeaderSize + NonceSize, kem.PublicKeySizeInBytes);
        ReadOnlySpan<byte> clientNonce = clientFinish.AsSpan(HandshakeHeaderSize, NonceSize);
        ReadOnlySpan<byte> kemCt = clientFinish.AsSpan(HandshakeHeaderSize + NonceSize, kem.CiphertextSizeInBytes);
        ReadOnlySpan<byte> actualClientMac = clientFinish.AsSpan(HandshakeHeaderSize + NonceSize + kem.CiphertextSizeInBytes, MacSize);

        try
        {
            kem.Decapsulate(kemSk, kemCt, kemSharedSecret.Span);
        }
        catch (CryptographicException)
        {
            return null;
        }

        byte[] transcriptHash = new byte[TranscriptSize];
        ComputeTranscriptHash(authContext.KdfMode, serverNonce, clientNonce, kemPk, kemCt, transcriptHash);

        authContext.DeriveCombinedIkm(kemSharedSecret.ReadOnlySpan, transcriptHash, combinedIkm.Span);
        DeriveKeyWithTranscript(combinedIkm.ReadOnlySpan, ClientAuthDomain, transcriptHash, clientAuthKey.Span);
        DeriveKeyWithTranscript(combinedIkm.ReadOnlySpan, ServerAuthDomain, transcriptHash, serverAuthKey.Span);

        Span<byte> expectedClientMac = stackalloc byte[MacSize];
        try
        {
            ComputeClientMac(clientAuthKey.ReadOnlySpan, transcriptHash, expectedClientMac);
            if (!CryptographicOperations.FixedTimeEquals(expectedClientMac, actualClientMac))
            {
                return null;
            }
        }
        finally
        {
            CryptographicOperations.ZeroMemory(expectedClientMac);
        }

        Span<byte> serverFinish = serverFinishArr.AsSpan(0, ServerFinishSize);
        WriteHandshakeHeader(serverFinish.Slice(0, HandshakeHeaderSize));
        serverFinish[HandshakeHeaderSize] = 1;
        ComputeServerMac(
            serverAuthKey.ReadOnlySpan,
            transcriptHash,
            actualClientMac,
            serverFinish.Slice(HandshakeHeaderSize + 1, MacSize));

        DeriveSessionKeys(
            combinedIkm.ReadOnlySpan,
            transcriptHash,
            c2sKey.Span,
            s2cKey.Span,
            c2sNonceSaltDest,
            s2cNonceSaltDest);

        encCipher = new Aes256GcmCipher(s2cKey.ReadOnlySpan);
        decCipher = new Aes256GcmCipher(c2sKey.ReadOnlySpan);
        return transcriptHash;
    }

    private async Task OutboundPumpLoopAsync(CancellationToken ct)
    {
        ulong sendCounter = 0;
        Exception? failure = null;

        try
        {
            while (true)
            {
                ReadResult result = await _appOutputPipe.Reader.ReadAsync(ct).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;

                if (!buffer.IsEmpty)
                {
                    int chunkLen = (int)Math.Min(buffer.Length, MaxRecordPlaintextBytes);
                    ReadOnlySequence<byte> slice = buffer.Slice(0, chunkLen);

                    if (slice.IsSingleSegment)
                    {
                        WriteEncryptedRecord(
                            RecordFlagData,
                            sendCounter,
                            slice.FirstSpan,
                            _innerPipe.Output);
                    }
                    else
                    {
                        byte[] staging = ArrayPool<byte>.Shared.Rent(chunkLen);
                        try
                        {
                            Span<byte> stagingSpan = staging.AsSpan(0, chunkLen);
                            slice.CopyTo(stagingSpan);
                            WriteEncryptedRecord(
                                RecordFlagData,
                                sendCounter,
                                stagingSpan,
                                _innerPipe.Output);
                        }
                        finally
                        {
                            CryptographicOperations.ZeroMemory(staging.AsSpan(0, chunkLen));
                            ArrayPool<byte>.Shared.Return(staging);
                        }
                    }

                    sendCounter = checked(sendCounter + 1);
                    bool fullyConsumed = chunkLen == buffer.Length;
                    _appOutputPipe.Reader.AdvanceTo(slice.End);
                    await _innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);

                    if (fullyConsumed && result.IsCompleted)
                    {
                        WriteEncryptedRecord(
                            RecordFlagCloseNotify,
                            sendCounter,
                            ReadOnlySpan<byte>.Empty,
                            _innerPipe.Output);
                        sendCounter = checked(sendCounter + 1);
                        await _innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);
                        await _innerPipe.Output.CompleteAsync().ConfigureAwait(false);
                        break;
                    }
                }
                else
                {
                    _appOutputPipe.Reader.AdvanceTo(buffer.End);
                    if (result.IsCompleted)
                    {
                        WriteEncryptedRecord(
                            RecordFlagCloseNotify,
                            sendCounter,
                            ReadOnlySpan<byte>.Empty,
                            _innerPipe.Output);
                        sendCounter = checked(sendCounter + 1);
                        await _innerPipe.Output.FlushAsync(ct).ConfigureAwait(false);
                        await _innerPipe.Output.CompleteAsync().ConfigureAwait(false);
                        break;
                    }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            try { await _appOutputPipe.Reader.CompleteAsync(failure).ConfigureAwait(false); } catch { }
            if (failure != null)
            {
                Interlocked.CompareExchange(ref _pumpFailure, failure, null);
                try { await _innerPipe.Output.CompleteAsync(failure).ConfigureAwait(false); } catch { }
                try { _cts.Cancel(); } catch { }
            }
        }
    }

    private async Task InboundPumpLoopAsync(CancellationToken ct)
    {
        ulong recvCounter = 0;
        Exception? failure = null;
        bool closeNotifyReceived = false;
        byte[] headerBuf = new byte[RecordHeaderSize];
        byte[] tagOnlyBuf = new byte[RecordTagSize];

        try
        {
            while (!ct.IsCancellationRequested)
            {
                int headerRead = await ReadRecordExactOrEofAsync(_innerPipe.Input, headerBuf, ct).ConfigureAwait(false);
                if (headerRead == 0)
                {
                    if (!closeNotifyReceived)
                    {
                        throw new CryptographicException("Encrypted cluster transport stream truncated before Close-Notify.");
                    }
                    break;
                }

                if (headerRead < RecordHeaderSize)
                {
                    throw new CryptographicException("Encrypted cluster transport record header truncated.");
                }

                byte flags = headerBuf[0];
                ulong counter = BinaryPrimitives.ReadUInt64LittleEndian(headerBuf.AsSpan(1, 8));
                uint ctLen = BinaryPrimitives.ReadUInt32LittleEndian(headerBuf.AsSpan(9, 4));

                if (counter != recvCounter)
                {
                    throw new CryptographicException($"Encrypted cluster record counter mismatch: expected {recvCounter}, received {counter}.");
                }

                if (flags == RecordFlagCloseNotify)
                {
                    if (ctLen != 0)
                    {
                        throw new CryptographicException($"Invalid Close-Notify record length {ctLen}.");
                    }

                    int tagRead = await ReadRecordExactOrEofAsync(_innerPipe.Input, tagOnlyBuf, ct).ConfigureAwait(false);
                    if (tagRead != RecordTagSize)
                    {
                        throw new CryptographicException("Truncated Close-Notify authentication tag.");
                    }

                    if (!DecryptRecordCore(flags, counter, ctLen, headerBuf, ReadOnlySpan<byte>.Empty, tagOnlyBuf, Span<byte>.Empty))
                    {
                        throw new CryptographicException("Encrypted cluster Close-Notify authentication tag verification failed.");
                    }

                    recvCounter = checked(recvCounter + 1);

                    // Reject immediately buffered trailing bytes synchronously before signaling clean EOF.
                    bool innerCompleted = false;
                    if (_innerPipe.Input.TryRead(out ReadResult peek))
                    {
                        bool hasTrailing = !peek.Buffer.IsEmpty;
                        _innerPipe.Input.AdvanceTo(peek.Buffer.Start, peek.Buffer.Start);
                        if (hasTrailing)
                        {
                            throw new CryptographicException("Unexpected trailing bytes after encrypted Close-Notify.");
                        }
                        innerCompleted = peek.IsCompleted;
                    }

                    await _appInputPipe.Writer.CompleteAsync().ConfigureAwait(false);
                    closeNotifyReceived = true;
                    _closeNotifyReceivedTcs.TrySetResult();

                    if (innerCompleted)
                    {
                        break;
                    }

                    // Watch remaining pipe until FIN/disposal to fail on delayed trailing bytes.
                    while (!ct.IsCancellationRequested)
                    {
                        ReadResult postCloseResult = await _innerPipe.Input.ReadAsync(ct).ConfigureAwait(false);
                        bool anyTrailing = !postCloseResult.Buffer.IsEmpty;
                        _innerPipe.Input.AdvanceTo(postCloseResult.Buffer.End);
                        if (anyTrailing)
                        {
                            throw new CryptographicException("Unexpected trailing bytes after encrypted Close-Notify.");
                        }
                        if (postCloseResult.IsCompleted)
                        {
                            break;
                        }
                    }

                    break;
                }

                if (flags != RecordFlagData || ctLen == 0 || ctLen > MaxRecordPlaintextBytes)
                {
                    throw new CryptographicException($"Invalid encrypted cluster record header (flags=0x{flags:X2}, length={ctLen}).");
                }

                int encryptedTotal = checked((int)ctLen + RecordTagSize);
                byte[] ctAndTag = ArrayPool<byte>.Shared.Rent(encryptedTotal);
                byte[] ptStaging = ArrayPool<byte>.Shared.Rent((int)ctLen);

                try
                {
                    int bodyRead = await ReadRecordExactOrEofAsync(_innerPipe.Input, ctAndTag.AsMemory(0, encryptedTotal), ct).ConfigureAwait(false);
                    if (bodyRead != encryptedTotal)
                    {
                        throw new CryptographicException("Encrypted cluster record payload truncated before authentication tag.");
                    }

                    ReadOnlySpan<byte> ctSpan = ctAndTag.AsSpan(0, (int)ctLen);
                    ReadOnlySpan<byte> tagSpan = ctAndTag.AsSpan((int)ctLen, RecordTagSize);
                    Span<byte> ptSpan = ptStaging.AsSpan(0, (int)ctLen);

                    if (!DecryptRecordCore(flags, counter, ctLen, headerBuf, ctSpan, tagSpan, ptSpan))
                    {
                        throw new CryptographicException("Encrypted cluster record authentication tag verification failed.");
                    }

                    // Tag-Before-Release: plaintext is flushed to application reader ONLY after Decrypt returns true.
                    FlushResult flushResult = await _appInputPipe.Writer.WriteAsync(ptStaging.AsMemory(0, (int)ctLen), ct).ConfigureAwait(false);
                    recvCounter = checked(recvCounter + 1);
                    if (flushResult.IsCompleted || flushResult.IsCanceled)
                    {
                        break;
                    }
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(ctAndTag.AsSpan(0, encryptedTotal));
                    ArrayPool<byte>.Shared.Return(ctAndTag);
                    CryptographicOperations.ZeroMemory(ptStaging.AsSpan(0, (int)ctLen));
                    ArrayPool<byte>.Shared.Return(ptStaging);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            failure = closeNotifyReceived ? null : (Volatile.Read(ref _pumpFailure) ?? new OperationCanceledException(ct));
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(headerBuf);
            CryptographicOperations.ZeroMemory(tagOnlyBuf);

            if (!closeNotifyReceived)
            {
                Exception appException = failure ?? new CryptographicException("Encrypted cluster transport terminated before Close-Notify.");
                try { await _appInputPipe.Writer.CompleteAsync(appException).ConfigureAwait(false); } catch { }
                _closeNotifyReceivedTcs.TrySetException(appException);
                try { _cts.Cancel(); } catch { }
            }
            else if (failure != null)
            {
                try { await _innerPipe.Input.CompleteAsync(failure).ConfigureAwait(false); } catch { }
            }
            else
            {
                try { await _innerPipe.Input.CompleteAsync().ConfigureAwait(false); } catch { }
            }
        }
    }

    private void WriteEncryptedRecord(
        byte flags,
        ulong counter,
        ReadOnlySpan<byte> plaintext,
        PipeWriter innerWriter)
    {
        int recordLen = RecordHeaderSize + plaintext.Length + RecordTagSize;
        Span<byte> outSpan = innerWriter.GetSpan(recordLen);
        outSpan[0] = flags;
        BinaryPrimitives.WriteUInt64LittleEndian(outSpan.Slice(1, 8), counter);
        BinaryPrimitives.WriteUInt32LittleEndian(outSpan.Slice(9, 4), (uint)plaintext.Length);

        Span<byte> nonce = stackalloc byte[Aes256GcmCipher.NonceSize];
        Span<byte> aad = stackalloc byte[RecordAadSize];
        try
        {
            BuildNonce(_sendNonceSalt.ReadOnlySpan, counter, nonce);
            BuildRecordAad(_transcriptHash, outSpan.Slice(0, RecordHeaderSize), aad);

            _encryptCipher.Encrypt(
                plaintext,
                aad,
                nonce,
                outSpan.Slice(RecordHeaderSize, plaintext.Length),
                outSpan.Slice(RecordHeaderSize + plaintext.Length, RecordTagSize));

            innerWriter.Advance(recordLen);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(nonce);
            CryptographicOperations.ZeroMemory(aad);
        }
    }

    private bool DecryptRecordCore(
        byte flags,
        ulong counter,
        uint ctLen,
        ReadOnlySpan<byte> headerBuf,
        ReadOnlySpan<byte> ciphertext,
        ReadOnlySpan<byte> tag,
        Span<byte> plaintextDest)
    {
        Span<byte> nonce = stackalloc byte[Aes256GcmCipher.NonceSize];
        Span<byte> aad = stackalloc byte[RecordAadSize];
        try
        {
            BuildNonce(_recvNonceSalt.ReadOnlySpan, counter, nonce);
            BuildRecordAad(_transcriptHash, headerBuf, aad);
            return _decryptCipher.Decrypt(ciphertext, aad, nonce, tag, plaintextDest);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(nonce);
            CryptographicOperations.ZeroMemory(aad);
        }
    }

    private static void BuildNonce(ReadOnlySpan<byte> salt4, ulong counter, Span<byte> nonce12)
    {
        salt4.CopyTo(nonce12.Slice(0, 4));
        BinaryPrimitives.WriteUInt64LittleEndian(nonce12.Slice(4, 8), counter);
    }

    private static void BuildRecordAad(ReadOnlySpan<byte> transcriptHash32, ReadOnlySpan<byte> recordHeader13, Span<byte> aad45)
    {
        transcriptHash32.CopyTo(aad45.Slice(0, 32));
        recordHeader13.CopyTo(aad45.Slice(32, RecordHeaderSize));
    }

    private static void WriteHandshakeHeader(Span<byte> dest8)
    {
        HandshakeMagic.CopyTo(dest8.Slice(0, 4));
        BinaryPrimitives.WriteUInt16LittleEndian(dest8.Slice(4, 2), ProtocolVersion);
        BinaryPrimitives.WriteUInt16LittleEndian(dest8.Slice(6, 2), SupportedFlags);
    }

    private static bool TryValidateHandshakeHeader(ReadOnlySpan<byte> hdr8)
    {
        if (!hdr8.Slice(0, 4).SequenceEqual(HandshakeMagic))
        {
            return false;
        }
        ushort version = BinaryPrimitives.ReadUInt16LittleEndian(hdr8.Slice(4, 2));
        ushort flags = BinaryPrimitives.ReadUInt16LittleEndian(hdr8.Slice(6, 2));
        return version == ProtocolVersion && flags == SupportedFlags;
    }

    private static void ComputeTranscriptHash(
        ClusterSecretKdfMode kdfMode,
        ReadOnlySpan<byte> serverNonce,
        ReadOnlySpan<byte> clientNonce,
        ReadOnlySpan<byte> kemPk,
        ReadOnlySpan<byte> kemCt,
        Span<byte> dest32)
    {
        Span<byte> meta = stackalloc byte[5];
        BinaryPrimitives.WriteUInt16LittleEndian(meta.Slice(0, 2), ProtocolVersion);
        BinaryPrimitives.WriteUInt16LittleEndian(meta.Slice(2, 2), SupportedFlags);
        meta[4] = (byte)kdfMode;

        using var hasher = new Blake3Hasher();
        hasher.Append(TranscriptDomain);
        hasher.Append(meta);
        hasher.Append(serverNonce);
        hasher.Append(clientNonce);
        hasher.Append(kemPk);
        hasher.Append(kemCt);
        hasher.Finalize(dest32);
    }

    private static void DeriveKeyWithTranscript(
        ReadOnlySpan<byte> ikm32,
        ReadOnlySpan<byte> domain,
        ReadOnlySpan<byte> transcriptHash32,
        Span<byte> dest32)
    {
        int total = domain.Length + 32;
        Span<byte> buf = total <= 128 ? stackalloc byte[total] : new byte[total];
        try
        {
            domain.CopyTo(buf);
            transcriptHash32.CopyTo(buf.Slice(domain.Length, 32));
            Blake3Hasher.HashKeyed(buf, ikm32, dest32);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(buf);
        }
    }

    private static void ComputeClientMac(
        ReadOnlySpan<byte> clientAuthKey32,
        ReadOnlySpan<byte> transcriptHash32,
        Span<byte> dest32)
    {
        Span<byte> input = stackalloc byte[6 + 32];
        try
        {
            ClientMacTag.CopyTo(input);
            transcriptHash32.CopyTo(input.Slice(6, 32));
            Blake3Hasher.HashKeyed(input, clientAuthKey32, dest32);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(input);
        }
    }

    private static void ComputeServerMac(
        ReadOnlySpan<byte> serverAuthKey32,
        ReadOnlySpan<byte> transcriptHash32,
        ReadOnlySpan<byte> clientMac32,
        Span<byte> dest32)
    {
        Span<byte> input = stackalloc byte[6 + 32 + 32];
        try
        {
            ServerMacTag.CopyTo(input);
            transcriptHash32.CopyTo(input.Slice(6, 32));
            clientMac32.CopyTo(input.Slice(38, 32));
            Blake3Hasher.HashKeyed(input, serverAuthKey32, dest32);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(input);
        }
    }

    private static void DeriveSessionKeys(
        ReadOnlySpan<byte> combinedIkm32,
        ReadOnlySpan<byte> transcriptHash32,
        Span<byte> c2sKey32,
        Span<byte> s2cKey32,
        Span<byte> c2sSalt4,
        Span<byte> s2cSalt4)
    {
        DeriveKeyWithTranscript(combinedIkm32, C2SKeyDomain, transcriptHash32, c2sKey32);
        DeriveKeyWithTranscript(combinedIkm32, S2CKeyDomain, transcriptHash32, s2cKey32);

        Span<byte> saltFull = stackalloc byte[32];
        try
        {
            DeriveKeyWithTranscript(combinedIkm32, C2SNonceSaltDomain, transcriptHash32, saltFull);
            saltFull.Slice(0, 4).CopyTo(c2sSalt4);

            DeriveKeyWithTranscript(combinedIkm32, S2CNonceSaltDomain, transcriptHash32, saltFull);
            saltFull.Slice(0, 4).CopyTo(s2cSalt4);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(saltFull);
        }
    }

    private static async ValueTask TrySendRejectedServerFinishAsync(PipeWriter output, CancellationToken ct)
    {
        try
        {
            byte[] rejectBuf = new byte[ServerFinishSize];
            WriteHandshakeHeader(rejectBuf.AsSpan(0, HandshakeHeaderSize));
            // Accepted = 0, ServerMac = zeros[32]
            await output.WriteAsync(rejectBuf, ct).ConfigureAwait(false);
            await output.FlushAsync(ct).ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static async ValueTask ReadHandshakeExactAsync(PipeReader reader, Memory<byte> destination, CancellationToken ct)
    {
        int read = await ReadRecordExactOrEofAsync(reader, destination, ct).ConfigureAwait(false);
        if (read < destination.Length)
        {
            throw new UnauthorizedAccessException(AuthFailedMessage);
        }
    }

    private static async ValueTask<int> ReadRecordExactOrEofAsync(PipeReader reader, Memory<byte> destination, CancellationToken ct)
    {
        int offset = 0;
        while (offset < destination.Length)
        {
            ReadResult result = await reader.ReadAsync(ct).ConfigureAwait(false);
            ReadOnlySequence<byte> buffer = result.Buffer;

            if (!buffer.IsEmpty)
            {
                int toCopy = (int)Math.Min(buffer.Length, destination.Length - offset);
                buffer.Slice(0, toCopy).CopyTo(destination.Span.Slice(offset, toCopy));
                SequencePosition consumed = buffer.GetPosition(toCopy);
                reader.AdvanceTo(consumed);
                offset += toCopy;
            }
            else
            {
                reader.AdvanceTo(buffer.Start);
            }

            if (offset < destination.Length && result.IsCompleted)
            {
                break;
            }
        }

        return offset;
    }

    private static async ValueTask DisposeInnerPipeAsync(IDuplexPipe innerPipe)
    {
        try { await innerPipe.Output.CompleteAsync().ConfigureAwait(false); } catch { }
        try { await innerPipe.Input.CompleteAsync().ConfigureAwait(false); } catch { }
        if (innerPipe is IAsyncDisposable asyncDisp)
        {
            try { await asyncDisp.DisposeAsync().ConfigureAwait(false); } catch { }
        }
        else if (innerPipe is IDisposable disp)
        {
            try { disp.Dispose(); } catch { }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try { await _appOutputPipe.Writer.CompleteAsync().ConfigureAwait(false); } catch { }

        // Bounded drain: allow OutboundPumpLoopAsync to emit Close-Notify and await peer Close-Notify up to 250 ms.
        try
        {
            await Task.WhenAll(_outboundPumpTask, _closeNotifyReceivedTcs.Task)
                .WaitAsync(DisposeDrainTimeout)
                .ConfigureAwait(false);
        }
        catch
        {
        }

        try { _cts.Cancel(); } catch { }
        await DisposeInnerPipeAsync(_innerPipe).ConfigureAwait(false);
        try { await _appInputPipe.Writer.CompleteAsync().ConfigureAwait(false); } catch { }
        try { await _appInputPipe.Reader.CompleteAsync().ConfigureAwait(false); } catch { }

        try { await Task.WhenAll(_outboundPumpTask, _inboundPumpTask).WaitAsync(TimeSpan.FromSeconds(1)).ConfigureAwait(false); } catch { }

        _encryptCipher.Dispose();
        _decryptCipher.Dispose();
        _sendNonceSalt.Dispose();
        _recvNonceSalt.Dispose();
        _cts.Dispose();
    }

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }
}
