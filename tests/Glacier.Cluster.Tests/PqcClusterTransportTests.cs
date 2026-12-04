namespace Glacier.Cluster.Tests;

using System;
using System.Buffers;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Coordinator;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Security;
using Glacier.Cluster.Serialization;
using Glacier.Cluster.Shuffle;
using Glacier.Cluster.Worker;

public sealed class PqcClusterTransportTests
{
    private const string TestSecret = "pqc-cluster-transport-public-unit-test-secret-01";

    [Fact]
    public async Task PqcClusterTransport_RoundTrip_MultiChunkOver1MiB_WorksAcrossBlake3AndArgon2id()
    {
        foreach (ClusterSecretKdfMode mode in new[] { ClusterSecretKdfMode.Blake3HighEntropy, ClusterSecretKdfMode.Argon2idPrecomputed })
        {
            var opts = new PqcTransportOptions { KdfMode = mode };
            using var clientAuth = new PqcClusterAuthContext(TestSecret, opts);
            using var serverAuth = new PqcClusterAuthContext(TestSecret, opts);

            var (cPipe, sPipe) = CreateInMemoryPair();
            var acceptTask = PqcClusterTransport.AcceptAsync(sPipe, serverAuth, opts).AsTask();
            var connectTask = PqcClusterTransport.ConnectAsync(cPipe, clientAuth, opts).AsTask();

            await using PqcClusterTransport client = await connectTask;
            await using PqcClusterTransport server = await acceptTask;

            Assert.Equal(mode, client.KdfMode);
            Assert.Equal(mode, server.KdfMode);
            Assert.Equal(client.TranscriptHash.ToArray(), server.TranscriptHash.ToArray());

            byte[] payload = new byte[(1024 * 1024) + 777];
            RandomNumberGenerator.Fill(payload);

            byte[] replyPayload = Encoding.UTF8.GetBytes("ack-over-1mib-pqc-stream");

            var serverEchoTask = Task.Run(async () =>
            {
                byte[] rx = new byte[payload.Length];
                await ReadExactAsync(server.Input, rx);
                Assert.True(payload.AsSpan().SequenceEqual(rx));

                await server.Output.WriteAsync(replyPayload);
                await server.Output.FlushAsync();
            });

            await client.Output.WriteAsync(payload);
            await client.Output.FlushAsync();

            byte[] ackRx = new byte[replyPayload.Length];
            await ReadExactAsync(client.Input, ackRx);
            Assert.Equal(replyPayload, ackRx);

            await serverEchoTask;
        }
    }

    [Fact]
    public async Task PqcClusterTransport_RejectsKdfModeMismatch_WithoutDowngrade()
    {
        var clientOpts = new PqcTransportOptions { KdfMode = ClusterSecretKdfMode.Blake3HighEntropy };
        var serverOpts = new PqcTransportOptions { KdfMode = ClusterSecretKdfMode.Argon2idPrecomputed };

        using var clientAuth = new PqcClusterAuthContext(TestSecret, clientOpts);
        using var serverAuth = new PqcClusterAuthContext(TestSecret, serverOpts);

        var (cPipe, sPipe) = CreateInMemoryPair();
        var acceptTask = PqcClusterTransport.AcceptAsync(sPipe, serverAuth, serverOpts).AsTask();
        var connectTask = PqcClusterTransport.ConnectAsync(cPipe, clientAuth, clientOpts).AsTask();

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => acceptTask);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => connectTask);
    }

    [Fact]
    public void PqcTransportOptions_EnforcesRfc9106Argon2idFloors_AndAntiDoSCeilings()
    {
        Assert.Throws<ArgumentException>(() => new PqcClusterAuthContext(string.Empty));

        // Below RFC 9106 floor when AllowUnsafeWeakArgon2idForTesting == false
        Assert.Throws<ArgumentOutOfRangeException>(() => new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { Argon2MemoryKb = 32_768, Argon2Iterations = 3, Argon2Parallelism = 4 }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { Argon2MemoryKb = 65_536, Argon2Iterations = 2, Argon2Parallelism = 4 }));

        // Anti-DoS upper ceilings enforced even when AllowUnsafeWeakArgon2idForTesting == true
        Assert.Throws<ArgumentOutOfRangeException>(() => new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { AllowUnsafeWeakArgon2idForTesting = true, Argon2Iterations = 33, Argon2MemoryKb = 64, Argon2Parallelism = 1 }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { AllowUnsafeWeakArgon2idForTesting = true, Argon2Iterations = 1, Argon2MemoryKb = PqcTransportOptions.MaxArgon2MemoryKb + 1, Argon2Parallelism = 1 }));

        Assert.Throws<ArgumentOutOfRangeException>(() => new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { AllowUnsafeWeakArgon2idForTesting = true, Argon2Iterations = 1, Argon2MemoryKb = 256, Argon2Parallelism = 17 }));

        // Valid testing override succeeds
        using var testCtx = new PqcClusterAuthContext(
            TestSecret,
            new PqcTransportOptions { AllowUnsafeWeakArgon2idForTesting = true, Argon2Iterations = 1, Argon2MemoryKb = 64, Argon2Parallelism = 1 });
        Assert.Equal(ClusterSecretKdfMode.Argon2idPrecomputed, testCtx.KdfMode);
    }

    [Fact]
    public async Task RequireEncryptedTransport_EnforcesNonEmptySecret_AndRejectsRawUnencryptedPipes()
    {
        Assert.Throws<ArgumentException>(() => new ClusterCoordinator(new ClusterCoordinatorOptions
        {
            ClusterSecret = "   ",
            RequireEncryptedTransport = true
        }));

        Assert.Throws<ArgumentException>(() => new ClusterWorker(new ClusterWorkerOptions
        {
            ClusterSecret = string.Empty,
            RequireEncryptedTransport = true,
            DisableSocketListener = true
        }));

        using var store = new LocalPartitionStore(Guid.NewGuid());
        Assert.Throws<ArgumentException>(() => new ArrowShuffleServer(
            null,
            store,
            clusterSecret: "",
            requireEncryptedTransport: true));

        Assert.Throws<ArgumentException>(() => new ArrowShuffleClient(
            clusterSecret: "\t",
            requireEncryptedTransport: true));

        Assert.Throws<ArgumentException>(() => new DuplexConnectionPool(
            Guid.NewGuid(),
            clusterSecret: "",
            requireEncryptedTransport: true));

        var (rawA, rawB) = CreateInMemoryPair();
        await using var coordinator = new ClusterCoordinator(new ClusterCoordinatorOptions
        {
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true,
            DisableSocketListener = true,
            SecretKdfMode = ClusterSecretKdfMode.Blake3HighEntropy
        });
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            coordinator.RegisterInProcessWorkerAsync(Guid.NewGuid(), rawA).AsTask());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            coordinator.RegisterInProcessPeerCoordinatorAsync(Guid.NewGuid(), rawA).AsTask());

        await using var worker = new ClusterWorker(new ClusterWorkerOptions
        {
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true,
            DisableSocketListener = true,
            SecretKdfMode = ClusterSecretKdfMode.Blake3HighEntropy
        });
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => worker.StartAsync(rawB));

        await using var shuffleServer = new ArrowShuffleServer(
            null,
            store,
            clusterSecret: TestSecret,
            requireEncryptedTransport: true,
            secretKdfMode: ClusterSecretKdfMode.Blake3HighEntropy);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => shuffleServer.ProcessConnectionAsync(rawA));

        await using var shuffleClient = new ArrowShuffleClient(
            clusterSecret: TestSecret,
            requireEncryptedTransport: true,
            secretKdfMode: ClusterSecretKdfMode.Blake3HighEntropy);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            shuffleClient.FetchPartitionAsync(rawB, Guid.NewGuid(), 0, 0).AsTask());

        await using var pool = new DuplexConnectionPool(
            Guid.NewGuid(),
            clusterSecret: TestSecret,
            requireEncryptedTransport: true,
            secretKdfMode: ClusterSecretKdfMode.Blake3HighEntropy);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            pool.RegisterInboundConnectionAsync(Guid.NewGuid(), rawA).AsTask());
    }

    [Fact]
    public async Task CoordinatorWorkerAndDuplexConnectionPool_TcpEncryptedRoundTrip_AndAotJsonOptionsWork()
    {
        await using var coordinator = new ClusterCoordinator(new ClusterCoordinatorOptions
        {
            BindAddress = IPAddress.Loopback,
            Port = 0,
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true
        });
        await coordinator.StartAsync();

        await using var worker = new ClusterWorker(new ClusterWorkerOptions
        {
            CoordinatorEndPoint = new IPEndPoint(IPAddress.Loopback, coordinator.Port),
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true
        });
        await worker.StartAsync();

        Assert.Equal(1, coordinator.Membership.ActiveNodeCount);
        Assert.True(worker.AssignedRank >= 0);

        // Verify DuplexConnectionPool maintains PqcClusterTransport counter continuity across sequential calls
        await using var pool = new DuplexConnectionPool(
            Guid.NewGuid(),
            clusterSecret: TestSecret,
            requireEncryptedTransport: true);

        DuplexConnection conn = await pool.GetOrCreateConnectionAsync(
            coordinator.CoordinatorId,
            new IPEndPoint(IPAddress.Loopback, coordinator.Port));
        Assert.IsType<PqcClusterTransport>(conn.Pipe);

        var profile = NodeHardwareProfile.ProbeLocal(Guid.NewGuid(), 0x7F000001);
        for (ulong corr = 1; corr <= 3; corr++)
        {
            using var resp = await conn.SendRequestAsync(
                new NodeJoinRequestMessage(profile, "pool-client", TestSecret, 54000),
                corr,
                TimeSpan.FromSeconds(5));
            var joinResp = Assert.IsType<NodeJoinResponseMessage>(
                ClusterMessageSerializer.Deserialize(resp.Header.MessageType, resp.Payload.Span));
            Assert.Equal(NodeJoinStatus.Accepted, joinResp.Status);
        }

        // Verify NativeAOT JSON serialization for new options properties
        var coordOpts = new ClusterCoordinatorOptions
        {
            Port = 9001,
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true,
            SecretKdfMode = ClusterSecretKdfMode.Blake3HighEntropy
        };
        string coordJson = JsonSerializer.Serialize(coordOpts, ClusterJsonContext.Default.ClusterCoordinatorOptions);
        var coordRoundTrip = JsonSerializer.Deserialize(coordJson, ClusterJsonContext.Default.ClusterCoordinatorOptions);
        Assert.NotNull(coordRoundTrip);
        Assert.True(coordRoundTrip!.RequireEncryptedTransport);
        Assert.Equal(ClusterSecretKdfMode.Blake3HighEntropy, coordRoundTrip.SecretKdfMode);

        var workerOpts = new ClusterWorkerOptions
        {
            ClusterSecret = TestSecret,
            RequireEncryptedTransport = true,
            SecretKdfMode = ClusterSecretKdfMode.Argon2idPrecomputed
        };
        string workerJson = JsonSerializer.Serialize(workerOpts, ClusterJsonContext.Default.ClusterWorkerOptions);
        var workerRoundTrip = JsonSerializer.Deserialize(workerJson, ClusterJsonContext.Default.ClusterWorkerOptions);
        Assert.NotNull(workerRoundTrip);
        Assert.True(workerRoundTrip!.RequireEncryptedTransport);
        Assert.Equal(ClusterSecretKdfMode.Argon2idPrecomputed, workerRoundTrip.SecretKdfMode);

        // Verify encrypted ArrowShuffleServer + ArrowShuffleClient with RequireEncryptedTransport = true
        using var store = new LocalPartitionStore(Guid.NewGuid());
        Guid jobId = Guid.NewGuid();
        byte[] partitionBytes = new byte[128 * 1024];
        RandomNumberGenerator.Fill(partitionBytes);
        using (var partBuf = RefCountedPartitionBuffer.Allocate(partitionBytes.Length))
        {
            partitionBytes.CopyTo(partBuf.Span);
            store.RegisterPartition(new PartitionKey(jobId, 0, 0), partBuf);
        }

        await using var shuffleServer = new ArrowShuffleServer(
            null,
            store,
            port: 0,
            clusterSecret: TestSecret,
            requireEncryptedTransport: true,
            secretKdfMode: ClusterSecretKdfMode.Blake3HighEntropy);
        shuffleServer.Start();

        await using var shuffleClient = new ArrowShuffleClient(
            clusterSecret: TestSecret,
            requireEncryptedTransport: true,
            secretKdfMode: ClusterSecretKdfMode.Blake3HighEntropy);
        using var fetched = await shuffleClient.FetchPartitionAsync("127.0.0.1", shuffleServer.Port, jobId, 0, 0);
        Assert.True(partitionBytes.AsSpan().SequenceEqual(fetched.Span));
    }

    private static (IDuplexPipe ClientPipe, IDuplexPipe ServerPipe) CreateInMemoryPair()
    {
        var c2s = new Pipe();
        var s2c = new Pipe();
        return (new PairDuplexPipe(s2c.Reader, c2s.Writer), new PairDuplexPipe(c2s.Reader, s2c.Writer));
    }

    private static async Task ReadExactAsync(PipeReader reader, byte[] dest)
    {
        int offset = 0;
        while (offset < dest.Length)
        {
            ReadResult result = await reader.ReadAsync();
            var buf = result.Buffer;
            int toCopy = (int)Math.Min(buf.Length, dest.Length - offset);
            if (toCopy > 0)
            {
                buf.Slice(0, toCopy).CopyTo(dest.AsSpan(offset, toCopy));
                reader.AdvanceTo(buf.GetPosition(toCopy));
                offset += toCopy;
            }
            else
            {
                reader.AdvanceTo(buf.Start);
            }
            if (offset < dest.Length && result.IsCompleted)
            {
                throw new InvalidOperationException("Unexpected EOF during test read.");
            }
        }
    }

    private sealed class PairDuplexPipe : IDuplexPipe, IAsyncDisposable
    {
        public PipeReader Input { get; }
        public PipeWriter Output { get; }

        public PairDuplexPipe(PipeReader input, PipeWriter output)
        {
            Input = input;
            Output = output;
        }

        public async ValueTask DisposeAsync()
        {
            try { await Output.CompleteAsync().ConfigureAwait(false); } catch { }
            try { await Input.CompleteAsync().ConfigureAwait(false); } catch { }
        }
    }
}
