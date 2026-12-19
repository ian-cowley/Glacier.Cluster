namespace Glacier.Cluster.Tests;

using System;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Polaris;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Shuffle;
using Glacier.Cluster.Worker;
using Glacier.Formats.Arrow;
using Glacier.Polaris;
using Glacier.Polaris.Data;
using Xunit;

public sealed class TaskExecutorScanSecurityTests : IDisposable
{
    private readonly string _baseDir;
    private readonly string _allowedDir;
    private readonly string _siblingDir;

    public TaskExecutorScanSecurityTests()
    {
        _baseDir = Path.Combine(Path.GetTempPath(), $"glacier_scan_sec_{Guid.NewGuid():N}");
        _allowedDir = Path.Combine(_baseDir, "allowed");
        _siblingDir = Path.Combine(_baseDir, "allowed_evil");
        Directory.CreateDirectory(_allowedDir);
        Directory.CreateDirectory(_siblingDir);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_baseDir))
            {
                Directory.Delete(_baseDir, recursive: true);
            }
        }
        catch
        {
        }
    }

    [Fact]
    public async Task ExecuteTask_DefaultExecutor_DeniesLocalAndFileUriScans()
    {
        string parquetPath = WriteSampleParquet(Path.Combine(_allowedDir, "orders.parquet"), rowCount: 4);
        string fileUri = new Uri(parquetPath).AbsoluteUri;

        Guid nodeId = Guid.NewGuid();
        using var store = new LocalPartitionStore(nodeId);
        using var executor = new TaskExecutor(nodeId, store, new RejectShuffleClient());

        Assert.Empty(executor.AllowedScanDirectories);

        foreach (string target in new[] { parquetPath, fileUri })
        {
            var dispatch = new StageDispatchMessage(
                Guid.NewGuid(),
                stageId: 0,
                partitionId: 0,
                operatorType: StageOperatorType.Scan,
                operatorPayload: Encoding.UTF8.GetBytes(target));

            var status = await executor.ExecuteTaskAsync(dispatch);
            Assert.Equal(TaskExecutionStatus.Failed, status.Status);
            Assert.Contains("AllowedScanDirectories", status.ErrorMessage, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public async Task ExecuteTask_RejectsTraversalSiblingPrefixUncAndDisallowedExtensions()
    {
        string siblingParquet = WriteSampleParquet(Path.Combine(_siblingDir, "secret.parquet"), rowCount: 2);
        string traversalPayload = Path.Combine(_allowedDir, "..", "allowed_evil", "secret.parquet");
        string vaultLikeFile = Path.Combine(_allowedDir, "credentials.vault");
        await File.WriteAllTextAsync(vaultLikeFile, "secret-data");
        string txtFile = Path.Combine(_allowedDir, "notes.txt");
        await File.WriteAllTextAsync(txtFile, "not-data");

        Guid nodeId = Guid.NewGuid();
        using var store = new LocalPartitionStore(nodeId);
        using var executor = new TaskExecutor(
            nodeId,
            store,
            new RejectShuffleClient(),
            allowedScanDirectories: [_allowedDir]);

        string[] blockedPayloads =
        [
            siblingParquet,
            traversalPayload,
            vaultLikeFile,
            txtFile,
            @"\\127.0.0.1\c$\Windows\System32\drivers\etc\hosts",
            "file://198.51.100.1/share/orders.parquet",
            Path.Combine(_allowedDir, "bad\0.parquet"),
        ];

        foreach (string payload in blockedPayloads)
        {
            var dispatch = new StageDispatchMessage(
                Guid.NewGuid(),
                stageId: 0,
                partitionId: 0,
                operatorType: StageOperatorType.Scan,
                operatorPayload: Encoding.UTF8.GetBytes(payload));

            var status = await executor.ExecuteTaskAsync(dispatch);
            Assert.Equal(TaskExecutionStatus.Failed, status.Status);
            Assert.NotNull(status.ErrorMessage);
        }
    }

    [Fact]
    public async Task ExecuteTask_RejectsSymlinkEscapeOutsideAllowedDirectory()
    {
        string outsideParquet = WriteSampleParquet(Path.Combine(_siblingDir, "outside.parquet"), rowCount: 3);
        string linkPath = Path.Combine(_allowedDir, "link.parquet");

        try
        {
            File.CreateSymbolicLink(linkPath, outsideParquet);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            // Skip cleanly when Windows lacks SeCreateSymbolicLinkPrivilege / Developer Mode.
            return;
        }

        Guid nodeId = Guid.NewGuid();
        using var store = new LocalPartitionStore(nodeId);
        using var executor = new TaskExecutor(
            nodeId,
            store,
            new RejectShuffleClient(),
            allowedScanDirectories: [_allowedDir]);

        var dispatch = new StageDispatchMessage(
            Guid.NewGuid(),
            stageId: 0,
            partitionId: 0,
            operatorType: StageOperatorType.Scan,
            operatorPayload: Encoding.UTF8.GetBytes(linkPath));

        var status = await executor.ExecuteTaskAsync(dispatch);
        Assert.Equal(TaskExecutionStatus.Failed, status.Status);
        Assert.Contains("AllowedScanDirectories", status.ErrorMessage, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ExecuteTask_EnforcesMaxScanFileBytesAndAllowsValidParquetAndArrow()
    {
        string parquetPath = WriteSampleParquet(Path.Combine(_allowedDir, "valid.parquet"), rowCount: 8);
        string arrowPath = Path.Combine(_allowedDir, "valid.arrow");
        using (var df = new DataFrame(new ISeries[] { new Int32Series("id", [10, 20, 30]) }))
        using (var buf = PolarisBridge.DataFrameToPartitionBuffer(df))
        {
            await File.WriteAllBytesAsync(arrowPath, buf.Span.ToArray());
        }

        Guid nodeId = Guid.NewGuid();
        using var store = new LocalPartitionStore(nodeId);

        // Reject file exceeding MaxScanFileBytes
        using (var tinyExecutor = new TaskExecutor(
            nodeId,
            store,
            new RejectShuffleClient(),
            allowedScanDirectories: [_allowedDir],
            maxScanFileBytes: 16))
        {
            var status = await tinyExecutor.ExecuteTaskAsync(new StageDispatchMessage(
                Guid.NewGuid(), 0, 0, StageOperatorType.Scan, Encoding.UTF8.GetBytes(parquetPath)));
            Assert.Equal(TaskExecutionStatus.Failed, status.Status);
            Assert.Contains("MaxScanFileBytes", status.ErrorMessage, StringComparison.OrdinalIgnoreCase);
        }

        // Allow valid .parquet and .arrow files inside AllowedScanDirectories
        using var okExecutor = new TaskExecutor(
            nodeId,
            store,
            new RejectShuffleClient(),
            allowedScanDirectories: [_allowedDir]);

        var pqStatus = await okExecutor.ExecuteTaskAsync(new StageDispatchMessage(
            Guid.NewGuid(), 0, 0, StageOperatorType.Scan, Encoding.UTF8.GetBytes(new Uri(parquetPath).AbsoluteUri)));
        Assert.Equal(TaskExecutionStatus.Completed, pqStatus.Status);
        Assert.Equal(8UL, pqStatus.OutputRowCount);

        var arrowStatus = await okExecutor.ExecuteTaskAsync(new StageDispatchMessage(
            Guid.NewGuid(), 0, 0, StageOperatorType.Scan, Encoding.UTF8.GetBytes(arrowPath)));
        Assert.Equal(TaskExecutionStatus.Completed, arrowStatus.Status);
        Assert.Equal(3UL, arrowStatus.OutputRowCount);
    }

    private static string WriteSampleParquet(string path, int rowCount)
    {
        using var df = new DataFrame(new ISeries[]
        {
            new Int32Series("id", Enumerable.Range(0, rowCount).ToArray())
        });
        df.WriteParquet(path);
        return path;
    }

    private sealed class RejectShuffleClient : IArrowShuffleClient
    {
        public ValueTask<RefCountedPartitionBuffer> FetchPartitionAsync(
            string hostname,
            ushort port,
            Guid jobId,
            int stageId,
            int partitionId,
            CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Shuffle fetch not expected in scan security tests.");

        public ValueTask<RefCountedPartitionBuffer> FetchPartitionAsync(
            IDuplexPipe pipe,
            Guid jobId,
            int stageId,
            int partitionId,
            CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Shuffle fetch not expected in scan security tests.");

        public ValueTask<ArrowRecordBatch> FetchRecordBatchAsync(
            IDuplexPipe pipe,
            Guid jobId,
            int stageId,
            int partitionId,
            CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Shuffle fetch not expected in scan security tests.");

        public ValueTask<DataFrame> FetchDataFrameAsync(
            IDuplexPipe pipe,
            Guid jobId,
            int stageId,
            int partitionId,
            CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Shuffle fetch not expected in scan security tests.");

        public ValueTask<RefCountedPartitionBuffer> FetchRemotePartitionAsync(
            Guid producerNodeId,
            Guid jobId,
            int stageId,
            int partitionId,
            CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("Shuffle fetch not expected in scan security tests.");

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        public void Dispose() { }
    }
}
