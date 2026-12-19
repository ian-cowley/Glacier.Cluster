namespace Glacier.Cluster.Worker;

using System;
using System.Net;
using System.Text.Json.Serialization;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Security;
using Glacier.Cluster.Shuffle;

public sealed class ClusterWorkerOptions
{
    [JsonIgnore]
    public EndPoint CoordinatorEndPoint { get; init; } = new IPEndPoint(IPAddress.Loopback, 9000);
    public Guid? NodeId { get; init; }
    public ushort ShufflePort { get; init; } = 0; // 0 = dynamic ephemeral port
    public string Hostname { get; init; } = Environment.MachineName;
    public string ClusterSecret { get; init; } = string.Empty;
    public bool RequireEncryptedTransport { get; init; }
    public ClusterSecretKdfMode SecretKdfMode { get; init; } = ClusterSecretKdfMode.Argon2idPrecomputed;
    [JsonIgnore]
    public PqcTransportOptions? TransportOptions { get; init; }
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromMilliseconds(500);
    public int MaxConcurrentTasks { get; init; } = 0; // 0 = logical core count
    public string SpillDirectory { get; init; } = string.Empty;

    /// <summary>
    /// Explicit allowlist of canonical local directories from which <see cref="TaskExecutor"/> may read
    /// scan files (<c>file://</c> or local paths). Empty by default (denies arbitrary remote file scans).
    /// </summary>
    public string[] AllowedScanDirectories { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Maximum allowed byte size of a single local file read by <see cref="TaskExecutor"/>.
    /// Defaults to 256 MiB.
    /// </summary>
    public long MaxScanFileBytes { get; init; } = 256L * 1024L * 1024L;

    /// <summary>
    /// Optional explicit hardware profile override. If null, probes local machine hardware.
    /// </summary>
    public NodeHardwareProfile? HardwareProfile { get; init; }

    /// <summary>
    /// If true, does not bind physical TCP socket listener for ArrowShuffleServer.
    /// Enables in-process duplex pipe operation for 4-to-64 node simulator.
    /// </summary>
    public bool DisableSocketListener { get; init; }

    /// <summary>
    /// Optional custom shuffle client (e.g. backed by InMemoryShuffleBus or FaultInjectingShuffleClient).
    /// </summary>
    [JsonIgnore]
    public IArrowShuffleClient? ShuffleClient { get; init; }
}
