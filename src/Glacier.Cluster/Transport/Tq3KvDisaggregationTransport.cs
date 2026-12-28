namespace Glacier.Cluster.Transport;

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Protocol;

/// <summary>
/// Flags carried by a <see cref="Tq3KvLayerHeader"/> wire chunk.
/// </summary>
[Flags]
public enum Tq3KvChunkFlags : byte
{
    None = 0,
    Pipelined = 1 << 0,
    LastLayer = 1 << 1,
    NativeVramLayout = 1 << 2
}

/// <summary>
/// Exactly 32-byte Little-Endian wire header describing a single layer of packed TQ3 3-bit KV cache.
/// Slot layout matches <c>gemma4_tq3_pack.comp</c>: <c>(3 * HeadDim / 8 + 8)</c> bytes per (pos, kv_head)
/// for K and V separately (<c>208 B/layer/tok</c> at <c>HeadDim=256, KvHeads=1</c>; <c>5,200 B/tok</c> across 25 layers).
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 32)]
public readonly struct Tq3KvLayerHeader : IEquatable<Tq3KvLayerHeader>
{
    public const uint LayerMagic = 0x5451334B; // "TQ3K"
    public const int HeaderSize = 32;

    public readonly uint Magic;             // 0..3   (4B)
    public readonly ulong SequenceId;       // 4..11  (8B)
    public readonly ushort LayerIndex;      // 12..13 (2B)
    public readonly ushort TotalLayers;     // 14..15 (2B)
    public readonly int PromptTokens;       // 16..19 (4B)
    public readonly ushort HeadDim;         // 20..21 (2B)
    public readonly ushort KvHeads;         // 22..23 (2B)
    public readonly int ChunkByteLength;    // 24..27 (4B)
    public readonly byte Flags;             // 28     (1B)
    public readonly byte Reserved0;         // 29     (1B)
    public readonly ushort Reserved1;       // 30..31 (2B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Tq3KvLayerHeader(
        ulong sequenceId,
        ushort layerIndex,
        ushort totalLayers,
        int promptTokens,
        ushort headDim,
        ushort kvHeads,
        int chunkByteLength,
        Tq3KvChunkFlags flags = Tq3KvChunkFlags.Pipelined | Tq3KvChunkFlags.NativeVramLayout)
    {
        Magic = LayerMagic;
        SequenceId = sequenceId;
        LayerIndex = layerIndex;
        TotalLayers = totalLayers;
        PromptTokens = promptTokens;
        HeadDim = headDim;
        KvHeads = kvHeads;
        ChunkByteLength = chunkByteLength;
        Flags = (byte)flags;
        Reserved0 = 0;
        Reserved1 = 0;
    }

    public Tq3KvChunkFlags TypedFlags => (Tq3KvChunkFlags)Flags;

    /// <summary>
    /// Computes the exact byte footprint of one TQ3 KV layer for <paramref name="promptTokens"/> tokens,
    /// matching <c>gemma4_tq3_pack.comp</c>: <c>2 * KvHeads * (3 * HeadDim / 8 + 8) * promptTokens</c>.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int ComputeLayerBytes(int promptTokens, ushort kvHeads, ushort headDim)
    {
        int slotBytesPerHead = (3 * headDim / 8) + 8; // 104B for D=256
        return checked(promptTokens * kvHeads * 2 * slotBytesPerHead);
    }

    /// <summary>
    /// Computes total TQ3 KV bytes per token across <paramref name="totalLayers"/> layers.
    /// For 25 layers, 1 KV head, HeadDim=256: <c>25 * 208 = 5,200 B/tok</c> (4.92x smaller than FP16).
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int ComputeBytesPerToken(ushort totalLayers, ushort kvHeads, ushort headDim)
    {
        int slotBytesPerHead = (3 * headDim / 8) + 8;
        return checked(totalLayers * kvHeads * 2 * slotBytesPerHead);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < HeaderSize)
            throw new ArgumentException($"Destination too small for Tq3KvLayerHeader ({destination.Length} < {HeaderSize}).", nameof(destination));

        BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(0, 4), Magic);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(4, 8), SequenceId);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(12, 2), LayerIndex);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(14, 2), TotalLayers);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(16, 4), PromptTokens);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(20, 2), HeadDim);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(22, 2), KvHeads);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(24, 4), ChunkByteLength);
        destination[28] = Flags;
        destination[29] = Reserved0;
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(30, 2), Reserved1);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryRead(ReadOnlySpan<byte> source, out Tq3KvLayerHeader header)
    {
        if (source.Length < HeaderSize)
        {
            header = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != LayerMagic)
        {
            header = default;
            return false;
        }

        header = new Tq3KvLayerHeader(
            sequenceId: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(4, 8)),
            layerIndex: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(12, 2)),
            totalLayers: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(14, 2)),
            promptTokens: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(16, 4)),
            headDim: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(20, 2)),
            kvHeads: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(22, 2)),
            chunkByteLength: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(24, 4)),
            flags: (Tq3KvChunkFlags)source[28]);
        return true;
    }

    public bool Equals(Tq3KvLayerHeader other) =>
        Magic == other.Magic && SequenceId == other.SequenceId && LayerIndex == other.LayerIndex &&
        TotalLayers == other.TotalLayers && PromptTokens == other.PromptTokens &&
        HeadDim == other.HeadDim && KvHeads == other.KvHeads &&
        ChunkByteLength == other.ChunkByteLength && Flags == other.Flags;

    public override bool Equals(object? obj) => obj is Tq3KvLayerHeader other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(SequenceId, LayerIndex, TotalLayers, PromptTokens, ChunkByteLength);
    public static bool operator ==(Tq3KvLayerHeader left, Tq3KvLayerHeader right) => left.Equals(right);
    public static bool operator !=(Tq3KvLayerHeader left, Tq3KvLayerHeader right) => !left.Equals(right);
}

/// <summary>
/// Exactly 32-byte Little-Endian acknowledgment returned once all disaggregated TQ3 KV layers are ingested.
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 32)]
public readonly struct Tq3KvAckHeader : IEquatable<Tq3KvAckHeader>
{
    public const uint AckMagic = 0x54513341; // "TQ3A"
    public const int HeaderSize = 32;

    public readonly uint Magic;                // 0..3   (4B)
    public readonly ulong SequenceId;          // 4..11  (8B)
    public readonly ushort LayersReceived;     // 12..13 (2B)
    public readonly ushort StatusFlags;        // 14..15 (2B: 0 = OK)
    public readonly ulong TotalBytesReceived;  // 16..23 (8B)
    public readonly ulong ReceiveElapsedUs;    // 24..31 (8B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Tq3KvAckHeader(
        ulong sequenceId,
        ushort layersReceived,
        ulong totalBytesReceived,
        ulong receiveElapsedUs,
        ushort statusFlags = 0)
    {
        Magic = AckMagic;
        SequenceId = sequenceId;
        LayersReceived = layersReceived;
        StatusFlags = statusFlags;
        TotalBytesReceived = totalBytesReceived;
        ReceiveElapsedUs = receiveElapsedUs;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < HeaderSize)
            throw new ArgumentException($"Destination too small for Tq3KvAckHeader ({destination.Length} < {HeaderSize}).", nameof(destination));

        BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(0, 4), Magic);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(4, 8), SequenceId);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(12, 2), LayersReceived);
        BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(14, 2), StatusFlags);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(16, 8), TotalBytesReceived);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(24, 8), ReceiveElapsedUs);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryRead(ReadOnlySpan<byte> source, out Tq3KvAckHeader header)
    {
        if (source.Length < HeaderSize)
        {
            header = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != AckMagic)
        {
            header = default;
            return false;
        }

        header = new Tq3KvAckHeader(
            sequenceId: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(4, 8)),
            layersReceived: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(12, 2)),
            statusFlags: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(14, 2)),
            totalBytesReceived: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(16, 8)),
            receiveElapsedUs: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(24, 8)));
        return true;
    }

    public bool Equals(Tq3KvAckHeader other) =>
        Magic == other.Magic && SequenceId == other.SequenceId && LayersReceived == other.LayersReceived &&
        StatusFlags == other.StatusFlags && TotalBytesReceived == other.TotalBytesReceived &&
        ReceiveElapsedUs == other.ReceiveElapsedUs;

    public override bool Equals(object? obj) => obj is Tq3KvAckHeader other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(SequenceId, LayersReceived, TotalBytesReceived, ReceiveElapsedUs);
    public static bool operator ==(Tq3KvAckHeader left, Tq3KvAckHeader right) => left.Equals(right);
    public static bool operator !=(Tq3KvAckHeader left, Tq3KvAckHeader right) => !left.Equals(right);
}

/// <summary>
/// Routing decision produced by <see cref="Tq3DisaggregationRouterPolicy"/>.
/// </summary>
public readonly record struct Tq3RoutingDecision(
    bool DisaggregateToRemotePeer,
    int BreakEvenPromptTokens,
    double EstimatedLocalPrefillMs,
    double EstimatedDisaggPrefillMs,
    double WireMsPerToken);

/// <summary>
/// Break-even prompt-length router policy for TQ3 3-bit KV disaggregated prefill-decode.
/// Disaggregates prefill to a fast-prefill peer iff <c>promptTokens &gt;= BreakEvenPromptTokens</c>
/// AND the remote peer fits the model weights in VRAM/UMA without spill.
/// </summary>
public sealed class Tq3DisaggregationRouterPolicy
{
    public const int DefaultTq3BytesPerToken = 5200; // 25 layers x 208 B/layer/tok (Gemma 4 26B / Qwen4-35B)

    public double LocalPrefillTokPerSec { get; }
    public double RemotePrefillTokPerSec { get; }
    public double WireBandwidthBytesPerSec { get; }
    public int BytesPerToken { get; }
    public double PackMsPerToken { get; }
    public double FixedSetupOverheadMs { get; }
    public bool LayerPipelined { get; }
    public bool RemoteFitsModelInMemory { get; }

    public Tq3DisaggregationRouterPolicy(
        double localPrefillTokPerSec,
        double remotePrefillTokPerSec,
        double wireBandwidthBytesPerSec,
        int bytesPerToken = DefaultTq3BytesPerToken,
        double packMsPerToken = 0.00696,
        double fixedSetupOverheadMs = 50.0,
        bool layerPipelined = true,
        bool remoteFitsModelInMemory = true)
    {
        if (!double.IsFinite(localPrefillTokPerSec) || localPrefillTokPerSec <= 0)
            throw new ArgumentOutOfRangeException(nameof(localPrefillTokPerSec));
        if (!double.IsFinite(remotePrefillTokPerSec) || remotePrefillTokPerSec <= 0)
            throw new ArgumentOutOfRangeException(nameof(remotePrefillTokPerSec));
        if (!double.IsFinite(wireBandwidthBytesPerSec) || wireBandwidthBytesPerSec <= 0)
            throw new ArgumentOutOfRangeException(nameof(wireBandwidthBytesPerSec));
        ArgumentOutOfRangeException.ThrowIfLessThan(bytesPerToken, 1);
        if (!double.IsFinite(packMsPerToken) || packMsPerToken < 0)
            throw new ArgumentOutOfRangeException(nameof(packMsPerToken));
        if (!double.IsFinite(fixedSetupOverheadMs) || fixedSetupOverheadMs < 0)
            throw new ArgumentOutOfRangeException(nameof(fixedSetupOverheadMs));

        LocalPrefillTokPerSec = localPrefillTokPerSec;
        RemotePrefillTokPerSec = remotePrefillTokPerSec;
        WireBandwidthBytesPerSec = wireBandwidthBytesPerSec;
        BytesPerToken = bytesPerToken;
        PackMsPerToken = packMsPerToken;
        FixedSetupOverheadMs = fixedSetupOverheadMs;
        LayerPipelined = layerPipelined;
        RemoteFitsModelInMemory = remoteFitsModelInMemory;
    }

    /// <summary>
    /// Computes the exact break-even prompt token count above which shipping TQ3 KV from the fast-prefill
    /// peer beats local prefill. Returns <see cref="int.MaxValue"/> if disaggregation never wins.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int ComputeBreakEvenPromptTokens()
    {
        if (!RemoteFitsModelInMemory)
            return int.MaxValue;

        double localMsPerTok = 1000.0 / LocalPrefillTokPerSec;
        double remoteMsPerTok = 1000.0 / RemotePrefillTokPerSec;
        double wireMsPerTok = (BytesPerToken / WireBandwidthBytesPerSec) * 1000.0;

        double disaggMsPerTok = LayerPipelined
            ? Math.Max(remoteMsPerTok, PackMsPerToken + wireMsPerTok)
            : remoteMsPerTok + PackMsPerToken + wireMsPerTok;

        double savingsPerTok = localMsPerTok - disaggMsPerTok;
        if (savingsPerTok <= 1e-9)
            return int.MaxValue;

        if (FixedSetupOverheadMs <= 0.0)
            return 1;

        double rawTokens = FixedSetupOverheadMs / savingsPerTok;
        if (rawTokens >= int.MaxValue)
            return int.MaxValue;

        return Math.Max(1, (int)Math.Ceiling(rawTokens));
    }

    /// <summary>
    /// Evaluates whether <paramref name="promptTokens"/> should be routed to the fast-prefill peer.
    /// Zero heap allocations.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Tq3RoutingDecision Evaluate(int promptTokens)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(promptTokens, 0);

        int breakEven = ComputeBreakEvenPromptTokens();
        double localMsPerTok = 1000.0 / LocalPrefillTokPerSec;
        double remoteMsPerTok = 1000.0 / RemotePrefillTokPerSec;
        double wireMsPerTok = (BytesPerToken / WireBandwidthBytesPerSec) * 1000.0;
        double disaggMsPerTok = LayerPipelined
            ? Math.Max(remoteMsPerTok, PackMsPerToken + wireMsPerTok)
            : remoteMsPerTok + PackMsPerToken + wireMsPerTok;

        double estLocalMs = promptTokens * localMsPerTok;
        double estDisaggMs = FixedSetupOverheadMs + (promptTokens * disaggMsPerTok);
        bool disaggregate = breakEven != int.MaxValue && promptTokens >= breakEven;

        return new Tq3RoutingDecision(
            DisaggregateToRemotePeer: disaggregate,
            BreakEvenPromptTokens: breakEven,
            EstimatedLocalPrefillMs: estLocalMs,
            EstimatedDisaggPrefillMs: estDisaggMs,
            WireMsPerToken: wireMsPerTok);
    }
}

/// <summary>
/// Telemetry returned by <see cref="Tq3KvDisaggregationTransport"/> after completing a pipelined KV transfer.
/// </summary>
public readonly record struct Tq3KvTransferMetrics(
    ushort LayersTransferred,
    ulong TotalPayloadBytes,
    double WallElapsedMs,
    double ThroughputMiBPerSec,
    ulong RemoteReceiveElapsedUs);

/// <summary>
/// High-throughput, layer-pipelined TCP_NODELAY wire transport for TQ3 3-bit KV cache disaggregation.
/// Uses double-buffered pinned slabs so layer L+1 is packed concurrently while layer L transits the LAN socket,
/// with IEEE 802.3 CRC32 verification on every layer chunk and zero per-token heap allocations.
/// </summary>
public sealed class Tq3KvDisaggregationTransport
{
    public const int CombinedHeaderSize = ClusterFrameHeader.HeaderSize + Tq3KvLayerHeader.HeaderSize; // 64B
    public const int AckFrameSize = ClusterFrameHeader.HeaderSize + Tq3KvAckHeader.HeaderSize;         // 64B
    public const int MaxLayerChunkBytes = 64 * 1024 * 1024; // 64 MiB safety cap per layer

    /// <summary>
    /// Streams <paramref name="totalLayers"/> TQ3 KV layers using double-buffered layer pipelining:
    /// while layer <c>l</c> is being transmitted over <paramref name="socket"/>, <paramref name="packLayer"/>
    /// fills layer <c>l + 1</c> into the alternate slab concurrently.
    /// </summary>
    public static async ValueTask<Tq3KvTransferMetrics> SendLayersPipelinedAsync(
        Socket socket,
        ulong sequenceId,
        ushort totalLayers,
        int promptTokens,
        ushort kvHeads,
        ushort headDim,
        Action<int, Memory<byte>> packLayer,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        ArgumentNullException.ThrowIfNull(packLayer);
        ArgumentOutOfRangeException.ThrowIfLessThan(totalLayers, (ushort)1);
        ArgumentOutOfRangeException.ThrowIfLessThan(promptTokens, 1);

        int layerBytes = Tq3KvLayerHeader.ComputeLayerBytes(promptTokens, kvHeads, headDim);
        if (layerBytes > MaxLayerChunkBytes)
            throw new InvalidDataException($"TQ3 layer byte size ({layerBytes}) exceeds max allowed ({MaxLayerChunkBytes}).");

        int frameLen = CombinedHeaderSize + layerBytes;
        byte[] slabA = ArrayPool<byte>.Shared.Rent(frameLen);
        byte[] slabB = ArrayPool<byte>.Shared.Rent(frameLen);
        byte[] ackBuf = ArrayPool<byte>.Shared.Rent(AckFrameSize);

        Task? nextPackTask = null;
        try
        {
            long t0 = Stopwatch.GetTimestamp();

            // Prime layer 0 synchronously into slabA
            PrepareLayerFrame(slabA, sequenceId, 0, totalLayers, promptTokens, kvHeads, headDim, layerBytes, packLayer);

            for (ushort l = 0; l < totalLayers; l++)
            {
                byte[] currentSlab = (l & 1) == 0 ? slabA : slabB;
                byte[] nextSlab = (l & 1) == 0 ? slabB : slabA;

                // Start packing layer l+1 concurrently while sending layer l over TCP!
                if (l + 1 < totalLayers)
                {
                    ushort nextLayer = (ushort)(l + 1);
                    nextPackTask = Task.Run(
                        () => PrepareLayerFrame(nextSlab, sequenceId, nextLayer, totalLayers, promptTokens, kvHeads, headDim, layerBytes, packLayer),
                        cancellationToken);
                }
                else
                {
                    nextPackTask = null;
                }

                await SendExactAsync(socket, currentSlab.AsMemory(0, frameLen), cancellationToken).ConfigureAwait(false);

                if (nextPackTask != null)
                {
                    await nextPackTask.ConfigureAwait(false);
                    nextPackTask = null;
                }
            }

            // Await 64-byte Tq3KvAck frame
            bool ackRead = await ReceiveExactAsync(socket, ackBuf.AsMemory(0, AckFrameSize), cancellationToken).ConfigureAwait(false);
            if (!ackRead)
                throw new EndOfStreamException("Peer closed socket before returning Tq3KvAck.");

            if (!TryReadAckFrame(ackBuf.AsSpan(0, AckFrameSize), out ClusterFrameHeader ackFrameHdr, out Tq3KvAckHeader ackHdr) ||
                ackHdr.SequenceId != sequenceId ||
                ackHdr.LayersReceived != totalLayers ||
                ackHdr.StatusFlags != 0)
            {
                throw new InvalidDataException($"Invalid or failed Tq3KvAck for sequence {sequenceId}.");
            }

            double wallMs = (Stopwatch.GetTimestamp() - t0) * 1000.0 / Stopwatch.Frequency;
            ulong totalBytes = (ulong)totalLayers * (ulong)layerBytes;
            double mibPerSec = wallMs > 0 ? (totalBytes / (1024.0 * 1024.0)) / (wallMs / 1000.0) : 0.0;

            return new Tq3KvTransferMetrics(
                LayersTransferred: totalLayers,
                TotalPayloadBytes: totalBytes,
                WallElapsedMs: wallMs,
                ThroughputMiBPerSec: mibPerSec,
                RemoteReceiveElapsedUs: ackHdr.ReceiveElapsedUs);
        }
        finally
        {
            if (nextPackTask != null)
            {
                try { await nextPackTask.ConfigureAwait(false); } catch { }
            }
            ArrayPool<byte>.Shared.Return(slabA);
            ArrayPool<byte>.Shared.Return(slabB);
            ArrayPool<byte>.Shared.Return(ackBuf);
        }
    }

    /// <summary>
    /// Receives all layer-pipelined TQ3 KV chunks, verifies each chunk's IEEE 802.3 CRC32,
    /// invokes <paramref name="onLayerReceived"/> concurrently on the alternate slab while receiving the next layer,
    /// and returns a 64-byte CRC32-verified <see cref="Tq3KvAckHeader"/> frame.
    /// </summary>
    public static async ValueTask<Tq3KvTransferMetrics> ReceiveLayersPipelinedAsync(
        Socket socket,
        Action<Tq3KvLayerHeader, ReadOnlyMemory<byte>> onLayerReceived,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        ArgumentNullException.ThrowIfNull(onLayerReceived);

        byte[] hdrBuf = ArrayPool<byte>.Shared.Rent(CombinedHeaderSize);
        byte[] ackBuf = ArrayPool<byte>.Shared.Rent(AckFrameSize);
        byte[]? slabA = null;
        byte[]? slabB = null;
        Task? consumeTaskA = null;
        Task? consumeTaskB = null;

        try
        {
            long t0 = Stopwatch.GetTimestamp();
            ushort expectedLayers = 0;
            ulong sequenceId = 0;
            ulong totalPayloadBytes = 0;
            ushort receivedLayers = 0;

            while (true)
            {
                bool gotHdr = await ReceiveExactAsync(socket, hdrBuf.AsMemory(0, CombinedHeaderSize), cancellationToken).ConfigureAwait(false);
                if (!gotHdr)
                    throw new EndOfStreamException("Peer closed socket mid-TQ3 KV stream.");

                ClusterFrameHeader clusterHdr = ClusterFrameHeader.ReadFrom(hdrBuf.AsSpan(0, ClusterFrameHeader.HeaderSize));
                if (clusterHdr.MessageType != ClusterMessageType.Tq3KvLayerChunk ||
                    clusterHdr.PayloadLength < Tq3KvLayerHeader.HeaderSize)
                {
                    throw new InvalidDataException($"Unexpected cluster frame header during TQ3 KV receive: {clusterHdr}");
                }

                if (!Tq3KvLayerHeader.TryRead(hdrBuf.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize), out Tq3KvLayerHeader layerHdr))
                    throw new InvalidDataException("Invalid Tq3KvLayerHeader magic.");

                if (layerHdr.TotalLayers == 0 ||
                    layerHdr.ChunkByteLength < 0 ||
                    layerHdr.ChunkByteLength > MaxLayerChunkBytes ||
                    clusterHdr.PayloadLength != (ulong)(Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength))
                {
                    throw new InvalidDataException($"Corrupt TQ3 layer chunk header: totalLayers={layerHdr.TotalLayers}, len={layerHdr.ChunkByteLength}.");
                }

                if (receivedLayers == 0)
                {
                    if (layerHdr.LayerIndex != 0)
                        throw new InvalidDataException($"TQ3 KV stream must start at layer 0, got layer {layerHdr.LayerIndex}.");

                    expectedLayers = layerHdr.TotalLayers;
                    sequenceId = layerHdr.SequenceId;
                    slabA = ArrayPool<byte>.Shared.Rent(Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength);
                    slabB = ArrayPool<byte>.Shared.Rent(Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength);
                }
                else if (layerHdr.SequenceId != sequenceId || layerHdr.LayerIndex != receivedLayers)
                {
                    throw new InvalidDataException($"Out-of-order or mismatched TQ3 layer: expected seq={sequenceId} layer={receivedLayers}, got seq={layerHdr.SequenceId} layer={layerHdr.LayerIndex}.");
                }

                // True double-buffered overlap: await ONLY the prior consumer on THIS slab so the alternate slab runs concurrently!
                bool useA = (receivedLayers & 1) == 0;
                if (useA && consumeTaskA != null)
                {
                    await consumeTaskA.ConfigureAwait(false);
                    consumeTaskA = null;
                }
                else if (!useA && consumeTaskB != null)
                {
                    await consumeTaskB.ConfigureAwait(false);
                    consumeTaskB = null;
                }

                byte[] activeSlab = useA ? slabA! : slabB!;
                if (activeSlab.Length < Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength)
                {
                    ArrayPool<byte>.Shared.Return(activeSlab);
                    activeSlab = ArrayPool<byte>.Shared.Rent(Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength);
                    if (useA) slabA = activeSlab; else slabB = activeSlab;
                }

                Buffer.BlockCopy(hdrBuf, ClusterFrameHeader.HeaderSize, activeSlab, 0, Tq3KvLayerHeader.HeaderSize);
                bool gotBody = await ReceiveExactAsync(
                    socket,
                    activeSlab.AsMemory(Tq3KvLayerHeader.HeaderSize, layerHdr.ChunkByteLength),
                    cancellationToken).ConfigureAwait(false);
                if (!gotBody)
                    throw new EndOfStreamException("Peer closed socket mid-TQ3 layer payload.");

                uint actualCrc = ClusterCrc32.Compute(activeSlab.AsSpan(0, Tq3KvLayerHeader.HeaderSize + layerHdr.ChunkByteLength));
                if (actualCrc != clusterHdr.PayloadCrc32)
                    throw new InvalidDataException($"TQ3 layer {layerHdr.LayerIndex} CRC32 mismatch: expected 0x{clusterHdr.PayloadCrc32:X8}, got 0x{actualCrc:X8}.");

                totalPayloadBytes += (ulong)layerHdr.ChunkByteLength;
                receivedLayers++;

                Tq3KvLayerHeader capturedHdr = layerHdr;
                ReadOnlyMemory<byte> capturedPayload = activeSlab.AsMemory(Tq3KvLayerHeader.HeaderSize, layerHdr.ChunkByteLength);
                Task t = Task.Run(() => onLayerReceived(capturedHdr, capturedPayload), cancellationToken);
                if (useA) consumeTaskA = t; else consumeTaskB = t;

                bool isLastFlag = (layerHdr.TypedFlags & Tq3KvChunkFlags.LastLayer) != 0;
                if (isLastFlag && receivedLayers < expectedLayers)
                    throw new InvalidDataException($"Truncated TQ3 KV stream: LastLayer flag set at layer {receivedLayers}/{expectedLayers}.");

                if (receivedLayers >= expectedLayers)
                    break;
            }

            if (consumeTaskA != null) { await consumeTaskA.ConfigureAwait(false); consumeTaskA = null; }
            if (consumeTaskB != null) { await consumeTaskB.ConfigureAwait(false); consumeTaskB = null; }

            ulong elapsedUs = (ulong)((Stopwatch.GetTimestamp() - t0) * 1_000_000.0 / Stopwatch.Frequency);
            var ack = new Tq3KvAckHeader(sequenceId, receivedLayers, totalPayloadBytes, elapsedUs, statusFlags: 0);
            WriteAckFrame(ackBuf.AsSpan(0, AckFrameSize), sequenceId, in ack);
            await SendExactAsync(socket, ackBuf.AsMemory(0, AckFrameSize), cancellationToken).ConfigureAwait(false);

            double wallMs = elapsedUs / 1000.0;
            double mibPerSec = wallMs > 0 ? (totalPayloadBytes / (1024.0 * 1024.0)) / (wallMs / 1000.0) : 0.0;
            return new Tq3KvTransferMetrics(receivedLayers, totalPayloadBytes, wallMs, mibPerSec, elapsedUs);
        }
        finally
        {
            if (consumeTaskA != null) { try { await consumeTaskA.ConfigureAwait(false); } catch { } }
            if (consumeTaskB != null) { try { await consumeTaskB.ConfigureAwait(false); } catch { } }
            ArrayPool<byte>.Shared.Return(hdrBuf);
            ArrayPool<byte>.Shared.Return(ackBuf);
            if (slabA != null) ArrayPool<byte>.Shared.Return(slabA);
            if (slabB != null) ArrayPool<byte>.Shared.Return(slabB);
        }
    }

    private static void PrepareLayerFrame(
        byte[] slab,
        ulong sequenceId,
        ushort layerIndex,
        ushort totalLayers,
        int promptTokens,
        ushort kvHeads,
        ushort headDim,
        int layerBytes,
        Action<int, Memory<byte>> packLayer)
    {
        Tq3KvChunkFlags flags = Tq3KvChunkFlags.Pipelined | Tq3KvChunkFlags.NativeVramLayout;
        if (layerIndex == totalLayers - 1)
            flags |= Tq3KvChunkFlags.LastLayer;

        var layerHdr = new Tq3KvLayerHeader(sequenceId, layerIndex, totalLayers, promptTokens, headDim, kvHeads, layerBytes, flags);
        layerHdr.WriteTo(slab.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize));
        packLayer(layerIndex, slab.AsMemory(CombinedHeaderSize, layerBytes));

        int bodyLen = Tq3KvLayerHeader.HeaderSize + layerBytes;
        uint crc = ClusterCrc32.Compute(slab.AsSpan(ClusterFrameHeader.HeaderSize, bodyLen));
        var clusterHdr = new ClusterFrameHeader(
            messageType: ClusterMessageType.Tq3KvLayerChunk,
            correlationId: sequenceId ^ ((ulong)layerIndex << 48),
            payloadLength: (ulong)bodyLen,
            crc32: crc,
            flags: (byte)ClusterFrameFlags.None);
        clusterHdr.WriteTo(slab.AsSpan(0, ClusterFrameHeader.HeaderSize));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteAckFrame(Span<byte> destination, ulong correlationId, in Tq3KvAckHeader ack)
    {
        if (destination.Length < AckFrameSize)
            throw new ArgumentException($"Destination too small for Tq3KvAck frame ({destination.Length} < {AckFrameSize}).", nameof(destination));

        Span<byte> body = destination.Slice(ClusterFrameHeader.HeaderSize, Tq3KvAckHeader.HeaderSize);
        ack.WriteTo(body);
        uint crc = ClusterCrc32.Compute(body);
        var clusterHdr = new ClusterFrameHeader(
            messageType: ClusterMessageType.Tq3KvAck,
            correlationId: correlationId,
            payloadLength: Tq3KvAckHeader.HeaderSize,
            crc32: crc,
            flags: (byte)ClusterFrameFlags.None);
        clusterHdr.WriteTo(destination.Slice(0, ClusterFrameHeader.HeaderSize));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryReadAckFrame(ReadOnlySpan<byte> source, out ClusterFrameHeader clusterHdr, out Tq3KvAckHeader ack)
    {
        if (source.Length < AckFrameSize)
        {
            clusterHdr = default;
            ack = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != ClusterFrameHeader.MagicConstant)
        {
            clusterHdr = default;
            ack = default;
            return false;
        }

        clusterHdr = ClusterFrameHeader.ReadFrom(source.Slice(0, ClusterFrameHeader.HeaderSize));
        if (clusterHdr.MessageType != ClusterMessageType.Tq3KvAck || clusterHdr.PayloadLength != Tq3KvAckHeader.HeaderSize)
        {
            ack = default;
            return false;
        }

        ReadOnlySpan<byte> body = source.Slice(ClusterFrameHeader.HeaderSize, Tq3KvAckHeader.HeaderSize);
        if (ClusterCrc32.Compute(body) != clusterHdr.PayloadCrc32)
        {
            ack = default;
            return false;
        }

        return Tq3KvAckHeader.TryRead(body, out ack);
    }

    private static async ValueTask SendExactAsync(Socket socket, ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        int sent = 0;
        while (sent < data.Length)
        {
            int r = await socket.SendAsync(data.Slice(sent), SocketFlags.None, ct).ConfigureAwait(false);
            if (r <= 0) throw new SocketException((int)SocketError.ConnectionReset);
            sent += r;
        }
    }

    private static async ValueTask<bool> ReceiveExactAsync(Socket socket, Memory<byte> target, CancellationToken ct)
    {
        int got = 0;
        while (got < target.Length)
        {
            int r = await socket.ReceiveAsync(target.Slice(got), SocketFlags.None, ct).ConfigureAwait(false);
            if (r <= 0) return false;
            got += r;
        }
        return true;
    }
}
