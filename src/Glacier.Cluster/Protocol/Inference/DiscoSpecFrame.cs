namespace Glacier.Cluster.Protocol.Inference;

using System;
using System.Buffers.Binary;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Protocol;

/// <summary>
/// Semantic delimiter zone tracked by <see cref="Glacier.Cluster.Inference.Pipeline.JuDiDivergenceGate"/>.
/// </summary>
public enum JuDiSpanZone : byte
{
    /// <summary>Free-form prose or &lt;think&gt; reasoning span where opt-in JuDi relaxation is permitted.</summary>
    ThinkProse = 0,

    /// <summary>Markdown fenced code block (``` ... ```): strict EXACT_MATCH enforced.</summary>
    CodeFence = 1,

    /// <summary>Agentic &lt;tool_call&gt;...&lt;/tool_call&gt; span: strict EXACT_MATCH enforced.</summary>
    ToolCall = 2,

    /// <summary>Structured JSON object/array span ({...} / [...]): strict EXACT_MATCH enforced.</summary>
    JsonStructured = 3
}

/// <summary>
/// Wire flags for 128-byte DISCO speculative draft frames.
/// </summary>
[Flags]
public enum DiscoDraftFlags : byte
{
    None = 0,
    FromSaguaroCache = 1 << 0,
    JuDiOptIn = 1 << 1,
    FinalStep = 1 << 2
}

/// <summary>
/// Exactly 32-byte Little-Endian header for a DISCO speculative draft frame.
/// Combined with <see cref="ClusterFrameHeader"/> (32 B) + <see cref="DiscoDraftPayload"/> (64 B) = 128 B total wire frame.
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 32)]
public readonly struct DiscoDraftHeader : IEquatable<DiscoDraftHeader>
{
    public const uint DraftMagic = 0x44534344; // "DSCD"
    public const int HeaderSize = 32;

    public readonly uint Magic;             // 0..3   (4B)
    public readonly ulong SequenceId;       // 4..11  (8B)
    public readonly int SeqPos;             // 12..15 (4B)
    public readonly byte DraftCount;        // 16     (1B: 1..4)
    public readonly byte ZoneFlags;         // 17     (1B: JuDiSpanZone)
    public readonly byte FanoutBudget;      // 18     (1B: Saguaro B)
    public readonly byte Flags;             // 19     (1B: DiscoDraftFlags)
    public readonly int BranchId;           // 20..23 (4B)
    public readonly long TimestampTicks;    // 24..31 (8B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DiscoDraftHeader(
        ulong sequenceId,
        int seqPos,
        byte draftCount,
        JuDiSpanZone zone = JuDiSpanZone.ThinkProse,
        byte fanoutBudget = 0,
        DiscoDraftFlags flags = DiscoDraftFlags.None,
        int branchId = 0,
        long timestampTicks = 0)
    {
        Magic = DraftMagic;
        SequenceId = sequenceId;
        SeqPos = seqPos;
        DraftCount = draftCount;
        ZoneFlags = (byte)zone;
        FanoutBudget = fanoutBudget;
        Flags = (byte)flags;
        BranchId = branchId;
        TimestampTicks = timestampTicks;
    }

    public JuDiSpanZone TypedZone => (JuDiSpanZone)ZoneFlags;
    public DiscoDraftFlags TypedFlags => (DiscoDraftFlags)Flags;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < HeaderSize)
            ThrowBufferTooSmall(nameof(destination), HeaderSize, destination.Length);

        BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(0, 4), Magic);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(4, 8), SequenceId);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(12, 4), SeqPos);
        destination[16] = DraftCount;
        destination[17] = ZoneFlags;
        destination[18] = FanoutBudget;
        destination[19] = Flags;
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(20, 4), BranchId);
        BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(24, 8), TimestampTicks);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryRead(ReadOnlySpan<byte> source, out DiscoDraftHeader header)
    {
        if (source.Length < HeaderSize)
        {
            header = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != DraftMagic)
        {
            header = default;
            return false;
        }

        header = new DiscoDraftHeader(
            sequenceId: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(4, 8)),
            seqPos: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(12, 4)),
            draftCount: source[16],
            zone: (JuDiSpanZone)source[17],
            fanoutBudget: source[18],
            flags: (DiscoDraftFlags)source[19],
            branchId: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(20, 4)),
            timestampTicks: BinaryPrimitives.ReadInt64LittleEndian(source.Slice(24, 8)));
        return true;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowBufferTooSmall(string paramName, int required, int actual) =>
        throw new ArgumentException($"Buffer too small: required {required} B, got {actual} B.", paramName);

    public bool Equals(DiscoDraftHeader other) =>
        Magic == other.Magic && SequenceId == other.SequenceId && SeqPos == other.SeqPos &&
        DraftCount == other.DraftCount && ZoneFlags == other.ZoneFlags &&
        FanoutBudget == other.FanoutBudget && Flags == other.Flags &&
        BranchId == other.BranchId && TimestampTicks == other.TimestampTicks;

    public override bool Equals(object? obj) => obj is DiscoDraftHeader other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(SequenceId, SeqPos, DraftCount, BranchId, TimestampTicks);
    public static bool operator ==(DiscoDraftHeader left, DiscoDraftHeader right) => left.Equals(right);
    public static bool operator !=(DiscoDraftHeader left, DiscoDraftHeader right) => !left.Equals(right);
}

/// <summary>
/// Exactly 64-byte DISCO draft payload carrying up to 4 candidate token IDs, their scalar draft probabilities,
/// and their runner-up alternative token IDs/probabilities (used for zero-peek Saguaro rejection branches).
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 64)]
public readonly struct DiscoDraftPayload : IEquatable<DiscoDraftPayload>
{
    public const int PayloadSize = 64;
    public const int MaxDraftTokens = 4;

    public readonly int Token0, Token1, Token2, Token3;             // 0..15  (16B)
    public readonly float Prob0, Prob1, Prob2, Prob3;               // 16..31 (16B)
    public readonly int AltToken0, AltToken1, AltToken2, AltToken3; // 32..47 (16B)
    public readonly float AltProb0, AltProb1, AltProb2, AltProb3;   // 48..63 (16B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DiscoDraftPayload(
        int token0, int token1, int token2, int token3,
        float prob0, float prob1, float prob2, float prob3,
        int altToken0 = -1, int altToken1 = -1, int altToken2 = -1, int altToken3 = -1,
        float altProb0 = 0f, float altProb1 = 0f, float altProb2 = 0f, float altProb3 = 0f)
    {
        Token0 = token0; Token1 = token1; Token2 = token2; Token3 = token3;
        Prob0 = prob0; Prob1 = prob1; Prob2 = prob2; Prob3 = prob3;
        AltToken0 = altToken0; AltToken1 = altToken1; AltToken2 = altToken2; AltToken3 = altToken3;
        AltProb0 = altProb0; AltProb1 = altProb1; AltProb2 = altProb2; AltProb3 = altProb3;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public int GetToken(int index) => index switch
    {
        0 => Token0,
        1 => Token1,
        2 => Token2,
        3 => Token3,
        _ => throw new ArgumentOutOfRangeException(nameof(index))
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public float GetProb(int index) => index switch
    {
        0 => Prob0,
        1 => Prob1,
        2 => Prob2,
        3 => Prob3,
        _ => throw new ArgumentOutOfRangeException(nameof(index))
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < PayloadSize)
            throw new ArgumentException($"Destination too small for DiscoDraftPayload ({destination.Length} < {PayloadSize}).", nameof(destination));

        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(0, 4), Token0);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(4, 4), Token1);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(8, 4), Token2);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(12, 4), Token3);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(16, 4), Prob0);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(20, 4), Prob1);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(24, 4), Prob2);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(28, 4), Prob3);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(32, 4), AltToken0);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(36, 4), AltToken1);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(40, 4), AltToken2);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(44, 4), AltToken3);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(48, 4), AltProb0);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(52, 4), AltProb1);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(56, 4), AltProb2);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(60, 4), AltProb3);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static DiscoDraftPayload ReadFrom(ReadOnlySpan<byte> source)
    {
        if (source.Length < PayloadSize)
            throw new ArgumentException($"Source too small for DiscoDraftPayload ({source.Length} < {PayloadSize}).", nameof(source));

        return new DiscoDraftPayload(
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(0, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(4, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(8, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(12, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(16, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(20, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(24, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(28, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(32, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(36, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(40, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(44, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(48, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(52, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(56, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(60, 4)));
    }

    public bool Equals(DiscoDraftPayload other) =>
        Token0 == other.Token0 && Token1 == other.Token1 && Token2 == other.Token2 && Token3 == other.Token3 &&
        Prob0.Equals(other.Prob0) && Prob1.Equals(other.Prob1) && Prob2.Equals(other.Prob2) && Prob3.Equals(other.Prob3) &&
        AltToken0 == other.AltToken0 && AltToken1 == other.AltToken1 && AltToken2 == other.AltToken2 && AltToken3 == other.AltToken3 &&
        AltProb0.Equals(other.AltProb0) && AltProb1.Equals(other.AltProb1) && AltProb2.Equals(other.AltProb2) && AltProb3.Equals(other.AltProb3);

    public override bool Equals(object? obj) => obj is DiscoDraftPayload other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(Token0, Token1, Token2, Token3, Prob0, Prob1, Prob2, Prob3);
    public static bool operator ==(DiscoDraftPayload left, DiscoDraftPayload right) => left.Equals(right);
    public static bool operator !=(DiscoDraftPayload left, DiscoDraftPayload right) => !left.Equals(right);
}

/// <summary>
/// Exactly 32-byte Little-Endian header for a DISCO speculative verification response frame.
/// Combined with <see cref="ClusterFrameHeader"/> (32 B) + <see cref="DiscoVerifyPayload"/> (64 B) = 128 B total wire frame.
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 32)]
public readonly struct DiscoVerifyHeader : IEquatable<DiscoVerifyHeader>
{
    public const uint VerifyMagic = 0x44534356; // "DSCV"
    public const int HeaderSize = 32;

    public readonly uint Magic;                 // 0..3   (4B)
    public readonly ulong SequenceId;           // 4..11  (8B)
    public readonly int NewSeqPos;              // 12..15 (4B)
    public readonly byte AcceptedCount;         // 16     (1B: 0..4)
    public readonly byte ExactAcceptedCount;    // 17     (1B: 0..4)
    public readonly byte JuDiAcceptedCount;     // 18     (1B: 0..4)
    public readonly byte ZoneCode;              // 19     (1B: JuDiSpanZone)
    public readonly int BonusTokenId;           // 20..23 (4B)
    public readonly ulong VerifyComputeUs;      // 24..31 (8B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DiscoVerifyHeader(
        ulong sequenceId,
        int newSeqPos,
        byte acceptedCount,
        byte exactAcceptedCount,
        byte judiAcceptedCount,
        JuDiSpanZone zone,
        int bonusTokenId,
        ulong verifyComputeUs)
    {
        Magic = VerifyMagic;
        SequenceId = sequenceId;
        NewSeqPos = newSeqPos;
        AcceptedCount = acceptedCount;
        ExactAcceptedCount = exactAcceptedCount;
        JuDiAcceptedCount = judiAcceptedCount;
        ZoneCode = (byte)zone;
        BonusTokenId = bonusTokenId;
        VerifyComputeUs = verifyComputeUs;
    }

    public JuDiSpanZone TypedZone => (JuDiSpanZone)ZoneCode;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < HeaderSize)
            throw new ArgumentException($"Destination too small for DiscoVerifyHeader ({destination.Length} < {HeaderSize}).", nameof(destination));

        BinaryPrimitives.WriteUInt32LittleEndian(destination.Slice(0, 4), Magic);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(4, 8), SequenceId);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(12, 4), NewSeqPos);
        destination[16] = AcceptedCount;
        destination[17] = ExactAcceptedCount;
        destination[18] = JuDiAcceptedCount;
        destination[19] = ZoneCode;
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(20, 4), BonusTokenId);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(24, 8), VerifyComputeUs);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryRead(ReadOnlySpan<byte> source, out DiscoVerifyHeader header)
    {
        if (source.Length < HeaderSize)
        {
            header = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != VerifyMagic)
        {
            header = default;
            return false;
        }

        header = new DiscoVerifyHeader(
            sequenceId: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(4, 8)),
            newSeqPos: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(12, 4)),
            acceptedCount: source[16],
            exactAcceptedCount: source[17],
            judiAcceptedCount: source[18],
            zone: (JuDiSpanZone)source[19],
            bonusTokenId: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(20, 4)),
            verifyComputeUs: BinaryPrimitives.ReadUInt64LittleEndian(source.Slice(24, 8)));
        return true;
    }

    public bool Equals(DiscoVerifyHeader other) =>
        Magic == other.Magic && SequenceId == other.SequenceId && NewSeqPos == other.NewSeqPos &&
        AcceptedCount == other.AcceptedCount && ExactAcceptedCount == other.ExactAcceptedCount &&
        JuDiAcceptedCount == other.JuDiAcceptedCount && ZoneCode == other.ZoneCode &&
        BonusTokenId == other.BonusTokenId && VerifyComputeUs == other.VerifyComputeUs;

    public override bool Equals(object? obj) => obj is DiscoVerifyHeader other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(SequenceId, NewSeqPos, AcceptedCount, BonusTokenId, VerifyComputeUs);
    public static bool operator ==(DiscoVerifyHeader left, DiscoVerifyHeader right) => left.Equals(right);
    public static bool operator !=(DiscoVerifyHeader left, DiscoVerifyHeader right) => !left.Equals(right);
}

/// <summary>
/// Exactly 64-byte DISCO verification payload carrying accepted token IDs, target scalar probabilities,
/// and bonus token probability diagnostics.
/// </summary>
[StructLayout(LayoutKind.Sequential, Pack = 1, Size = 64)]
public readonly struct DiscoVerifyPayload : IEquatable<DiscoVerifyPayload>
{
    public const int PayloadSize = 64;

    public readonly float BonusTargetProb;                          // 0..3   (4B)
    public readonly float MaxTargetProb;                            // 4..7   (4B)
    public readonly int AcceptedToken0, AcceptedToken1, AcceptedToken2, AcceptedToken3; // 8..23 (16B)
    public readonly float AcceptedProb0, AcceptedProb1, AcceptedProb2, AcceptedProb3;   // 24..39 (16B)
    public readonly ulong Reserved0;                                // 40..47 (8B)
    public readonly ulong Reserved1;                                // 48..55 (8B)
    public readonly ulong Reserved2;                                // 56..63 (8B)

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DiscoVerifyPayload(
        float bonusTargetProb,
        float maxTargetProb,
        int acceptedToken0 = -1, int acceptedToken1 = -1, int acceptedToken2 = -1, int acceptedToken3 = -1,
        float acceptedProb0 = 0f, float acceptedProb1 = 0f, float acceptedProb2 = 0f, float acceptedProb3 = 0f)
    {
        BonusTargetProb = bonusTargetProb;
        MaxTargetProb = maxTargetProb;
        AcceptedToken0 = acceptedToken0; AcceptedToken1 = acceptedToken1;
        AcceptedToken2 = acceptedToken2; AcceptedToken3 = acceptedToken3;
        AcceptedProb0 = acceptedProb0; AcceptedProb1 = acceptedProb1;
        AcceptedProb2 = acceptedProb2; AcceptedProb3 = acceptedProb3;
        Reserved0 = 0; Reserved1 = 0; Reserved2 = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void WriteTo(Span<byte> destination)
    {
        if (destination.Length < PayloadSize)
            throw new ArgumentException($"Destination too small for DiscoVerifyPayload ({destination.Length} < {PayloadSize}).", nameof(destination));

        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(0, 4), BonusTargetProb);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(4, 4), MaxTargetProb);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(8, 4), AcceptedToken0);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(12, 4), AcceptedToken1);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(16, 4), AcceptedToken2);
        BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(20, 4), AcceptedToken3);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(24, 4), AcceptedProb0);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(28, 4), AcceptedProb1);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(32, 4), AcceptedProb2);
        BinaryPrimitives.WriteSingleLittleEndian(destination.Slice(36, 4), AcceptedProb3);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(40, 8), Reserved0);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(48, 8), Reserved1);
        BinaryPrimitives.WriteUInt64LittleEndian(destination.Slice(56, 8), Reserved2);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static DiscoVerifyPayload ReadFrom(ReadOnlySpan<byte> source)
    {
        if (source.Length < PayloadSize)
            throw new ArgumentException($"Source too small for DiscoVerifyPayload ({source.Length} < {PayloadSize}).", nameof(source));

        return new DiscoVerifyPayload(
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(0, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(4, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(8, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(12, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(16, 4)),
            BinaryPrimitives.ReadInt32LittleEndian(source.Slice(20, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(24, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(28, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(32, 4)),
            BinaryPrimitives.ReadSingleLittleEndian(source.Slice(36, 4)));
    }

    public bool Equals(DiscoVerifyPayload other) =>
        BonusTargetProb.Equals(other.BonusTargetProb) && MaxTargetProb.Equals(other.MaxTargetProb) &&
        AcceptedToken0 == other.AcceptedToken0 && AcceptedToken1 == other.AcceptedToken1 &&
        AcceptedToken2 == other.AcceptedToken2 && AcceptedToken3 == other.AcceptedToken3 &&
        AcceptedProb0.Equals(other.AcceptedProb0) && AcceptedProb1.Equals(other.AcceptedProb1) &&
        AcceptedProb2.Equals(other.AcceptedProb2) && AcceptedProb3.Equals(other.AcceptedProb3);

    public override bool Equals(object? obj) => obj is DiscoVerifyPayload other && Equals(other);
    public override int GetHashCode() => HashCode.Combine(BonusTargetProb, MaxTargetProb, AcceptedToken0, AcceptedToken1, AcceptedToken2, AcceptedToken3);
    public static bool operator ==(DiscoVerifyPayload left, DiscoVerifyPayload right) => left.Equals(right);
    public static bool operator !=(DiscoVerifyPayload left, DiscoVerifyPayload right) => !left.Equals(right);
}

/// <summary>
/// Zero-allocation 128-byte fused TCP_NODELAY wire codec and socket helpers for DISCO speculative frames.
/// Layout: ClusterFrameHeader (32B, with IEEE CRC32) + DiscoHeader (32B) + DiscoPayload (64B) = 128B.
/// </summary>
public static class DiscoSpecFrame
{
    public const int BodySize = 96; // 32B DISCO header + 64B DISCO payload
    public const int FrameSize = ClusterFrameHeader.HeaderSize + BodySize; // Exactly 128 bytes

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteDraftFrame(
        Span<byte> destination,
        ulong correlationId,
        in DiscoDraftHeader draftHeader,
        in DiscoDraftPayload payload)
    {
        if (destination.Length < FrameSize)
            throw new ArgumentException($"Destination span must be at least {FrameSize} bytes.", nameof(destination));

        Span<byte> body = destination.Slice(ClusterFrameHeader.HeaderSize, BodySize);
        draftHeader.WriteTo(body.Slice(0, DiscoDraftHeader.HeaderSize));
        payload.WriteTo(body.Slice(DiscoDraftHeader.HeaderSize, DiscoDraftPayload.PayloadSize));

        uint crc = ClusterCrc32.Compute(body);
        var frameHeader = new ClusterFrameHeader(
            messageType: ClusterMessageType.DiscoSpecDraft,
            correlationId: correlationId,
            payloadLength: BodySize,
            crc32: crc,
            flags: (byte)ClusterFrameFlags.None);
        frameHeader.WriteTo(destination.Slice(0, ClusterFrameHeader.HeaderSize));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryReadDraftFrame(
        ReadOnlySpan<byte> source,
        out ClusterFrameHeader frameHeader,
        out DiscoDraftHeader draftHeader,
        out DiscoDraftPayload payload)
    {
        if (source.Length < FrameSize)
        {
            frameHeader = default;
            draftHeader = default;
            payload = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != ClusterFrameHeader.MagicConstant)
        {
            frameHeader = default;
            draftHeader = default;
            payload = default;
            return false;
        }

        frameHeader = ClusterFrameHeader.ReadFrom(source.Slice(0, ClusterFrameHeader.HeaderSize));
        if (frameHeader.MessageType != ClusterMessageType.DiscoSpecDraft || frameHeader.PayloadLength != BodySize)
        {
            draftHeader = default;
            payload = default;
            return false;
        }

        ReadOnlySpan<byte> body = source.Slice(ClusterFrameHeader.HeaderSize, BodySize);
        if (ClusterCrc32.Compute(body) != frameHeader.PayloadCrc32)
        {
            draftHeader = default;
            payload = default;
            return false;
        }

        if (!DiscoDraftHeader.TryRead(body.Slice(0, DiscoDraftHeader.HeaderSize), out draftHeader))
        {
            payload = default;
            return false;
        }

        payload = DiscoDraftPayload.ReadFrom(body.Slice(DiscoDraftHeader.HeaderSize, DiscoDraftPayload.PayloadSize));
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteVerifyFrame(
        Span<byte> destination,
        ulong correlationId,
        in DiscoVerifyHeader verifyHeader,
        in DiscoVerifyPayload payload)
    {
        if (destination.Length < FrameSize)
            throw new ArgumentException($"Destination span must be at least {FrameSize} bytes.", nameof(destination));

        Span<byte> body = destination.Slice(ClusterFrameHeader.HeaderSize, BodySize);
        verifyHeader.WriteTo(body.Slice(0, DiscoVerifyHeader.HeaderSize));
        payload.WriteTo(body.Slice(DiscoVerifyHeader.HeaderSize, DiscoVerifyPayload.PayloadSize));

        uint crc = ClusterCrc32.Compute(body);
        var frameHeader = new ClusterFrameHeader(
            messageType: ClusterMessageType.DiscoSpecVerify,
            correlationId: correlationId,
            payloadLength: BodySize,
            crc32: crc,
            flags: (byte)ClusterFrameFlags.None);
        frameHeader.WriteTo(destination.Slice(0, ClusterFrameHeader.HeaderSize));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryReadVerifyFrame(
        ReadOnlySpan<byte> source,
        out ClusterFrameHeader frameHeader,
        out DiscoVerifyHeader verifyHeader,
        out DiscoVerifyPayload payload)
    {
        if (source.Length < FrameSize)
        {
            frameHeader = default;
            verifyHeader = default;
            payload = default;
            return false;
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(source.Slice(0, 4));
        if (magic != ClusterFrameHeader.MagicConstant)
        {
            frameHeader = default;
            verifyHeader = default;
            payload = default;
            return false;
        }

        frameHeader = ClusterFrameHeader.ReadFrom(source.Slice(0, ClusterFrameHeader.HeaderSize));
        if (frameHeader.MessageType != ClusterMessageType.DiscoSpecVerify || frameHeader.PayloadLength != BodySize)
        {
            verifyHeader = default;
            payload = default;
            return false;
        }

        ReadOnlySpan<byte> body = source.Slice(ClusterFrameHeader.HeaderSize, BodySize);
        if (ClusterCrc32.Compute(body) != frameHeader.PayloadCrc32)
        {
            verifyHeader = default;
            payload = default;
            return false;
        }

        if (!DiscoVerifyHeader.TryRead(body.Slice(0, DiscoVerifyHeader.HeaderSize), out verifyHeader))
        {
            payload = default;
            return false;
        }

        payload = DiscoVerifyPayload.ReadFrom(body.Slice(DiscoVerifyHeader.HeaderSize, DiscoVerifyPayload.PayloadSize));
        return true;
    }

    /// <summary>
    /// Synchronously transmits a 128-byte DISCO draft frame in a single atomic write with zero heap allocations.
    /// </summary>
    public static void SendDraftFrame(
        Socket socket,
        ulong correlationId,
        in DiscoDraftHeader draftHeader,
        in DiscoDraftPayload payload,
        Span<byte> stagingBuffer)
    {
        ArgumentNullException.ThrowIfNull(socket);
        WriteDraftFrame(stagingBuffer, correlationId, in draftHeader, in payload);
        SendExact(socket, stagingBuffer.Slice(0, FrameSize));
    }

    /// <summary>
    /// Synchronously transmits a 128-byte DISCO verify frame in a single atomic write with zero heap allocations.
    /// </summary>
    public static void SendVerifyFrame(
        Socket socket,
        ulong correlationId,
        in DiscoVerifyHeader verifyHeader,
        in DiscoVerifyPayload payload,
        Span<byte> stagingBuffer)
    {
        ArgumentNullException.ThrowIfNull(socket);
        WriteVerifyFrame(stagingBuffer, correlationId, in verifyHeader, in payload);
        SendExact(socket, stagingBuffer.Slice(0, FrameSize));
    }

    /// <summary>
    /// Synchronously receives and validates a 128-byte DISCO draft frame with zero heap allocations.
    /// </summary>
    public static bool ReceiveDraftFrame(
        Socket socket,
        Span<byte> receiveBuffer,
        out ClusterFrameHeader frameHeader,
        out DiscoDraftHeader draftHeader,
        out DiscoDraftPayload payload)
    {
        ArgumentNullException.ThrowIfNull(socket);
        if (receiveBuffer.Length < FrameSize || !ReceiveExact(socket, receiveBuffer.Slice(0, FrameSize)))
        {
            frameHeader = default;
            draftHeader = default;
            payload = default;
            return false;
        }

        return TryReadDraftFrame(receiveBuffer.Slice(0, FrameSize), out frameHeader, out draftHeader, out payload);
    }

    /// <summary>
    /// Synchronously receives and validates a 128-byte DISCO verify frame with zero heap allocations.
    /// </summary>
    public static bool ReceiveVerifyFrame(
        Socket socket,
        Span<byte> receiveBuffer,
        out ClusterFrameHeader frameHeader,
        out DiscoVerifyHeader verifyHeader,
        out DiscoVerifyPayload payload)
    {
        ArgumentNullException.ThrowIfNull(socket);
        if (receiveBuffer.Length < FrameSize || !ReceiveExact(socket, receiveBuffer.Slice(0, FrameSize)))
        {
            frameHeader = default;
            verifyHeader = default;
            payload = default;
            return false;
        }

        return TryReadVerifyFrame(receiveBuffer.Slice(0, FrameSize), out frameHeader, out verifyHeader, out payload);
    }

    /// <summary>
    /// Asynchronously transmits a 128-byte DISCO draft frame using a pre-allocated staging buffer.
    /// </summary>
    public static async ValueTask SendDraftFrameAsync(
        Socket socket,
        ulong correlationId,
        DiscoDraftHeader draftHeader,
        DiscoDraftPayload payload,
        Memory<byte> stagingBuffer,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        WriteDraftFrame(stagingBuffer.Span, correlationId, in draftHeader, in payload);
        await SendExactAsync(socket, stagingBuffer.Slice(0, FrameSize), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously transmits a 128-byte DISCO verify frame using a pre-allocated staging buffer.
    /// </summary>
    public static async ValueTask SendVerifyFrameAsync(
        Socket socket,
        ulong correlationId,
        DiscoVerifyHeader verifyHeader,
        DiscoVerifyPayload payload,
        Memory<byte> stagingBuffer,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        WriteVerifyFrame(stagingBuffer.Span, correlationId, in verifyHeader, in payload);
        await SendExactAsync(socket, stagingBuffer.Slice(0, FrameSize), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Asynchronously receives and validates a 128-byte DISCO draft frame into a pre-allocated buffer.
    /// </summary>
    public static async ValueTask<(bool Success, ClusterFrameHeader FrameHeader, DiscoDraftHeader DraftHeader, DiscoDraftPayload Payload)> ReceiveDraftFrameAsync(
        Socket socket,
        Memory<byte> receiveBuffer,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        if (receiveBuffer.Length < FrameSize)
            return (false, default, default, default);

        bool readOk = await ReceiveExactAsync(socket, receiveBuffer.Slice(0, FrameSize), cancellationToken).ConfigureAwait(false);
        if (!readOk)
            return (false, default, default, default);

        bool parsed = TryReadDraftFrame(receiveBuffer.Span.Slice(0, FrameSize), out var fh, out var dh, out var pl);
        return (parsed, fh, dh, pl);
    }

    /// <summary>
    /// Asynchronously receives and validates a 128-byte DISCO verify frame into a pre-allocated buffer.
    /// </summary>
    public static async ValueTask<(bool Success, ClusterFrameHeader FrameHeader, DiscoVerifyHeader VerifyHeader, DiscoVerifyPayload Payload)> ReceiveVerifyFrameAsync(
        Socket socket,
        Memory<byte> receiveBuffer,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        if (receiveBuffer.Length < FrameSize)
            return (false, default, default, default);

        bool readOk = await ReceiveExactAsync(socket, receiveBuffer.Slice(0, FrameSize), cancellationToken).ConfigureAwait(false);
        if (!readOk)
            return (false, default, default, default);

        bool parsed = TryReadVerifyFrame(receiveBuffer.Span.Slice(0, FrameSize), out var fh, out var vh, out var pl);
        return (parsed, fh, vh, pl);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void SendExact(Socket socket, ReadOnlySpan<byte> data)
    {
        int sent = 0;
        while (sent < data.Length)
        {
            int r = socket.Send(data.Slice(sent), SocketFlags.None);
            if (r <= 0) throw new SocketException((int)SocketError.ConnectionReset);
            sent += r;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool ReceiveExact(Socket socket, Span<byte> target)
    {
        int got = 0;
        while (got < target.Length)
        {
            int r = socket.Receive(target.Slice(got), SocketFlags.None);
            if (r <= 0) return false;
            got += r;
        }
        return true;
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
