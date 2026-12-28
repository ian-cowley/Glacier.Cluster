namespace Glacier.Cluster.Inference.Pipeline;

using System;
using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Protocol.Inference;
using Glacier.Cluster.Transport;

/// <summary>
/// Kind of speculative branch allocated by Saguaro geometric fan-out (arXiv:2603.03251).
/// </summary>
public enum SaguaroBranchKind : byte
{
    /// <summary>Continuation assuming all L draft tokens are accepted and predicting a bonus token rank.</summary>
    AcceptAll = 0,

    /// <summary>Recovery branch assuming rejection at position <c>RejectPos</c> with drafter runner-up <c>AltTokenId</c>.</summary>
    RejectRecovery = 1
}

/// <summary>
/// Unmanaged descriptor for a single candidate token and its drafter probability (zero-peek input to Saguaro).
/// </summary>
public readonly record struct DraftTokenCandidate(int TokenId, float Probability);

/// <summary>
/// Fixed-width zero-allocation top-4 candidate summary for one draft position <c>j in [0..L-1]</c>.
/// </summary>
public readonly struct DraftPositionDistribution
{
    public readonly int DraftTokenId;
    public readonly float DraftProbability;
    public readonly int AltCount;
    public readonly DraftTokenCandidate Alt0;
    public readonly DraftTokenCandidate Alt1;
    public readonly DraftTokenCandidate Alt2;
    public readonly DraftTokenCandidate Alt3;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DraftPositionDistribution(
        int draftTokenId,
        float draftProbability,
        DraftTokenCandidate alt0 = default,
        DraftTokenCandidate alt1 = default,
        DraftTokenCandidate alt2 = default,
        DraftTokenCandidate alt3 = default,
        int altCount = 0)
    {
        DraftTokenId = draftTokenId;
        DraftProbability = draftProbability;
        Alt0 = alt0;
        Alt1 = alt1;
        Alt2 = alt2;
        Alt3 = alt3;
        AltCount = Math.Clamp(altCount, 0, 4);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public DraftTokenCandidate GetAlt(int idx) => idx switch
    {
        0 => Alt0,
        1 => Alt1,
        2 => Alt2,
        3 => Alt3,
        _ => throw new ArgumentOutOfRangeException(nameof(idx))
    };
}

/// <summary>
/// A single branch slot selected by Saguaro geometric fan-out.
/// </summary>
public readonly record struct SaguaroBranchTarget(
    SaguaroBranchKind Kind,
    int AcceptedPrefixLen,
    int BonusTokenId,
    float GeometricWeight);

/// <summary>
/// Cached speculative draft continuation computed concurrently while the remote target verifies step t.
/// </summary>
public struct SaguaroCacheEntry
{
    public bool Occupied;
    public SaguaroBranchTarget Target;
    public DiscoDraftPayload PrecomputedNextDraft;
    public byte PrecomputedDraftCount;
}

/// <summary>
/// Telemetry snapshot for <see cref="SaguaroFanoutCoordinator"/>.
/// </summary>
public sealed class SaguaroMetrics
{
    public long TotalRounds { get; internal set; }
    public long TotalTokensEmitted { get; internal set; }
    public long CacheLookups { get; internal set; }
    public long CacheHits { get; internal set; }
    public long AcceptAllHits { get; internal set; }
    public long RejectRecoveryHits { get; internal set; }
    public long TotalWireRttTicks { get; internal set; }
    public long TotalDraftStallTicks { get; internal set; }

    public double CacheHitRate => CacheLookups > 0 ? (double)CacheHits / CacheLookups : 0.0;
    public double MeanTokensPerRound => TotalRounds > 0 ? (double)TotalTokensEmitted / TotalRounds : 0.0;
    public double MeanWireRttMs => TotalRounds > 0 ? (TotalWireRttTicks * 1000.0 / Stopwatch.Frequency) / TotalRounds : 0.0;
    public double MeanDraftStallMs => TotalRounds > 0 ? (TotalDraftStallTicks * 1000.0 / Stopwatch.Frequency) / TotalRounds : 0.0;
}

/// <summary>
/// Callback delegate executed by the background drafter worker to pre-compute step t+1 drafts
/// for the Saguaro geometric fan-out branches without allocating on the hot loop.
/// </summary>
public delegate void SaguaroPrefetchCallback(
    int baseSeqPos,
    ReadOnlySpan<SaguaroBranchTarget> branches,
    Span<SaguaroCacheEntry> cacheSlots);

/// <summary>
/// Callback delegate executed on cold start or Saguaro cache miss to synchronously draft step t.
/// </summary>
public delegate byte SaguaroSyncDraftCallback(
    int seqPos,
    out DiscoDraftPayload draftPayload,
    Span<DraftPositionDistribution> distributions);

/// <summary>
/// Coordinates Cross-PC Asynchronous Saguaro / SSD (arXiv:2603.03251) speculative decoding over
/// 128-byte <see cref="DiscoSpecFrame"/> TCP_NODELAY sockets.
/// Enforces the strict budget invariant <c>acceptAllSlots + rejectBranches &lt;= B</c> and executes
/// the steady-state draft/verify/overlap loop with strictly 0 B GC heap allocations.
/// </summary>
public sealed class SaguaroFanoutCoordinator : IDisposable
{
    public const int MaxSupportedBudget = 32;
    public const int MaxDraftLen = DiscoDraftPayload.MaxDraftTokens; // 4

    private readonly int _fanoutBudget;
    private readonly float _alphaEstimate;
    private readonly SaguaroBranchTarget[] _branchScratch;
    private readonly SaguaroCacheEntry[] _cacheSlots;
    private readonly DraftPositionDistribution[] _distScratch;
    private readonly byte[] _sendBuffer;
    private readonly byte[] _recvBuffer;
    private readonly SaguaroMetrics _metrics = new();

    // Reusable background prefetch worker (zero per-round Task.Run / closure allocations!)
    private readonly ManualResetEventSlim _workAvailable = new(false);
    private readonly ManualResetEventSlim _workCompleted = new(true);
    private readonly Thread _prefetchThread;
    private volatile bool _stopWorker;
    private int _disposed;

    // Shared handoff slots between main loop and background prefetch thread
    private int _pendingBaseSeqPos;
    private int _pendingBranchCount;
    private SaguaroPrefetchCallback? _pendingCallback;
    private Exception? _workerException;
    private bool _hasPrefetchedCache;
    private int _prefetchedCount;
    private ulong _correlationCounter;

    public int FanoutBudget => _fanoutBudget;
    public SaguaroMetrics Metrics => _metrics;

    public SaguaroFanoutCoordinator(int fanoutBudget = 4, float alphaEstimate = 0.68f)
    {
        if (fanoutBudget < 0 || fanoutBudget > MaxSupportedBudget)
            throw new ArgumentOutOfRangeException(nameof(fanoutBudget), fanoutBudget, $"FanoutBudget must be in [0, {MaxSupportedBudget}].");
        if (!float.IsFinite(alphaEstimate) || alphaEstimate <= 0f || alphaEstimate >= 1f)
            throw new ArgumentOutOfRangeException(nameof(alphaEstimate), alphaEstimate, "Alpha estimate must be finite and in (0, 1).");

        _fanoutBudget = fanoutBudget;
        _alphaEstimate = alphaEstimate;

        int slotCap = Math.Max(1, fanoutBudget);
        _branchScratch = new SaguaroBranchTarget[slotCap];
        _cacheSlots = new SaguaroCacheEntry[slotCap];
        _distScratch = new DraftPositionDistribution[MaxDraftLen];
        _sendBuffer = GC.AllocateArray<byte>(DiscoSpecFrame.FrameSize, pinned: true);
        _recvBuffer = GC.AllocateArray<byte>(DiscoSpecFrame.FrameSize, pinned: true);

        _prefetchThread = new Thread(PrefetchWorkerLoop)
        {
            IsBackground = true,
            Name = "Glacier.Saguaro.Prefetch"
        };
        _prefetchThread.Start();
    }

    /// <summary>
    /// Returns the number of Accept-All continuation slots reserved out of <paramref name="budgetB"/>:
    /// 0 for B == 0, 1 for B in [1..3], and 2 for B &gt;= 4.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int ComputeAcceptAllSlots(int budgetB) =>
        budgetB <= 0 ? 0 : (budgetB < 4 ? 1 : 2);

    /// <summary>
    /// Allocates up to <paramref name="budgetB"/> Saguaro geometric fan-out branches using ONLY the
    /// drafter's own probability distributions (zero target peeking).
    /// Strictly enforces the budget invariant: <c>acceptAllSlots + rejectBranches &lt;= budgetB</c>.
    /// Zero heap allocations.
    /// </summary>
    public static int AllocateGeometricBranches(
        ReadOnlySpan<DraftPositionDistribution> draftDistributions,
        ReadOnlySpan<int> acceptAllBonusPredictions,
        int budgetB,
        Span<SaguaroBranchTarget> destination,
        float alphaEst = 0.68f)
    {
        if (budgetB <= 0 || draftDistributions.IsEmpty)
            return 0;
        if (destination.Length < budgetB)
            throw new ArgumentException($"Destination span ({destination.Length}) must be at least budgetB ({budgetB}).", nameof(destination));

        int draftLen = draftDistributions.Length;
        int kAccTarget = ComputeAcceptAllSlots(budgetB);
        int kAccActual = Math.Min(kAccTarget, acceptAllBonusPredictions.Length);
        if (kAccActual == 0)
        {
            // Fallback: still reserve 1 Accept-All slot with wildcard bonus token (-1) when no bonus predictions are supplied.
            kAccActual = Math.Min(1, budgetB);
        }

        int maxRejectSlots = budgetB - kAccActual;
        int written = 0;

        // 1. Allocate Accept-All continuation slots (highest expected value)
        float acceptAllBaseWeight = MathF.Pow(alphaEst, draftLen);
        for (int r = 0; r < kAccActual; r++)
        {
            int bonusPred = r < acceptAllBonusPredictions.Length ? acceptAllBonusPredictions[r] : -1;
            destination[written++] = new SaguaroBranchTarget(
                Kind: SaguaroBranchKind.AcceptAll,
                AcceptedPrefixLen: draftLen,
                BonusTokenId: bonusPred,
                GeometricWeight: acceptAllBaseWeight / (r + 1));
        }

        // 2. Collect all drafter runner-up candidates onto stackalloc scratch (max 4 positions x 4 alts = 16)
        Span<SaguaroBranchTarget> rejectPool = stackalloc SaguaroBranchTarget[MaxDraftLen * 4];
        int poolCount = 0;
        int cappedDraftLen = Math.Min(draftLen, MaxDraftLen);

        for (int j = 0; j < cappedDraftLen; j++)
        {
            ref readonly DraftPositionDistribution dist = ref draftDistributions[j];
            float remMass = MathF.Max(1e-4f, 1.0f - dist.DraftProbability);
            float posWeight = (1.0f - alphaEst) * MathF.Pow(alphaEst, j);

            for (int k = 0; k < dist.AltCount; k++)
            {
                DraftTokenCandidate alt = dist.GetAlt(k);
                if (alt.TokenId == dist.DraftTokenId || alt.TokenId < 0)
                    continue;

                // Deduplicate within same position
                bool duplicate = false;
                for (int d = 0; d < poolCount; d++)
                {
                    if (rejectPool[d].AcceptedPrefixLen == j && rejectPool[d].BonusTokenId == alt.TokenId)
                    {
                        duplicate = true;
                        break;
                    }
                }
                if (duplicate) continue;

                float score = posWeight * (alt.Probability / remMass);
                if (poolCount < rejectPool.Length)
                {
                    rejectPool[poolCount++] = new SaguaroBranchTarget(
                        Kind: SaguaroBranchKind.RejectRecovery,
                        AcceptedPrefixLen: j,
                        BonusTokenId: alt.TokenId,
                        GeometricWeight: score);
                }
            }
        }

        // 3. In-place insertion sort descending by GeometricWeight (zero heap alloc, N <= 16)
        for (int i = 1; i < poolCount; i++)
        {
            SaguaroBranchTarget key = rejectPool[i];
            int idx = i - 1;
            while (idx >= 0 && rejectPool[idx].GeometricWeight < key.GeometricWeight)
            {
                rejectPool[idx + 1] = rejectPool[idx];
                idx--;
            }
            rejectPool[idx + 1] = key;
        }

        // 4. Fill strictly up to maxRejectSlots = budgetB - kAccActual
        int rejectCount = Math.Min(maxRejectSlots, poolCount);
        for (int i = 0; i < rejectCount; i++)
        {
            destination[written++] = rejectPool[i];
        }

        // Hard runtime invariant matching #25 verification
        if (kAccActual + rejectCount > budgetB || written > budgetB)
        {
            ThrowBudgetInvariantViolation(kAccActual, rejectCount, budgetB);
        }

        return written;
    }

    /// <summary>
    /// Looks up a target verification outcome <c>(acceptedCount, bonusTokenId)</c> in the pre-computed
    /// Saguaro cache slots with zero heap allocations.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool TryLookupCache(
        ReadOnlySpan<SaguaroCacheEntry> cacheSlots,
        int validCount,
        int draftLen,
        int acceptedCount,
        int bonusTokenId,
        out DiscoDraftPayload cachedDraft,
        out byte cachedDraftCount,
        out SaguaroBranchKind matchedKind)
    {
        int n = Math.Min(validCount, cacheSlots.Length);
        for (int i = 0; i < n; i++)
        {
            ref readonly SaguaroCacheEntry entry = ref cacheSlots[i];
            if (!entry.Occupied)
                continue;

            if (acceptedCount == draftLen && entry.Target.Kind == SaguaroBranchKind.AcceptAll)
            {
                if (entry.Target.BonusTokenId == bonusTokenId || entry.Target.BonusTokenId < 0)
                {
                    cachedDraft = entry.PrecomputedNextDraft;
                    cachedDraftCount = entry.PrecomputedDraftCount;
                    matchedKind = SaguaroBranchKind.AcceptAll;
                    return true;
                }
            }
            else if (acceptedCount < draftLen && entry.Target.Kind == SaguaroBranchKind.RejectRecovery)
            {
                if (entry.Target.AcceptedPrefixLen == acceptedCount && entry.Target.BonusTokenId == bonusTokenId)
                {
                    cachedDraft = entry.PrecomputedNextDraft;
                    cachedDraftCount = entry.PrecomputedDraftCount;
                    matchedKind = SaguaroBranchKind.RejectRecovery;
                    return true;
                }
            }
        }

        cachedDraft = default;
        cachedDraftCount = 0;
        matchedKind = SaguaroBranchKind.AcceptAll;
        return false;
    }

    /// <summary>
    /// Executes one full cross-PC speculative round over a <c>TCP_NODELAY</c> socket:
    /// 1) Resolves step t's draft from the pre-computed Saguaro cache (0 ms stall on hit) or runs sync fallback on miss;
    /// 2) Sends the 128-byte <see cref="DiscoSpecFrame"/> over the wire;
    /// 3) Concurrently launches the background Saguaro geometric fan-out worker for step t+1 WHILE the remote target verifies step t;
    /// 4) Receives the 128-byte <see cref="DiscoVerifyHeader"/> response and updates exact telemetry.
    /// Zero GC heap allocations in steady state!
    /// </summary>
    public bool ExecuteOverlappedRound(
        Socket targetSocket,
        ulong sequenceId,
        int currentSeqPos,
        int prevDraftLen,
        int prevAcceptedCount,
        int prevBonusTokenId,
        JuDiSpanZone currentZone,
        bool judiOptIn,
        ReadOnlySpan<int> acceptAllBonusPredictions,
        SaguaroSyncDraftCallback syncDraftCallback,
        SaguaroPrefetchCallback? asyncPrefetchCallback,
        out DiscoVerifyHeader verifyHeader,
        out DiscoVerifyPayload verifyPayload)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(targetSocket);
        ArgumentNullException.ThrowIfNull(syncDraftCallback);

        long stallStart = Stopwatch.GetTimestamp();
        DiscoDraftPayload draftPayload;
        byte draftCount;
        bool fromCache = false;

        // Wait for any in-flight speculative prefetch from previous round
        if (_hasPrefetchedCache)
        {
            _workCompleted.Wait();
            _hasPrefetchedCache = false;
            ThrowIfWorkerFaulted();
            _metrics.CacheLookups++;

            if (TryLookupCache(
                _cacheSlots,
                _prefetchedCount,
                prevDraftLen,
                prevAcceptedCount,
                prevBonusTokenId,
                out draftPayload,
                out draftCount,
                out SaguaroBranchKind matchedKind))
            {
                fromCache = true;
                _metrics.CacheHits++;
                if (matchedKind == SaguaroBranchKind.AcceptAll)
                    _metrics.AcceptAllHits++;
                else
                    _metrics.RejectRecoveryHits++;
            }
            else
            {
                draftCount = syncDraftCallback(currentSeqPos, out draftPayload, _distScratch);
            }
        }
        else
        {
            draftCount = syncDraftCallback(currentSeqPos, out draftPayload, _distScratch);
        }

        long stallEnd = Stopwatch.GetTimestamp();
        _metrics.TotalDraftStallTicks += (stallEnd - stallStart);

        // If we hit the cache, populate minimal draft distributions from the DISCO payload for next round's branch ranking
        if (fromCache)
        {
            PopulateDistributionsFromPayload(in draftPayload, draftCount, _distScratch);
        }

        // Send 128-byte DISCO draft frame atomically over TCP_NODELAY
        ulong corrId = Interlocked.Increment(ref _correlationCounter);
        DiscoDraftFlags flags = (fromCache ? DiscoDraftFlags.FromSaguaroCache : DiscoDraftFlags.None) |
                                (judiOptIn ? DiscoDraftFlags.JuDiOptIn : DiscoDraftFlags.None);
        var draftHeader = new DiscoDraftHeader(
            sequenceId: sequenceId,
            seqPos: currentSeqPos,
            draftCount: draftCount,
            zone: currentZone,
            fanoutBudget: (byte)_fanoutBudget,
            flags: flags,
            branchId: fromCache ? 1 : 0,
            timestampTicks: Stopwatch.GetTimestamp());

        long wireStart = Stopwatch.GetTimestamp();
        DiscoSpecFrame.SendDraftFrame(targetSocket, corrId, in draftHeader, in draftPayload, _sendBuffer);

        // Immediately overlap Saguaro geometric fan-out prefetch on background thread WHILE target verifies over LAN!
        if (_fanoutBudget > 0 && asyncPrefetchCallback != null)
        {
            int branchCount = AllocateGeometricBranches(
                _distScratch.AsSpan(0, Math.Min((int)draftCount, MaxDraftLen)),
                acceptAllBonusPredictions,
                _fanoutBudget,
                _branchScratch,
                _alphaEstimate);

            if (branchCount > 0)
            {
                _pendingBaseSeqPos = currentSeqPos;
                _pendingBranchCount = branchCount;
                _pendingCallback = asyncPrefetchCallback;
                _prefetchedCount = branchCount;
                _hasPrefetchedCache = true;
                _workCompleted.Reset();
                _workAvailable.Set();
            }
            else
            {
                _hasPrefetchedCache = false;
            }
        }
        else
        {
            _hasPrefetchedCache = false;
        }

        // Receive 128-byte DISCO verify result frame from remote target
        bool ok;
        ClusterFrameHeader frameHeader;
        try
        {
            ok = DiscoSpecFrame.ReceiveVerifyFrame(
                targetSocket,
                _recvBuffer,
                out frameHeader,
                out verifyHeader,
                out verifyPayload);
        }
        catch
        {
            WaitPendingPrefetch();
            _hasPrefetchedCache = false;
            throw;
        }
        long wireEnd = Stopwatch.GetTimestamp();

        if (!ok || frameHeader.CorrelationId != corrId)
        {
            WaitPendingPrefetch();
            _hasPrefetchedCache = false;
            return false;
        }

        long totalRoundTicks = wireEnd - wireStart;
        long serverComputeTicks = (long)(verifyHeader.VerifyComputeUs * (Stopwatch.Frequency / 1_000_000.0));
        long pureRttTicks = Math.Max(0L, totalRoundTicks - serverComputeTicks);

        _metrics.TotalRounds++;
        _metrics.TotalTokensEmitted += verifyHeader.AcceptedCount + (verifyHeader.BonusTokenId >= 0 ? 1 : 0);
        _metrics.TotalWireRttTicks += pureRttTicks;
        return true;
    }

    /// <summary>
    /// Clears cached speculative continuations (e.g., when switching sequences).
    /// </summary>
    public void ResetSequenceState()
    {
        WaitPendingPrefetch();
        _hasPrefetchedCache = false;
        _prefetchedCount = 0;
        Array.Clear(_cacheSlots);
    }

    private void WaitPendingPrefetch()
    {
        if (_hasPrefetchedCache)
        {
            _workCompleted.Wait();
        }
    }

    private void ThrowIfWorkerFaulted()
    {
        Exception? ex = Interlocked.Exchange(ref _workerException, null);
        if (ex != null)
            throw new InvalidOperationException("Saguaro background prefetch worker failed.", ex);
    }

    private void PrefetchWorkerLoop()
    {
        while (!_stopWorker)
        {
            _workAvailable.Wait();
            if (_stopWorker)
                break;

            _workAvailable.Reset();
            try
            {
                SaguaroPrefetchCallback? cb = _pendingCallback;
                int count = _pendingBranchCount;
                if (cb != null && count > 0)
                {
                    Span<SaguaroCacheEntry> slice = _cacheSlots.AsSpan(0, count);
                    for (int i = 0; i < count; i++)
                    {
                        slice[i].Occupied = false;
                        slice[i].Target = _branchScratch[i];
                    }
                    cb(_pendingBaseSeqPos, _branchScratch.AsSpan(0, count), slice);
                }
            }
            catch (Exception ex)
            {
                Interlocked.Exchange(ref _workerException, ex);
            }
            finally
            {
                _workCompleted.Set();
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void PopulateDistributionsFromPayload(
        in DiscoDraftPayload payload,
        byte draftCount,
        Span<DraftPositionDistribution> dists)
    {
        int n = Math.Min((int)draftCount, Math.Min(MaxDraftLen, dists.Length));
        if (n > 0)
            dists[0] = new DraftPositionDistribution(payload.Token0, payload.Prob0, new DraftTokenCandidate(payload.AltToken0, payload.AltProb0), altCount: payload.AltToken0 >= 0 ? 1 : 0);
        if (n > 1)
            dists[1] = new DraftPositionDistribution(payload.Token1, payload.Prob1, new DraftTokenCandidate(payload.AltToken1, payload.AltProb1), altCount: payload.AltToken1 >= 0 ? 1 : 0);
        if (n > 2)
            dists[2] = new DraftPositionDistribution(payload.Token2, payload.Prob2, new DraftTokenCandidate(payload.AltToken2, payload.AltProb2), altCount: payload.AltToken2 >= 0 ? 1 : 0);
        if (n > 3)
            dists[3] = new DraftPositionDistribution(payload.Token3, payload.Prob3, new DraftTokenCandidate(payload.AltToken3, payload.AltProb3), altCount: payload.AltToken3 >= 0 ? 1 : 0);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowBudgetInvariantViolation(int acc, int rej, int budgetB) =>
        throw new InvalidOperationException($"Saguaro budget invariant violated: acceptAll({acc}) + reject({rej}) > B({budgetB}).");

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _stopWorker = true;
        _workAvailable.Set();
        if (_prefetchThread.IsAlive)
        {
            _prefetchThread.Join(TimeSpan.FromSeconds(2));
        }
        _workAvailable.Dispose();
        _workCompleted.Dispose();
    }
}
