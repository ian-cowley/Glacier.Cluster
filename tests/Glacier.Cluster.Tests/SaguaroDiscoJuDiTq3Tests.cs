namespace Glacier.Cluster.Tests;

using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Glacier.Cluster.Inference.Pipeline;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Protocol.Inference;
using Glacier.Cluster.Transport;
using Xunit;
using Xunit.Abstractions;

public sealed class SaguaroDiscoJuDiTq3Tests
{
    private readonly ITestOutputHelper _output;

    public SaguaroDiscoJuDiTq3Tests(ITestOutputHelper output)
    {
        _output = output;
    }

    private static (Socket Client, Socket Server, TcpListener Listener) CreateLoopbackPair()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        var acceptTask = listener.AcceptSocketAsync();
        client.Connect(IPAddress.Loopback, port);
        Socket server = acceptTask.GetAwaiter().GetResult();

        FusedSocketTransport.ConfigureSocket(client);
        FusedSocketTransport.ConfigureSocket(server);
        return (client, server, listener);
    }

    // ========================================================================
    // 1. DISCO 128-Byte Wire Framing & Zero-Allocation Tests
    // ========================================================================

    [Fact]
    public void DiscoSpecFrame_StructLayoutsAndFrameSizes_AreExactly128Bytes()
    {
        Assert.Equal(32, Unsafe.SizeOf<DiscoDraftHeader>());
        Assert.Equal(32, Marshal.SizeOf<DiscoDraftHeader>());
        Assert.Equal(64, Unsafe.SizeOf<DiscoDraftPayload>());
        Assert.Equal(64, Marshal.SizeOf<DiscoDraftPayload>());

        Assert.Equal(32, Unsafe.SizeOf<DiscoVerifyHeader>());
        Assert.Equal(32, Marshal.SizeOf<DiscoVerifyHeader>());
        Assert.Equal(64, Unsafe.SizeOf<DiscoVerifyPayload>());
        Assert.Equal(64, Marshal.SizeOf<DiscoVerifyPayload>());

        Assert.Equal(128, DiscoSpecFrame.FrameSize);
        Assert.Equal(128, ClusterFrameHeader.HeaderSize + DiscoDraftHeader.HeaderSize + DiscoDraftPayload.PayloadSize);
        Assert.Equal(128, ClusterFrameHeader.HeaderSize + DiscoVerifyHeader.HeaderSize + DiscoVerifyPayload.PayloadSize);
    }

    [Fact]
    public void DiscoSpecFrame_DraftAndVerify_RoundTripAndRejectCrcCorruption()
    {
        Span<byte> buf = stackalloc byte[DiscoSpecFrame.FrameSize];

        var dh = new DiscoDraftHeader(
            sequenceId: 0x1122334455667788UL,
            seqPos: 128,
            draftCount: 4,
            zone: JuDiSpanZone.ThinkProse,
            fanoutBudget: 8,
            flags: DiscoDraftFlags.FromSaguaroCache | DiscoDraftFlags.JuDiOptIn,
            branchId: 3,
            timestampTicks: 987654321L);
        var dp = new DiscoDraftPayload(
            101, 202, 303, 404,
            0.91f, 0.82f, 0.73f, 0.64f,
            111, 222, 333, 444,
            0.06f, 0.12f, 0.18f, 0.21f);

        DiscoSpecFrame.WriteDraftFrame(buf, 77UL, in dh, in dp);
        Assert.True(DiscoSpecFrame.TryReadDraftFrame(buf, out var fh, out var dhOut, out var dpOut));
        Assert.Equal(ClusterMessageType.DiscoSpecDraft, fh.MessageType);
        Assert.Equal(77UL, fh.CorrelationId);
        Assert.Equal(dh, dhOut);
        Assert.Equal(dp, dpOut);

        // Single bit-flip in payload must fail CRC32 check
        buf[75] ^= 0x01;
        Assert.False(DiscoSpecFrame.TryReadDraftFrame(buf, out _, out _, out _));

        // Verify frame round-trip + CRC rejection
        var vh = new DiscoVerifyHeader(
            sequenceId: 0x1122334455667788UL,
            newSeqPos: 132,
            acceptedCount: 3,
            exactAcceptedCount: 2,
            judiAcceptedCount: 1,
            zone: JuDiSpanZone.ThinkProse,
            bonusTokenId: 505,
            verifyComputeUs: 33_000UL);
        var vp = new DiscoVerifyPayload(0.88f, 0.92f, 101, 202, 303, -1, 0.91f, 0.85f, 0.72f, 0f);

        DiscoSpecFrame.WriteVerifyFrame(buf, 77UL, in vh, in vp);
        Assert.True(DiscoSpecFrame.TryReadVerifyFrame(buf, out var vfh, out var vhOut, out var vpOut));
        Assert.Equal(ClusterMessageType.DiscoSpecVerify, vfh.MessageType);
        Assert.Equal(vh, vhOut);
        Assert.Equal(vp, vpOut);

        buf[120] ^= 0x80;
        Assert.False(DiscoSpecFrame.TryReadVerifyFrame(buf, out _, out _, out _));
    }

    [Fact]
    public void DiscoSpecFrame_EncodeDecodeHotLoop_ZeroHeapAllocations()
    {
        byte[] buf = new byte[DiscoSpecFrame.FrameSize];
        var dh = new DiscoDraftHeader(1UL, 10, 4, JuDiSpanZone.ThinkProse, 8);
        var dp = new DiscoDraftPayload(1, 2, 3, 4, 0.9f, 0.8f, 0.7f, 0.6f, 5, 6, 7, 8, 0.05f, 0.1f, 0.15f, 0.2f);
        var vh = new DiscoVerifyHeader(1UL, 14, 3, 3, 0, JuDiSpanZone.ThinkProse, 99, 1000UL);
        var vp = new DiscoVerifyPayload(0.95f, 0.95f, 1, 2, 3, -1, 0.9f, 0.8f, 0.7f, 0f);

        // Warmup JIT
        for (int i = 0; i < 64; i++)
        {
            DiscoSpecFrame.WriteDraftFrame(buf, (ulong)i, in dh, in dp);
            DiscoSpecFrame.TryReadDraftFrame(buf, out _, out _, out _);
            DiscoSpecFrame.WriteVerifyFrame(buf, (ulong)i, in vh, in vp);
            DiscoSpecFrame.TryReadVerifyFrame(buf, out _, out _, out _);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            DiscoSpecFrame.WriteDraftFrame(buf, (ulong)i, in dh, in dp);
            bool ok1 = DiscoSpecFrame.TryReadDraftFrame(buf, out _, out _, out _);
            DiscoSpecFrame.WriteVerifyFrame(buf, (ulong)i, in vh, in vp);
            bool ok2 = DiscoSpecFrame.TryReadVerifyFrame(buf, out _, out _, out _);
            if (!ok1 || !ok2) throw new InvalidOperationException("Unexpected frame decode failure.");
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(0L, allocated);
    }

    // ========================================================================
    // 2. Saguaro Strict <= B Geometric Fan-Out & Live Overlapped Socket Tests
    // ========================================================================

    [Fact]
    public void SaguaroFanout_StrictBudgetInvariant_HoldsAcrossAllBudgetsZeroTo32()
    {
        ReadOnlySpan<DraftPositionDistribution> dists = stackalloc DraftPositionDistribution[4]
        {
            new DraftPositionDistribution(10, 0.60f, new(11, 0.20f), new(12, 0.10f), new(13, 0.05f), new(14, 0.03f), altCount: 4),
            new DraftPositionDistribution(20, 0.70f, new(21, 0.15f), new(22, 0.08f), new(23, 0.04f), new(24, 0.02f), altCount: 4),
            new DraftPositionDistribution(30, 0.80f, new(31, 0.10f), new(32, 0.05f), new(33, 0.03f), new(34, 0.01f), altCount: 4),
            new DraftPositionDistribution(40, 0.85f, new(41, 0.08f), new(42, 0.04f), new(43, 0.02f), new(44, 0.01f), altCount: 4),
        };
        ReadOnlySpan<int> bonusPreds = stackalloc int[2] { 50, 51 };
        Span<SaguaroBranchTarget> dest = stackalloc SaguaroBranchTarget[32];

        for (int b = 0; b <= 32; b++)
        {
            int count = SaguaroFanoutCoordinator.AllocateGeometricBranches(dists, bonusPreds, b, dest, alphaEst: 0.68f);
            Assert.True(count <= b, $"Budget violated for B={b}: allocated {count} branches.");

            int accSlots = 0;
            int rejSlots = 0;
            float prevRejWeight = float.MaxValue;
            for (int i = 0; i < count; i++)
            {
                if (dest[i].Kind == SaguaroBranchKind.AcceptAll)
                {
                    accSlots++;
                }
                else
                {
                    rejSlots++;
                    Assert.True(dest[i].GeometricWeight <= prevRejWeight + 1e-6f, "Reject branches must be sorted descending by geometric weight.");
                    prevRejWeight = dest[i].GeometricWeight;
                }
            }

            Assert.Equal(count, accSlots + rejSlots);
            Assert.True(accSlots + rejSlots <= b);

            if (b == 0)
            {
                Assert.Equal(0, count);
            }
            else if (b < 4)
            {
                Assert.Equal(1, accSlots);
                Assert.Equal(b - 1, rejSlots);
            }
            else if (b <= 18) // 2 accept-all + up to 16 reject candidates
            {
                Assert.Equal(2, accSlots);
                Assert.Equal(Math.Min(b - 2, 16), rejSlots);
            }
        }

        // Verify zero heap allocations for AllocateGeometricBranches
        long allocBefore = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 2000; i++)
        {
            _ = SaguaroFanoutCoordinator.AllocateGeometricBranches(dists, bonusPreds, 8, dest);
        }
        Assert.Equal(0L, GC.GetAllocatedBytesForCurrentThread() - allocBefore);
    }

    [Fact]
    public async Task SaguaroFanoutCoordinator_LiveLoopbackOverlappedRounds_HitsCacheAndZeroSteadyAlloc()
    {
        var (client, server, listener) = CreateLoopbackPair();
        using var coordinator = new SaguaroFanoutCoordinator(fanoutBudget: 8, alphaEstimate: 0.68f);

        const int totalRounds = 120;
        const int warmupRounds = 20;

        // Server verifies 128-byte DISCO frames over raw TCP_NODELAY loopback socket
        Task serverTask = Task.Run(() =>
        {
            byte[] rx = new byte[DiscoSpecFrame.FrameSize];
            byte[] tx = new byte[DiscoSpecFrame.FrameSize];
            for (int r = 0; r < totalRounds; r++)
            {
                Assert.True(DiscoSpecFrame.ReceiveDraftFrame(server, rx, out var fh, out var dh, out var dp));
                // Alternate between accept-all (pos+4, bonus=1000+pos+4) and reject at pos=1 (alt token = dp.AltToken1)
                bool acceptAll = (r % 3) != 1;
                byte acc = acceptAll ? (byte)4 : (byte)1;
                int bonus = acceptAll ? (1000 + dh.SeqPos + 4) : dp.AltToken1;
                int newPos = dh.SeqPos + acc + 1;

                var vh = new DiscoVerifyHeader(dh.SequenceId, newPos, acc, acc, 0, dh.TypedZone, bonus, verifyComputeUs: 50UL);
                var vp = new DiscoVerifyPayload(0.90f, 0.90f, dp.Token0, dp.Token1, dp.Token2, dp.Token3, 0.9f, 0.8f, 0.7f, 0.6f);
                DiscoSpecFrame.SendVerifyFrame(server, fh.CorrelationId, in vh, in vp, tx);
            }
        });

        try
        {
            (long steadyAllocBytes, double steadyMs) = RunOverlappedClientRoundsSync(coordinator, client, totalRounds, warmupRounds);
            await serverTask;

            Assert.Equal(0L, steadyAllocBytes);
            Assert.Equal(totalRounds, coordinator.Metrics.TotalRounds);
            Assert.True(coordinator.Metrics.CacheHitRate >= 0.99, $"Expected near-100% hit rate, got {coordinator.Metrics.CacheHitRate:P2}");
            Assert.True(coordinator.Metrics.AcceptAllHits > 0);
            Assert.True(coordinator.Metrics.RejectRecoveryHits > 0);

            _output.WriteLine(
                $"[Saguaro Loopback 128B TCP_NODELAY] 100 steady rounds: {steadyMs:F2} ms ({steadyMs / 100.0 * 1000.0:F1} us/round), " +
                $"HitRate={coordinator.Metrics.CacheHitRate:P1} (AccAll={coordinator.Metrics.AcceptAllHits}, RejRec={coordinator.Metrics.RejectRecoveryHits}), " +
                $"SteadyAlloc={steadyAllocBytes} B");
        }
        finally
        {
            client.Dispose();
            server.Dispose();
            listener.Stop();
        }
    }

    private static (long SteadyAllocBytes, double SteadyMs) RunOverlappedClientRoundsSync(
        SaguaroFanoutCoordinator coordinator,
        Socket client,
        int totalRounds,
        int warmupRounds)
    {
        SaguaroSyncDraftCallback syncDraft = (int pos, out DiscoDraftPayload payload, Span<DraftPositionDistribution> dists) =>
        {
            payload = new DiscoDraftPayload(
                1000 + pos, 1001 + pos, 1002 + pos, 1003 + pos,
                0.75f, 0.65f, 0.80f, 0.85f,
                2000 + pos, 2001 + pos, 2002 + pos, 2003 + pos,
                0.18f, 0.25f, 0.12f, 0.10f);
            dists[0] = new DraftPositionDistribution(payload.Token0, payload.Prob0, new(payload.AltToken0, payload.AltProb0), altCount: 1);
            dists[1] = new DraftPositionDistribution(payload.Token1, payload.Prob1, new(payload.AltToken1, payload.AltProb1), altCount: 1);
            dists[2] = new DraftPositionDistribution(payload.Token2, payload.Prob2, new(payload.AltToken2, payload.AltProb2), altCount: 1);
            dists[3] = new DraftPositionDistribution(payload.Token3, payload.Prob3, new(payload.AltToken3, payload.AltProb3), altCount: 1);
            return 4;
        };

        SaguaroPrefetchCallback asyncPrefetch = (int basePos, ReadOnlySpan<SaguaroBranchTarget> branches, Span<SaguaroCacheEntry> slots) =>
        {
            for (int i = 0; i < branches.Length; i++)
            {
                int nextPos = basePos + branches[i].AcceptedPrefixLen + 1;
                slots[i].Occupied = true;
                slots[i].PrecomputedDraftCount = 4;
                slots[i].PrecomputedNextDraft = new DiscoDraftPayload(
                    1000 + nextPos, 1001 + nextPos, 1002 + nextPos, 1003 + nextPos,
                    0.75f, 0.65f, 0.80f, 0.85f,
                    2000 + nextPos, 2001 + nextPos, 2002 + nextPos, 2003 + nextPos,
                    0.18f, 0.25f, 0.12f, 0.10f);
            }
        };

        int seqPos = 0;
        int prevAcc = 0;
        int prevBonus = -1;
        Span<int> bonusPred = stackalloc int[2];
        long allocStart = 0;
        long tStart = 0;

        for (int r = 0; r < totalRounds; r++)
        {
            if (r == warmupRounds)
            {
                allocStart = GC.GetAllocatedBytesForCurrentThread();
                tStart = Stopwatch.GetTimestamp();
            }

            bonusPred[0] = 1000 + seqPos + 4;
            bonusPred[1] = 3000 + seqPos + 4;

            bool ok = coordinator.ExecuteOverlappedRound(
                client,
                sequenceId: 42UL,
                currentSeqPos: seqPos,
                prevDraftLen: 4,
                prevAcceptedCount: prevAcc,
                prevBonusTokenId: prevBonus,
                currentZone: JuDiSpanZone.ThinkProse,
                judiOptIn: false,
                acceptAllBonusPredictions: bonusPred,
                syncDraftCallback: syncDraft,
                asyncPrefetchCallback: asyncPrefetch,
                out DiscoVerifyHeader vh,
                out _);

            Assert.True(ok);
            prevAcc = vh.AcceptedCount;
            prevBonus = vh.BonusTokenId;
            seqPos = vh.NewSeqPos;
        }

        long steadyAllocBytes = GC.GetAllocatedBytesForCurrentThread() - allocStart;
        double steadyMs = (Stopwatch.GetTimestamp() - tStart) * 1000.0 / Stopwatch.Frequency;
        return (steadyAllocBytes, steadyMs);
    }

    // ========================================================================
    // 3. JuDi Divergence Gate Tests (Opt-In + Zero Non-Exact in Protected Spans)
    // ========================================================================

    [Fact]
    public void JuDiDivergenceGate_OptInDisabledByDefault_EnforcesStrictExactMatch()
    {
        var gate = new JuDiDivergenceGate();
        Assert.False(gate.Enabled);

        var d1 = gate.EvaluateCandidate(draftTokenId: 10, targetArgmaxTokenId: 11, targetProbOfDraft: 0.49f, targetMaxProb: 0.50f, "the".AsSpan());
        Assert.False(d1.Accepted);
        Assert.Equal(0, gate.JuDiRelaxedAccepts);

        var d2 = gate.EvaluateCandidate(draftTokenId: 11, targetArgmaxTokenId: 11, targetProbOfDraft: 0.50f, targetMaxProb: 0.50f, "the".AsSpan());
        Assert.True(d2.Accepted);
        Assert.True(d2.IsExactMatch);
    }

    [Fact]
    public void JuDiDivergenceGate_ZeroNonExactTokensInsideToolCallJsonAndCodeFences_AcrossSubwordSplits()
    {
        var gate = new JuDiDivergenceGate(enabled: true, tau: 0.70f);
        gate.SeedContext("<think>\n".AsSpan());
        Assert.Equal(JuDiSpanZone.ThinkProse, gate.CurrentZone);

        // 1. Inside <think> prose: relaxed acceptance permitted when p_target >= 0.70 * p_max
        var proseHit = gate.EvaluateCandidate(10, 11, targetProbOfDraft: 0.36f, targetMaxProb: 0.50f, " reasoning".AsSpan());
        Assert.True(proseHit.Accepted);
        Assert.True(proseHit.IsJuDiRelaxedAccept);
        Assert.Equal(JuDiSpanZone.ThinkProse, proseHit.Zone);
        gate.CommitTokenText(" reasoning</think>\n".AsSpan());

        // 2. Non-finite or sub-threshold prose candidates MUST be rejected
        Assert.False(gate.EvaluateCandidate(10, 11, float.NaN, 0.50f, " x".AsSpan()).Accepted);
        Assert.False(gate.EvaluateCandidate(10, 11, 0.34f, 0.50f, " x".AsSpan()).Accepted);

        // 3. Open <tool_call> across split subword tokens: "<tool" + "_call>"
        gate.CommitTokenText("<tool".AsSpan());
        gate.CommitTokenText("_call>\n".AsSpan());
        Assert.Equal(JuDiSpanZone.ToolCall, gate.CurrentZone);

        string[] toolTokens = ["{\"name\":", "\"run_bench\",", "\"args\":{\"port\":51002}}"];
        foreach (string tok in toolTokens)
        {
            // Even at 0.99 * p_max, non-exact draft MUST be rejected inside <tool_call>!
            var nonExact = gate.EvaluateCandidate(100, 101, 0.495f, 0.50f, tok.AsSpan());
            Assert.False(nonExact.Accepted);
            Assert.Equal(JuDiSpanZone.ToolCall, nonExact.Zone);

            var exact = gate.EvaluateCandidate(101, 101, 0.50f, 0.50f, tok.AsSpan());
            Assert.True(exact.Accepted);
            Assert.True(exact.IsExactMatch);
            gate.CommitTokenText(tok.AsSpan());
        }
        gate.CommitTokenText("\n</tool".AsSpan());
        gate.CommitTokenText("_call>\n".AsSpan());
        Assert.Equal(JuDiSpanZone.ThinkProse, gate.CurrentZone);

        // 4. Open markdown code fence across split backticks: "``" + "`csharp\n"
        gate.CommitTokenText("``".AsSpan());
        gate.CommitTokenText("`csharp\n".AsSpan());
        Assert.Equal(JuDiSpanZone.CodeFence, gate.CurrentZone);

        string[] codeTokens = ["socket.NoDelay = ", "true;", "\nreturn 0;"];
        foreach (string tok in codeTokens)
        {
            var nonExact = gate.EvaluateCandidate(200, 201, 0.499f, 0.50f, tok.AsSpan());
            Assert.False(nonExact.Accepted);
            Assert.Equal(JuDiSpanZone.CodeFence, nonExact.Zone);
            gate.CommitTokenText(tok.AsSpan());
        }
        gate.CommitTokenText("\n`".AsSpan());
        gate.CommitTokenText("``\n".AsSpan());
        Assert.Equal(JuDiSpanZone.ThinkProse, gate.CurrentZone);

        // 5. Raw structured JSON span with escaped quotes and braces inside string literals
        var openBrace = gate.EvaluateCandidate(300, 301, 0.499f, 0.50f, "{".AsSpan());
        Assert.False(openBrace.Accepted); // Opener token itself is protected!
        gate.CommitTokenText("{\"msg\":\"escaped } \\\" brace\",\"ok\":true".AsSpan());
        Assert.Equal(JuDiSpanZone.JsonStructured, gate.CurrentZone);
        Assert.False(gate.EvaluateCandidate(302, 303, 0.499f, 0.50f, "}".AsSpan()).Accepted);
        gate.CommitTokenText("}\n".AsSpan());
        Assert.Equal(JuDiSpanZone.ThinkProse, gate.CurrentZone);

        // 6. Prose resumes after protected spans close
        var proseAfter = gate.EvaluateCandidate(400, 401, 0.40f, 0.50f, "Done.".AsSpan());
        Assert.True(proseAfter.Accepted);
        Assert.True(proseAfter.IsJuDiRelaxedAccept);

        Assert.Equal(0L, gate.ProtectedSpanNonExactAccepts);
        Assert.True(gate.ProtectedSpanEvaluations >= 8);
    }

    [Fact]
    public void JuDiDivergenceGate_HotLoop_ZeroHeapAllocations()
    {
        var gate = new JuDiDivergenceGate(enabled: true, tau: 0.70f);
        ReadOnlySpan<char> tokProse = " token".AsSpan();
        ReadOnlySpan<char> tokFence = "```".AsSpan();

        for (int i = 0; i < 100; i++)
        {
            _ = gate.EvaluateCandidate(1, 2, 0.4f, 0.5f, tokProse);
            gate.CommitTokenText(tokProse);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 10_000; i++)
        {
            if ((i & 63) == 0) gate.CommitTokenText(tokFence);
            _ = gate.EvaluateCandidate(1, 2, 0.4f, 0.5f, tokProse);
            gate.CommitTokenText(tokProse);
        }
        Assert.Equal(0L, GC.GetAllocatedBytesForCurrentThread() - before);
    }

    // ========================================================================
    // 4. TQ3 3-Bit KV Disaggregation Transport & Break-Even Router Policy Tests
    // ========================================================================

    [Fact]
    public void Tq3KvLayerHeader_GeometryMatchesGemma4Tq3Pack_5200BytesPerToken()
    {
        Assert.Equal(32, Unsafe.SizeOf<Tq3KvLayerHeader>());
        Assert.Equal(32, Unsafe.SizeOf<Tq3KvAckHeader>());
        Assert.Equal(208, Tq3KvLayerHeader.ComputeLayerBytes(promptTokens: 1, kvHeads: 1, headDim: 256));
        Assert.Equal(5200, Tq3KvLayerHeader.ComputeBytesPerToken(totalLayers: 25, kvHeads: 1, headDim: 256));
        Assert.Equal(5_324_800, 25 * Tq3KvLayerHeader.ComputeLayerBytes(1024, 1, 256));
    }

    [Fact]
    public void Tq3DisaggregationRouterPolicy_ComputesExactBreakEvenAndVramGuards()
    {
        // Measured Qwen4-35B-A3B on 100 Mbps (11.30 MiB/s) trunk:
        // Raw FP16 KV (25,600 B/tok) NEVER breaks even on 100 Mbps!
        double bw100Mbps = 11.30 * 1024.0 * 1024.0;
        var fp16On100Mbps = new Tq3DisaggregationRouterPolicy(
            localPrefillTokPerSec: 280.0,
            remotePrefillTokPerSec: 650.0,
            wireBandwidthBytesPerSec: bw100Mbps,
            bytesPerToken: 25_600,
            packMsPerToken: 0.0,
            fixedSetupOverheadMs: 50.0,
            layerPipelined: false);
        Assert.Equal(int.MaxValue, fp16On100Mbps.ComputeBreakEvenPromptTokens());
        Assert.False(fp16On100Mbps.Evaluate(32_768).DisaggregateToRemotePeer);

        // TQ3 3-bit KV (5,200 B/tok, pipelined) on the exact same 100 Mbps trunk breaks even at 25 tokens!
        var tq3On100Mbps = new Tq3DisaggregationRouterPolicy(
            localPrefillTokPerSec: 280.0,
            remotePrefillTokPerSec: 650.0,
            wireBandwidthBytesPerSec: bw100Mbps,
            bytesPerToken: 5200,
            packMsPerToken: 0.00696,
            fixedSetupOverheadMs: 50.0,
            layerPipelined: true);
        int be = tq3On100Mbps.ComputeBreakEvenPromptTokens();
        Assert.Equal(25, be);
        Assert.False(tq3On100Mbps.Evaluate(24).DisaggregateToRemotePeer);
        Assert.True(tq3On100Mbps.Evaluate(25).DisaggregateToRemotePeer);

        // VRAM guard: 26B/35B model does not fit in a 12 GB remote GPU -> never disaggregate
        var vramOom = new Tq3DisaggregationRouterPolicy(
            localPrefillTokPerSec: 155.0,
            remotePrefillTokPerSec: 1348.0,
            wireBandwidthBytesPerSec: 111.4 * 1024 * 1024,
            remoteFitsModelInMemory: false);
        Assert.Equal(int.MaxValue, vramOom.ComputeBreakEvenPromptTokens());
        Assert.False(vramOom.Evaluate(16_384).DisaggregateToRemotePeer);

        // Zero heap allocation check on Evaluate()
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 5000; i++)
        {
            _ = tq3On100Mbps.Evaluate(i);
        }
        Assert.Equal(0L, GC.GetAllocatedBytesForCurrentThread() - before);
    }

    [Fact]
    public async Task Tq3KvDisaggregationTransport_LayerPipelinedStreaming_25LayersBitExactOverLoopback()
    {
        var (client, server, listener) = CreateLoopbackPair();
        const ushort numLayers = 25;
        const int promptTokens = 1024; // 25 x 1024 x 208 B = 5,324,800 B (5.08 MiB)
        const ushort kvHeads = 1;
        const ushort headDim = 256;
        const ulong seqId = 0xCAFEBABE12345678UL;

        int layerBytes = Tq3KvLayerHeader.ComputeLayerBytes(promptTokens, kvHeads, headDim);
        var receivedMask = new bool[numLayers];
        long verifiedBytes = 0;

        try
        {
            Task<Tq3KvTransferMetrics> recvTask = Task.Run(async () =>
                await Tq3KvDisaggregationTransport.ReceiveLayersPipelinedAsync(
                    server,
                    (hdr, payload) =>
                    {
                        Assert.Equal(seqId, hdr.SequenceId);
                        Assert.Equal(numLayers, hdr.TotalLayers);
                        Assert.Equal(promptTokens, hdr.PromptTokens);
                        Assert.Equal(layerBytes, payload.Length);

                        // Verify deterministic per-layer byte pattern bit-for-bit
                        ReadOnlySpan<byte> span = payload.Span;
                        byte expectedTag = (byte)((hdr.LayerIndex * 31 + 7) & 0xFF);
                        Assert.Equal(expectedTag, span[0]);
                        Assert.Equal((byte)(expectedTag ^ 0x5A), span[span.Length / 2]);
                        Assert.Equal((byte)(expectedTag ^ 0xA5), span[^1]);

                        receivedMask[hdr.LayerIndex] = true;
                        Interlocked.Add(ref verifiedBytes, payload.Length);
                    }).ConfigureAwait(false));

            Tq3KvTransferMetrics sendMetrics = await Tq3KvDisaggregationTransport.SendLayersPipelinedAsync(
                client,
                seqId,
                numLayers,
                promptTokens,
                kvHeads,
                headDim,
                (layerIdx, dest) =>
                {
                    Span<byte> s = dest.Span;
                    byte tag = (byte)((layerIdx * 31 + 7) & 0xFF);
                    s.Fill(tag);
                    s[s.Length / 2] = (byte)(tag ^ 0x5A);
                    s[^1] = (byte)(tag ^ 0xA5);
                });

            Tq3KvTransferMetrics recvMetrics = await recvTask;

            Assert.Equal(numLayers, sendMetrics.LayersTransferred);
            Assert.Equal(numLayers, recvMetrics.LayersTransferred);
            Assert.Equal((ulong)(numLayers * layerBytes), sendMetrics.TotalPayloadBytes);
            Assert.Equal(sendMetrics.TotalPayloadBytes, (ulong)Interlocked.Read(ref verifiedBytes));
            Assert.All(receivedMask, ok => Assert.True(ok));

            _output.WriteLine(
                $"[TQ3 Pipelined Loopback] 25L x 1024 tok ({sendMetrics.TotalPayloadBytes / (1024.0 * 1024.0):F2} MiB): " +
                $"Wall={sendMetrics.WallElapsedMs:F2} ms, Rate={sendMetrics.ThroughputMiBPerSec:F1} MiB/s");
        }
        finally
        {
            client.Dispose();
            server.Dispose();
            listener.Stop();
        }
    }

    [Fact]
    public async Task Tq3KvDisaggregationTransport_DetectsCrcCorruptionMidStream()
    {
        var (client, server, listener) = CreateLoopbackPair();
        try
        {
            const int layerBytes = 208 * 16;
            byte[] frame = new byte[Tq3KvDisaggregationTransport.CombinedHeaderSize + layerBytes];
            var lhdr = new Tq3KvLayerHeader(99UL, 0, 1, 16, 256, 1, layerBytes, Tq3KvChunkFlags.LastLayer);
            lhdr.WriteTo(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize));
            frame.AsSpan(Tq3KvDisaggregationTransport.CombinedHeaderSize, layerBytes).Fill(0x42);

            uint crc = ClusterCrc32.Compute(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize + layerBytes));
            var chdr = new ClusterFrameHeader(ClusterMessageType.Tq3KvLayerChunk, 99UL, (ulong)(Tq3KvLayerHeader.HeaderSize + layerBytes), crc);
            chdr.WriteTo(frame.AsSpan(0, ClusterFrameHeader.HeaderSize));

            // Flip 1 bit inside payload after CRC calculation
            frame[Tq3KvDisaggregationTransport.CombinedHeaderSize + 123] ^= 0x04;

            Task sendTask = Task.Run(() => client.Send(frame));
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await Tq3KvDisaggregationTransport.ReceiveLayersPipelinedAsync(server, (_, _) => { }));
            await sendTask;
        }
        finally
        {
            client.Dispose();
            server.Dispose();
            listener.Stop();
        }
    }

    [Fact]
    public async Task Tq3KvDisaggregationTransport_RejectsNonZeroFirstLayerIndex()
    {
        var (client, server, listener) = CreateLoopbackPair();
        try
        {
            const int layerBytes = 208 * 4;
            byte[] frame = new byte[Tq3KvDisaggregationTransport.CombinedHeaderSize + layerBytes];
            // Malformed stream starting at layerIndex=1 instead of 0
            var lhdr = new Tq3KvLayerHeader(101UL, layerIndex: 1, totalLayers: 4, promptTokens: 4, headDim: 256, kvHeads: 1, chunkByteLength: layerBytes);
            lhdr.WriteTo(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize));
            uint crc = ClusterCrc32.Compute(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize + layerBytes));
            var chdr = new ClusterFrameHeader(ClusterMessageType.Tq3KvLayerChunk, 101UL, (ulong)(Tq3KvLayerHeader.HeaderSize + layerBytes), crc);
            chdr.WriteTo(frame.AsSpan(0, ClusterFrameHeader.HeaderSize));

            Task sendTask = Task.Run(() => client.Send(frame));
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await Tq3KvDisaggregationTransport.ReceiveLayersPipelinedAsync(server, (_, _) => { }));
            await sendTask;
        }
        finally
        {
            client.Dispose();
            server.Dispose();
            listener.Stop();
        }
    }

    [Fact]
    public async Task Tq3KvDisaggregationTransport_RejectsPrematureLastLayerTruncation()
    {
        var (client, server, listener) = CreateLoopbackPair();
        try
        {
            const int layerBytes = 208 * 4;
            byte[] frame = new byte[Tq3KvDisaggregationTransport.CombinedHeaderSize + layerBytes];
            // Layer 0 of 4 prematurely sets LastLayer flag -> must reject as truncated!
            var lhdr = new Tq3KvLayerHeader(102UL, layerIndex: 0, totalLayers: 4, promptTokens: 4, headDim: 256, kvHeads: 1, chunkByteLength: layerBytes, flags: Tq3KvChunkFlags.Pipelined | Tq3KvChunkFlags.LastLayer);
            lhdr.WriteTo(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize));
            uint crc = ClusterCrc32.Compute(frame.AsSpan(ClusterFrameHeader.HeaderSize, Tq3KvLayerHeader.HeaderSize + layerBytes));
            var chdr = new ClusterFrameHeader(ClusterMessageType.Tq3KvLayerChunk, 102UL, (ulong)(Tq3KvLayerHeader.HeaderSize + layerBytes), crc);
            chdr.WriteTo(frame.AsSpan(0, ClusterFrameHeader.HeaderSize));

            Task sendTask = Task.Run(() => client.Send(frame));
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await Tq3KvDisaggregationTransport.ReceiveLayersPipelinedAsync(server, (_, _) => { }));
            await sendTask;
        }
        finally
        {
            client.Dispose();
            server.Dispose();
            listener.Stop();
        }
    }
}
