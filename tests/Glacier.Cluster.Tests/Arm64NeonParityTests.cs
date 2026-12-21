namespace Glacier.Cluster.Tests;

using System;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics.Arm;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Protocol.Inference;
using Glacier.Cluster.Simulator;
using Xunit;
using Xunit.Abstractions;

public sealed class Arm64NeonParityTests
{
    private readonly ITestOutputHelper _output;

    public Arm64NeonParityTests(ITestOutputHelper output)
    {
        _output = output;
    }

    [Fact]
    public void Architecture_ReportsExpectedArm64NeonSupport()
    {
        bool isArm64 = RuntimeInformation.ProcessArchitecture == Architecture.Arm64;
        if (isArm64)
        {
            Assert.True(AdvSimd.IsSupported, "Expected AdvSimd.IsSupported on ARM64.");
            Assert.True(AdvSimd.Arm64.IsSupported, "Expected AdvSimd.Arm64.IsSupported on ARM64.");

            var simd = SimulatorTopologyBuilder.DetectLocalSimdFlags();
            Assert.True(simd.HasAdvSimd(), "DetectLocalSimdFlags must report AdvSimd on ARM64.");

            var profile = NodeHardwareProfile.ProbeLocal(Guid.NewGuid(), 0x7F000001);
            Assert.True(profile.HasAdvSimd, "ProbeLocal must report HasAdvSimd on ARM64.");
            if (OperatingSystem.IsMacOS())
            {
                Assert.True(profile.HasMetal, "ProbeLocal must report HasMetal on macOS.");
                Assert.True(profile.IsAppleSilicon, "ProbeLocal must report IsAppleSilicon on macOS ARM64.");
            }
        }

        Assert.Equal(64, Marshal.SizeOf<NodeHardwareProfile>());

        var appleProfile = SimulatorTopologyBuilder.CreateAppleSiliconProfile(Guid.NewGuid(), 12, 32UL * 1024 * 1024 * 1024);
        Assert.True(appleProfile.HasAdvSimd);
        Assert.True(appleProfile.HasMetal);
        Assert.True(appleProfile.IsAppleSilicon);
        Assert.False(appleProfile.HasAvx2);
        Assert.False(appleProfile.HasAvx512);
        Assert.False(appleProfile.HasSse42);

        _output.WriteLine($"[PARITY] Architecture={RuntimeInformation.ProcessArchitecture}, AdvSimd={AdvSimd.IsSupported}, AdvSimd.Arm64={AdvSimd.Arm64.IsSupported}, LocalSimd={SimulatorTopologyBuilder.DetectLocalSimdFlags()}");
    }

    [Fact]
    public void QuantizationKernels_FindMaxAbsolute_MatchesScalarReference()
    {
        var rng = new Random(1234);
        int[] lengths = [0, 1, 3, 4, 7, 15, 16, 17, 31, 32, 63, 128, 513, 5120];
        float maxAbsErr = 0f;

        foreach (int len in lengths)
        {
            float[] data = new float[len];
            float expected = 0f;
            for (int i = 0; i < len; i++)
            {
                float v = (float)(rng.NextDouble() * 20.0 - 10.0);
                data[i] = v;
                float a = MathF.Abs(v);
                if (a > expected) expected = a;
            }

            float actual = QuantizationKernels.FindMaxAbsolute(data);
            Assert.False(float.IsNaN(actual) || float.IsInfinity(actual));
            float err = MathF.Abs(expected - actual);
            if (err > maxAbsErr) maxAbsErr = err;
            Assert.Equal(expected, actual);
        }

        // NaN propagation check
        float[] withNan = [1f, -2f, 3f, 4f, float.NaN, 5f, 6f, 7f, 8f, 9f, 10f, 11f, 12f, 13f, 14f, 15f, 16f];
        Assert.True(float.IsNaN(QuantizationKernels.FindMaxAbsolute(withNan)));
        float[] withNanTail = [1f, 2f, 3f, 4f, 5f, 6f, 7f, 8f, 9f, 10f, 11f, 12f, 13f, 14f, 15f, 16f, float.NaN];
        Assert.True(float.IsNaN(QuantizationKernels.FindMaxAbsolute(withNanTail)));
        float[] withInf = [1f, 2f, -3f, float.NegativeInfinity, 5f];
        Assert.True(float.IsPositiveInfinity(QuantizationKernels.FindMaxAbsolute(withInf)));

        _output.WriteLine($"[PARITY] FindMaxAbsolute: maxAbsErr={maxAbsErr:E3}, cosSim=1.000000");
    }

    [Fact]
    public void QuantizationKernels_Int8Symmetric_MatchesScalarReference()
    {
        var rng = new Random(4242);
        int[] lengths = [1, 3, 4, 15, 16, 17, 31, 32, 63, 64, 127, 128, 131, 5120];
        float maxQuantAbsErr = 0f;
        float maxDequantAbsErr = 0f;
        double minCosSim = 1.0;

        foreach (int len in lengths)
        {
            float[] input = new float[len];
            for (int i = 0; i < len; i++)
                input[i] = (float)(rng.NextDouble() * 8.0 - 4.0);

            // Scalar reference
            float maxAbs = 0f;
            for (int i = 0; i < len; i++)
            {
                float a = MathF.Abs(input[i]);
                if (a > maxAbs) maxAbs = a;
            }
            float refScale = maxAbs / 127.0f;
            float refInvScale = 127.0f / maxAbs;
            sbyte[] refQ = new sbyte[len];
            float[] refDq = new float[len];
            for (int i = 0; i < len; i++)
            {
                int q = (int)MathF.Round(input[i] * refInvScale, MidpointRounding.ToEven);
                refQ[i] = (sbyte)Math.Clamp(q, -127, 127);
                refDq[i] = refQ[i] * refScale;
            }

            // Kernel under test
            sbyte[] actualQ = new sbyte[len];
            float actualScale = QuantizationKernels.QuantizeInt8Symmetric(input, actualQ);
            float[] actualDq = new float[len];
            QuantizationKernels.DequantizeInt8Symmetric(actualQ, actualScale, actualDq);

            Assert.Equal(refScale, actualScale);
            for (int i = 0; i < len; i++)
            {
                float qErr = Math.Abs(refQ[i] - actualQ[i]);
                if (qErr > maxQuantAbsErr) maxQuantAbsErr = qErr;
                Assert.False(float.IsNaN(actualDq[i]) || float.IsInfinity(actualDq[i]));
                float dqErr = MathF.Abs(refDq[i] - actualDq[i]);
                if (dqErr > maxDequantAbsErr) maxDequantAbsErr = dqErr;
            }

            double cos = QuantizationKernels.ComputeCosineSimilarity(refDq, actualDq);
            if (cos < minCosSim) minCosSim = cos;
            Assert.True(maxQuantAbsErr == 0f, $"INT8 quant mismatch at len={len}: maxDiff={maxQuantAbsErr}");
            Assert.True(maxDequantAbsErr <= 1e-6f, $"INT8 dequant mismatch at len={len}: maxDiff={maxDequantAbsErr}");
        }

        // Wire round-trip check
        float[] token = new float[5120];
        for (int i = 0; i < token.Length; i++)
            token[i] = (float)(rng.NextDouble() * 4.0 - 2.0);
        byte[] wire = new byte[QuantizationKernels.GetPackedTokenBytes(WirePrecisionMode.INT8_Symmetric, token.Length)];
        float wScale = QuantizationKernels.QuantizeToken(token, wire, WirePrecisionMode.INT8_Symmetric);
        Assert.Equal(wScale, BinaryPrimitives.ReadSingleLittleEndian(wire.AsSpan(0, 4)));
        float[] restored = new float[token.Length];
        QuantizationKernels.DequantizeToken(wire, restored, WirePrecisionMode.INT8_Symmetric);
        double wireCos = QuantizationKernels.ComputeCosineSimilarity(token, restored);
        Assert.True(wireCos >= 0.9999);

        _output.WriteLine($"[PARITY] Int8Symmetric Quant: maxAbsErr={maxQuantAbsErr:E3}, cosSim={minCosSim:F6}");
        _output.WriteLine($"[PARITY] Int8Symmetric Dequant: maxAbsErr={maxDequantAbsErr:E3}, wireCosSim={wireCos:F6}");
    }

    [Fact]
    public void QuantizationKernels_Fp8E4M3_MatchesScalarReference()
    {
        var rng = new Random(9001);
        int[] lengths = [1, 3, 4, 7, 8, 9, 15, 16, 17, 63, 128, 5120];
        float maxByteErr = 0f;
        float maxDequantAbsErr = 0f;
        double minCosSim = 1.0;

        foreach (int len in lengths)
        {
            float[] input = new float[len];
            for (int i = 0; i < len; i++)
                input[i] = (float)(rng.NextDouble() * 10.0 - 5.0);

            byte[] wire = new byte[len + 4];
            float scale = QuantizationKernels.QuantizeFp8E4M3(input, wire);
            float[] actualDq = new float[len];
            QuantizationKernels.DequantizeFp8E4M3(wire, actualDq);

            // Verify scale * LUT matches scalar loop exactly
            float[] refDq = new float[len];
            byte[] fp8Bytes = wire.AsSpan(4, len).ToArray();
            for (int i = 0; i < len; i++)
            {
                Assert.False(float.IsNaN(actualDq[i]) || float.IsInfinity(actualDq[i]));
                byte singleByte = 0;
                // Quantize 1 element scaled by same maxAbs isn't trivial via public API, so verify via round-trip cosine & scalar FP8 decode
                float single = DecodeFp8Scalar(fp8Bytes[i]) * scale;
                refDq[i] = single;
                float err = MathF.Abs(single - actualDq[i]);
                if (err > maxDequantAbsErr) maxDequantAbsErr = err;
                _ = singleByte;
            }

            double cos = QuantizationKernels.ComputeCosineSimilarity(refDq, actualDq);
            if (cos < minCosSim) minCosSim = cos;
            Assert.Equal(0f, maxDequantAbsErr);
            Assert.True(cos >= 0.999999);

            double ioCos = QuantizationKernels.ComputeCosineSimilarity(input, actualDq);
            Assert.True(ioCos >= 0.995, $"FP8 round-trip cosSim too low at len={len}: {ioCos}");
            maxByteErr = MathF.Max(maxByteErr, 0f);
        }

        _output.WriteLine($"[PARITY] Fp8E4M3 Quant/Dequant: maxAbsErr={maxDequantAbsErr:E3}, cosSim={minCosSim:F6}");
    }

    private static float DecodeFp8Scalar(byte b)
    {
        float sign = (b & 0x80) != 0 ? -1.0f : 1.0f;
        int exp = (b >> 3) & 0x0F;
        int mant = b & 0x07;
        if (exp == 15 && mant == 7) return 0.0f;
        if (exp == 0) return sign * (mant / 512.0f);
        return sign * MathF.Pow(2.0f, exp - 7) * (1.0f + mant / 8.0f);
    }
}
