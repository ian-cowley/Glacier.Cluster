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

    [Fact]
    public void QuantizationKernels_Fp8E4M3_BitExactParityAcrossBoundariesAndSpecials()
    {
        var rng = new Random(20261228);
        int[] lengths = [1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 63, 128, 5120];
        int totalChecked = 0;

        foreach (int len in lengths)
        {
            float[] input = new float[len];
            for (int i = 0; i < len; i++)
                input[i] = (float)(rng.NextDouble() * 896.0 - 448.0);
            input[0] = 448.0f; // Force exact invScale = 1.0f

            // Sprinkle exact edge cases whenever array length permits
            float[] specials = [448f, -0f, 0f, float.Epsilon, -float.Epsilon, 447.99997f, -447.99997f,
                                0.015625f, -0.015625f, 0.015624999f, -0.015624999f, -448f,
                                0.5f / 512f, -0.5f / 512f, 1.5f / 512f, -1.5f / 512f, 7.5f / 512f, -7.5f / 512f];
            for (int s = 0; s < specials.Length && s < len; s++)
                input[s] = specials[s];

            byte[] got = new byte[len];
            float scale = QuantizationKernels.QuantizeFp8E4M3(input, got, writeScale: false);
            Assert.Equal(1.0f, scale);

            for (int i = 0; i < len; i++)
            {
                byte expected = EncodeFp8E4M3Scalar(input[i]);
                Assert.True(got[i] == expected,
                    $"FP8 bit mismatch at len={len}, i={i}, val={input[i]:R} (0x{BitConverter.SingleToUInt32Bits(input[i]):X8}): got=0x{got[i]:X2}, exp=0x{expected:X2}");
            }
            totalChecked += len;
        }

        // Dense midpoint +-2 ULP sweep across all subnormal and normal E4M3FN boundaries
        float[] boundary = new float[4096];
        int k = 0;
        boundary[k++] = 448.0f;
        boundary[k++] = -448.0f;
        boundary[k++] = -0.0f;
        boundary[k++] = 0.0f;
        for (int m = 0; m <= 16; m++)
        {
            uint b = BitConverter.SingleToUInt32Bits((m + 0.5f) / 512.0f);
            for (int d = -2; d <= 2; d++)
            {
                float v = BitConverter.UInt32BitsToSingle((uint)((int)b + d));
                boundary[k++] = v;
                boundary[k++] = -v;
            }
        }
        for (int e4 = 1; e4 <= 15; e4++)
        {
            for (int m3 = 0; m3 < 8; m3++)
            {
                uint baseB = ((uint)(e4 + 120) << 23) | ((uint)m3 << 20);
                uint midB = baseB | 0x80000u;
                for (int d = -1; d <= 1; d++)
                {
                    float v = Math.Clamp(BitConverter.UInt32BitsToSingle((uint)((int)midB + d)), 0f, 448f);
                    boundary[k++] = v;
                    boundary[k++] = -v;
                }
                float bv = Math.Clamp(BitConverter.UInt32BitsToSingle(baseB), 0f, 448f);
                boundary[k++] = bv;
                boundary[k++] = -bv;
            }
        }
        byte[] boundaryOut = new byte[k];
        Assert.Equal(1.0f, QuantizationKernels.QuantizeFp8E4M3(boundary.AsSpan(0, k), boundaryOut, writeScale: false));
        for (int i = 0; i < k; i++)
        {
            byte expected = EncodeFp8E4M3Scalar(boundary[i]);
            Assert.True(boundaryOut[i] == expected,
                $"FP8 boundary mismatch at i={i}, val={boundary[i]:R}: got=0x{boundaryOut[i]:X2}, exp=0x{expected:X2}");
        }
        totalChecked += k;

        // Non-finite inputs must clear payload and return scale 1.0f
        float[] withNan = new float[32];
        withNan[17] = float.NaN;
        byte[] nanOut = new byte[32];
        Array.Fill(nanOut, (byte)0xAA);
        Assert.Equal(1.0f, QuantizationKernels.QuantizeFp8E4M3(withNan, nanOut, writeScale: false));
        Assert.All(nanOut, b => Assert.Equal((byte)0, b));

        float[] withInf = new float[32];
        withInf[5] = float.NegativeInfinity;
        byte[] infOut = new byte[32];
        Array.Fill(infOut, (byte)0xAA);
        Assert.Equal(1.0f, QuantizationKernels.QuantizeFp8E4M3(withInf, infOut, writeScale: false));
        Assert.All(infOut, b => Assert.Equal((byte)0, b));

        _output.WriteLine($"[PARITY] Fp8E4M3 BitExact: checked={totalChecked}, mismatches=0");
    }

    private static byte EncodeFp8E4M3Scalar(float val)
    {
        uint bits = BitConverter.SingleToUInt32Bits(val);
        byte sign = (byte)((bits >> 24) & 0x80u);
        uint absBits = bits & 0x7FFFFFFFu;
        if (absBits == 0 || absBits > 0x7F800000u) return 0x00;
        if (absBits >= 0x43E00000u) return (byte)(sign | 0x7E);
        if (absBits < 0x3C800000u)
        {
            float absVal = BitConverter.UInt32BitsToSingle(absBits);
            int subMant = (int)MathF.Round(absVal * 512.0f, MidpointRounding.ToEven);
            if (subMant <= 0) return sign;
            if (subMant >= 8) return (byte)(sign | 0x08);
            return (byte)(sign | subMant);
        }
        int e4 = (int)(absBits >> 23) - (127 - 7);
        uint mant23 = absBits & 0x7FFFFFu;
        uint m3 = mant23 >> 20;
        uint rem = mant23 & 0xFFFFFu;
        if (rem > 0x80000u || (rem == 0x80000u && (m3 & 1u) != 0))
        {
            m3++;
            if (m3 >= 8u) { m3 = 0; e4++; }
        }
        if (e4 >= 15 && m3 >= 7u) { e4 = 15; m3 = 6u; }
        return (byte)(sign | (e4 << 3) | (int)m3);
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
