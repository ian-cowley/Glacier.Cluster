namespace Glacier.Cluster.Inference.Pipeline;

using System;
using System.Runtime.CompilerServices;
using Glacier.Cluster.Protocol.Inference;

/// <summary>
/// Decision outcome returned by <see cref="JuDiDivergenceGate.EvaluateCandidate"/>.
/// </summary>
public readonly record struct JuDiAcceptanceDecision(
    bool Accepted,
    bool IsExactMatch,
    bool IsJuDiRelaxedAccept,
    JuDiSpanZone Zone);

/// <summary>
/// Opt-in, training-free JuDi (Jan 2026) delimiter-aware divergence acceptance gate.
/// Toggles relaxed acceptance (<c>p_target(y_hat) &gt;= tau * p_max</c>) strictly inside
/// <c>&lt;think&gt;</c> and free-form prose spans while unconditionally enforcing 100% strict
/// <c>EXACT_MATCH</c> inside <c>&lt;tool_call&gt;...&lt;/tool_call&gt;</c>, structured JSON objects/arrays,
/// and markdown code fences (<c>```...```</c>).
/// Strictly zero heap allocations on the token streaming hot path.
/// </summary>
public sealed class JuDiDivergenceGate
{
    private const int TailCapacity = 32;

    private static readonly char[] ToolCallOpen = "<tool_call>".ToCharArray();
    private static readonly char[] ToolCallClose = "</tool_call>".ToCharArray();
    private static readonly char[] CodeFenceDelimiter = "```".ToCharArray();

    private readonly char[] _tailBuffer = new char[TailCapacity];
    private int _tailCount;

    private bool _inToolCall;
    private bool _inCodeFence;
    private int _jsonBraceDepth;
    private int _jsonBracketDepth;
    private bool _inJsonString;
    private bool _jsonEscapeNext;

    public bool Enabled { get; set; }
    public float Tau { get; }

    public long TotalEvaluated { get; private set; }
    public long ExactAccepts { get; private set; }
    public long JuDiRelaxedAccepts { get; private set; }
    public long Rejects { get; private set; }
    public long ProtectedSpanEvaluations { get; private set; }
    public long ProtectedSpanNonExactAccepts { get; private set; }

    /// <summary>
    /// Current semantic zone governing acceptance strictness.
    /// </summary>
    public JuDiSpanZone CurrentZone
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (_inToolCall) return JuDiSpanZone.ToolCall;
            if (_inCodeFence) return JuDiSpanZone.CodeFence;
            if (_jsonBraceDepth > 0 || _jsonBracketDepth > 0) return JuDiSpanZone.JsonStructured;
            return JuDiSpanZone.ThinkProse;
        }
    }

    public bool IsInProtectedSpan
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => CurrentZone != JuDiSpanZone.ThinkProse;
    }

    /// <summary>
    /// Creates a new <see cref="JuDiDivergenceGate"/>.
    /// Defaults to opt-in disabled (<paramref name="enabled"/> = <c>false</c>) for strict backwards compatibility.
    /// </summary>
    public JuDiDivergenceGate(bool enabled = false, float tau = 0.70f)
    {
        if (!float.IsFinite(tau) || tau <= 0f || tau > 1f)
            throw new ArgumentOutOfRangeException(nameof(tau), tau, "JuDi threshold tau must be finite and in (0, 1].");

        Enabled = enabled;
        Tau = tau;
    }

    /// <summary>
    /// Resets the delimiter parser state and telemetry counters for a fresh generation sequence.
    /// </summary>
    public void Reset()
    {
        _tailCount = 0;
        _inToolCall = false;
        _inCodeFence = false;
        _jsonBraceDepth = 0;
        _jsonBracketDepth = 0;
        _inJsonString = false;
        _jsonEscapeNext = false;
        TotalEvaluated = 0;
        ExactAccepts = 0;
        JuDiRelaxedAccepts = 0;
        Rejects = 0;
        ProtectedSpanEvaluations = 0;
        ProtectedSpanNonExactAccepts = 0;
    }

    /// <summary>
    /// Seeds prompt context text into the delimiter state machine so prompts ending inside
    /// <c>&lt;tool_call&gt;</c>, <c>```</c>, or JSON start in the exact protected zone.
    /// Zero heap allocations.
    /// </summary>
    public void SeedContext(ReadOnlySpan<char> promptPrefix)
    {
        Reset();
        AdvanceState(promptPrefix);
    }

    /// <summary>
    /// Evaluates whether a draft token should be accepted at the current sequence position.
    /// Does NOT advance the delimiter state machine; call <see cref="CommitTokenText"/> with the
    /// final committed token text (accepted draft token or target bonus token).
    /// Zero heap allocations.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public JuDiAcceptanceDecision EvaluateCandidate(
        int draftTokenId,
        int targetArgmaxTokenId,
        float targetProbOfDraft,
        float targetMaxProb,
        ReadOnlySpan<char> draftTokenText = default)
    {
        TotalEvaluated++;
        JuDiSpanZone zone = CurrentZone;

        // If the candidate token itself opens a protected delimiter (<tool_call>, ```, {, [),
        // treat this position as strictly protected so structural openers can never diverge.
        bool tokenOpensProtected = ContainsProtectedOpener(draftTokenText);
        bool strictlyProtected = zone != JuDiSpanZone.ThinkProse || tokenOpensProtected;
        JuDiSpanZone effectiveZone = zone != JuDiSpanZone.ThinkProse
            ? zone
            : (tokenOpensProtected ? ClassifyOpenerZone(draftTokenText) : JuDiSpanZone.ThinkProse);

        if (strictlyProtected)
        {
            ProtectedSpanEvaluations++;
        }

        if (draftTokenId == targetArgmaxTokenId)
        {
            ExactAccepts++;
            return new JuDiAcceptanceDecision(
                Accepted: true,
                IsExactMatch: true,
                IsJuDiRelaxedAccept: false,
                Zone: effectiveZone);
        }

        if (!Enabled || strictlyProtected)
        {
            Rejects++;
            return new JuDiAcceptanceDecision(
                Accepted: false,
                IsExactMatch: false,
                IsJuDiRelaxedAccept: false,
                Zone: effectiveZone);
        }

        if (float.IsFinite(targetProbOfDraft) &&
            float.IsFinite(targetMaxProb) &&
            targetMaxProb > 0f &&
            targetProbOfDraft > 0f &&
            targetProbOfDraft >= Tau * targetMaxProb)
        {
            JuDiRelaxedAccepts++;
            return new JuDiAcceptanceDecision(
                Accepted: true,
                IsExactMatch: false,
                IsJuDiRelaxedAccept: true,
                Zone: JuDiSpanZone.ThinkProse);
        }

        Rejects++;
        return new JuDiAcceptanceDecision(
            Accepted: false,
            IsExactMatch: false,
            IsJuDiRelaxedAccept: false,
            Zone: JuDiSpanZone.ThinkProse);
    }

    /// <summary>
    /// Advances the streaming delimiter state machine using the committed token text.
    /// Zero heap allocations.
    /// </summary>
    public void CommitTokenText(ReadOnlySpan<char> committedTokenText)
    {
        AdvanceState(committedTokenText);
    }

    private void AdvanceState(ReadOnlySpan<char> text)
    {
        for (int i = 0; i < text.Length; i++)
        {
            char c = text[i];
            AppendTailChar(c);

            // 1. Track <tool_call> and </tool_call> tags (outside code fences)
            if (!_inCodeFence)
            {
                if (!_inToolCall && TailEndsWith(ToolCallOpen))
                {
                    _inToolCall = true;
                    continue;
                }

                if (_inToolCall && TailEndsWith(ToolCallClose))
                {
                    _inToolCall = false;
                    // Clear any JSON nesting that lived inside the closed tool call
                    _jsonBraceDepth = 0;
                    _jsonBracketDepth = 0;
                    _inJsonString = false;
                    _jsonEscapeNext = false;
                    continue;
                }
            }

            // 2. Track markdown code fences ``` (outside <tool_call>)
            if (!_inToolCall && TailEndsWith(CodeFenceDelimiter))
            {
                _inCodeFence = !_inCodeFence;
                // Clear tail so a 4th backtick does not re-trigger immediately
                _tailCount = 0;
                continue;
            }

            // 3. Track structured JSON object/array spans when outside tool_call and code fences
            if (!_inToolCall && !_inCodeFence)
            {
                if (_jsonBraceDepth > 0 || _jsonBracketDepth > 0)
                {
                    if (_inJsonString)
                    {
                        if (_jsonEscapeNext)
                        {
                            _jsonEscapeNext = false;
                        }
                        else if (c == '\\')
                        {
                            _jsonEscapeNext = true;
                        }
                        else if (c == '"')
                        {
                            _inJsonString = false;
                        }
                    }
                    else
                    {
                        if (c == '"')
                        {
                            _inJsonString = true;
                        }
                        else if (c == '{')
                        {
                            _jsonBraceDepth++;
                        }
                        else if (c == '}' && _jsonBraceDepth > 0)
                        {
                            _jsonBraceDepth--;
                        }
                        else if (c == '[')
                        {
                            _jsonBracketDepth++;
                        }
                        else if (c == ']' && _jsonBracketDepth > 0)
                        {
                            _jsonBracketDepth--;
                        }
                    }
                }
                else
                {
                    if (c == '{')
                    {
                        _jsonBraceDepth = 1;
                        _inJsonString = false;
                        _jsonEscapeNext = false;
                    }
                    else if (c == '[')
                    {
                        _jsonBracketDepth = 1;
                        _inJsonString = false;
                        _jsonEscapeNext = false;
                    }
                }
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AppendTailChar(char c)
    {
        if (_tailCount < TailCapacity)
        {
            _tailBuffer[_tailCount++] = c;
        }
        else
        {
            Array.Copy(_tailBuffer, 1, _tailBuffer, 0, TailCapacity - 1);
            _tailBuffer[TailCapacity - 1] = c;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TailEndsWith(ReadOnlySpan<char> pattern)
    {
        if (_tailCount < pattern.Length)
            return false;

        int start = _tailCount - pattern.Length;
        for (int i = 0; i < pattern.Length; i++)
        {
            if (_tailBuffer[start + i] != pattern[i])
                return false;
        }
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool ContainsProtectedOpener(ReadOnlySpan<char> tokenText)
    {
        if (tokenText.IsEmpty)
            return false;

        for (int i = 0; i < tokenText.Length; i++)
        {
            char c = tokenText[i];
            if (c == '{' || c == '[' || c == '`')
                return true;
            if (c == '<' && tokenText.Slice(i).IndexOf("tool_call".AsSpan(), StringComparison.Ordinal) >= 0)
                return true;
        }
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static JuDiSpanZone ClassifyOpenerZone(ReadOnlySpan<char> tokenText)
    {
        if (tokenText.IndexOf("tool_call".AsSpan(), StringComparison.Ordinal) >= 0)
            return JuDiSpanZone.ToolCall;
        if (tokenText.IndexOf('`') >= 0)
            return JuDiSpanZone.CodeFence;
        return JuDiSpanZone.JsonStructured;
    }
}
