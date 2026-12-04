namespace Glacier.Cluster.Shuffle;

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Glacier.Cluster.Protocol;
using Glacier.Cluster.Security;

/// <summary>
/// Encapsulates a complete parsed Glacier.Cluster wire frame.
/// </summary>
public readonly struct ClusterFrame : IDisposable
{
    public readonly ClusterFrameHeader Header;
    public readonly ReadOnlyMemory<byte> Payload;
    private readonly IMemoryOwner<byte>? _owner;

    public ClusterFrame(ClusterFrameHeader header, ReadOnlyMemory<byte> payload)
    {
        Header = header;
        Payload = payload;
        _owner = null;
    }

    internal ClusterFrame(ClusterFrameHeader header, IMemoryOwner<byte> owner, int length)
    {
        Header = header;
        Payload = owner.Memory.Slice(0, length);
        _owner = owner;
    }

    public ClusterFrame(ClusterFrameHeader header, ReadOnlySequence<byte> payloadSequence)
    {
        Header = header;
        if (payloadSequence.IsEmpty)
        {
            Payload = ReadOnlyMemory<byte>.Empty;
            _owner = null;
        }
        else
        {
            int len = checked((int)payloadSequence.Length);
            var owner = MemoryPool<byte>.Shared.Rent(len);
            payloadSequence.CopyTo(owner.Memory.Span);
            Payload = owner.Memory.Slice(0, len);
            _owner = owner;
        }
    }

    public void Dispose()
    {
        _owner?.Dispose();
    }
}

/// <summary>
/// Represents a persistent bi-directional duplex connection between the local node and a remote peer node.
/// Multiplexes concurrent request/response flows over a single pipe pair with serialized frame writes.
/// </summary>
public sealed class DuplexConnection : IAsyncDisposable, IDisposable
{
    private readonly Guid _remoteNodeId;
    private readonly IDuplexPipe _duplexPipe;
    private readonly Socket? _underlyingSocket;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly ConcurrentDictionary<ulong, TaskCompletionSource<ClusterFrame>> _pendingRequests = new();
    private readonly Func<ClusterFrame, ValueTask>? _unsolicitedFrameHandler;
    private readonly Channel<ClusterFrame>? _unsolicitedChannel;
    private readonly CancellationTokenSource _cts = new();
    private readonly AsyncLocal<bool> _inInternalLoop = new();
    private Task? _readLoopTask;
    private Task? _unsolicitedDispatchTask;
    private Exception? _fatalException;
    private int _isDisposed;

    public Guid RemoteNodeId => _remoteNodeId;
    public bool IsConnected => Volatile.Read(ref _isDisposed) == 0;
    public IDuplexPipe Pipe => _duplexPipe;

    public DuplexConnection(
        Guid remoteNodeId,
        IDuplexPipe duplexPipe,
        Socket? underlyingSocket = null,
        Func<ClusterFrame, ValueTask>? unsolicitedFrameHandler = null)
    {
        _remoteNodeId = remoteNodeId;
        _duplexPipe = duplexPipe ?? throw new ArgumentNullException(nameof(duplexPipe));
        _underlyingSocket = underlyingSocket;
        _unsolicitedFrameHandler = unsolicitedFrameHandler;
        if (unsolicitedFrameHandler != null)
        {
            _unsolicitedChannel = Channel.CreateBounded<ClusterFrame>(new BoundedChannelOptions(1024)
            {
                SingleReader = true,
                SingleWriter = true,
                FullMode = BoundedChannelFullMode.Wait
            });
        }
    }

    /// <summary>Starts the continuous background read loop (and unsolicited handler dispatch loop).</summary>
    public void Start()
    {
        if (_unsolicitedChannel != null && _unsolicitedFrameHandler != null)
        {
            _unsolicitedDispatchTask = Task.Run(() => UnsolicitedDispatchLoopAsync(_cts.Token));
        }
        _readLoopTask = Task.Run(() => ReadLoopAsync(_cts.Token));
    }

    /// <summary>
    /// Writes a single frame atomically into the duplex pipe writer and flushes it.
    /// </summary>
    public async ValueTask SendFrameAsync(
        IClusterMessage message,
        ulong correlationId,
        byte flags = 0,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _isDisposed) != 0, this);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, _cts.Token);
        await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
        try
        {
            PipeWriter writer = _duplexPipe.Output;
            int payloadSize = message.GetByteCount();
            int totalFrameSize = ClusterFrameHeader.HeaderSize + payloadSize;

            Span<byte> span = writer.GetSpan(totalFrameSize);
            ClusterMessageSerializer.PackFrame(message, correlationId, flags, span);
            writer.Advance(totalFrameSize);

            FlushResult result = await writer.FlushAsync(linkedCts.Token).ConfigureAwait(false);
            if (result.IsCanceled || result.IsCompleted)
            {
                throw new InvalidOperationException($"PipeWriter completed or cancelled during frame send to {_remoteNodeId}.");
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// Writes pre-serialized frame bytes atomically into the duplex pipe writer and flushes it.
    /// </summary>
    public async ValueTask SendRawFrameAsync(
        ReadOnlyMemory<byte> frameBytes,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _isDisposed) != 0, this);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, _cts.Token);
        await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
        try
        {
            PipeWriter writer = _duplexPipe.Output;
            Memory<byte> span = writer.GetMemory(frameBytes.Length);
            frameBytes.CopyTo(span);
            writer.Advance(frameBytes.Length);

            FlushResult result = await writer.FlushAsync(linkedCts.Token).ConfigureAwait(false);
            if (result.IsCanceled || result.IsCompleted)
            {
                throw new InvalidOperationException($"PipeWriter completed or cancelled during frame send to {_remoteNodeId}.");
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// Sends a request frame and awaits the matching response frame correlated by CorrelationId.
    /// </summary>
    public async ValueTask<ClusterFrame> SendRequestAsync(
        IClusterMessage request,
        ulong correlationId,
        TimeSpan timeout,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _isDisposed) != 0, this);

        var tcs = new TaskCompletionSource<ClusterFrame>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_pendingRequests.TryAdd(correlationId, tcs))
        {
            throw new InvalidOperationException($"CorrelationId {correlationId} is already in flight for node {_remoteNodeId}.");
        }

        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token, _cts.Token);

        try
        {
            await SendFrameAsync(request, correlationId, flags: 0, ct).ConfigureAwait(false);

            return await tcs.Task.WaitAsync(linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            if (tcs.Task.IsFaulted && tcs.Task.Exception?.InnerException is { } fault)
            {
                ExceptionDispatchInfo.Capture(fault).Throw();
            }

            if (timeoutCts.IsCancellationRequested)
            {
                throw new TimeoutException($"Request with CorrelationId {correlationId} to node {_remoteNodeId} timed out after {timeout.TotalMilliseconds}ms.");
            }

            if (Volatile.Read(ref _fatalException) is { } fatal)
            {
                throw new IOException($"Connection to peer {_remoteNodeId} closed unexpectedly.", fatal);
            }

            throw new IOException($"Connection to peer {_remoteNodeId} closed before response for CorrelationId {correlationId} was received.");
        }
        finally
        {
            _pendingRequests.TryRemove(correlationId, out _);
        }
    }

    private async Task ReadLoopAsync(CancellationToken ct)
    {
        _inInternalLoop.Value = true;
        PipeReader reader = _duplexPipe.Input;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ReadResult result = await reader.ReadAsync(ct).ConfigureAwait(false);
                ReadOnlySequence<byte> buffer = result.Buffer;

                while (ClusterFrameReader.TryReadFrame(ref buffer, out ClusterFrameHeader header, out ReadOnlySequence<byte> payload))
                {
                    uint computedCrc = ClusterCrc32.Compute(in payload);
                    if (computedCrc != header.PayloadCrc32)
                    {
                        throw new InvalidDataException(
                            $"Frame CRC32 mismatch on {header.MessageType}: expected 0x{header.PayloadCrc32:X8}, computed 0x{computedCrc:X8}.");
                    }

                    ClusterFrame frame;
                    if (payload.IsEmpty)
                    {
                        frame = new ClusterFrame(header, ReadOnlyMemory<byte>.Empty);
                    }
                    else
                    {
                        int len = checked((int)payload.Length);
                        var owner = MemoryPool<byte>.Shared.Rent(len);
                        payload.CopyTo(owner.Memory.Span);
                        frame = new ClusterFrame(header, owner, len);
                    }

                    if (_pendingRequests.TryRemove(header.CorrelationId, out var tcs))
                    {
                        if (!tcs.TrySetResult(frame))
                        {
                            frame.Dispose();
                        }
                    }
                    else if (_unsolicitedChannel != null)
                    {
                        try
                        {
                            if (!_unsolicitedChannel.Writer.TryWrite(frame))
                            {
                                await _unsolicitedChannel.Writer.WriteAsync(frame, ct).ConfigureAwait(false);
                            }
                        }
                        catch
                        {
                            frame.Dispose();
                            throw;
                        }
                    }
                    else
                    {
                        frame.Dispose();
                    }
                }

                reader.AdvanceTo(buffer.Start, buffer.End);

                if (result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Interlocked.CompareExchange(ref _fatalException, ex, null);

            // Fault all pending requests with IOException
            foreach (var kvp in _pendingRequests)
            {
                kvp.Value.TrySetException(new IOException($"Connection to peer {_remoteNodeId} closed unexpectedly.", ex));
            }
            _pendingRequests.Clear();
        }
        finally
        {
            // Fault any remaining pending requests if the reader completed (EOF) without a response.
            foreach (var kvp in _pendingRequests)
            {
                kvp.Value.TrySetException(new IOException($"Connection to peer {_remoteNodeId} closed before response was received."));
            }
            _pendingRequests.Clear();

            _unsolicitedChannel?.Writer.TryComplete();
            await DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task UnsolicitedDispatchLoopAsync(CancellationToken ct)
    {
        _inInternalLoop.Value = true;
        if (_unsolicitedChannel == null || _unsolicitedFrameHandler == null) return;

        try
        {
            await foreach (var frame in _unsolicitedChannel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                using (frame)
                {
                    try
                    {
                        await _unsolicitedFrameHandler(frame).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        Trace.TraceWarning($"[DuplexConnection] Unsolicited frame handler error for peer {_remoteNodeId}: {ex.Message}");
                    }
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Graceful shutdown
        }
        finally
        {
            while (_unsolicitedChannel.Reader.TryRead(out var leftover))
            {
                leftover.Dispose();
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        _cts.Cancel();
        _unsolicitedChannel?.Writer.TryComplete();

        try
        {
            await _duplexPipe.Output.CompleteAsync().ConfigureAwait(false);
            await _duplexPipe.Input.CompleteAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Trace.TraceWarning($"[DuplexConnection] Pipe shutdown warning for peer {_remoteNodeId}: {ex.Message}");
        }

        if (_duplexPipe is IAsyncDisposable asyncDisposablePipe)
        {
            try { await asyncDisposablePipe.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) { Trace.TraceWarning($"[DuplexConnection] Async pipe dispose warning: {ex.Message}"); }
        }
        else if (_duplexPipe is IDisposable disposablePipe)
        {
            try { disposablePipe.Dispose(); }
            catch (Exception ex) { Trace.TraceWarning($"[DuplexConnection] Pipe dispose warning: {ex.Message}"); }
        }

        _underlyingSocket?.Dispose();

        // Fault any remaining pending requests
        foreach (var kvp in _pendingRequests)
        {
            kvp.Value.TrySetException(new ObjectDisposedException(nameof(DuplexConnection)));
        }
        _pendingRequests.Clear();

        if (!_inInternalLoop.Value)
        {
            if (_readLoopTask != null)
            {
                try { await _readLoopTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }
            if (_unsolicitedDispatchTask != null)
            {
                try { await _unsolicitedDispatchTask.ConfigureAwait(false); }
                catch (OperationCanceledException) { }
            }
        }

        _writeLock.Dispose();
        _cts.Dispose();
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        _cts.Cancel();
        _unsolicitedChannel?.Writer.TryComplete();

        try { _duplexPipe.Output.Complete(); } catch (Exception ex) { Trace.TraceWarning($"[DuplexConnection] Output complete warning: {ex.Message}"); }
        try { _duplexPipe.Input.Complete(); } catch (Exception ex) { Trace.TraceWarning($"[DuplexConnection] Input complete warning: {ex.Message}"); }

        if (_duplexPipe is IDisposable disposablePipe)
        {
            try { disposablePipe.Dispose(); } catch (Exception ex) { Trace.TraceWarning($"[DuplexConnection] Pipe dispose warning: {ex.Message}"); }
        }

        _underlyingSocket?.Dispose();

        foreach (var kvp in _pendingRequests)
        {
            kvp.Value.TrySetException(new ObjectDisposedException(nameof(DuplexConnection)));
        }
        _pendingRequests.Clear();

        _writeLock.Dispose();
        _cts.Dispose();
    }
}

/// <summary>
/// Connection factory delegate allowing transparent swapping of physical TCP sockets or in-process IDuplexPipes.
/// </summary>
public delegate ValueTask<IDuplexPipe> DuplexTransportFactory(
    Guid remoteNodeId,
    EndPoint remoteEndPoint,
    CancellationToken cancellationToken);

/// <summary>
/// Manages exactly ONE bi-directional duplex connection per cluster node pair.
/// Prevents O(N^2) socket exhaustion and arbitrates symmetric connection establishment races via deterministic GUID comparison.
/// </summary>
public sealed class DuplexConnectionPool : IAsyncDisposable, IDisposable
{
    private readonly Guid _localNodeId;
    private readonly ConcurrentDictionary<Guid, DuplexConnection> _activeConnections = new();
    private readonly ConcurrentDictionary<Guid, SemaphoreSlim> _connectionLocks = new();
    private readonly DuplexTransportFactory _transportFactory;
    private readonly Func<ClusterFrame, ValueTask>? _inboundFrameHandler;
    private readonly bool _requireEncryptedTransport;
    private readonly PqcTransportOptions? _transportOptions;
    private readonly PqcClusterAuthContext? _authContext;
    private readonly bool _ownsAuthContext;
    private ulong _nextCorrelationId;
    private int _isDisposed;

    public Guid LocalNodeId => _localNodeId;
    public int ActiveConnectionCount => _activeConnections.Count;

    public DuplexConnectionPool(
        Guid localNodeId,
        DuplexTransportFactory? transportFactory = null,
        Func<ClusterFrame, ValueTask>? inboundFrameHandler = null,
        string? clusterSecret = null,
        bool requireEncryptedTransport = false,
        ClusterSecretKdfMode secretKdfMode = ClusterSecretKdfMode.Argon2idPrecomputed,
        PqcTransportOptions? transportOptions = null)
    {
        _localNodeId = localNodeId;
        _requireEncryptedTransport = requireEncryptedTransport;
        _transportOptions = transportOptions;
        _authContext = PqcClusterAuthContext.CreateForNode(
            clusterSecret,
            requireEncryptedTransport,
            secretKdfMode,
            transportOptions,
            nameof(clusterSecret));
        _ownsAuthContext = _authContext != null;
        _transportFactory = transportFactory ?? CreateDefaultSocketTransportAsync;
        _inboundFrameHandler = inboundFrameHandler;
    }

    /// <summary>Generates a cluster-unique correlation ID for request/response multiplexing.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ulong NextCorrelationId() => Interlocked.Increment(ref _nextCorrelationId);

    /// <summary>
    /// Gets an existing active connection to the specified peer or atomically creates a new one.
    /// </summary>
    public async ValueTask<DuplexConnection> GetOrCreateConnectionAsync(
        Guid remoteNodeId,
        EndPoint remoteEndPoint,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _isDisposed) != 0, this);

        if (_activeConnections.TryGetValue(remoteNodeId, out var existing) && existing.IsConnected)
        {
            return existing;
        }

        SemaphoreSlim gate = _connectionLocks.GetOrAdd(remoteNodeId, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_activeConnections.TryGetValue(remoteNodeId, out existing) && existing.IsConnected)
            {
                return existing;
            }

            IDuplexPipe pipe = await _transportFactory(remoteNodeId, remoteEndPoint, ct).ConfigureAwait(false);
            if (_requireEncryptedTransport && pipe is not PqcClusterTransport)
            {
                if (pipe is IAsyncDisposable asyncDisp) await asyncDisp.DisposeAsync().ConfigureAwait(false);
                else if (pipe is IDisposable disp) disp.Dispose();
                throw new UnauthorizedAccessException("Encrypted PqcClusterTransport is required.");
            }

            var connection = new DuplexConnection(remoteNodeId, pipe, unsolicitedFrameHandler: _inboundFrameHandler);
            connection.Start();

            _activeConnections[remoteNodeId] = connection;
            return connection;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// Registers an accepted inbound connection from a remote peer, resolving simultaneous connect races.
    /// Uses deterministic GUID comparison: the node with the smaller GUID is the winning initiator.
    /// </summary>
    public async ValueTask<DuplexConnection> RegisterInboundConnectionAsync(
        Guid remoteNodeId,
        IDuplexPipe pipe,
        Socket? underlyingSocket = null)
    {
        ArgumentNullException.ThrowIfNull(pipe);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _isDisposed) != 0, this);
        if (_requireEncryptedTransport && pipe is not PqcClusterTransport)
        {
            throw new UnauthorizedAccessException("Encrypted PqcClusterTransport is required.");
        }

        SemaphoreSlim gate = _connectionLocks.GetOrAdd(remoteNodeId, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_activeConnections.TryGetValue(remoteNodeId, out var existing) && existing.IsConnected)
            {
                // Tie-breaking rule: The connection initiated by the node with smaller GUID wins
                Span<byte> localBytes = stackalloc byte[16];
                Span<byte> remoteBytes = stackalloc byte[16];
                _localNodeId.TryWriteBytes(localBytes);
                remoteNodeId.TryWriteBytes(remoteBytes);

                int cmp = localBytes.SequenceCompareTo(remoteBytes);
                if (cmp < 0)
                {
                    // Local initiated connection wins; reject/close incoming
                    var incomingConn = new DuplexConnection(remoteNodeId, pipe, underlyingSocket);
                    await incomingConn.DisposeAsync().ConfigureAwait(false);
                    return existing;
                }
                else
                {
                    // Remote initiated connection wins; dispose old local one and accept new
                    await existing.DisposeAsync().ConfigureAwait(false);
                }
            }

            var newConn = new DuplexConnection(remoteNodeId, pipe, underlyingSocket, _inboundFrameHandler);
            newConn.Start();
            _activeConnections[remoteNodeId] = newConn;
            return newConn;
        }
        finally
        {
            gate.Release();
        }
    }

    private async ValueTask<IDuplexPipe> CreateDefaultSocketTransportAsync(
        Guid remoteNodeId,
        EndPoint endPoint,
        CancellationToken ct)
    {
        IDuplexPipe rawPipe = await DefaultSocketTransportFactory(remoteNodeId, endPoint, ct).ConfigureAwait(false);
        if (_authContext != null)
        {
            return await PqcClusterTransport.ConnectAsync(rawPipe, _authContext, _transportOptions, ct).ConfigureAwait(false);
        }
        return rawPipe;
    }

    private static async ValueTask<IDuplexPipe> DefaultSocketTransportFactory(
        Guid remoteNodeId,
        EndPoint endPoint,
        CancellationToken ct)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = true
        };
        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
        if (OperatingSystem.IsWindows() || OperatingSystem.IsLinux() || OperatingSystem.IsMacOS())
        {
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 5);
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 1);
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, 5);
        }
        socket.ReceiveTimeout = 120_000;
        socket.SendTimeout = 120_000;

        await socket.ConnectAsync(endPoint, ct).ConfigureAwait(false);
        return new SocketDuplexPipe(socket);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        foreach (var kvp in _activeConnections)
        {
            await kvp.Value.DisposeAsync().ConfigureAwait(false);
        }
        _activeConnections.Clear();

        foreach (var kvp in _connectionLocks)
        {
            kvp.Value.Dispose();
        }
        _connectionLocks.Clear();
        if (_ownsAuthContext)
        {
            _authContext?.Dispose();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _isDisposed, 1) != 0)
            return;

        foreach (var kvp in _activeConnections)
        {
            kvp.Value.Dispose();
        }
        _activeConnections.Clear();

        foreach (var kvp in _connectionLocks)
        {
            kvp.Value.Dispose();
        }
        _connectionLocks.Clear();
        if (_ownsAuthContext)
        {
            _authContext?.Dispose();
        }
    }
}
