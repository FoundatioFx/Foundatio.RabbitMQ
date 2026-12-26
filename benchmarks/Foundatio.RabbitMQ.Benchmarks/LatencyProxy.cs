using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <summary>
/// A local TCP relay that holds every segment for a fixed time, so that a broker on the same machine
/// answers as slowly as one across a network.
/// </summary>
/// <remarks>
/// Timers cannot resolve fractions of a millisecond, so one thread spins while a segment is in flight.
/// That costs up to one core while traffic flows; an idle proxy costs nothing.
/// </remarks>
internal sealed class LatencyProxy : IAsyncDisposable
{
    private const int ReceiveBufferBytes = 64 * 1024;
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly BlockingCollection<Segment> _segments = [];
    private readonly CancellationTokenSource _stopping = new();
    private readonly List<Task> _relays = [];
    private readonly string _brokerHost;
    private readonly int _brokerPort;
    private readonly Thread _forwarder;
    private readonly Task _accepting;
    private long _delay;

    public LatencyProxy(string brokerHost, int brokerPort)
    {
        _brokerHost = brokerHost;
        _brokerPort = brokerPort;

        _listener.Start();
        _accepting = AcceptAsync();
        _forwarder = new Thread(Forward) { IsBackground = true, Name = nameof(LatencyProxy) };
        _forwarder.Start();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    /// <summary>
    /// How long a segment is held in each direction. Relaying takes time as well, so a round trip grows by more than twice this.
    /// </summary>
    public TimeSpan Delay
    {
        get => Stopwatch.GetElapsedTime(0, Volatile.Read(ref _delay));
        set => Volatile.Write(ref _delay, (long)(Math.Max(0, value.TotalSeconds) * Stopwatch.Frequency));
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                Socket client = await _listener.AcceptSocketAsync(_stopping.Token);
                _relays.Add(RelayAsync(client));
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task RelayAsync(Socket client)
    {
        var broker = new Socket(SocketType.Stream, ProtocolType.Tcp);
        try
        {
            client.NoDelay = true;
            broker.NoDelay = true;
            await broker.ConnectAsync(_brokerHost, _brokerPort, _stopping.Token);
        }
        catch (Exception ex) when (ex is SocketException or OperationCanceledException)
        {
            client.Dispose();
            broker.Dispose();
            return;
        }

        await Task.WhenAll(ReceiveAsync(client, broker), ReceiveAsync(broker, client));
    }

    /// <summary>
    /// Queues what <paramref name="source"/> sends. The end of the stream, or a failure, is queued as an empty segment
    /// so that the connection closes only after the data before it has been forwarded.
    /// </summary>
    private async Task ReceiveAsync(Socket source, Socket destination)
    {
        byte[] buffer = new byte[ReceiveBufferBytes];
        int received;
        do
        {
            try
            {
                received = await source.ReceiveAsync(buffer, _stopping.Token);
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException or OperationCanceledException)
            {
                received = 0;
            }

            byte[] data = ArrayPool<byte>.Shared.Rent(received);
            buffer.AsSpan(0, received).CopyTo(data);
            _segments.Add(new Segment(source, destination, data, received, Stopwatch.GetTimestamp() + Volatile.Read(ref _delay)));
        } while (received > 0);
    }

    /// <summary>
    /// Forwards segments in the order they arrived. The delay is the same for all of them, so that is also the order in which they fall due.
    /// </summary>
    private void Forward()
    {
        foreach (Segment segment in _segments.GetConsumingEnumerable())
        {
            while (Stopwatch.GetTimestamp() < segment.DueTimestamp)
                Thread.SpinWait(20);

            try
            {
                if (segment.Count > 0)
                {
                    segment.Destination.Send(segment.Data, 0, segment.Count, SocketFlags.None);
                }
                else
                {
                    segment.Source.Dispose();
                    segment.Destination.Dispose();
                }
            }
            catch (Exception ex) when (ex is SocketException or ObjectDisposedException)
            {
                segment.Source.Dispose();
                segment.Destination.Dispose();
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(segment.Data);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _stopping.CancelAsync();
        await _accepting;
        _listener.Dispose();

        await Task.WhenAll(_relays);
        _segments.CompleteAdding();
        _forwarder.Join();

        _segments.Dispose();
        _stopping.Dispose();
    }

    private readonly record struct Segment(Socket Source, Socket Destination, byte[] Data, int Count, long DueTimestamp);
}
