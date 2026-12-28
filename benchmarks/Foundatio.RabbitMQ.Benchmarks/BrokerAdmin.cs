using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using Foundatio.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <summary>
/// The harness's own connection to the broker. It declares, observes and removes what a scenario needs without going through the message bus being measured.
/// </summary>
internal sealed class BrokerAdmin : IAsyncDisposable
{
    private const string BuiltInExchange = "amq.fanout";
    private static readonly TimeSpan _timeout = TimeSpan.FromMinutes(2);
    private readonly IConnection _connection;
    private readonly IChannel _channel;

    private BrokerAdmin(IConnection connection, IChannel channel)
    {
        _connection = connection;
        _channel = channel;
    }

    public Version? ServerVersion => RabbitMQMessageBus.ParseServerVersion(_connection.ServerProperties);

    public static async Task<BrokerAdmin> ConnectAsync(string connectionString)
    {
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        IConnection connection = await factory.CreateConnectionAsync();
        return new BrokerAdmin(connection, await connection.CreateChannelAsync());
    }

    /// <summary>
    /// Measures the median time of one request and reply over a connection of its own.
    /// </summary>
    public static async Task<TimeSpan> MeasureRoundTripAsync(string connectionString)
    {
        await using BrokerAdmin admin = await ConnectAsync(connectionString);

        long warmUpEnds = Stopwatch.GetTimestamp() + Stopwatch.Frequency / 2;
        long ends = warmUpEnds + Stopwatch.Frequency / 2;
        var samples = new List<long>();
        long started;
        while ((started = Stopwatch.GetTimestamp()) < ends)
        {
            await admin._channel.ExchangeDeclarePassiveAsync(BuiltInExchange);
            if (started >= warmUpEnds)
                samples.Add(Stopwatch.GetTimestamp() - started);
        }

        samples.Sort();
        return Stopwatch.GetElapsedTime(0, samples[samples.Count / 2]);
    }

    /// <summary>
    /// Declares the exchange the way the message bus does. The broker rejects the bus's own declaration if the two ever differ.
    /// </summary>
    public Task DeclareExchangeAsync(string exchange, bool durable)
    {
        return _channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable, autoDelete: false);
    }

    /// <summary>
    /// Declares a classic queue that outlives its consumers and binds it to the exchange.
    /// A queue that is not durable is exclusive to this connection, because RabbitMQ 4.3+ refuses any other kind. Publishers still reach it through the exchange.
    /// </summary>
    public async Task DeclareQueueAsync(string queue, string exchange, bool durable)
    {
        await _channel.QueueDeclareAsync(queue, durable, exclusive: !durable, autoDelete: false);
        await _channel.QueueBindAsync(queue, exchange, routingKey: String.Empty);
    }

    public Task PurgeAsync(string queue)
    {
        return _channel.QueuePurgeAsync(queue);
    }

    /// <summary>
    /// Returns once the queue holds exactly <paramref name="expected"/> ready messages.
    /// </summary>
    public async Task WaitForDepthAsync(string queue, int expected)
    {
        long started = Stopwatch.GetTimestamp();
        while (true)
        {
            uint depth = await _channel.MessageCountAsync(queue);
            if (depth == expected)
                return;

            if (depth > expected)
                throw new InvalidOperationException($"Queue {queue} holds {depth} messages, more than the {expected} that were published.");

            if (Stopwatch.GetElapsedTime(started) > _timeout)
                throw new TimeoutException($"Queue {queue} holds {depth} of {expected} messages after {_timeout.TotalSeconds:N0} seconds.");

            await Task.Delay(1);
        }
    }

    /// <summary>
    /// Deleting runs while a scenario ends, possibly because it failed. A failure here is reported, not thrown, so that it cannot hide that error.
    /// </summary>
    public async Task DeleteQueueAsync(string queue)
    {
        try
        {
            await _channel.QueueDeleteAsync(queue, ifUnused: false, ifEmpty: false);
        }
        catch (RabbitMQClientException ex)
        {
            Console.Error.WriteLine($"Could not delete queue {queue}: {ex.Message}");
        }
    }

    /// <inheritdoc cref="DeleteQueueAsync" />
    public async Task DeleteExchangeAsync(string exchange)
    {
        try
        {
            await _channel.ExchangeDeleteAsync(exchange);
        }
        catch (RabbitMQClientException ex)
        {
            Console.Error.WriteLine($"Could not delete exchange {exchange}: {ex.Message}");
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.DisposeAsync();
        await _connection.DisposeAsync();
    }
}
