using System;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using RabbitMQ.Client;

namespace Foundatio.RabbitMQ.Tests.Messaging;

/// <summary>
/// Counts the connections opened after <see cref="OnConnecting"/> is set and lets a test delay or fail them.
/// </summary>
internal sealed class InterceptedMessageBus(RabbitMQMessageBusOptions options) : RabbitMQMessageBus(options)
{
    private int _connectionAttempts;

    public Func<int, Task>? OnConnecting { get; set; }
    public int ConnectionAttempts => Volatile.Read(ref _connectionAttempts);

    internal override async Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (OnConnecting is { } onConnecting)
            await onConnecting(Interlocked.Increment(ref _connectionAttempts));

        return await base.CreateConnectionAsync(cancellationToken);
    }
}
