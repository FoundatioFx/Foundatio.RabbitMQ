using System;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Foundatio.RabbitMQ.Tests.Messaging;

/// <summary>
/// Counts the connections opened after <see cref="OnConnecting"/> is set and lets a test delay or fail them.
/// Also lets a test act when a message arrives and hold back the closing of the subscription.
/// </summary>
internal sealed class InterceptedMessageBus(RabbitMQMessageBusOptions options) : RabbitMQMessageBus(options)
{
    private int _connectionAttempts;

    public Func<int, Task>? OnConnecting { get; set; }
    public Action? OnMessageArrived { get; set; }
    public Task ClosingAllowed { get; set; } = Task.CompletedTask;
    public int ConnectionAttempts => Volatile.Read(ref _connectionAttempts);

    internal override async Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (OnConnecting is { } onConnecting)
            await onConnecting(Interlocked.Increment(ref _connectionAttempts));

        return await base.CreateConnectionAsync(cancellationToken);
    }

    protected override IMessage ConvertToMessage(BasicDeliverEventArgs envelope)
    {
        OnMessageArrived?.Invoke();
        return base.ConvertToMessage(envelope);
    }

    protected override async Task RemoveTopicSubscriptionAsync()
    {
        await ClosingAllowed;
        await base.RemoveTopicSubscriptionAsync();
    }
}
