using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Messaging;
using Foundatio.Tests.Extensions;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqPublisherStartupTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private const string RabbitMq43Broker = "messaging";
    private const string PluginBroker = "messaging-delayed";
    private const string PluginlessBroker = "chaos-1";

    private const int StartupAttempts = 5;
    private const int MaxStartupPublishes = 50_000;

    private static readonly TimeSpan _delay = TimeSpan.FromHours(1);

    [Theory]
    [InlineData(RabbitMq43Broker)]
    [InlineData(PluginBroker)]
    [InlineData(PluginlessBroker)]
    public async Task PublishAsync_WithDelayWhilePublisherStarts_DeliversNothingBeforeDelay(string broker)
    {
        // Arrange
        string connectionString = GetConnectionString(broker);
        int deliveredBeforeDelay = 0;

        // Act
        for (int attempt = 0; attempt < StartupAttempts; attempt++)
            deliveredBeforeDelay += await CountDeliveriesOfStartupPublishesAsync(connectionString);

        // Assert
        Assert.Equal(0, deliveredBeforeDelay);
    }

    private async Task<int> CountDeliveriesOfStartupPublishesAsync(string connectionString)
    {
        string topic = $"publisher-startup-{Guid.NewGuid():N}";
        int delivered = 0;
        var undelayedDelivered = new AsyncCountdownEvent(1);
        await using var subscriber = CreateMessageBus(connectionString, topic);
        await subscriber.SubscribeAsync<SimpleMessageA>(message =>
        {
            if (String.Equals(message.Data, "undelayed"))
                undelayedDelivered.Signal();
            else
                Interlocked.Increment(ref delivered);
        }, TestCancellationToken);

        await using var publisher = CreateMessageBus(connectionString, topic);
        await PublishDelayedWhilePublisherStartsAsync(publisher);
        await publisher.PublishAsync(new SimpleMessageA { Data = "undelayed" }, cancellationToken: TestCancellationToken);

        await undelayedDelivered.WaitAsync(TimeSpan.FromSeconds(30));
        return delivered;
    }

    private async Task PublishDelayedWhilePublisherStartsAsync(RabbitMQMessageBus publisher)
    {
        var publishes = new List<Task> { PublishDelayedAsync() };
        while (!publishes[0].IsCompleted && publishes.Count < MaxStartupPublishes)
        {
            publishes.Add(PublishDelayedAsync());
            await Task.Yield();
        }

        await Task.WhenAll(publishes);

        Task PublishDelayedAsync()
        {
            return publisher.PublishAsync(new SimpleMessageA { Data = "delayed" }, new MessageOptions { DeliveryDelay = _delay }, TestCancellationToken);
        }
    }

    private RabbitMQMessageBus CreateMessageBus(string connectionString, string topic)
    {
        return new RabbitMQMessageBus(o => o.ConnectionString(connectionString).Topic(topic).LoggerFactory(Log));
    }

    private string GetConnectionString(string broker)
    {
        string? connectionString = broker switch
        {
            RabbitMq43Broker => fixture.MessagingConnectionString,
            PluginBroker => fixture.MessagingDelayedConnectionString,
            _ => fixture.ChaosClusterAvailable ? new ChaosTestHelper(fixture, Log).GetConnectionString(broker) : null
        };

        Assert.SkipWhen(String.IsNullOrEmpty(connectionString), $"RabbitMQ broker '{broker}' is not available");
        return connectionString!;
    }
}
