using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Messaging;
using Foundatio.Tests.Extensions;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqDurableDelayedDeliveryTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private const string RabbitMq43Broker = "messaging";
    private const string PluginBroker = "messaging-delayed";
    private const string PluginlessBroker = "chaos-1";

    private const int MaxStartupPublishes = 50_000;

    private static readonly TimeSpan _delay = TimeSpan.FromSeconds(1);

    [Theory]
    [InlineData(RabbitMq43Broker, "does not work on RabbitMQ")]
    [InlineData(PluginlessBroker, "unknown exchange type")]
    public async Task PublishAsync_WithDelayWhenDurabilityRequiredAndBrokerCannotHoldDelay_ThrowsAndDeliversNothing(string broker, string expectedReason)
    {
        // Arrange
        await using var messageBus = CreateMessageBus(GetConnectionString(broker), $"durable-delay-{Guid.NewGuid():N}", requireDurableDelayedDelivery: true);

        // Act & Assert
        await AssertDelayedPublishIsRejectedAsync(messageBus, expectedReason);
    }

    [Fact]
    public async Task PublishAsync_WithDelayWhenDurabilityRequiredAndExchangeIsNotDelayed_ThrowsAndDeliversNothing()
    {
        // Arrange
        string connectionString = GetConnectionString(PluginBroker);
        string topic = $"durable-delay-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        await using (var connection = await factory.CreateConnectionAsync(TestCancellationToken))
        await using (var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken))
            await channel.ExchangeDeclareAsync(topic, ExchangeType.Fanout, durable: true, autoDelete: false, cancellationToken: TestCancellationToken);

        await using var messageBus = CreateMessageBus(connectionString, topic, requireDurableDelayedDelivery: true);

        // Act & Assert
        await AssertDelayedPublishIsRejectedAsync(messageBus, "inequivalent arg 'type'");
    }

    [Fact]
    public async Task PublishAsync_WithDelayWhenDurabilityRequiredWhilePublisherStarts_ThrowsForEveryPublish()
    {
        // Arrange
        string connectionString = GetConnectionString(PluginlessBroker);
        int accepted = 0;

        // Act
        for (int attempt = 0; attempt < 5; attempt++)
        {
            await using var messageBus = CreateMessageBus(connectionString, $"durable-delay-{Guid.NewGuid():N}", requireDurableDelayedDelivery: true);
            accepted += await CountAcceptedStartupPublishesAsync(messageBus);
        }

        // Assert
        Assert.Equal(0, accepted);
    }

    [Fact]
    public async Task PublishAsync_WithDelayWhenDurabilityRequiredAndBrokerHoldsDelay_DeliversAfterDelay()
    {
        // Arrange
        await using var messageBus = CreateMessageBus(GetConnectionString(PluginBroker), $"durable-delay-{Guid.NewGuid():N}", requireDurableDelayedDelivery: true);

        // Act & Assert
        await AssertDelayedPublishIsDeliveredAfterDelayAsync(messageBus);
    }

    [Theory]
    [InlineData(RabbitMq43Broker)]
    [InlineData(PluginlessBroker)]
    public async Task PublishAsync_WithDelayWhenDurabilityNotRequiredAndBrokerCannotHoldDelay_DeliversAfterDelay(string broker)
    {
        // Arrange
        await using var messageBus = CreateMessageBus(GetConnectionString(broker), $"durable-delay-{Guid.NewGuid():N}", requireDurableDelayedDelivery: false);

        // Act & Assert
        await AssertDelayedPublishIsDeliveredAfterDelayAsync(messageBus);
    }

    [Theory]
    [InlineData(RabbitMq43Broker)]
    [InlineData(PluginBroker)]
    [InlineData(PluginlessBroker)]
    public async Task PublishAsync_WithoutDelayWhenDurabilityRequired_DeliversMessage(string broker)
    {
        // Arrange
        await using var messageBus = CreateMessageBus(GetConnectionString(broker), $"durable-delay-{Guid.NewGuid():N}", requireDurableDelayedDelivery: true);
        var delivered = new AsyncCountdownEvent(1);
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => delivered.Signal(), TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "undelayed" }, cancellationToken: TestCancellationToken);

        // Assert
        await delivered.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, delivered.CurrentCount);
    }

    private async Task<int> CountAcceptedStartupPublishesAsync(RabbitMQMessageBus messageBus)
    {
        int accepted = 0;
        var publishes = new List<Task> { PublishDelayedAsync() };
        while (!publishes[0].IsCompleted && publishes.Count < MaxStartupPublishes)
        {
            publishes.Add(PublishDelayedAsync());
            await Task.Yield();
        }

        await Task.WhenAll(publishes);
        return accepted;

        async Task PublishDelayedAsync()
        {
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = "delayed" }, new MessageOptions { DeliveryDelay = _delay }, TestCancellationToken);
                Interlocked.Increment(ref accepted);
            }
            catch (MessageBusException)
            {
            }
        }
    }

    private async Task AssertDelayedPublishIsRejectedAsync(RabbitMQMessageBus messageBus, string expectedReason)
    {
        var received = new ConcurrentQueue<string?>();
        await messageBus.SubscribeAsync<SimpleMessageA>(message => received.Enqueue(message.Data), TestCancellationToken);

        var exception = await Assert.ThrowsAsync<MessageBusException>(() => messageBus.PublishAsync(
            new SimpleMessageA { Data = "delayed" }, new MessageOptions { DeliveryDelay = _delay }, TestCancellationToken));
        await messageBus.PublishAsync(new SimpleMessageA { Data = "undelayed" }, cancellationToken: TestCancellationToken);

        Assert.Contains(nameof(RabbitMQMessageBusOptions.RequireDurableDelayedDelivery), exception.Message, StringComparison.Ordinal);
        Assert.Contains(expectedReason, exception.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Log.LogEntries, entry => entry.Message.Contains("scheduled in-memory", StringComparison.Ordinal));
        await Task.Delay(_delay + TimeSpan.FromSeconds(1), TestCancellationToken);
        Assert.Equal(["undelayed"], received);
    }

    private async Task AssertDelayedPublishIsDeliveredAfterDelayAsync(RabbitMQMessageBus messageBus)
    {
        var delivered = new AsyncCountdownEvent(1);
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => delivered.Signal(), TestCancellationToken);

        await messageBus.PublishAsync(new SimpleMessageA { Data = "delayed" }, new MessageOptions { DeliveryDelay = _delay }, TestCancellationToken);

        await Assert.ThrowsAsync<TimeoutException>(() => delivered.WaitAsync(_delay / 2));
        await delivered.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, delivered.CurrentCount);
    }

    private RabbitMQMessageBus CreateMessageBus(string connectionString, string topic, bool requireDurableDelayedDelivery)
    {
        return new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(connectionString).Topic(topic).LoggerFactory(Log);
            return requireDurableDelayedDelivery ? o.RequireDurableDelayedDelivery() : o;
        });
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
