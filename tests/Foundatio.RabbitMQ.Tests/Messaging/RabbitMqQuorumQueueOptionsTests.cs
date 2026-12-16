using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqQuorumQueueOptionsTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    [Fact]
    public void UseQuorumQueues_WithoutExplicitDeliveryLimit_DoesNotSetQueueArgument()
    {
        // Act
        var options = new RabbitMQMessageBusOptionsBuilder().UseQuorumQueues().Build();

        // Assert
        Assert.NotNull(options.Arguments);
        Assert.Equal("quorum", options.Arguments["x-queue-type"]);
        Assert.False(options.Arguments.ContainsKey("x-delivery-limit"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void UseQuorumQueues_WithExplicitDeliveryLimit_SetsQueueArgument(bool limitFirst)
    {
        // Arrange
        var builder = new RabbitMQMessageBusOptionsBuilder();

        // Act
        var options = limitFirst
            ? builder.DeliveryLimit(5).UseQuorumQueues().Build()
            : builder.UseQuorumQueues().DeliveryLimit(5).Build();

        // Assert
        Assert.Equal(5L, options.Arguments!["x-delivery-limit"]);
    }

    [Fact]
    public async Task SubscribeAsync_WithQueueDeclaredWithOldDeliveryLimit_KeepsConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"quorum-limit-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using (var connection = await factory.CreateConnectionAsync(TestCancellationToken))
        await using (var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken))
        {
            await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false,
                new System.Collections.Generic.Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = 2L },
                cancellationToken: TestCancellationToken);
        }

        var received = new ConcurrentBag<string>();
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"quorum-limit-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .UseQuorumQueues()
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "existing-queue" }, cancellationToken: TestCancellationToken);

        // Assert
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        while (!received.Contains("existing-queue"))
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeout.Token);
    }
}
