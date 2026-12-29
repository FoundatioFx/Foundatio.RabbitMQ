using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqDeliveryLimitTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    [Fact]
    public async Task SubscribeAsync_WithDeliveryLimitOnClassicQueue_Consumes()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        await using var messageBus = new RabbitMQMessageBus(o =>
            Configure(o, fixture.MessagingConnectionString!, $"delivery-limit-{Guid.NewGuid():N}").DeliveryLimit(5));

        // Act & Assert
        await AssertConsumesAsync(messageBus);
        Assert.DoesNotContain(Log.LogEntries, e => IsExistingLimitWarning(e.Message));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SubscribeAsync_WithExistingLimitAndQuorumByDefault_KeepsConsuming(bool setLimitInArguments)
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        string connectionString = await CreateQuorumVirtualHostAsync();
        var arguments = new Dictionary<string, object?> { ["x-delivery-limit"] = 5L };
        string queueName = await DeclareQueueAsync(connectionString, arguments);
        await using var messageBus = new RabbitMQMessageBus(o =>
        {
            Configure(o, connectionString, queueName);
            return setLimitInArguments ? o.Arguments(arguments) : o.DeliveryLimit(5);
        });

        // Act & Assert
        await AssertConsumesAsync(messageBus);
        Assert.Single(Log.LogEntries, e => IsExistingLimitWarning(e.Message));
    }

    [Fact]
    public async Task SubscribeAsync_WithExistingLimitAndOtherChangedArgument_Throws()
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        string connectionString = await CreateQuorumVirtualHostAsync();
        string queueName = await DeclareQueueAsync(connectionString, new Dictionary<string, object?> { ["x-delivery-limit"] = 5L });

        // The broker compares the message TTL after x-delivery-limit, so its first error doesn't mention it.
        await using var messageBus = new RabbitMQMessageBus(o => Configure(o, connectionString, queueName)
            .Arguments(new Dictionary<string, object?> { ["x-message-ttl"] = 60000L })
            .DeliveryLimit(5));

        // Act
        var exception = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken));

        // Assert
        Assert.Contains("x-message-ttl", exception.Message);
        Assert.DoesNotContain(Log.LogEntries, e => IsExistingLimitWarning(e.Message));
    }

    private async Task AssertConsumesAsync(IMessageBus messageBus)
    {
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.TrySetResult(m.Data!), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "hello" }, cancellationToken: TestCancellationToken);

        Assert.Equal("hello", await received.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken));
    }

    private static bool IsExistingLimitWarning(string message)
    {
        return message.Contains("was declared by an earlier version", StringComparison.Ordinal);
    }

    private RabbitMQMessageBusOptionsBuilder Configure(RabbitMQMessageBusOptionsBuilder builder, string connectionString, string queueName)
    {
        return builder
            .ConnectionString(connectionString)
            .Topic($"delivery-limit-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .LoggerFactory(Log);
    }

    private Task<string> CreateQuorumVirtualHostAsync()
    {
        return new ChaosTestHelper(fixture, Log).CreateQuorumVirtualHostAsync("chaos-1", TestCancellationToken);
    }

    private async Task<string> DeclareQueueAsync(string connectionString, Dictionary<string, object?> arguments)
    {
        string queueName = $"delivery-limit-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: TestCancellationToken);

        return queueName;
    }
}
