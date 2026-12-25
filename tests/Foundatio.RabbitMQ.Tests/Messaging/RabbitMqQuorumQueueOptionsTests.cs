using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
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
    public async Task SubscribeAsync_WithQueueFromEarlierVersion_KeepsConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = await DeclareQueueFromEarlierVersionAsync();
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var messageBus = new RabbitMQMessageBus(o => ConfigureQuorumBus(o, queueName));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.TrySetResult(m.Data!), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "existing-queue" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal("existing-queue", await received.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken));
        Assert.Contains(Log.LogEntries, e => e.Message.Contains("was declared by an earlier version", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SubscribeAsync_WithQueueFromEarlierVersionAndQuorumByDefault_KeepsConsuming(bool setLimitInArguments)
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        string connectionString = await new ChaosTestHelper(fixture, Log).CreateQuorumVirtualHostAsync("chaos-1", TestCancellationToken);
        var arguments = new Dictionary<string, object?> { ["x-delivery-limit"] = 5L };
        string queueName = await DeclareQueueAsync(connectionString, arguments);
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var messageBus = new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(connectionString)
                .SubscriptionQueueName(queueName)
                .IsSubscriptionQueueExclusive(false)
                .SubscriptionQueueAutoDelete(false)
                .LoggerFactory(Log);

            return setLimitInArguments ? o.Arguments(arguments) : o.DeliveryLimit(5);
        });

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.TrySetResult(m.Data!), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "existing-queue" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal("existing-queue", await received.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken));
        Assert.Contains(Log.LogEntries, e => e.Message.Contains("was declared by an earlier version", StringComparison.Ordinal)
            && e.Message.Contains("current is the value '5'", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SubscribeAsync_WithQueueFromEarlierVersionAndOtherChangedArgument_Throws()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = await DeclareQueueFromEarlierVersionAsync();

        // The broker compares this argument after x-delivery-limit, so the first error doesn't mention it.
        await using var messageBus = new RabbitMQMessageBus(o => ConfigureQuorumBus(o, queueName).ConsumerTimeout(TimeSpan.FromMinutes(5)));

        // Act
        var exception = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken));

        // Assert
        Assert.Contains("x-consumer-timeout", exception.Message);
    }

    [Fact]
    public async Task SubscribeAsync_WithQueueDeclaredWithAnotherDeliveryLimit_ThrowsWithoutWarning()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = await DeclareQueueFromEarlierVersionAsync(deliveryLimit: 5);
        await using var messageBus = new RabbitMQMessageBus(o => ConfigureQuorumBus(o, queueName));

        // Act
        var exception = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken));

        // Assert
        Assert.Contains("x-delivery-limit", exception.Message);
        Assert.DoesNotContain(Log.LogEntries, e => e.Message.Contains("was declared by an earlier version", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SubscribeAsync_WhenConnectionDropsBeforeFirstFailure_CountsRedeliveryAsRetry()
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        var chaos = new ChaosTestHelper(fixture, Log);
        var timeout = TimeSpan.FromSeconds(60);
        int invocations = 0;
        var handling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectionDropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = new RabbitMQMessageBus(o => ConfigureQuorumBus(o, $"quorum-limit-{Guid.NewGuid():N}")
            .ConnectionString(chaos.GetConnectionString("chaos-1"))
            .NetworkRecoveryInterval(TimeSpan.FromSeconds(1)));
        await messageBus.SubscribeAsync<SimpleMessageA>(async _ =>
        {
            if (Interlocked.Increment(ref invocations) == 1)
            {
                handling.SetResult();
                await connectionDropped.Task.WaitAsync(timeout, TestCancellationToken);
                return;
            }

            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "redelivered" }, cancellationToken: TestCancellationToken);
        await handling.Task.WaitAsync(timeout, TestCancellationToken);

        // Act
        await chaos.CloseAllConnectionsAsync("chaos-1", TestCancellationToken);
        connectionDropped.SetResult();

        // Assert: one delivery was lost with the connection and two failed, which adds up to the first delivery and two retries.
        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeoutSource.CancelAfter(timeout);
        while (!Log.LogEntries.Any(e => e.Message.Contains("still failed after 2 retries", StringComparison.Ordinal)))
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeoutSource.Token);

        Assert.Equal(3, Volatile.Read(ref invocations));
    }

    private RabbitMQMessageBusOptionsBuilder ConfigureQuorumBus(RabbitMQMessageBusOptionsBuilder builder, string queueName)
    {
        return builder
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"quorum-limit-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .UseQuorumQueues()
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log);
    }

    private Task<string> DeclareQueueFromEarlierVersionAsync(long deliveryLimit = 2)
    {
        return DeclareQueueAsync(fixture.MessagingConnectionString!,
            new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = deliveryLimit });
    }

    private async Task<string> DeclareQueueAsync(string connectionString, Dictionary<string, object?> arguments)
    {
        string queueName = $"quorum-limit-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false,
            arguments, cancellationToken: TestCancellationToken);

        return queueName;
    }
}
