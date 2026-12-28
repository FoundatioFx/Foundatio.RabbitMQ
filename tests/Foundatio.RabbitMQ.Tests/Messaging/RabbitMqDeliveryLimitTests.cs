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

    [Fact]
    public void UseQuorumQueues_WithoutExplicitDeliveryLimit_DoesNotSetQueueArgument()
    {
        // Act
        var options = new RabbitMQMessageBusOptionsBuilder().UseQuorumQueues().Build();

        // Assert
        Assert.Equal("quorum", options.Arguments!["x-queue-type"]);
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
    public async Task UseQuorumQueues_WhenThreeDeliveriesAreLost_KeepsMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"delivery-limit-{Guid.NewGuid():N}";
        await using (var messageBus = new RabbitMQMessageBus(o => Configure(o, fixture.MessagingConnectionString!, queueName).UseQuorumQueues()))
            await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);

        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using (var publisher = await connection.CreateChannelAsync(new CreateChannelOptions(true, true), TestCancellationToken))
            await publisher.BasicPublishAsync(String.Empty, queueName, new byte[] { 1 }, TestCancellationToken);

        // Act: closing a channel returns its unacknowledged message, just like a dropped connection.
        for (int i = 0; i < 3; i++)
            await GetWithoutSettlingAsync(connection, queueName);

        // Assert
        await GetWithoutSettlingAsync(connection, queueName);
    }

    [Fact]
    public async Task SubscribeAsync_WithExistingLimitOnQuorumQueue_KeepsConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = await DeclareQueueAsync(fixture.MessagingConnectionString!,
            new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = 2L });
        await using var messageBus = new RabbitMQMessageBus(o => Configure(o, fixture.MessagingConnectionString!, queueName).UseQuorumQueues());

        // Act & Assert
        await AssertConsumesAsync(messageBus);
        Assert.Single(Log.LogEntries, e => IsExistingLimitWarning(e.Message));
    }

    /// <summary>
    /// The broker compares the dead-letter exchange before x-delivery-limit and the message TTL after it, so only the TTL
    /// difference is found by the second declaration.
    /// </summary>
    [Theory]
    [InlineData("x-dead-letter-exchange", "new-dead-letters")]
    [InlineData("x-message-ttl", 60000L)]
    public async Task SubscribeAsync_WithExistingLimitOnQuorumQueueAndOtherChangedArgument_Throws(string argument, object value)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = await DeclareQueueAsync(fixture.MessagingConnectionString!,
            new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = 2L, ["x-dead-letter-exchange"] = "old-dead-letters" });
        var arguments = new Dictionary<string, object?> { ["x-dead-letter-exchange"] = "old-dead-letters", [argument] = value };
        await using var messageBus = new RabbitMQMessageBus(o =>
            Configure(o, fixture.MessagingConnectionString!, queueName).Arguments(arguments).UseQuorumQueues());

        // Act
        var exception = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken));

        // Assert
        Assert.Contains(argument, exception.Message);
        Assert.DoesNotContain(Log.LogEntries, e => IsExistingLimitWarning(e.Message));
    }

    /// <summary>
    /// The message bus recognizes the refusal by this text. The chaos cluster runs RabbitMQ 4.2, the other broker 4.3.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task QueueDeclareAsync_WithoutExistingLimit_IsRefusedWithExpectedText(bool useChaosCluster)
    {
        // Arrange
        Assert.SkipWhen(useChaosCluster ? !fixture.ChaosClusterAvailable : String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string connectionString = useChaosCluster ? new ChaosTestHelper(fixture, Log).GetConnectionString("chaos-1") : fixture.MessagingConnectionString!;
        string queueName = await DeclareQueueAsync(connectionString,
            new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = 2L });

        // Act
        var exception = await Assert.ThrowsAsync<OperationInterruptedException>(() =>
            DeclareQueueAsync(connectionString, new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }, queueName));

        // Assert
        Assert.Equal(406, exception.ShutdownReason!.ReplyCode);
        Assert.StartsWith("PRECONDITION_FAILED - inequivalent arg 'x-delivery-limit' for queue", exception.ShutdownReason.ReplyText);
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

        await using var messageBus = new RabbitMQMessageBus(o =>
            Configure(o, chaos.GetConnectionString("chaos-1"), $"delivery-limit-{Guid.NewGuid():N}")
                .UseQuorumQueues()
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .NetworkRecoveryInterval(TimeSpan.FromSeconds(1)));
        await messageBus.SubscribeAsync<SimpleMessageA>(async _ =>
        {
            if (Interlocked.Increment(ref invocations) is 1)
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
        while (!Log.LogEntries.Any(e => e.Message.Contains("without requeueing after 3 attempts", StringComparison.Ordinal)))
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeoutSource.Token);

        Assert.Equal(3, Volatile.Read(ref invocations));
    }

    private async Task GetWithoutSettlingAsync(IConnection connection, string queueName)
    {
        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeoutSource.CancelAfter(TimeSpan.FromSeconds(15));

        await using var channel = await connection.CreateChannelAsync(cancellationToken: timeoutSource.Token);
        while (await channel.BasicGetAsync(queueName, autoAck: false, timeoutSource.Token) is null)
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeoutSource.Token);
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

    private async Task<string> DeclareQueueAsync(string connectionString, Dictionary<string, object?> arguments, string? queueName = null)
    {
        queueName ??= $"delivery-limit-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: TestCancellationToken);

        return queueName;
    }
}
