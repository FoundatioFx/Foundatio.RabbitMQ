using System;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqPublishResilienceTests(AspireFixture fixture, ITestOutputHelper output)
    : RabbitMqMessageBusTestBase(fixture.MessagingConnectionString!, output)
{
    [Fact]
    public async Task PublishAsync_WithRecoveryTimeoutDisabled_FailsImmediatelyOnConnectionDrop()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.Zero));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        await messageBus.SimulatePublisherConnectionShutdownAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var ex = await Assert.ThrowsAsync<MessageBusException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should fail" },
                cancellationToken: cts.Token));

        Assert.Contains("publisher channel is closed", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_DuringRecovery_WaitsAndSucceeds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(15)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "during recovery" },
            cancellationToken: publishCts.Token);

        await Task.Delay(100, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        messageBus.SimulatePublisherRecoverySucceeded();

        await publishTask;
    }

    [Fact]
    public async Task PublishAsync_RecoveryTimeout_ThrowsMessageBusException()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromMilliseconds(500)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        var ex = await Assert.ThrowsAsync<MessageBusException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should timeout" },
                cancellationToken: TestCancellationToken));

        Assert.Contains("connection recovery did not complete within", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_CancellationDuringRecovery_RespectsCancellation()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(30)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should cancel" }, cancellationToken: cts.Token));
    }

    [Fact]
    public async Task PublishAsync_WhenConnectionHealthy_SucceedsImmediately()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(10)));

        var exception = await Record.ExceptionAsync(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should succeed immediately" },
                cancellationToken: TestCancellationToken));

        Assert.Null(exception);
    }

    [Fact]
    public async Task PublishAsync_DuringDisposal_FailsFastWithOperationCanceledException()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(30)));

        try
        {
            await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

            messageBus.SimulatePublisherConnectionLost();

            using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "should fail on disposal" },
                cancellationToken: publishCts.Token);

            await Task.Delay(50, TestCancellationToken);
            Assert.False(publishTask.IsCompleted);

            await messageBus.DisposeAsync();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publishTask);
        }
        finally
        {
            await messageBus.DisposeAsync();
        }
    }

    [Fact]
    public async Task PublishAsync_RecoveryErrorDoesNotOpenGate_WaitsUntilTimeout()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromMilliseconds(500)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "should stay blocked" },
            cancellationToken: publishCts.Token);

        await Task.Delay(50, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        await messageBus.SimulatePublisherConnectionRecoveryErrorAsync();

        await Task.Delay(50, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        var ex = await Assert.ThrowsAsync<MessageBusException>(() => publishTask);
        Assert.Contains("connection recovery did not complete within", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_AfterBrokerClosesPublisherChannel_DeliversToExistingSubscriber()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .Topic($"resilience-topic-{Guid.NewGuid():N}")
            .PublisherConfirmsEnabled()
            .LoggerFactory(Log));
        var received = Channel.CreateUnbounded<string>();
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Writer.TryWrite(m.Data!), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "before" }, cancellationToken: TestCancellationToken);
        Assert.Equal("before", await ReadAsync(received));

        // Act: the broker closes the channel, and only the channel, when a message exceeds max_message_size (16 MiB).
        await Assert.ThrowsAnyAsync<Exception>(() => messageBus.PublishAsync(
            new SimpleMessageA { Data = new string('x', 17 * 1024 * 1024) }, cancellationToken: TestCancellationToken));
        await messageBus.PublishAsync(new SimpleMessageA { Data = "after" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal("after", await ReadAsync(received));
    }

    [Fact]
    public async Task PublishAsync_AfterExchangeIsDeleted_RedeclaresExchange()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        string topic = $"resilience-topic-{Guid.NewGuid():N}";
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .Topic(topic)
            .PublisherConfirmsEnabled()
            .LoggerFactory(Log));
        await messageBus.PublishAsync(new SimpleMessageA { Data = "before" }, cancellationToken: TestCancellationToken);

        await using var connection = await new ConnectionFactory { Uri = new Uri(ConnectionString) }.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.ExchangeDeleteAsync(topic, cancellationToken: TestCancellationToken);

        // Act: the first attempt finds the exchange missing and loses the channel; the resilience policy retries it.
        await messageBus.PublishAsync(new SimpleMessageA { Data = "after" }, cancellationToken: TestCancellationToken);

        // Assert
        await channel.ExchangeDeclarePassiveAsync(topic, TestCancellationToken);
    }

    [Fact]
    public async Task PublishAsync_AfterChannelCannotBeRecreated_ReusesConnection()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        string topic = $"resilience-topic-{Guid.NewGuid():N}";
        await using var messageBus = new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(ConnectionString)
            .Topic(topic)
            .PublisherConfirmsEnabled()
            .LoggerFactory(Log)
            .Build());
        await messageBus.PublishAsync(new SimpleMessageA { Data = "before" }, cancellationToken: TestCancellationToken);
        messageBus.OnConnecting = _ => Task.CompletedTask;

        // The recreated channel is closed again because the exchange now exists with another type.
        await using var connection = await new ConnectionFactory { Uri = new Uri(ConnectionString) }.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.ExchangeDeleteAsync(topic, cancellationToken: TestCancellationToken);
        await channel.ExchangeDeclareAsync(topic, ExchangeType.Direct, cancellationToken: TestCancellationToken);
        await Assert.ThrowsAnyAsync<Exception>(() => messageBus.PublishAsync(
            new SimpleMessageA { Data = new string('x', 17 * 1024 * 1024) }, cancellationToken: TestCancellationToken));

        // Act
        await channel.ExchangeDeleteAsync(topic, cancellationToken: TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "after" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal(0, messageBus.ConnectionAttempts);
    }

    [Fact]
    public async Task PublishAsync_WhenBrokerRefusesMessage_LogsErrorOnce()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .Topic($"resilience-topic-{Guid.NewGuid():N}")
            .LoggerFactory(Log));

        // Act: without publisher confirms this appears to succeed, and nothing is published afterwards that could notice.
        await messageBus.PublishAsync(new SimpleMessageA { Data = new string('x', 17 * 1024 * 1024) }, cancellationToken: TestCancellationToken);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(10));
        while (CountErrors() is 0 && !deadline.IsCancellationRequested)
            await Task.Delay(20, TestCancellationToken);

        // Assert
        Assert.Equal(1, CountErrors());
        await messageBus.PublishAsync(new SimpleMessageA { Data = "after" }, cancellationToken: TestCancellationToken);
        Assert.Equal(1, CountErrors());

        int CountErrors() => Log.LogEntries.ToArray().Count(e => e.LogLevel is LogLevel.Error && e.Message.Contains("PRECONDITION_FAILED"));
    }

    [Fact]
    public async Task PublishAsync_WhenBlockedAfterBrokerClosesPublisherChannel_FailsFast()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .Topic($"resilience-topic-{Guid.NewGuid():N}")
            .PublisherConfirmsEnabled()
            .LoggerFactory(Log));
        await Assert.ThrowsAnyAsync<Exception>(() => messageBus.PublishAsync(
            new SimpleMessageA { Data = new string('x', 17 * 1024 * 1024) }, cancellationToken: TestCancellationToken));
        await messageBus.SimulatePublisherConnectionBlockedAsync();
        int entriesBeforePublish = Log.LogEntries.Count();

        // Act
        var exception = await Assert.ThrowsAsync<MessageBusException>(() => messageBus.PublishAsync(
            new SimpleMessageA { Data = "blocked" }, cancellationToken: TestCancellationToken));

        // Assert
        Assert.Contains("blocked by broker", exception.Message);
        Assert.DoesNotContain(Log.LogEntries.ToArray().Skip(entriesBeforePublish), e => e.Message.Contains("Recreating the publisher channel"));
    }

    private Task<string> ReadAsync(Channel<string> received)
    {
        return received.Reader.ReadAsync(TestCancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);
    }
}
