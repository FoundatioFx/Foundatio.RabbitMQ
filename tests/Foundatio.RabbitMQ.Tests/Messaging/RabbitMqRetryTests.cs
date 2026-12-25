using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqRetryTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task SubscribeAsync_WhenOneClassicSubscriberFails_RetriesOnlyThatSubscribersQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string topic = $"retry-topic-{Guid.NewGuid():N}";
        int failingDeliveries = 0;
        var retriesExhausted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var healthyDeliveries = new ConcurrentQueue<string>();
        var sentinelReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var failingSubscriber = CreateClassicBus(topic);
        await using var healthySubscriber = CreateClassicBus(topic);

        await failingSubscriber.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (m.Data == "sentinel")
                return;

            if (Interlocked.Increment(ref failingDeliveries) == 3)
                retriesExhausted.SetResult();

            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await healthySubscriber.SubscribeAsync<SimpleMessageA>(m =>
        {
            healthyDeliveries.Enqueue(m.Data!);
            if (m.Data == "sentinel")
                sentinelReceived.SetResult();
        }, TestCancellationToken);

        // Act
        await healthySubscriber.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);
        await retriesExhausted.Task.WaitAsync(_timeout, TestCancellationToken);
        await healthySubscriber.PublishAsync(new SimpleMessageA { Data = "sentinel" }, cancellationToken: TestCancellationToken);
        await sentinelReceived.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal(["retry-me", "sentinel"], healthyDeliveries);
    }

    [Fact]
    public async Task SubscribeAsync_WhenRetryCannotBeRepublished_ReturnsMessageToQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int invocations = 0;
        var succeeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"retry-topic-{Guid.NewGuid():N}")
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .PublishRecoveryTimeout(TimeSpan.Zero)
            .LoggerFactory(Log));

        await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
        {
            if (Interlocked.Increment(ref invocations) == 1)
            {
                messageBus.SimulatePublisherConnectionLost();
                throw new InvalidOperationException("Simulated handler failure");
            }

            succeeded.TrySetResult();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "do-not-lose-me" }, cancellationToken: TestCancellationToken);

        // Assert
        await succeeded.Task.WaitAsync(_timeout, TestCancellationToken);
        Assert.Equal(2, Volatile.Read(ref invocations));
    }

    [Fact]
    public async Task DisposeAsync_WhileRetryIsBeingPublished_DoesNotDuplicateTheMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        await using var connection = await new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) }.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);

        // Repeated because where the disposal interrupts the retry is up to chance.
        for (int i = 0; i < 10; i++)
        {
            string queueName = $"retry-queue-{Guid.NewGuid():N}";
            var retrying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var options = new RabbitMQMessageBusOptionsBuilder()
                .ConnectionString(fixture.MessagingConnectionString!)
                .Topic($"retry-topic-{Guid.NewGuid():N}")
                .SubscriptionQueueName(queueName)
                .IsSubscriptionQueueExclusive(false)
                .SubscriptionQueueAutoDelete(false)
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .LoggerFactory(Log)
                .Build();
            options.DeliveryLimit = Int64.MaxValue;

            var messageBus = new RabbitMQMessageBus(options);
            await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(m =>
            {
                if (m.Properties.ContainsKey("x-original-message-id"))
                    retrying.TrySetResult();

                throw new InvalidOperationException("Simulated handler failure");
            }, TestCancellationToken);
            await messageBus.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);
            await retrying.Task.WaitAsync(_timeout, TestCancellationToken);

            // Act
            await messageBus.DisposeAsync();

            // Assert
            uint messageCount = await channel.QueueDeleteAsync(queueName, cancellationToken: TestCancellationToken);
            Assert.Equal(1u, messageCount);
        }
    }

    [Fact]
    public async Task SubscribeAsync_WhenQueueIsDeletedBeforeRetry_ReportsFailedRepublish()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"retry-queue-{Guid.NewGuid():N}";
        var handling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var queueDeleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"retry-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log));
        await messageBus.SubscribeAsync<SimpleMessageA>(async _ =>
        {
            handling.TrySetResult();
            await queueDeleted.Task.WaitAsync(_timeout, TestCancellationToken);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "unroutable" }, cancellationToken: TestCancellationToken);
        await handling.Task.WaitAsync(_timeout, TestCancellationToken);

        // Act
        await using var connection = await new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) }.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.QueueDeleteAsync(queueName, cancellationToken: TestCancellationToken);
        queueDeleted.SetResult();

        // Assert
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(_timeout);
        while (!Log.LogEntries.Any(e => e.Message.StartsWith("Failed to republish message", StringComparison.Ordinal)))
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeout.Token);
    }

    [Fact]
    public async Task SubscribeAsync_WhenAcknowledgeFailsAfterRetryIsConfirmed_DoesNotReturnOriginalToQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var settlements = new ConcurrentQueue<string>();
        var retryAcknowledged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var messageIds = new ConcurrentQueue<string?>();

        await using var messageBus = new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"retry-topic-{Guid.NewGuid():N}")
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log)
            .Build())
        {
            OnChannelCall = method =>
            {
                if (method is not (nameof(IChannel.BasicAckAsync) or nameof(IChannel.BasicNackAsync) or nameof(IChannel.BasicRejectAsync)))
                    return;

                settlements.Enqueue(method);
                if (settlements.Count == 1)
                    throw new InvalidOperationException("Simulated acknowledge failure");

                retryAcknowledged.TrySetResult();
            }
        };
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(m =>
        {
            if (m.Properties.TryGetValue("x-original-message-id", out string? originalMessageId))
            {
                messageIds.Enqueue(originalMessageId);
                return;
            }

            messageIds.Enqueue(m.UniqueId);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);
        await retryAcknowledged.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal([nameof(IChannel.BasicAckAsync), nameof(IChannel.BasicAckAsync)], settlements);
        Assert.Equal(2, messageIds.Count);
        Assert.Single(messageIds.Distinct());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SubscribeAsync_WhenRetriesAreExhausted_DeadLettersMessageToConfiguredExchange(bool useQuorumQueue)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string deadLetterExchange = $"retry-dlx-{Guid.NewGuid():N}";
        string deadLetterQueue = $"retry-dlq-{Guid.NewGuid():N}";
        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.ExchangeDeclareAsync(deadLetterExchange, ExchangeType.Fanout, cancellationToken: TestCancellationToken);
        await channel.QueueDeclareAsync(deadLetterQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: TestCancellationToken);
        await channel.QueueBindAsync(deadLetterQueue, deadLetterExchange, String.Empty, cancellationToken: TestCancellationToken);

        await using var messageBus = new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(fixture.MessagingConnectionString!)
                .Topic($"retry-topic-{Guid.NewGuid():N}")
                .SubscriptionQueueName($"retry-queue-{Guid.NewGuid():N}")
                .IsSubscriptionQueueExclusive(false)
                .SubscriptionQueueAutoDelete(false)
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .DeliveryLimit(1)
                .DeadLetterExchange(deadLetterExchange)
                .LoggerFactory(Log);

            if (useQuorumQueue)
                o.UseQuorumQueues();

            return o;
        });
        int invocations = 0;
        await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
        {
            Interlocked.Increment(ref invocations);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "exhaust-me" }, cancellationToken: TestCancellationToken);

        // Assert
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        BasicGetResult? deadLettered = null;
        while (deadLettered is null)
        {
            deadLettered = await channel.BasicGetAsync(deadLetterQueue, autoAck: true, timeout.Token);
            if (deadLettered is null)
                await Task.Delay(TimeSpan.FromMilliseconds(200), timeout.Token);
        }

        Assert.Contains("exhaust-me", Encoding.UTF8.GetString(deadLettered.Body.Span));
        Assert.Equal(2, Volatile.Read(ref invocations));
        var deaths = Assert.IsType<List<object>>(deadLettered.BasicProperties.Headers!["x-death"]);
        var death = Assert.IsType<Dictionary<string, object>>(Assert.Single(deaths));
        Assert.Equal("rejected", Encoding.UTF8.GetString((byte[])death["reason"]));
    }

    private RabbitMQMessageBus CreateClassicBus(string topic)
    {
        return new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(topic)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log));
    }
}
