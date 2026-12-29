using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqRetryTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private const string DeliveryCountHeader = "x-delivery-count";
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(30);

    private readonly string _topic = $"retry-topic-{Guid.NewGuid():N}";
    private readonly string _queueName = $"retry-queue-{Guid.NewGuid():N}";

    [Fact]
    public async Task SubscribeAsync_WhenOneClassicSubscriberFails_DoesNotRetryOtherSubscribers()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int attempts = 0;
        var healthyDeliveries = new ConcurrentQueue<string>();
        var retried = NewSignal();
        var sentinelReceived = NewSignal();

        await using var failingSubscriber = CreateBus();
        await using var healthySubscriber = CreateBus($"{_queueName}-healthy");
        await failingSubscriber.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (String.Equals(m.Data, "sentinel"))
                return;

            if (Interlocked.Increment(ref attempts) is 1)
                throw new InvalidOperationException("Simulated handler failure");

            retried.TrySetResult();
        }, TestCancellationToken);
        await healthySubscriber.SubscribeAsync<SimpleMessageA>(m =>
        {
            healthyDeliveries.Enqueue(m.Data!);
            if (String.Equals(m.Data, "sentinel"))
                sentinelReceived.TrySetResult();
        }, TestCancellationToken);

        // Act
        await healthySubscriber.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);
        await retried.Task.WaitAsync(_timeout, TestCancellationToken);
        await healthySubscriber.PublishAsync(new SimpleMessageA { Data = "sentinel" }, cancellationToken: TestCancellationToken);
        await sentinelReceived.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal(["retry-me", "sentinel"], healthyDeliveries);
    }

    [Fact]
    public async Task SubscribeAsync_WhenOneClassicHandlerOnTheBusFails_RetriesEveryHandlerOnThatBus()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int attempts = 0;
        var healthyDeliveries = new ConcurrentQueue<string>();
        var sentinelReceived = NewSignal();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (String.Equals(m.Data, "retry-me") && Interlocked.Increment(ref attempts) is 1)
                throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            healthyDeliveries.Enqueue(m.Data!);
            if (String.Equals(m.Data, "sentinel"))
                sentinelReceived.TrySetResult();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "sentinel" }, cancellationToken: TestCancellationToken);
        await sentinelReceived.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal(2, Volatile.Read(ref attempts));
        Assert.Equal(["retry-me", "retry-me", "sentinel"], healthyDeliveries);
    }

    [Fact]
    public async Task SubscribeAsync_WhenClassicHandlerFailsOnce_RetriesTheSameMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var deliveries = new ConcurrentQueue<(string? MessageId, string? DeliveryCount)>();
        var succeeded = NewSignal();

        // The sentinel shows that the message before it was settled, but its own acknowledgement can be cut off by the disposal.
        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(m =>
        {
            deliveries.Enqueue((m.UniqueId, m.Properties.TryGetValue(DeliveryCountHeader, out string? count) ? count : null));
            if (deliveries.Count is 1)
                throw new InvalidOperationException("Simulated handler failure");

            succeeded.TrySetResult();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "original" }, TestCancellationToken);
        await succeeded.Task.WaitAsync(_timeout, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "sentinel" }, TestCancellationToken);
        await WaitUntilAsync(() => deliveries.Any(d => String.Equals(d.MessageId, "sentinel")));

        // Assert
        Assert.Equal([("original", null), ("original", "1")], deliveries.Take(2));
        Assert.Equal(3, deliveries.Count);
        await messageBus.DisposeAsync();
        Assert.NotEqual("original", (await TakeRemainingMessageAsync())?.BasicProperties.MessageId);
    }

    [Theory]
    [InlineData(null, 3)]
    [InlineData(1L, 2)]
    public async Task SubscribeAsync_WhenClassicHandlerAlwaysFails_StopsAtTheDeliveryLimit(long? republishedDeliveryCount, int expectedAttempts)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int attempts = 0;
        var sentinelReceived = NewSignal();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (String.Equals(m.Data, "sentinel"))
            {
                sentinelReceived.TrySetResult();
                return;
            }

            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        var properties = new BasicProperties { MessageId = "poisoned", Type = typeof(SimpleMessageA).AssemblyQualifiedName };
        if (republishedDeliveryCount is not null)
            properties.Headers = new Dictionary<string, object?> { [DeliveryCountHeader] = republishedDeliveryCount };

        // Act
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.BasicPublishAsync(_topic, String.Empty, mandatory: false, properties, "{\"Data\":\"poisoned\"}"u8.ToArray(), TestCancellationToken);
        await WaitUntilAsync(() => Log.LogEntries.Any(e => e.LogLevel is LogLevel.Warning && e.Message.Contains("poisoned") && e.Message.Contains("3 attempts")));
        await messageBus.PublishAsync(new SimpleMessageA { Data = "sentinel" }, cancellationToken: TestCancellationToken);
        await sentinelReceived.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal(expectedAttempts, Volatile.Read(ref attempts));
        await messageBus.DisposeAsync();
        Assert.NotEqual("poisoned", (await TakeRemainingMessageAsync())?.BasicProperties.MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SubscribeAsync_WithUnlimitedDeliveries_PausesBetweenAttemptsWithoutBlockingOtherMessages(bool useQuorumQueue)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var timeProvider = new FakeTimeProvider();
        int attempts = 0;
        using var healthyMessageHandled = new SemaphoreSlim(0);
        var retried = NewSignal();

        await using var messageBus = CreateUnlimitedBus(timeProvider, useQuorumQueue);
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (String.Equals(m.Data, "healthy"))
            {
                healthyMessageHandled.Release();
                return;
            }

            if (Interlocked.Increment(ref attempts) is 2)
                retried.TrySetResult();

            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "poisoned" }, cancellationToken: TestCancellationToken);

        // Without the pause, the poisoned message is back in the queue before the second healthy message is published.
        for (int i = 0; i < 2; i++)
        {
            await messageBus.PublishAsync(new SimpleMessageA { Data = "healthy" }, cancellationToken: TestCancellationToken);
            Assert.True(await healthyMessageHandled.WaitAsync(_timeout, TestCancellationToken));
        }

        // Assert
        Assert.Equal(1, Volatile.Read(ref attempts));
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        await retried.Task.WaitAsync(_timeout, TestCancellationToken);
    }

    [Fact]
    public async Task DisposeAsync_DuringPauseBetweenUnlimitedDeliveries_LeavesTheMessageInTheQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var sentinelReceived = NewSignal();

        await using var messageBus = CreateUnlimitedBus(new FakeTimeProvider());
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(m =>
        {
            if (!String.Equals(m.UniqueId, "sentinel"))
                throw new InvalidOperationException("Simulated handler failure");

            sentinelReceived.TrySetResult();
        }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "original" }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "sentinel" }, TestCancellationToken);
        await sentinelReceived.Task.WaitAsync(_timeout, TestCancellationToken);

        // Act
        await messageBus.DisposeAsync().AsTask().WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal("original", (await TakeRemainingMessageAsync())?.BasicProperties.MessageId);
    }

    [Fact]
    public async Task SubscribeAsync_WhenClassicMessageConversionFails_RetriesTheMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int conversions = 0;
        var received = NewSignal();

        await using var messageBus = new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(_topic)
            .SubscriptionQueueName(_queueName)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log)
            .Build())
        {
            OnMessageArrived = () =>
            {
                if (Interlocked.Increment(ref conversions) <= 2)
                    throw new InvalidOperationException("Simulated conversion failure");
            }
        };
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => received.TrySetResult(), TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);

        // Assert
        await received.Task.WaitAsync(_timeout, TestCancellationToken);
        Assert.Equal(3, Volatile.Read(ref conversions));
    }

    [Fact]
    public async Task SubscribeAsync_WhenPublisherIsUnavailable_StillRetriesClassicMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int attempts = 0;
        var succeeded = NewSignal();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
        {
            if (Interlocked.Increment(ref attempts) is 1)
            {
                messageBus.SimulatePublisherConnectionLost();
                throw new InvalidOperationException("Simulated handler failure");
            }

            succeeded.TrySetResult();
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);

        // Assert
        await succeeded.Task.WaitAsync(_timeout, TestCancellationToken);
    }

    [Fact]
    public async Task SubscribeAsync_WhenLastSubscriberLeavesBeforeClassicRetry_KeepsTheMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        Log.DefaultLogLevel = LogLevel.Trace;
        var received = NewSignal();
        using var leaving = new CancellationTokenSource();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
        {
            leaving.Cancel();
            throw new InvalidOperationException("Simulated handler failure");
        }, leaving.Token);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);
        await WaitUntilAsync(() => Log.LogEntries.Any(e => e.Message.StartsWith("No subscribers", StringComparison.Ordinal)));
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => received.TrySetResult(), TestCancellationToken);

        // Assert
        await received.Task.WaitAsync(_timeout, TestCancellationToken);
    }

    [Fact]
    public async Task SubscribeAsync_WhenLastSubscriberIsCancelledDuringClassicHandler_KeepsTheMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        Log.DefaultLogLevel = LogLevel.Trace;
        var handling = NewSignal();
        var fail = NewSignal();
        var received = NewSignal();
        bool returnedToQueue = false;
        using var leaving = new CancellationTokenSource();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(async _ =>
        {
            handling.TrySetResult();
            await fail.Task;
            throw new InvalidOperationException("Simulated handler failure");
        }, leaving.Token);

        // Cancellation callbacks run newest first, so the cancelled subscriber is still registered while this one runs.
        await using var registration = leaving.Token.Register(() =>
        {
            fail.TrySetResult();
            returnedToQueue = SpinWait.SpinUntil(() => Log.LogEntries.Any(e => e.Message.StartsWith("No subscribers", StringComparison.Ordinal)), TimeSpan.FromSeconds(10));
        });
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);
        await handling.Task.WaitAsync(_timeout, TestCancellationToken);

        // Act
        await leaving.CancelAsync();

        // Assert
        Assert.True(returnedToQueue);
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => received.TrySetResult(), TestCancellationToken);
        await received.Task.WaitAsync(_timeout, TestCancellationToken);
    }

    [Fact]
    public async Task DisposeAsync_DuringClassicRetry_LeavesTheMessageInTheQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        int attempts = 0;
        var retrying = NewSignal();
        var disposing = NewSignal();

        await using var messageBus = CreateBus();
        await messageBus.SubscribeAsync<SimpleMessageA>(async _ =>
        {
            if (Interlocked.Increment(ref attempts) is 2)
            {
                retrying.TrySetResult();
                await disposing.Task.WaitAsync(_timeout, CancellationToken.None);
            }

            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "original" }, TestCancellationToken);
        await retrying.Task.WaitAsync(_timeout, TestCancellationToken);

        // Act
        var dispose = messageBus.DisposeAsync().AsTask();
        disposing.TrySetResult();
        await dispose.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        var remaining = await TakeRemainingMessageAsync();
        Assert.Equal("original", remaining?.BasicProperties.MessageId);
        Assert.Equal(0u, remaining?.MessageCount);
        Assert.Equal(2, Volatile.Read(ref attempts));
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(_timeout);
        while (!condition())
            await Task.Delay(TimeSpan.FromMilliseconds(50), timeout.Token);
    }

    private RabbitMQMessageBus CreateBus(string? queueName = null)
    {
        return new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(_topic)
            .SubscriptionQueueName(queueName ?? _queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .PublishRecoveryTimeout(TimeSpan.Zero)
            .LoggerFactory(Log));
    }

    private RabbitMQMessageBus CreateUnlimitedBus(TimeProvider timeProvider, bool useQuorumQueue = false)
    {
        var builder = new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(_topic)
            .SubscriptionQueueName(_queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .TimeProvider(timeProvider)
            .LoggerFactory(Log);
        if (useQuorumQueue)
            builder.UseQuorumQueues().DeliveryLimit(-1);

        // The builder method also declares the queue with x-delivery-limit, which classic queues don't accept.
        var options = builder.Build();
        options.DeliveryLimit = -1;
        return new RabbitMQMessageBus(options);
    }

    private Task<IConnection> ConnectAsync()
    {
        return new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) }.CreateConnectionAsync(TestCancellationToken);
    }

    private async Task<BasicGetResult?> TakeRemainingMessageAsync()
    {
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        return await channel.BasicGetAsync(_queueName, autoAck: true, TestCancellationToken);
    }
}
