using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqSubscriberRecoveryTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private static readonly TimeSpan _resumeTimeout = TimeSpan.FromSeconds(60);

    private ChaosTestHelper? _chaos;
    private ChaosTestHelper Chaos => _chaos ??= new(fixture, Log);

    [Fact]
    public async Task SubscribeAsync_WhenBrokerCancelsConsumer_ResumesConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-cancel-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();

        await using var messageBus = CreateDurableBus(fixture.MessagingConnectionString!, queueName);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "before-cancel", _resumeTimeout);

        // Act
        await DeleteQueueAsync(fixture.MessagingConnectionString!, queueName);

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-cancel", _resumeTimeout);
    }

    [Fact]
    public async Task SubscribeAsync_WhenHandlerExceedsConsumerTimeout_ResumesConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var received = new ConcurrentBag<string>();
        int slowInvocations = 0;
        using var releaseSlowHandler = new ManualResetEventSlim();

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"recovery-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName($"recovery-timeout-{Guid.NewGuid():N}")
            .UseQuorumQueues()
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .ConsumerTimeout(TimeSpan.FromSeconds(1))
            .LoggerFactory(Log));

        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (String.Equals(m.Data, "slow") && Interlocked.Increment(ref slowInvocations) is 1)
                releaseSlowHandler.Wait(TestCancellationToken);
            else
                received.Add(m.Data!);
        }, TestCancellationToken);

        try
        {
            // Act
            await messageBus.PublishAsync(new SimpleMessageA { Data = "slow" }, cancellationToken: TestCancellationToken);

            // Assert: the slow handler still blocks the original consumer, so only a new subscription can receive this.
            await PublishUntilReceivedAsync(messageBus, received, "after-timeout", TimeSpan.FromSeconds(240));
        }
        finally
        {
            releaseSlowHandler.Set();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task SubscribeAsync_WithUnreadableMessage_DeadLettersItOnlyWhenEnabled(bool deadLetterUnreadableMessages, bool useQuorumQueue)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string topic = $"unreadable-topic-{Guid.NewGuid():N}";
        string deadLetterExchange = $"{topic}-dead";
        var received = new ConcurrentQueue<string>();
        var lastReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), TestCancellationToken);
        await channel.ExchangeDeclareAsync(deadLetterExchange, ExchangeType.Fanout, autoDelete: true, cancellationToken: TestCancellationToken);
        string deadLetterQueue = (await channel.QueueDeclareAsync(cancellationToken: TestCancellationToken)).QueueName;
        await channel.QueueBindAsync(deadLetterQueue, deadLetterExchange, String.Empty, cancellationToken: TestCancellationToken);

        await using var messageBus = new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(fixture.MessagingConnectionString!)
                .Topic(topic)
                .SubscriptionQueueName($"unreadable-queue-{Guid.NewGuid():N}")
                .IsSubscriptionQueueExclusive(false)
                .SubscriptionQueueAutoDelete(false)
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .DeadLetterExchange(deadLetterExchange)
                .DeadLetterUnreadableMessages(deadLetterUnreadableMessages)
                .LoggerFactory(Log);

            return useQuorumQueue ? o.UseQuorumQueues() : o;
        });
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            received.Enqueue(m.Data!);
            lastReceived.TrySetResult();
        }, TestCancellationToken);

        // Act
        var properties = new BasicProperties { MessageId = "unreadable", Type = typeof(SimpleMessageA).AssemblyQualifiedName };
        await channel.BasicPublishAsync(topic, String.Empty, mandatory: true, properties, Encoding.UTF8.GetBytes("{ not json"), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "readable" }, cancellationToken: TestCancellationToken);
        await lastReceived.Task.WaitAsync(_resumeTimeout, TestCancellationToken);

        // Assert
        Assert.Equal(["readable"], received);
        BasicGetResult? deadLettered = null;
        for (int i = 0; i < 20 && deadLettered is null; i++)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(100), TestCancellationToken);
            deadLettered = await channel.BasicGetAsync(deadLetterQueue, autoAck: true, TestCancellationToken);
        }

        Assert.Equal(deadLetterUnreadableMessages ? "unreadable" : null, deadLettered?.BasicProperties.MessageId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SubscribeAsync_WithDeadLetterUnreadableMessages_PassesUnreadableMessageToRawHandlerOnlyWithoutTypedHandler(bool hasTypedHandler)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string topic = $"unreadable-topic-{Guid.NewGuid():N}";
        var received = new ConcurrentQueue<string?>();
        var lastReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(topic)
            .SubscriptionQueueName($"unreadable-queue-{Guid.NewGuid():N}")
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .DeadLetterUnreadableMessages()
            .LoggerFactory(Log));
        await messageBus.SubscribeAsync<IMessage>(m =>
        {
            received.Enqueue(m.UniqueId);
            if (String.Equals(m.UniqueId, "readable"))
                lastReceived.TrySetResult();
        }, TestCancellationToken);
        if (hasTypedHandler)
            await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);

        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), TestCancellationToken);

        // Act
        var properties = new BasicProperties { MessageId = "unreadable", Type = typeof(SimpleMessageA).AssemblyQualifiedName };
        await channel.BasicPublishAsync(topic, String.Empty, mandatory: true, properties, Encoding.UTF8.GetBytes("{ not json"), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "readable" }, new MessageOptions { UniqueId = "readable" }, TestCancellationToken);
        await lastReceived.Task.WaitAsync(_resumeTimeout, TestCancellationToken);

        // Assert
        string?[] expected = hasTypedHandler ? ["readable"] : ["unreadable", "readable"];
        Assert.Equal(expected, received);
    }

    [Fact]
    public async Task SubscribeAsync_WithDeadLetterUnreadableMessagesWhenConversionThrows_RetriesMessage()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        var received = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var messageBus = new FailingConversionMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"unreadable-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName($"unreadable-queue-{Guid.NewGuid():N}")
            .UseQuorumQueues()
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .DeadLetterUnreadableMessages()
            .LoggerFactory(Log)
            .Build());
        await messageBus.SubscribeAsync<SimpleMessageA>(m => { received.TrySetResult(m.Data); }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "retried" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Equal("retried", await received.Task.WaitAsync(_resumeTimeout, TestCancellationToken));
    }

    [Fact]
    public async Task DisposeAsync_WhileResubscribing_Completes()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-dispose-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();

        var messageBus = CreateDurableBus(fixture.MessagingConnectionString!, queueName);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "warmup", _resumeTimeout);
        await DeleteQueueAsync(fixture.MessagingConnectionString!, queueName);

        // Act
        var dispose = messageBus.DisposeAsync().AsTask();

        // Assert
        Assert.Same(dispose, await Task.WhenAny(dispose, Task.Delay(TimeSpan.FromSeconds(30), TestCancellationToken)));
    }

    [Fact]
    public async Task DisposeAsync_WhenMessageArrivesBeforeSubscriptionCloses_LeavesUnhandledMessageInQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-shutdown-{Guid.NewGuid():N}";
        int handled = 0;
        var dispose = Task.CompletedTask;
        var disposing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowClosing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = CreateInterceptedBus(queueName, AcknowledgementStrategy.Automatic);
        messageBus.ClosingAllowed = allowClosing.Task;
        messageBus.OnMessageArrived = () =>
        {
            dispose = messageBus.DisposeAsync().AsTask();
            disposing.SetResult();
        };
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => Interlocked.Increment(ref handled), TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "unhandled" }, cancellationToken: TestCancellationToken);
        await disposing.Task.WaitAsync(_resumeTimeout, TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);
        allowClosing.SetResult();
        await dispose;

        // Assert
        Assert.Equal(0, handled);
        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        Assert.NotNull(await channel.BasicGetAsync(queueName, autoAck: true, TestCancellationToken));
    }

    [Fact]
    public async Task SubscribeAsync_WhenDurableQueueHomeNodeRestarts_ResumesConsuming()
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        string queueName = $"recovery-home-node-{Guid.NewGuid():N}";
        string topic = $"recovery-topic-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();

        await using (var homeBus = CreateDurableBus(Chaos.GetConnectionString("chaos-1"), queueName, topic: topic))
            await homeBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);

        await using var messageBus = CreateDurableBus(Chaos.GetConnectionString("chaos-2"), queueName, topic: topic);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "before-restart", _resumeTimeout);

        // Act
        await Chaos.StopNodeAsync("chaos-1", TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(3), TestCancellationToken);
        await Chaos.StartNodeAsync("chaos-1", TestCancellationToken);
        await Chaos.WaitForNodeReadyAsync("chaos-1", TimeSpan.FromSeconds(60), TestCancellationToken);

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-restart", TimeSpan.FromSeconds(90));
    }

    [Fact]
    public async Task SubscribeAsync_WhenBrokerClosesConnectionWithAccessRefused_ResumesConsuming()
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");
        string queueName = $"recovery-refused-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();

        await using var messageBus = CreateDurableBus(Chaos.GetConnectionString("chaos-1"), queueName);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "before-refused", _resumeTimeout);

        // Act
        await Chaos.RefuseConsumerConnectionsAsync("chaos-1", TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-refused", _resumeTimeout);
    }

    [Fact]
    public async Task SubscribeAsync_WhenResubscribeAttemptIsCanceled_KeepsRetrying()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-canceled-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();

        await using var messageBus = CreateInterceptedBus(queueName);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "before-cancel", _resumeTimeout);

        // The client reports a connection attempt that timed out as canceled.
        messageBus.OnConnecting = attempt => attempt is 1
            ? Task.FromException(new OperationCanceledException("Simulated connection timeout"))
            : Task.CompletedTask;

        // Act
        await DeleteQueueAsync(fixture.MessagingConnectionString!, queueName);

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-cancel", _resumeTimeout);
        Assert.Equal(2, messageBus.ConnectionAttempts);
    }

    [Fact]
    public async Task SubscribeAsync_WhileResubscribeIsRetrying_CreatesOnlyOneSubscription()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-shared-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();
        var firstAttemptFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = CreateInterceptedBus(queueName);
        await messageBus.SubscribeAsync<SimpleMessageA>(m => received.Add(m.Data!), TestCancellationToken);
        await PublishUntilReceivedAsync(messageBus, received, "before-cancel", _resumeTimeout);

        messageBus.OnConnecting = async attempt =>
        {
            if (attempt is 1)
            {
                firstAttemptFailed.SetResult();
                throw new InvalidOperationException("Simulated connection failure");
            }

            // Stay connecting until the background retry is due and has to wait for this subscription.
            await Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken);
        };
        await DeleteQueueAsync(fixture.MessagingConnectionString!, queueName);
        await firstAttemptFailed.Task.WaitAsync(_resumeTimeout, TestCancellationToken);

        // Act
        await messageBus.SubscribeAsync<SimpleMessageB>(_ => { }, TestCancellationToken);

        // Assert
        await Task.Delay(TimeSpan.FromSeconds(4), TestCancellationToken);
        Assert.Equal(2, messageBus.ConnectionAttempts);
        await PublishUntilReceivedAsync(messageBus, received, "after-cancel", _resumeTimeout);
    }

    private InterceptedMessageBus CreateInterceptedBus(string queueName,
        AcknowledgementStrategy acknowledgementStrategy = AcknowledgementStrategy.FireAndForget)
    {
        return new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"recovery-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(acknowledgementStrategy)
            .NetworkRecoveryInterval(TimeSpan.FromSeconds(1))
            .LoggerFactory(Log)
            .Build());
    }

    private RabbitMQMessageBus CreateDurableBus(string connectionString, string queueName,
        AcknowledgementStrategy acknowledgementStrategy = AcknowledgementStrategy.FireAndForget, string? topic = null)
    {
        return new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic(topic ?? $"recovery-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(acknowledgementStrategy)
            .LoggerFactory(Log));
    }

    private async Task PublishUntilReceivedAsync(IMessageBus messageBus, ConcurrentBag<string> received, string data, TimeSpan timeout)
    {
        using var timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeoutSource.CancelAfter(timeout);

        while (!received.Contains(data))
        {
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = data }, cancellationToken: timeoutSource.Token);
                await Task.Delay(TimeSpan.FromMilliseconds(500), timeoutSource.Token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogDebug(ex, "Publish failed while the broker is recovering: {Message}", ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(1), timeoutSource.Token);
            }
        }
    }

    private static async Task DeleteQueueAsync(string connectionString, string queueName)
    {
        var factory = new ConnectionFactory { Uri = new Uri(connectionString) };
        await using var connection = await factory.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeleteAsync(queueName);
    }

    private sealed class FailingConversionMessageBus(RabbitMQMessageBusOptions options) : RabbitMQMessageBus(options)
    {
        private int _conversions;

        protected override IMessage ConvertToMessage(BasicDeliverEventArgs envelope)
        {
            if (Interlocked.Increment(ref _conversions) == 1)
                throw new InvalidOperationException("Fail the first conversion");

            return base.ConvertToMessage(envelope);
        }
    }
}
