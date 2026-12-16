using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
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
    public async Task SubscribeAsync_WhenConsumerTimeoutClosesChannel_ResumesConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-timeout-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();
        using var releaseSlowHandler = new ManualResetEventSlim();

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"recovery-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .Arguments(new System.Collections.Generic.Dictionary<string, object?> { ["x-consumer-timeout"] = 1000 })
            .LoggerFactory(Log));

        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (m.Data == "slow")
                releaseSlowHandler.Wait(TimeSpan.FromSeconds(90));
            else
                received.Add(m.Data!);
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "slow" }, cancellationToken: TestCancellationToken);

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-timeout", TimeSpan.FromSeconds(150));
        releaseSlowHandler.Set();
    }

    [Fact]
    public async Task SubscribeAsync_WhenInFlightHandlerFinishesAfterResubscribe_KeepsConsuming()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"recovery-late-ack-{Guid.NewGuid():N}";
        var received = new ConcurrentBag<string>();
        using var handlerStarted = new SemaphoreSlim(0);
        using var releaseHandler = new ManualResetEventSlim();

        await using var messageBus = CreateDurableBus(fixture.MessagingConnectionString!, queueName, AcknowledgementStrategy.Automatic);
        await messageBus.SubscribeAsync<SimpleMessageA>(m =>
        {
            if (m.Data == "in-flight")
            {
                handlerStarted.Release();
                releaseHandler.Wait(TimeSpan.FromSeconds(60));
            }
            else
            {
                received.Add(m.Data!);
            }
        }, TestCancellationToken);

        await messageBus.PublishAsync(new SimpleMessageA { Data = "in-flight" }, cancellationToken: TestCancellationToken);
        Assert.True(await handlerStarted.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken));

        // Act
        await DeleteQueueAsync(fixture.MessagingConnectionString!, queueName);
        await PublishUntilReceivedAsync(messageBus, received, "after-resubscribe", _resumeTimeout);
        releaseHandler.Set();

        // Assert
        await PublishUntilReceivedAsync(messageBus, received, "after-late-ack", _resumeTimeout);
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
    public async Task SubscribeAsync_WithDurableQueue_WhenQueueHomeNodeRestarts_ResumesConsuming()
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
                _logger.LogDebug(ex, "Publish failed while the broker is recovering");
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
}
