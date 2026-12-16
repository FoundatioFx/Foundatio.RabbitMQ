using System;
using System.Collections.Concurrent;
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
    [Fact]
    public async Task SubscribeAsync_WhenOneClassicSubscriberFails_RetriesOnlyThatSubscribersQueue()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string topic = $"retry-topic-{Guid.NewGuid():N}";
        int failingDeliveries = 0;
        var healthyDeliveries = new ConcurrentBag<string>();

        await using var failingSubscriber = CreateClassicBus(topic);
        await using var healthySubscriber = CreateClassicBus(topic);

        await failingSubscriber.SubscribeAsync<SimpleMessageA>(_ =>
        {
            Interlocked.Increment(ref failingDeliveries);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);
        await healthySubscriber.SubscribeAsync<SimpleMessageA>(m => healthyDeliveries.Add(m.Data!), TestCancellationToken);

        // Act
        await healthySubscriber.PublishAsync(new SimpleMessageA { Data = "retry-me" }, cancellationToken: TestCancellationToken);

        // Assert
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        while (Volatile.Read(ref failingDeliveries) < 3)
            await Task.Delay(TimeSpan.FromMilliseconds(100), timeout.Token);

        await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);
        Assert.Single(healthyDeliveries);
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
                .DeadLetterExchange(deadLetterExchange)
                .LoggerFactory(Log);

            if (useQuorumQueue)
                o.UseQuorumQueues();

            return o;
        });
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => throw new InvalidOperationException("Simulated handler failure"), TestCancellationToken);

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

        Assert.Contains("exhaust-me", System.Text.Encoding.UTF8.GetString(deadLettered.Body.Span));
    }

    [Fact]
    public async Task SubscribeAsync_WhenRetryCannotBeRepublished_RedeliversInsteadOfLosingMessage()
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
        await succeeded.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);
        Assert.Equal(2, Volatile.Read(ref invocations));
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
