using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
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
