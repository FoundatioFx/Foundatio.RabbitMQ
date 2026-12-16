using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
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

    private RabbitMQMessageBus CreateClassicBus(string topic)
    {
        return new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic(topic)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log));
    }
}
