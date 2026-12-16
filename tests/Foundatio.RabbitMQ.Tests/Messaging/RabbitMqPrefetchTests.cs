using System;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqPrefetchTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    [Fact]
    public void PrefetchCount_WhenNotConfigured_IsBounded()
    {
        // Act
        var options = new RabbitMQMessageBusOptionsBuilder().Build();

        // Assert
        Assert.Equal((ushort)Math.Max(Environment.ProcessorCount * 2, 16), options.PrefetchCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SubscribeAsync_WithBlockedHandler_BuffersOnlyThePrefetchWindow(bool useUnlimitedPrefetch)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        const uint readyWhenBounded = 50;
        uint messageCount = new RabbitMQMessageBusOptions().PrefetchCount + readyWhenBounded;
        uint expectedReady = useUnlimitedPrefetch ? 0 : readyWhenBounded;
        string queueName = $"prefetch-{Guid.NewGuid():N}";
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var messageBus = new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(fixture.MessagingConnectionString!)
                .Topic($"prefetch-topic-{Guid.NewGuid():N}")
                .SubscriptionQueueName(queueName)
                .IsSubscriptionQueueExclusive(false)
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .PublisherConfirmsEnabled()
                .LoggerFactory(Log);

            return useUnlimitedPrefetch ? o.PrefetchCount(0) : o;
        });

        await using var connection = await new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) }.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);

        try
        {
            await messageBus.SubscribeAsync<SimpleMessageA>(_ => releaseHandler.Task, TestCancellationToken);

            // Act
            for (uint index = 0; index < messageCount; index++)
                await messageBus.PublishAsync(new SimpleMessageA { Data = index.ToString() }, cancellationToken: TestCancellationToken);

            // Assert
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(15));
            while (await channel.MessageCountAsync(queueName, timeout.Token) != expectedReady)
                await Task.Delay(TimeSpan.FromMilliseconds(100), timeout.Token);

            // An unbounded consumer passes through the expected count while it drains the queue, so check that it holds.
            await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);
            Assert.Equal(expectedReady, await channel.MessageCountAsync(queueName, TestCancellationToken));
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }
}
