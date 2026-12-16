using System;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqDelayedExchangeDeprecationTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    [Fact]
    public async Task SubscribeAsync_WithDelayedExchangePlugin_LogsDeprecationWarningOnce()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingDelayedConnectionString), "Delayed exchange broker not available");
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingDelayedConnectionString!)
            .Topic($"delayed-deprecation-{Guid.NewGuid():N}")
            .LoggerFactory(Log));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "first" }, cancellationToken: TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "second" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Single(Log.LogEntries, e => e.LogLevel == LogLevel.Warning
            && e.Message.Contains("rabbitmq_delayed_message_exchange plugin is deprecated", StringComparison.Ordinal));
    }
}
