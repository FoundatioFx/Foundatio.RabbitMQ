using System;
using System.Collections.Concurrent;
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
        var warnings = new ConcurrentBag<string>();
        using var loggerFactory = LoggerFactory.Create(builder => builder.AddProvider(new WarningCollector(warnings)));

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingDelayedConnectionString!)
            .Topic($"delayed-deprecation-{Guid.NewGuid():N}")
            .LoggerFactory(loggerFactory));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "first" }, cancellationToken: TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA { Data = "second" }, cancellationToken: TestCancellationToken);

        // Assert
        Assert.Single(warnings, w => w.Contains("rabbitmq_delayed_message_exchange plugin is deprecated", StringComparison.Ordinal));
    }

    private sealed class WarningCollector(ConcurrentBag<string> warnings) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new CollectingLogger(warnings);

        public void Dispose()
        {
        }

        private sealed class CollectingLogger(ConcurrentBag<string> warnings) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel == LogLevel.Warning)
                    warnings.Add(formatter(state, exception));
            }
        }
    }
}
