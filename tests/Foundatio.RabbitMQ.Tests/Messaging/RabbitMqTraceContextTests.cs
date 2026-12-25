using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Serializer;
using Foundatio.Tests.Messaging;
using Foundatio.Tests.Utility;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqTraceContextTests(AspireFixture fixture, ITestOutputHelper output) : MessageBusTestBase(output)
{
    private static readonly string MessageTypeName = $"{typeof(SimpleMessageA).FullName}, {typeof(SimpleMessageA).Assembly.GetName().Name}";
    private readonly string _topic = $"test_topic_{DateTime.UtcNow.Ticks}";

    [Fact]
    public async Task SubscribeAsync_WithByteArrayTraceHeaders_ContinuesTraceAsync()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        using var collector = new ActivityCollector();
        var (traceParent, traceId, spanId) = CreateTraceParent();
        await using var messageBus = CreateMessageBus();
        var handled = new TaskCompletionSource<HandledMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(msg =>
        {
            handled.TrySetResult(new HandledMessage(msg.CorrelationId, new Dictionary<string, string>(msg.Properties), Activity.Current));
        }, TestCancellationToken);

        // Act
        await PublishRawAsync(new Dictionary<string, object?>
        {
            ["traceparent"] = Encoding.UTF8.GetBytes(traceParent),
            ["tracestate"] = Encoding.UTF8.GetBytes("vendor=value")
        });
        var result = await handled.Task.WaitAsync(TimeSpan.FromSeconds(15), TestCancellationToken);

        // Assert
        Assert.Equal(traceParent, FindProperty(result.Properties, "traceparent"));
        Assert.NotNull(result.Activity);
        Assert.Equal(traceId, result.Activity.TraceId);
        Assert.Equal(spanId, result.Activity.ParentSpanId);
        Assert.Equal("vendor=value", result.Activity.TraceStateString);
    }

    [Fact]
    public async Task SubscribeAsync_AfterRetry_KeepsProducerTraceAsync()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        using var collector = new ActivityCollector();
        using var clientListener = ListenToClientSource("RabbitMQ.Client.Subscriber");
        var (traceParent, traceId, spanId) = CreateTraceParent();
        await using var messageBus = CreateMessageBus(o => o.AcknowledgementStrategy(AcknowledgementStrategy.Automatic));
        int deliveries = 0;
        var retried = new TaskCompletionSource<HandledMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(msg =>
        {
            if (Interlocked.Increment(ref deliveries) == 1)
                throw new InvalidOperationException("Fail the first delivery");

            retried.TrySetResult(new HandledMessage(msg.CorrelationId, new Dictionary<string, string>(msg.Properties), Activity.Current));
        }, TestCancellationToken);

        // Act
        await PublishRawAsync(new Dictionary<string, object?>
        {
            ["traceparent"] = Encoding.UTF8.GetBytes(traceParent),
            ["tracestate"] = Encoding.UTF8.GetBytes("vendor=value")
        });
        var result = await retried.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);

        // Assert
        Assert.Equal(2, deliveries);
        Assert.NotNull(result.Activity);
        Assert.Equal(traceId, result.Activity.TraceId);
        Assert.Equal(spanId, result.Activity.ParentSpanId);
        Assert.Single(result.Properties, p => String.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase));
        var traceState = Assert.Single(result.Properties, p => String.Equals(p.Key, "tracestate", StringComparison.OrdinalIgnoreCase));
        Assert.Equal("vendor=value", traceState.Value);
        Assert.Equal("vendor=value", result.Activity.TraceStateString);
    }

    [Fact]
    public async Task SubscribeAsync_AfterRetryWithClientSources_KeepsProducerTraceAsync()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        using var collector = new ActivityCollector();
        using var publisherListener = ListenToClientSource("RabbitMQ.Client.Publisher");
        using var subscriberListener = ListenToClientSource("RabbitMQ.Client.Subscriber");
        await using var messageBus = CreateMessageBus(o => o.AcknowledgementStrategy(AcknowledgementStrategy.Automatic));
        int deliveries = 0;
        var retried = new TaskCompletionSource<HandledMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await messageBus.SubscribeAsync<IMessage<SimpleMessageA>>(msg =>
        {
            if (Interlocked.Increment(ref deliveries) == 1)
                throw new InvalidOperationException("Fail the first delivery");

            retried.TrySetResult(new HandledMessage(msg.CorrelationId, new Dictionary<string, string>(msg.Properties), Activity.Current));
        }, TestCancellationToken);
        using var producer = collector.ProducerSource.StartActivity("Producer");
        Assert.NotNull(producer);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA { Data = "Hello" }, cancellationToken: TestCancellationToken);
        var result = await retried.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);

        // Assert
        Assert.Equal(2, deliveries);
        Assert.NotNull(result.Activity);
        Assert.Equal(producer.TraceId, result.Activity.TraceId);
        var traceParent = Assert.Single(result.Properties, p => String.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase));
        AssertTraceParent(traceParent.Value, producer.TraceId);
    }

    [Fact]
    public async Task PublishAsync_WithClientPublisherListener_ContinuesTraceAsync()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        using var collector = new ActivityCollector();
        using var clientListener = ListenToClientSource("RabbitMQ.Client.Publisher");
        using var producer = collector.ProducerSource.StartActivity("Producer");
        Assert.NotNull(producer);
        await using var messageBus = CreateMessageBus();

        // Act
        var result = await PublishAndHandleAsync(messageBus);

        // Assert
        Assert.NotNull(result.Activity);
        Assert.Equal(producer.TraceId, result.Activity.TraceId);
        var traceParent = Assert.Single(result.Properties, p => String.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase));
        var context = AssertTraceParent(traceParent.Value, producer.TraceId);
        Assert.Equal(context.SpanId, result.Activity.ParentSpanId);
    }

    private static ActivityListener ListenToClientSource(string sourceName)
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == sourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private RabbitMQMessageBus CreateMessageBus(Action<RabbitMQMessageBusOptionsBuilder>? configure = null)
    {
        return new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(fixture.MessagingConnectionString!);
            o.Topic(_topic);
            o.SubscriptionQueueName($"{_topic}_{Guid.NewGuid():N}");
            o.LoggerFactory(Log);
            configure?.Invoke(o);
            return o;
        });
    }

    private async Task PublishRawAsync(Dictionary<string, object?> headers)
    {
        var factory = new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        var properties = new BasicProperties
        {
            MessageId = Guid.NewGuid().ToString("N"),
            Type = MessageTypeName,
            Headers = headers
        };

        await channel.BasicPublishAsync(_topic, String.Empty, mandatory: false, properties, DefaultSerializer.Instance.SerializeToBytes(new SimpleMessageA { Data = "Hello" }), TestCancellationToken);
    }
}
