using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Aspire.Hosting.Testing;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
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
    public async Task SubscribeAsync_WhenRetriesAreExhausted_DeadLettersTheMessage(bool useQuorumQueue)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string deadLetterExchange = $"{_topic}-dead";
        string deadLetterQueue = $"{_queueName}-dead";
        int attempts = 0;

        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        await channel.ExchangeDeclareAsync(deadLetterExchange, ExchangeType.Fanout, autoDelete: true, cancellationToken: TestCancellationToken);
        await channel.QueueDeclareAsync(deadLetterQueue, cancellationToken: TestCancellationToken);
        await channel.QueueBindAsync(deadLetterQueue, deadLetterExchange, String.Empty, cancellationToken: TestCancellationToken);

        await using var messageBus = CreateBus(configure: o =>
        {
            o.DeadLetterExchange(deadLetterExchange);
            if (useQuorumQueue)
                o.UseQuorumQueues();

            // Set directly, so that the broker's own limit on the quorum queue stays higher and can't dead-letter the message first.
            o.Target.DeliveryLimit = 1;
        });
        await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("Simulated handler failure");
        }, TestCancellationToken);

        // Act
        await messageBus.PublishAsync(new SimpleMessageA(), new MessageOptions { UniqueId = "exhausted" }, TestCancellationToken);
        BasicGetResult? deadLettered = null;
        await WaitUntilAsync(async () => (deadLettered = await channel.BasicGetAsync(deadLetterQueue, autoAck: true, TestCancellationToken)) is not null);

        // Assert
        Assert.Equal("exhausted", deadLettered!.BasicProperties.MessageId);
        Assert.Equal("rejected", Encoding.UTF8.GetString((byte[])deadLettered.BasicProperties.Headers!["x-first-death-reason"]!));
        Assert.Equal(2, Volatile.Read(ref attempts));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SubscribeAsync_WithDeadLetterExchange_LogsErrorOnlyWhenItIsMissing(bool exchangeExists)
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string deadLetterExchange = $"{_topic}-dead";
        var received = NewSignal();

        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        if (exchangeExists)
            await channel.ExchangeDeclareAsync(deadLetterExchange, ExchangeType.Fanout, cancellationToken: TestCancellationToken);

        await using var messageBus = CreateBus(configure: o => o.DeadLetterExchange(deadLetterExchange));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => received.TrySetResult(), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);
        await received.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Equal(exchangeExists ? 0 : 1, Log.LogEntries.Count(e => e.LogLevel is LogLevel.Error && e.Message.Contains(deadLetterExchange)));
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
    public async Task SubscribeAsync_WithoutPermissionOnDeadLetterExchange_LogsWarningAndReceivesMessages()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string deadLetterExchange = $"{_topic}-dead";
        var received = NewSignal();

        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        var arguments = new Dictionary<string, object?> { ["x-dead-letter-exchange"] = deadLetterExchange };
        await channel.QueueDeclareAsync(_queueName, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: TestCancellationToken);

        string connectionString = await CreateRestrictedAccountAsync($"^({_topic}|{_queueName})$");
        await using var messageBus = CreateBus(configure: o => o.ConnectionString(connectionString).DeadLetterExchange(deadLetterExchange));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => received.TrySetResult(), TestCancellationToken);
        await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);
        await received.Task.WaitAsync(_timeout, TestCancellationToken);

        // Assert
        Assert.Single(Log.LogEntries, e => e.LogLevel is LogLevel.Warning && e.Message.Contains(deadLetterExchange));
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

    private Task WaitUntilAsync(Func<bool> condition) => WaitUntilAsync(() => Task.FromResult(condition()));

    private async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(_timeout);
        while (!await condition())
            await Task.Delay(TimeSpan.FromMilliseconds(50), timeout.Token);
    }

    private RabbitMQMessageBus CreateBus(string? queueName = null, Action<RabbitMQMessageBusOptionsBuilder>? configure = null)
    {
        return new RabbitMQMessageBus(o =>
        {
            o.ConnectionString(fixture.MessagingConnectionString!)
                .Topic(_topic)
                .SubscriptionQueueName(queueName ?? _queueName)
                .IsSubscriptionQueueExclusive(false)
                .SubscriptionQueueAutoDelete(false)
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .PublishRecoveryTimeout(TimeSpan.Zero)
                .LoggerFactory(Log);
            configure?.Invoke(o);

            return o;
        });
    }

    private Task<IConnection> ConnectAsync()
    {
        return new ConnectionFactory { Uri = new Uri(fixture.MessagingConnectionString!) }.CreateConnectionAsync(TestCancellationToken);
    }

    private async Task<string> CreateRestrictedAccountAsync(string permission)
    {
        string userName = $"restricted-{Guid.NewGuid():N}";
        var connectionString = new UriBuilder(fixture.MessagingConnectionString!);
        string credentials = $"{Uri.UnescapeDataString(connectionString.UserName)}:{Uri.UnescapeDataString(connectionString.Password)}";

        using var client = new HttpClient { BaseAddress = fixture.App.GetEndpoint("messaging", "management") };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes(credentials)));
        using var userResponse = await client.PutAsJsonAsync($"api/users/{userName}", new { password = userName, tags = "" }, TestCancellationToken);
        userResponse.EnsureSuccessStatusCode();
        using var permissionsResponse = await client.PutAsJsonAsync($"api/permissions/%2F/{userName}", new { configure = permission, write = permission, read = permission }, TestCancellationToken);
        permissionsResponse.EnsureSuccessStatusCode();

        connectionString.UserName = userName;
        connectionString.Password = userName;
        return connectionString.Uri.AbsoluteUri;
    }

    private async Task<BasicGetResult?> TakeRemainingMessageAsync()
    {
        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestCancellationToken);
        return await channel.BasicGetAsync(_queueName, autoAck: true, TestCancellationToken);
    }
}
