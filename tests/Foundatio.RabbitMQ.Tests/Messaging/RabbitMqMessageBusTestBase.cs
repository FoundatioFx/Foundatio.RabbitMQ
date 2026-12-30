using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.AsyncEx;
using Foundatio.Messaging;
using Foundatio.Tests.Extensions;
using Foundatio.Tests.Messaging;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

public abstract class RabbitMqMessageBusTestBase(string connectionString, ITestOutputHelper output) : MessageBusTestBase(output)
{
    private readonly string _topic = $"test_topic_{DateTime.UtcNow.Ticks}";
    protected readonly string ConnectionString = connectionString;
    protected virtual bool UsesQuorumQueues => true;
    protected virtual bool UsesDelayedExchange => false;
    protected override string ExpectedMessagingSystem => "rabbitmq";

    protected override IMessageBus? GetMessageBus(Func<SharedMessageBusOptions, SharedMessageBusOptions>? config = null)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        return new RabbitMQMessageBus(o =>
        {
            o.SubscriptionQueueName($"{_topic}_{Guid.NewGuid():N}");
            o.ConnectionString(ConnectionString);
            o.UseQuorumQueues();
            o.LoggerFactory(Log);

            config?.Invoke(o.Target);

            return o;
        });
    }

    [Fact]
    public override Task CanUseMessageOptionsAsync()
    {
        return base.CanUseMessageOptionsAsync();
    }

    [Fact]
    public override Task CanSendMessageAsync()
    {
        return base.CanSendMessageAsync();
    }

    [Fact]
    public override Task CanHandleNullMessageAsync()
    {
        return base.CanHandleNullMessageAsync();
    }

    [Fact]
    public override Task CanSendDerivedMessageAsync()
    {
        return base.CanSendDerivedMessageAsync();
    }

    [Fact]
    public override Task CanSendMappedMessageAsync()
    {
        return base.CanSendMappedMessageAsync();
    }

    [Fact]
    public override Task CanSendDelayedMessageAsync()
    {
        return base.CanSendDelayedMessageAsync();
    }

    [Fact]
    public override Task CanSubscribeConcurrentlyAsync()
    {
        return base.CanSubscribeConcurrentlyAsync();
    }

    [Fact]
    public override Task CanReceiveMessagesConcurrentlyAsync()
    {
        return base.CanReceiveMessagesConcurrentlyAsync();
    }

    [Fact]
    public override Task CanSendMessageToMultipleSubscribersAsync()
    {
        return base.CanSendMessageToMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanTolerateSubscriberFailureAsync()
    {
        return base.CanTolerateSubscriberFailureAsync();
    }

    [Fact]
    public override Task WillOnlyReceiveSubscribedMessageTypeAsync()
    {
        return base.WillOnlyReceiveSubscribedMessageTypeAsync();
    }

    [Fact]
    public override Task WillReceiveDerivedMessageTypesAsync()
    {
        return base.WillReceiveDerivedMessageTypesAsync();
    }

    [Fact]
    public override Task CanSubscribeToAllMessageTypesAsync()
    {
        return base.CanSubscribeToAllMessageTypesAsync();
    }

    [Fact]
    public override Task CanSubscribeToRawMessagesAsync()
    {
        return base.CanSubscribeToRawMessagesAsync();
    }

    [Fact]
    public override Task CanCancelSubscriptionAsync()
    {
        return base.CanCancelSubscriptionAsync();
    }

    [Fact]
    public override Task WontKeepMessagesWithNoSubscribersAsync()
    {
        return base.WontKeepMessagesWithNoSubscribersAsync();
    }

    [Fact]
    public override Task CanReceiveFromMultipleSubscribersAsync()
    {
        return base.CanReceiveFromMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanDisposeWithNoSubscribersOrPublishersAsync()
    {
        return base.CanDisposeWithNoSubscribersOrPublishersAsync();
    }

    [Fact]
    public override Task CanHandlePoisonedMessageAsync()
    {
        // Fire and Forget is the default
        return base.CanHandlePoisonedMessageAsync();
    }

    [Fact]
    public override Task DisposeAsync_CalledMultipleTimes_IsIdempotentAsync()
    {
        return base.DisposeAsync_CalledMultipleTimes_IsIdempotentAsync();
    }

    [Fact]
    public override Task DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync()
    {
        return base.DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync();
    }

    [Fact]
    public override Task DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync()
    {
        return base.DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync()
    {
        return base.PublishAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync()
    {
        return base.PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync();
    }

    [Fact]
    public override async Task PublishAsync_WithDelayedMessageAndDisposeBeforeDelivery_DiscardsMessageAsync()
    {
        if (!UsesDelayedExchange)
        {
            await base.PublishAsync_WithDelayedMessageAndDisposeBeforeDelivery_DiscardsMessageAsync();
            return;
        }

        // The delayed exchange plugin holds the message in the broker, so disposing the publisher does not discard it.
        // Receive it here, otherwise it is delivered to whichever test subscribes next.
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscriber = GetMessageBus()!;
        await subscriber.SubscribeAsync<SimpleMessageA>(message => received.TrySetResult(message.Data!), TestCancellationToken);

        await using (var publisher = GetMessageBus()!)
        {
            await publisher.PublishAsync(new SimpleMessageA { Data = "delayed" },
                new MessageOptions { DeliveryDelay = TimeSpan.FromSeconds(1) }, TestCancellationToken);
        }

        Assert.Equal("delayed", await received.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken));
    }

    [Fact]
    public override Task PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync()
    {
        return base.PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync()
    {
        return base.PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync();
    }

    [Fact]
    public override Task SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync()
    {
        return base.SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync();
    }

    [Fact]
    public override Task SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync()
    {
        return base.SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync()
    {
        return base.SubscribeAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync()
    {
        return base.SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync()
    {
        return base.SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync()
    {
        return base.SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync();
    }

    [Fact]
    public virtual async Task CanHandlePoisonedMessageWithAutomaticAcknowledgementsAsync()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        string topic = $"test_topic_poisoned_{DateTime.UtcNow.Ticks}";
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .SubscriptionQueueName($"{topic}_{Guid.NewGuid():N}")
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .UseQuorumQueues()
            .LoggerFactory(Log));

        long handlerInvocations = 0;

        try
        {
            await messageBus.SubscribeAsync<SimpleMessageA>(_ =>
            {
                _logger.LogTrace("SimpleAMessage received");
                Interlocked.Increment(ref handlerInvocations);
                throw new Exception("Poisoned message");
            }, TestCancellationToken);

            await messageBus.PublishAsync(new SimpleMessageA(), cancellationToken: TestCancellationToken);
            _logger.LogTrace("Published one...");

            await Task.Delay(TimeSpan.FromSeconds(3), TestCancellationToken);
            Assert.Equal(3, handlerInvocations);
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    [Fact]
    public async Task PublishAsync_WithQueuedPriorities_UsesQueueSpecificPriorityLevels()
    {
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        // Arrange
        var factory = new ConnectionFactory { Uri = new Uri(ConnectionString) };
        await using var connection = await factory.CreateConnectionAsync(TestCancellationToken);
        var version = RabbitMQMessageBus.ParseServerVersion(connection.ServerProperties);
        Assert.NotNull(version);
        string topic = $"priority-{Guid.NewGuid():N}";
        await using var bus = new RabbitMQMessageBus(options =>
        {
            options.ConnectionString(ConnectionString)
                .Topic(topic)
                .SubscriptionQueueName($"{topic}-queue")
                .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
                .PublisherConfirmsEnabled(true)
                .PrefetchCount(1)
                .LoggerFactory(Log);
            return UsesQuorumQueues ? options.UseQuorumQueues() : options.UseMessagePriority();
        });
        var received = new ConcurrentQueue<string>();
        var remaining = new AsyncCountdownEvent(4);
        var warmupReceived = new AsyncManualResetEvent();
        var releaseWarmup = new AsyncManualResetEvent();

        try
        {
            await bus.SubscribeAsync<SimpleMessageA>(async message =>
            {
                if (String.Equals(message.Data, "warmup", StringComparison.Ordinal))
                {
                    warmupReceived.Set();
                    await releaseWarmup.WaitAsync(TestCancellationToken);
                    return;
                }

                received.Enqueue(message.Data!);
                remaining.Signal();
            }, TestCancellationToken);
            await bus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);
            await warmupReceived.WaitAsync(TestCancellationToken).WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

            // Act
            foreach (var (message, rank) in new[] { ("five-a", "5"), ("ten-a", "10"), ("five-b", "5"), ("ten-b", "10") })
            {
                await bus.PublishAsync(new SimpleMessageA { Data = message },
                    new MessageOptions { Properties = { ["Priority"] = rank } }, TestCancellationToken);
            }

            releaseWarmup.Set();
            await remaining.WaitAsync(TimeSpan.FromSeconds(10));

            // Assert
            string[] expected = UsesQuorumQueues && version < new Version(4, 3)
                ? ["five-a", "ten-a", "five-b", "ten-b"]
                : ["ten-a", "ten-b", "five-a", "five-b"];
            Assert.Equal(expected, received.ToArray());
        }
        finally
        {
            releaseWarmup.Set();
        }
    }

    [Fact]
    public async Task CanPersistAndNotLoseMessages()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        var messageBus1 = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .SubscriptionQueueName($"{_topic}-offline")
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic));

        var countdownEvent = new AsyncCountdownEvent(1);
        var cts = new CancellationTokenSource();
        await messageBus1.SubscribeAsync<SimpleMessageA>(msg =>
        {
            _logger.LogInformation("[Subscriber1] Got message: {Message}", msg.Data);
            countdownEvent.Signal();
        }, cts.Token);

        await messageBus1.PublishAsync(new SimpleMessageA { Data = "Audit message 1" }, cancellationToken: TestCancellationToken);
        await countdownEvent.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, countdownEvent.CurrentCount);
        await cts.CancelAsync();

        await messageBus1.PublishAsync(new SimpleMessageA { Data = "Audit message 2" }, cancellationToken: TestCancellationToken);

        cts = new CancellationTokenSource();
        countdownEvent.AddCount(1);
        await messageBus1.SubscribeAsync<SimpleMessageA>(msg =>
        {
            _logger.LogInformation("[Subscriber2] Got message: {Message}", msg.Data);
            countdownEvent.Signal();
        }, cts.Token);
        await countdownEvent.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, countdownEvent.CurrentCount);
        await cts.CancelAsync();

        await messageBus1.PublishAsync(new SimpleMessageA { Data = "Audit offline message 1" }, cancellationToken: TestCancellationToken);
        await messageBus1.PublishAsync(new SimpleMessageA { Data = "Audit offline message 2" }, cancellationToken: TestCancellationToken);
        await messageBus1.PublishAsync(new SimpleMessageA { Data = "Audit offline message 3" }, cancellationToken: TestCancellationToken);

        await messageBus1.DisposeAsync();

        var messageBus2 = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .SubscriptionQueueName($"{_topic}-offline")
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic));

        cts = new CancellationTokenSource();
        countdownEvent.AddCount(4);
        await messageBus2.SubscribeAsync<SimpleMessageA>(msg =>
        {
            _logger.LogInformation("[Subscriber3] Got message: {Message}", msg.Data);
            countdownEvent.Signal();
        }, cts.Token);
        await messageBus2.PublishAsync(new SimpleMessageA { Data = "Another audit message 4" }, cancellationToken: TestCancellationToken);
        await countdownEvent.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, countdownEvent.CurrentCount);

        await messageBus2.DisposeAsync();
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync()
    {
        return base.PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync();
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync()
    {
        return base.PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync()
    {
        return base.PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync()
    {
        return base.PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync();
    }

    [Fact]
    public override Task PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync()
    {
        return base.PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync();
    }

    [Fact]
    public override Task PublishAsync_WithListener_CreatesProducerActivityAsync()
    {
        return base.PublishAsync_WithListener_CreatesProducerActivityAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync()
    {
        return base.SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync()
    {
        return base.SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync()
    {
        return base.SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync()
    {
        return base.SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync()
    {
        return base.SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync()
    {
        return base.SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync();
    }
}
