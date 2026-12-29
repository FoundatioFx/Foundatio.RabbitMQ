using System;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqPublishResilienceTests(AspireFixture fixture, ITestOutputHelper output)
    : RabbitMqMessageBusTestBase(fixture.MessagingConnectionString!, output)
{
    [Fact]
    public async Task PublishAsync_WithRecoveryTimeoutDisabled_FailsImmediatelyOnConnectionDrop()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.Zero));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        await messageBus.SimulatePublisherConnectionShutdownAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var ex = await Assert.ThrowsAsync<MessageBusException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should fail" },
                cancellationToken: cts.Token));

        Assert.Contains("publisher channel is closed", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_DuringRecovery_WaitsAndSucceeds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(15)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "during recovery" },
            cancellationToken: publishCts.Token);

        await Task.Delay(100, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        messageBus.SimulatePublisherRecoverySucceeded();

        await publishTask;
    }

    [Fact]
    public async Task PublishAsync_RecoveryTimeout_ThrowsMessageBusException()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromMilliseconds(500)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        var ex = await Assert.ThrowsAsync<MessageBusException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should timeout" },
                cancellationToken: TestCancellationToken));

        Assert.Contains("connection recovery did not complete within", ex.Message);
    }

    [Fact]
    public async Task PublishAsync_CancellationDuringRecovery_RespectsCancellation()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(30)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should cancel" }, cancellationToken: cts.Token));
    }

    [Fact]
    public async Task PublishAsync_WhenConnectionHealthy_SucceedsImmediately()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(10)));

        var exception = await Record.ExceptionAsync(() =>
            messageBus.PublishAsync(new SimpleMessageA { Data = "should succeed immediately" },
                cancellationToken: TestCancellationToken));

        Assert.Null(exception);
    }

    [Fact]
    public async Task PublishAsync_DuringDisposal_FailsFastWithOperationCanceledException()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(30)));

        try
        {
            await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

            messageBus.SimulatePublisherConnectionLost();

            using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "should fail on disposal" },
                cancellationToken: publishCts.Token);

            await Task.Delay(50, TestCancellationToken);
            Assert.False(publishTask.IsCompleted);

            await messageBus.DisposeAsync();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publishTask);
        }
        finally
        {
            await messageBus.DisposeAsync();
        }
    }

    [Fact]
    public async Task DisposeAsync_WhileFirstPublishIsConnecting_LeavesNoConnectionOpen()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");
        var connecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowConnecting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<bool> isConnectionOpen = () => false;
        await using var messageBus = new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(ConnectionString)
            .Topic($"dispose-while-connecting-{Guid.NewGuid():N}")
            .LoggerFactory(Log)
            .Build());
        messageBus.OnConnecting = _ =>
        {
            connecting.TrySetResult();
            return allowConnecting.Task;
        };
        messageBus.OnConnected = connection => isConnectionOpen = () => connection.IsOpen;
        var publish = messageBus.PublishAsync(new SimpleMessageA { Data = "never sent" }, cancellationToken: TestCancellationToken);
        await connecting.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Act
        var dispose = messageBus.DisposeAsync().AsTask();
        allowConnecting.SetResult();
        await dispose.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

        // Assert
        await Assert.ThrowsAnyAsync<Exception>(() => publish);
        Assert.False(isConnectionOpen());
    }

    [Fact]
    public async Task PublishAsync_RecoveryErrorDoesNotOpenGate_WaitsUntilTimeout()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "RabbitMQ infrastructure not available");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(ConnectionString)
            .LoggerFactory(Log)
            .PublishRecoveryTimeout(TimeSpan.FromMilliseconds(500)));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        messageBus.SimulatePublisherConnectionLost();

        using var publishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "should stay blocked" },
            cancellationToken: publishCts.Token);

        await Task.Delay(50, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        await messageBus.SimulatePublisherConnectionRecoveryErrorAsync();

        await Task.Delay(50, TestCancellationToken);
        Assert.False(publishTask.IsCompleted);

        var ex = await Assert.ThrowsAsync<MessageBusException>(() => publishTask);
        Assert.Contains("connection recovery did not complete within", ex.Message);
    }
}
