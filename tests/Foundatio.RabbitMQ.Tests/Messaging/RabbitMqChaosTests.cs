using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqChaosTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    private ChaosTestHelper? _chaos;
    private ChaosTestHelper Chaos => _chaos ??= new(fixture, Log);

    [Fact]
    public async Task InitializeAsync_WithChaosSeed_StartsThreeMemberCluster()
    {
        // Arrange
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Act
        var runningNodes = await Chaos.GetRunningNodesAsync("chaos-1", TestCancellationToken);

        // Assert
        Assert.Equal(["rabbit@chaos1", "rabbit@chaos2", "rabbit@chaos3"], runningNodes.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task PublishAsync_DuringDiskAlarm_ResumesAfterAlarmClears()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-1");
        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-disk-alarm-test-" + Guid.NewGuid().ToString("N")[..8])
            .LoggerFactory(Log));

        try
        {
            await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

            // Act - trigger disk alarm
            await Chaos.FillDiskAsync("chaos-1", TestCancellationToken);
            await Chaos.WaitForAlarmActiveAsync("chaos-1", TimeSpan.FromSeconds(10), TestCancellationToken);

            // Issue a publish with a short timeout. The disk alarm should eventually block
            // the connection, causing this to either timeout or succeed quickly before the
            // block notification arrives. Either outcome is acceptable; the key assertion
            // is that publishing resumes after the alarm clears.
            using var alarmPublishCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = "during alarm" },
                    cancellationToken: alarmPublishCts.Token);
            }
            catch (OperationCanceledException) when (alarmPublishCts.IsCancellationRequested) { }
            catch (MessageBusException exception) when (exception.Message.Contains("publisher connection is blocked by broker", StringComparison.Ordinal)) { }

            // Clear alarm and verify publish resumes
            await Chaos.ClearDiskAsync("chaos-1", TestCancellationToken);
            await Chaos.WaitForAlarmClearedAsync("chaos-1", TimeSpan.FromSeconds(10), TestCancellationToken);

            // After clearing, a new publish should succeed
            using var recoveryCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            bool published = false;
            while (!recoveryCts.Token.IsCancellationRequested && !published)
            {
                try
                {
                    await messageBus.PublishAsync(new SimpleMessageA { Data = "after-clear" },
                        cancellationToken: recoveryCts.Token);
                    published = true;
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not StackOverflowException)
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), recoveryCts.Token);
                }
            }

            Assert.True(published, "Should be able to publish after disk alarm clears");
        }
        finally
        {
            using var restore = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await Chaos.ClearDiskAsync("chaos-1", restore.Token);
            await Chaos.WaitForAlarmClearedAsync("chaos-1", TimeSpan.FromSeconds(10), restore.Token);
        }
    }

    [Fact]
    public async Task SubscribeAsync_DuringDiskAlarm_ContinuesReceivingAfterRecovery()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-2");
        var received = new ConcurrentBag<string>();

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-subscribe-test-" + Guid.NewGuid().ToString("N")[..8])
            .LoggerFactory(Log));

        await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
        {
            received.Add(msg.Data!);
        }, TestCancellationToken);

        await messageBus.PublishAsync(new SimpleMessageA { Data = "before-alarm" }, cancellationToken: TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);

        // Act
        try
        {
            await Chaos.FillDiskAsync("chaos-2", TestCancellationToken);
            await Chaos.WaitForAlarmActiveAsync("chaos-2", TimeSpan.FromSeconds(10), TestCancellationToken);
        }
        finally
        {
            using var restore = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await Chaos.ClearDiskAsync("chaos-2", restore.Token);
            await Chaos.WaitForAlarmClearedAsync("chaos-2", TimeSpan.FromSeconds(10), restore.Token);
        }

        await messageBus.PublishAsync(new SimpleMessageA { Data = "after-recovery" }, cancellationToken: TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken);

        // Assert
        Assert.Contains("before-alarm", received);
        Assert.Contains("after-recovery", received);
    }

    [Fact]
    public async Task PublishAsync_AfterNodeRestart_RecoversAndDelivers()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-3");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-restart-test-" + Guid.NewGuid().ToString("N")[..8])
            .LoggerFactory(Log));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "before-restart" }, cancellationToken: TestCancellationToken);

        // Act - kill and restart
        await Chaos.StopNodeAsync("chaos-3", TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(3), TestCancellationToken);
        await Chaos.StartNodeAsync("chaos-3", TestCancellationToken);
        await Chaos.WaitForNodeReadyAsync("chaos-3", TimeSpan.FromSeconds(30), TestCancellationToken);

        // Assert - publish should eventually succeed after recovery
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        bool published = false;

        while (!cts.Token.IsCancellationRequested && !published)
        {
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = "after-restart" },
                    cancellationToken: cts.Token);
                published = true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not StackOverflowException)
            {
                _logger.LogWarning(ex, "Publish failed during recovery, retrying...");
                await Task.Delay(TimeSpan.FromSeconds(1), cts.Token);
            }
        }

        Assert.True(published, "Should be able to publish after node restart recovery");
    }

    [Fact]
    public async Task PublishAsync_BeforeConnectionLossIsReported_WaitsForRecovery()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange: hold back the shutdown event, because the client closes the connection before it raises the event.
        var connectionLost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reportConnectionLoss = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var messageBus = new InterceptedMessageBus(new RabbitMQMessageBusOptionsBuilder()
            .ConnectionString(Chaos.GetConnectionString("chaos-1"))
            .Topic("chaos-connection-loss-test-" + Guid.NewGuid().ToString("N")[..8])
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(30))
            .LoggerFactory(Log)
            .Build());
        messageBus.OnConnected = connection => connection.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator == ShutdownInitiator.Application)
                return Task.CompletedTask;

            connectionLost.TrySetResult();
            return reportConnectionLoss.Task;
        };
        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        try
        {
            await Chaos.CloseAllConnectionsAsync("chaos-1", TestCancellationToken);
            await connectionLost.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

            // Act
            var publishTask = messageBus.PublishAsync(new SimpleMessageA { Data = "after loss" }, cancellationToken: TestCancellationToken);
            await Task.Delay(200, TestCancellationToken);
            bool completedBeforeReport = publishTask.IsCompleted;
            reportConnectionLoss.TrySetResult();

            // Assert
            await publishTask;
            Assert.False(completedBeforeReport);
        }
        finally
        {
            reportConnectionLoss.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishAsync_WithMultipleHosts_DeliversWhenOneNodeIsDown()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(45));
        var token = deadline.Token;
        var primary = new Uri(Chaos.GetConnectionString("chaos-1"));
        var alternate = new Uri(Chaos.GetConnectionString("chaos-2"));
        string topic = $"chaos-failover-{Guid.NewGuid():N}";
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscriber = new RabbitMQMessageBus(options => options
            .ConnectionString(alternate.AbsoluteUri)
            .Topic(topic)
            .LoggerFactory(Log));
        await subscriber.SubscribeAsync<SimpleMessageA>(message => received.TrySetResult(message.Data!), token);
        await using var publisher = new RabbitMQMessageBus(options => options
            .ConnectionString(primary.AbsoluteUri)
            .Hosts(primary.Authority, alternate.Authority)
            .Topic(topic)
            .PublisherConfirmsEnabled(true)
            .LoggerFactory(Log));

        try
        {
            // Act
            await Chaos.StopNodeAsync("chaos-1", token);
            using var primaryProbe = new TcpClient();
            await Assert.ThrowsAsync<SocketException>(() => primaryProbe.ConnectAsync(primary.Host, primary.Port, token).AsTask());

            await publisher.PublishAsync(new SimpleMessageA { Data = "alternate" }, cancellationToken: token);

            // Assert
            Assert.Equal("alternate", await received.Task.WaitAsync(token));
        }
        finally
        {
            using var restore = new CancellationTokenSource(TimeSpan.FromSeconds(45));
            await Chaos.StartNodeAsync("chaos-1", restore.Token);
            await Chaos.WaitForNodeReadyAsync("chaos-1", TimeSpan.FromSeconds(30), restore.Token);
        }
    }

    [Fact]
    public async Task PublishAsync_DuringQuorumLoss_ResumesWhenMembersReturn()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-1");
        string topic = $"chaos-quorum-loss-{Guid.NewGuid():N}";
        string queue = $"{topic}-queue";
        var token = TestCancellationToken;
        var before = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var after = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var bus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic(topic)
            .SubscriptionQueueName(queue)
            .IsDurable(true)
            .UseQuorumQueues()
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .PublisherConfirmsEnabled(true)
            .LoggerFactory(Log));
        await bus.SubscribeAsync<SimpleMessageA>(message =>
        {
            if (String.Equals(message.Data, "before-loss", StringComparison.Ordinal))
                before.TrySetResult();
            if (String.Equals(message.Data, "after-recovery", StringComparison.Ordinal))
                after.TrySetResult();
        }, token);
        string status = await Chaos.GetQuorumStatusAsync("chaos-1", queue, token);
        foreach (string member in new[] { "rabbit@chaos1", "rabbit@chaos2", "rabbit@chaos3" })
            Assert.Contains(member, status, StringComparison.Ordinal);
        await bus.PublishAsync(new SimpleMessageA { Data = "before-loss" }, cancellationToken: token);
        await before.Task.WaitAsync(TimeSpan.FromSeconds(10), token);

        // Act
        Exception? failure;
        try
        {
            await Task.WhenAll(
                Chaos.SetBrokerRunningAsync("chaos-2", false, token),
                Chaos.SetBrokerRunningAsync("chaos-3", false, token));
            using var liveness = CancellationTokenSource.CreateLinkedTokenSource(token);
            liveness.CancelAfter(TimeSpan.FromSeconds(10));
            var factory = new ConnectionFactory { Uri = new Uri(connectionString), AutomaticRecoveryEnabled = false };
            await using (var survivor = await factory.CreateConnectionAsync(liveness.Token))
                Assert.True(survivor.IsOpen);
            using var duringLoss = CancellationTokenSource.CreateLinkedTokenSource(token);
            duringLoss.CancelAfter(TimeSpan.FromSeconds(5));
            failure = await Record.ExceptionAsync(() => bus.PublishAsync(
                new SimpleMessageA { Data = "during-loss" }, cancellationToken: duringLoss.Token));
        }
        finally
        {
            using var restore = new CancellationTokenSource(TimeSpan.FromSeconds(90));
            await Task.WhenAll(
                Chaos.SetBrokerRunningAsync("chaos-2", true, restore.Token),
                Chaos.SetBrokerRunningAsync("chaos-3", true, restore.Token));
        }

        // Assert
        Assert.True(failure is OperationCanceledException or PublishException { IsReturn: false }
            || failure?.InnerException is OperationCanceledException or PublishException { IsReturn: false },
            $"A live node should fail to confirm a quorum write while the majority is down. Actual: {failure}");
        using var recovered = CancellationTokenSource.CreateLinkedTokenSource(token);
        recovered.CancelAfter(TimeSpan.FromSeconds(30));
        await bus.PublishAsync(new SimpleMessageA { Data = "after-recovery" }, cancellationToken: recovered.Token);
        await after.Task.WaitAsync(recovered.Token);
    }

    [Fact]
    public async Task PublishAsync_WithPublisherConfirms_DuringDiskAlarm_FailsOrTimesOut()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-1");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-confirms-test-" + Guid.NewGuid().ToString("N")[..8])
            .PublisherConfirmsEnabled(true)
            .PublishRecoveryTimeout(TimeSpan.FromSeconds(5))
            .LoggerFactory(Log));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        // Act
        try
        {
            await Chaos.FillDiskAsync("chaos-1", TestCancellationToken);
            await Chaos.WaitForAlarmActiveAsync("chaos-1", TimeSpan.FromSeconds(10), TestCancellationToken);

            // Assert - publish with confirms should fail or timeout during alarm
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var exception = await Record.ExceptionAsync(() =>
                messageBus.PublishAsync(new SimpleMessageA { Data = "during alarm" },
                    cancellationToken: cts.Token));

            _logger.LogInformation("Exception during disk alarm publish: {Exception}", exception?.GetType().Name ?? "none");
            Assert.True(exception is not null || cts.IsCancellationRequested,
                "Publish with confirms should fail or timeout during disk alarm");
        }
        finally
        {
            using var restore = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await Chaos.ClearDiskAsync("chaos-1", restore.Token);
            await Chaos.WaitForAlarmClearedAsync("chaos-1", TimeSpan.FromSeconds(10), restore.Token);
        }
    }

    [Fact]
    public async Task SubscribeAsync_AfterNodeKill_ReconnectsAndReceivesMessages()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-3");
        var received = new ConcurrentBag<string>();

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-sub-kill-test-" + Guid.NewGuid().ToString("N")[..8])
            .LoggerFactory(Log));

        await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
        {
            received.Add(msg.Data!);
        }, TestCancellationToken);

        await messageBus.PublishAsync(new SimpleMessageA { Data = "before-kill" }, cancellationToken: TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(1), TestCancellationToken);
        Assert.Contains("before-kill", received);

        // Act - kill node and restart
        await Chaos.StopNodeAsync("chaos-3", TestCancellationToken);
        await Task.Delay(TimeSpan.FromSeconds(3), TestCancellationToken);
        await Chaos.StartNodeAsync("chaos-3", TestCancellationToken);
        await Chaos.WaitForNodeReadyAsync("chaos-3", TimeSpan.FromSeconds(30), TestCancellationToken);

        // Assert - subscriber should reconnect and receive new messages
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        bool messageReceived = false;

        while (!cts.Token.IsCancellationRequested && !messageReceived)
        {
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = "after-kill" },
                    cancellationToken: cts.Token);
                await Task.Delay(TimeSpan.FromSeconds(1), cts.Token);
                messageReceived = received.Contains("after-kill");
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not StackOverflowException)
            {
                _logger.LogWarning(ex, "Publish/subscribe still recovering...");
                await Task.Delay(TimeSpan.FromSeconds(1), cts.Token);
            }
        }

        Assert.True(messageReceived, "Subscriber should receive messages after node kill/restart");
    }

    [Fact]
    public async Task PublishAsync_DuringRapidNodeFlapping_RemainsResilient()
    {
        Assert.SkipWhen(!fixture.ChaosClusterAvailable, "Chaos cluster not available");

        // Arrange
        string connectionString = Chaos.GetConnectionString("chaos-2");

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic("chaos-flapping-test-" + Guid.NewGuid().ToString("N")[..8])
            .LoggerFactory(Log));

        await messageBus.PublishAsync(new SimpleMessageA { Data = "warmup" }, cancellationToken: TestCancellationToken);

        // Act - rapid kill/start 3 times
        for (int i = 0; i < 3; i++)
        {
            _logger.LogInformation("Flap cycle {Cycle}/3: killing node", i + 1);
            await Chaos.StopNodeAsync("chaos-2", TestCancellationToken);
            await Task.Delay(TimeSpan.FromSeconds(2), TestCancellationToken);

            _logger.LogInformation("Flap cycle {Cycle}/3: restarting node", i + 1);
            await Chaos.StartNodeAsync("chaos-2", TestCancellationToken);
            await Chaos.WaitForNodeReadyAsync("chaos-2", TimeSpan.FromSeconds(20), TestCancellationToken);
        }

        // Assert - should eventually be able to publish after flapping stabilizes
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        bool published = false;

        while (!cts.Token.IsCancellationRequested && !published)
        {
            try
            {
                await messageBus.PublishAsync(new SimpleMessageA { Data = "after-flapping" },
                    cancellationToken: cts.Token);
                published = true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException and not StackOverflowException)
            {
                _logger.LogWarning(ex, "Still recovering from flapping...");
                await Task.Delay(TimeSpan.FromSeconds(1), cts.Token);
            }
        }

        Assert.True(published, "Publisher should recover after rapid node flapping");
    }
}
