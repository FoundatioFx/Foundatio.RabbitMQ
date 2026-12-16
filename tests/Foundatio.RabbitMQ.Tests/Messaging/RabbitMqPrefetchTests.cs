using System;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Aspire.Hosting.Testing;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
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

    [Fact]
    public void PrefetchCount_WhenSetToZero_IsUnbounded()
    {
        // Act
        var options = new RabbitMQMessageBusOptionsBuilder().PrefetchCount(0).Build();

        // Assert
        Assert.Equal((ushort)0, options.PrefetchCount);
    }

    [Fact]
    public async Task SubscribeAsync_WhenPrefetchIsNotConfigured_LimitsUnacknowledgedDeliveries()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"prefetch-{Guid.NewGuid():N}";
        int defaultPrefetch = new RabbitMQMessageBusOptions().PrefetchCount;
        int messageCount = defaultPrefetch + 50;
        using var releaseHandler = new ManualResetEventSlim();

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"prefetch-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(AcknowledgementStrategy.Automatic)
            .LoggerFactory(Log));
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => releaseHandler.Wait(TimeSpan.FromSeconds(60)), TestCancellationToken);

        // Act
        for (int index = 0; index < messageCount; index++)
            await messageBus.PublishAsync(new SimpleMessageA { Data = index.ToString() }, cancellationToken: TestCancellationToken);

        // Assert
        int unacknowledged = 0;
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestCancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        int ready = messageCount;
        while (unacknowledged + ready < messageCount || unacknowledged == 0)
        {
            var queue = await GetQueueAsync(queueName, timeout.Token);
            if (queue.TryGetProperty("messages_unacknowledged", out var unacknowledgedValue) && queue.TryGetProperty("messages_ready", out var readyValue))
            {
                unacknowledged = unacknowledgedValue.GetInt32();
                ready = readyValue.GetInt32();
            }

            await Task.Delay(TimeSpan.FromMilliseconds(250), timeout.Token);
        }

        releaseHandler.Set();
        Assert.InRange(unacknowledged, 1, defaultPrefetch);
    }

    private async Task<JsonElement> GetQueueAsync(string queueName, CancellationToken cancellationToken)
    {
        var connectionUri = new Uri(fixture.MessagingConnectionString!);
        var management = fixture.App.GetEndpoint("messaging", "management");
        string[] credentials = Uri.UnescapeDataString(connectionUri.UserInfo).Split(':', 2);

        using var client = new HttpClient { BaseAddress = new Uri($"http://{management.Host}:{management.Port}") };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic",
            Convert.ToBase64String(Encoding.UTF8.GetBytes($"{credentials[0]}:{credentials[1]}")));

        return await client.GetFromJsonAsync<JsonElement>($"/api/queues/%2F/{queueName}", cancellationToken);
    }
}
