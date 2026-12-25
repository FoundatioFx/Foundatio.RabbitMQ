using System;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Aspire.Hosting.Testing;
using Foundatio.Messaging;
using Foundatio.Tests.Messaging;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.RabbitMQ.Tests.Messaging;

[Collection(nameof(RabbitMqTestCollection))]
public class RabbitMqQueueArgumentsTests(AspireFixture fixture, ITestOutputHelper output)
    : TestWithLoggingBase(output)
{
    [Fact]
    public async Task UseMessagePriority_WithQuorumQueue_DoesNotDeclareMaxPriorityArgument()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"queue-arguments-{Guid.NewGuid():N}";

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"queue-arguments-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .UseQuorumQueues()
            .UseMessagePriority()
            .LoggerFactory(Log));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);

        // Assert
        var arguments = await GetQueueArgumentsAsync(queueName);
        Assert.Equal("quorum", arguments.GetProperty("x-queue-type").GetString());
        Assert.False(arguments.TryGetProperty("x-max-priority", out _));
    }

    [Fact]
    public async Task UseMessagePriority_WithClassicQueue_DeclaresMaxPriorityArgument()
    {
        // Arrange
        Assert.SkipWhen(String.IsNullOrEmpty(fixture.MessagingConnectionString), "RabbitMQ infrastructure not available");
        string queueName = $"queue-arguments-{Guid.NewGuid():N}";

        await using var messageBus = new RabbitMQMessageBus(o => o
            .ConnectionString(fixture.MessagingConnectionString!)
            .Topic($"queue-arguments-topic-{Guid.NewGuid():N}")
            .SubscriptionQueueName(queueName)
            .UseMessagePriority(5)
            .LoggerFactory(Log));

        // Act
        await messageBus.SubscribeAsync<SimpleMessageA>(_ => { }, TestCancellationToken);

        // Assert
        var arguments = await GetQueueArgumentsAsync(queueName);
        Assert.Equal(5, arguments.GetProperty("x-max-priority").GetInt32());
    }

    private async Task<JsonElement> GetQueueArgumentsAsync(string queueName)
    {
        var connectionUri = new Uri(fixture.MessagingConnectionString!);
        var management = fixture.App.GetEndpoint("messaging", "management");
        string[] credentials = Uri.UnescapeDataString(connectionUri.UserInfo).Split(':', 2);

        using var client = new HttpClient { BaseAddress = new Uri($"http://{management.Host}:{management.Port}") };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic",
            Convert.ToBase64String(Encoding.UTF8.GetBytes($"{credentials[0]}:{credentials[1]}")));

        var queue = await client.GetFromJsonAsync<JsonElement>($"/api/queues/%2F/{queueName}", TestCancellationToken);
        return queue.GetProperty("arguments");
    }
}
