using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Foundatio.Messaging;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <summary>
/// Measures how fast concurrent callers of <see cref="IMessagePublisher.PublishAsync"/> get messages into a bound queue.
/// </summary>
/// <param name="runner">Measures each scenario.</param>
/// <param name="admin">Declares, observes and removes the queue the messages land in.</param>
/// <param name="connectionString">Connection string of the message bus being measured.</param>
internal sealed class PublishBenchmark(ScenarioRunner runner, BrokerAdmin admin, string connectionString)
{
    private const int MaxMessages = 200_000;
    private const long MaxQueuedBytes = 1024 * 1024 * 1024;

    private static readonly IReadOnlyList<Scenario> _scenarios = (
        from confirms in new[] { false, true }
        from durable in new[] { false, true }
        from payloadBytes in new[] { 200, 16 * 1024 }
        from publishers in new[] { 1, 8, 64 }
        select new Scenario(confirms, durable, payloadBytes, publishers)).ToList();

    public static IReadOnlyList<string> Columns { get; } = ["Confirms", "Durable", "Payload", "Publishers"];

    /// <summary>
    /// Measures one run of every scenario that matches the filter.
    /// </summary>
    public async Task RunAsync()
    {
        foreach (Scenario scenario in _scenarios.Where(scenario => runner.Matches(scenario.Name)))
            await RunScenarioAsync(scenario);
    }

    private async Task RunScenarioAsync(Scenario scenario)
    {
        string topic = $"benchmark-publish-{Guid.NewGuid():N}";
        var message = BenchmarkMessage.OfSize(scenario.PayloadBytes);
        int maxMessages = (int)Math.Min(MaxMessages, MaxQueuedBytes / scenario.PayloadBytes);

        try
        {
            await admin.DeclareExchangeAsync(topic, scenario.Durable);
            await admin.DeclareQueueAsync(topic, topic, scenario.Durable);

            await using var messageBus = new RabbitMQMessageBus(o => o
                .ConnectionString(connectionString)
                .Topic(topic)
                .IsDurable(scenario.Durable)
                .PublisherConfirmsEnabled(scenario.Confirms));

            await runner.MeasureAsync(scenario.Name, scenario.Cells, maxMessages,
                count => PublishAsync(messageBus, message, topic, scenario.Publishers, count));
        }
        finally
        {
            await admin.DeleteQueueAsync(topic);
            await admin.DeleteExchangeAsync(topic);
        }
    }

    /// <summary>
    /// Times <paramref name="count"/> publishes shared between the publishers. The clock stops when the queue holds every message,
    /// because without confirms a publish returns before the broker has the message.
    /// </summary>
    private async Task<RunResult> PublishAsync(IMessageBus messageBus, BenchmarkMessage message, string queue, int publishers, int count)
    {
        await admin.PurgeAsync(queue);

        long[] latencies = new long[count];
        long started = Stopwatch.GetTimestamp();

        await Task.WhenAll(Enumerable.Range(0, publishers).Select(publisher => Task.Run(async () =>
        {
            for (int i = publisher; i < count; i += publishers)
            {
                long publishStarted = Stopwatch.GetTimestamp();
                await messageBus.PublishAsync(message);
                latencies[i] = Stopwatch.GetTimestamp() - publishStarted;
            }
        })));
        await admin.WaitForDepthAsync(queue, count);

        return RunResult.Create(count, Stopwatch.GetElapsedTime(started), latencies);
    }

    private sealed record Scenario(bool Confirms, bool Durable, int PayloadBytes, int Publishers)
    {
        public string Name => $"publish confirms={OnOff(Confirms)} durable={OnOff(Durable)} payload={PayloadBytes} publishers={Publishers}";

        public IReadOnlyList<string> Cells => [OnOff(Confirms), OnOff(Durable), $"{PayloadBytes:N0} B", Publishers.ToString()];

        private static string OnOff(bool value) => value ? "on" : "off";
    }
}
