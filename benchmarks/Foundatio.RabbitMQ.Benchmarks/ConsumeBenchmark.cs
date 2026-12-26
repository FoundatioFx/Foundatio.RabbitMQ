using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Foundatio.Messaging;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <summary>
/// Measures how fast one subscriber works through a backlog that is already waiting in its queue.
/// </summary>
/// <param name="runner">Measures each scenario.</param>
/// <param name="admin">Declares, observes and removes the subscription queue.</param>
/// <param name="connectionString">Connection string of the subscriber being measured.</param>
/// <param name="publisherConnectionString">Connection string used to fill the queue before each run.</param>
internal sealed class ConsumeBenchmark(ScenarioRunner runner, BrokerAdmin admin, string connectionString, string publisherConnectionString)
{
    private const int MaxMessages = 200_000;
    private const int PayloadBytes = 200;
    private const ushort UnlimitedPrefetch = 0;
    private const bool IsDurable = true;
    private static readonly TimeSpan _timeout = TimeSpan.FromMinutes(2);

    private static readonly IReadOnlyList<Scenario> _scenarios = (
        from handlerTime in new[] { TimeSpan.Zero, TimeSpan.FromMicroseconds(100), TimeSpan.FromMilliseconds(1) }
        from acknowledgement in new (AcknowledgementStrategy Strategy, ushort Prefetch)[]
        {
            (AcknowledgementStrategy.Automatic, 1),
            (AcknowledgementStrategy.Automatic, 16),
            (AcknowledgementStrategy.Automatic, 100),
            (AcknowledgementStrategy.Automatic, UnlimitedPrefetch),
            (AcknowledgementStrategy.FireAndForget, UnlimitedPrefetch)
        }
        select new Scenario(acknowledgement.Strategy, acknowledgement.Prefetch, handlerTime)).ToList();

    public static IReadOnlyList<string> Columns { get; } = ["Acknowledgement", "Prefetch", "Handler"];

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
        string topic = $"benchmark-consume-{Guid.NewGuid():N}";
        var message = BenchmarkMessage.OfSize(PayloadBytes);

        try
        {
            await admin.DeclareExchangeAsync(topic, IsDurable);
            await using var publisher = new RabbitMQMessageBus(o => o.ConnectionString(publisherConnectionString).Topic(topic).IsDurable(IsDurable));

            await runner.MeasureAsync(scenario.Name, scenario.Cells, MaxMessages,
                count => DrainAsync(scenario, topic, publisher, message, count));
        }
        finally
        {
            await admin.DeleteExchangeAsync(topic);
        }
    }

    /// <summary>
    /// Fills a new queue with <paramref name="count"/> messages, then times a new subscriber from the first message it handles to the last.
    /// Connecting and declaring are not timed.
    /// </summary>
    private async Task<RunResult> DrainAsync(Scenario scenario, string topic, IMessageBus publisher, BenchmarkMessage message, int count)
    {
        // Each run gets its own queue. A message that is requeued when the previous subscriber disconnects cannot reach it.
        string queue = $"{topic}-{Guid.NewGuid():N}";
        try
        {
            await admin.DeclareQueueAsync(queue, topic, IsDurable);
            for (int i = 0; i < count; i++)
                await publisher.PublishAsync(message);
            await admin.WaitForDepthAsync(queue, count);

            long[] handlerStarts = new long[count];
            long handlerTicks = (long)(scenario.HandlerTime.TotalSeconds * Stopwatch.Frequency);
            int handled = 0;
            var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using RabbitMQMessageBus subscriber = CreateSubscriber(scenario, topic, queue);
            await subscriber.SubscribeAsync<BenchmarkMessage>((_, _) =>
            {
                long handlerStarted = Stopwatch.GetTimestamp();
                int index = Interlocked.Increment(ref handled) - 1;
                if (index < count)
                    handlerStarts[index] = handlerStarted;

                // Timers cannot resolve 100 µs, so the handler keeps its thread busy for the time it is meant to take.
                while (Stopwatch.GetTimestamp() - handlerStarted < handlerTicks)
                    Thread.SpinWait(10);

                if (index == count - 1)
                    drained.SetResult();

                return Task.CompletedTask;
            });
            await drained.Task.WaitAsync(_timeout);

            long[] gaps = new long[count - 1];
            for (int i = 0; i < gaps.Length; i++)
                gaps[i] = handlerStarts[i + 1] - handlerStarts[i];

            return RunResult.Create(gaps.Length, Stopwatch.GetElapsedTime(handlerStarts[0], handlerStarts[count - 1]), gaps);
        }
        finally
        {
            await admin.DeleteQueueAsync(queue);
        }
    }

    private RabbitMQMessageBus CreateSubscriber(Scenario scenario, string topic, string queue)
    {
        return new RabbitMQMessageBus(o => o
            .ConnectionString(connectionString)
            .Topic(topic)
            .IsDurable(IsDurable)
            .SubscriptionQueueName(queue)
            .IsSubscriptionQueueExclusive(false)
            .SubscriptionQueueAutoDelete(false)
            .AcknowledgementStrategy(scenario.Strategy)
            .PrefetchCount(scenario.Prefetch));
    }

    private sealed record Scenario(AcknowledgementStrategy Strategy, ushort Prefetch, TimeSpan HandlerTime)
    {
        public string Name => $"consume acknowledgement={Strategy} prefetch={PrefetchName} handler-us={HandlerTime.TotalMicroseconds:0}";

        public IReadOnlyList<string> Cells =>
        [
            Strategy.ToString(),
            PrefetchName,
            HandlerTime == TimeSpan.Zero ? "no-op" : MarkdownReport.FormatDuration(HandlerTime)
        ];

        private string PrefetchName => (Strategy, Prefetch) switch
        {
            (AcknowledgementStrategy.FireAndForget, _) => "n/a",
            (_, UnlimitedPrefetch) => "unlimited",
            _ => Prefetch.ToString()
        };
    }
}
