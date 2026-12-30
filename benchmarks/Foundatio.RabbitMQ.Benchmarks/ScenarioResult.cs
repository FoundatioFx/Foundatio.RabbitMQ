using System;
using System.Collections.Generic;
using System.Linq;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <param name="Name">The scenario's name, as matched by the filter.</param>
/// <param name="Cells">The values that identify the scenario, one per leading table column.</param>
/// <param name="MessagesPerRun">Messages published or consumed in each measured run.</param>
internal sealed record ScenarioResult(string Name, IReadOnlyList<string> Cells, int MessagesPerRun)
{
    /// <summary>
    /// The measured runs. Warm-up runs are not included.
    /// </summary>
    public List<RunResult> Runs { get; } = [];

    public double MedianRate => Median(Runs.Select(run => run.MessagesPerSecond));
    public double MinRate => Runs.Min(run => run.MessagesPerSecond);
    public double MaxRate => Runs.Max(run => run.MessagesPerSecond);

    /// <summary>
    /// The distance between the slowest and the fastest run, as a fraction of the median.
    /// </summary>
    public double Spread => (MaxRate - MinRate) / MedianRate;

    public TimeSpan MedianP50 => TimeSpan.FromTicks((long)Median(Runs.Select(run => (double)run.P50.Ticks)));
    public TimeSpan MedianP99 => TimeSpan.FromTicks((long)Median(Runs.Select(run => (double)run.P99.Ticks)));

    private static double Median(IEnumerable<double> values)
    {
        double[] sorted = values.Order().ToArray();
        int middle = sorted.Length / 2;
        return sorted.Length % 2 == 1 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
    }
}
