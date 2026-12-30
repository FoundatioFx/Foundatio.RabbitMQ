using System;
using System.Diagnostics;

namespace Foundatio.RabbitMQ.Benchmarks;

internal sealed record RunResult(double MessagesPerSecond, TimeSpan P50, TimeSpan P99)
{
    /// <param name="messages">Messages handled during <paramref name="elapsed"/>.</param>
    /// <param name="elapsed">Wall-clock time of the run.</param>
    /// <param name="latencies">Per-message latencies in <see cref="Stopwatch"/> ticks. Sorted in place.</param>
    public static RunResult Create(int messages, TimeSpan elapsed, long[] latencies)
    {
        Array.Sort(latencies);
        return new RunResult(messages / elapsed.TotalSeconds, Percentile(latencies, 0.50), Percentile(latencies, 0.99));
    }

    private static TimeSpan Percentile(long[] sorted, double percentile)
    {
        int rank = Math.Max(1, (int)Math.Ceiling(percentile * sorted.Length));
        return Stopwatch.GetElapsedTime(0, sorted[rank - 1]);
    }
}
