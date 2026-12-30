using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;

namespace Foundatio.RabbitMQ.Benchmarks;

internal static class MarkdownReport
{
    /// <param name="writer">Receives the table.</param>
    /// <param name="title">Heading above the table.</param>
    /// <param name="scenarioColumns">Headers of the columns that identify a scenario.</param>
    /// <param name="latency">What the p50 and p99 columns measure.</param>
    /// <param name="results">One row per scenario. Nothing is written when empty.</param>
    public static void WriteTable(TextWriter writer, string title, IReadOnlyList<string> scenarioColumns, string latency, IReadOnlyList<ScenarioResult> results)
    {
        if (results.Count == 0)
            return;

        string[] columns = [.. scenarioColumns, "Messages per run", "Messages/s (median)", "Slowest to fastest run", "Spread", $"{latency} p50", $"{latency} p99"];

        writer.WriteLine($"## {title}");
        writer.WriteLine();
        WriteRow(writer, columns);
        WriteRow(writer, columns.Select((_, index) => index < scenarioColumns.Count ? "---" : "---:"));
        foreach (ScenarioResult result in results)
        {
            WriteRow(writer,
            [
                .. result.Cells,
                result.MessagesPerRun.ToString("N0", CultureInfo.InvariantCulture),
                FormatRate(result.MedianRate),
                $"{FormatRate(result.MinRate)} to {FormatRate(result.MaxRate)}",
                result.Runs.Count > 1 ? result.Spread.ToString("P1", CultureInfo.InvariantCulture) : "n/a",
                FormatDuration(result.MedianP50),
                FormatDuration(result.MedianP99)
            ]);
        }

        writer.WriteLine();
    }

    public static string FormatDuration(TimeSpan duration)
    {
        return duration.TotalSeconds switch
        {
            >= 1 => $"{ThreeDigits(duration.TotalSeconds)} s",
            >= 0.001 => $"{ThreeDigits(duration.TotalMilliseconds)} ms",
            _ => $"{ThreeDigits(duration.TotalMicroseconds)} µs"
        };
    }

    private static void WriteRow(TextWriter writer, IEnumerable<string> cells)
    {
        writer.WriteLine($"| {String.Join(" | ", cells)} |");
    }

    private static string FormatRate(double messagesPerSecond)
    {
        if (messagesPerSecond < 1000)
            return ThreeDigits(messagesPerSecond);

        double magnitude = Math.Pow(10, Math.Floor(Math.Log10(messagesPerSecond)) - 2);
        return (Math.Round(messagesPerSecond / magnitude) * magnitude).ToString("N0", CultureInfo.InvariantCulture);
    }

    private static string ThreeDigits(double value)
    {
        string format = value switch
        {
            >= 100 => "0",
            >= 10 => "0.#",
            _ => "0.##"
        };

        return value.ToString(format, CultureInfo.InvariantCulture);
    }
}
