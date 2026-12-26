using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

namespace Foundatio.RabbitMQ.Benchmarks;

/// <summary>
/// Applies the same method to every scenario and collects the measured runs: warm up, then measure one run.
/// The first warm-up of a scenario also decides how many messages its runs handle.
/// </summary>
/// <param name="messages">Messages per run, or <c>null</c> to size each scenario from its first warm-up.</param>
/// <param name="filter">Space-separated words. A scenario runs when its name has all of them.</param>
internal sealed class ScenarioRunner(int? messages, string filter)
{
    private const int MinMessages = 200;
    private const int WarmUpFraction = 4;
    private static readonly TimeSpan _runDuration = TimeSpan.FromSeconds(2);
    private readonly string[] _filterTerms = filter.Split(' ', StringSplitOptions.RemoveEmptyEntries);
    private readonly List<ScenarioResult> _results = [];

    /// <summary>
    /// One result per scenario, in the order the scenarios first ran.
    /// </summary>
    public IReadOnlyList<ScenarioResult> Results => _results;

    public bool Matches(string scenario)
    {
        string[] words = scenario.Split(' ');
        return _filterTerms.All(term => words.Contains(term, StringComparer.OrdinalIgnoreCase));
    }

    /// <summary>
    /// Warms the scenario up, measures one run and adds it to the scenario's result.
    /// </summary>
    /// <param name="scenario">Name of the scenario.</param>
    /// <param name="cells">The values that identify the scenario in the result table.</param>
    /// <param name="maxMessages">Upper limit on the messages in one run.</param>
    /// <param name="run">Handles the given number of messages once and reports how long that took.</param>
    public async Task MeasureAsync(string scenario, IReadOnlyList<string> cells, int maxMessages, Func<int, Task<RunResult>> run)
    {
        ScenarioResult? result = _results.FirstOrDefault(result => result.Name == scenario);
        if (result is null)
        {
            double warmUpRate = await WarmUpAsync(run, maxMessages);
            int messagesPerRun = messages ?? Math.Clamp(RoundDownToTwoDigits(warmUpRate * _runDuration.TotalSeconds), MinMessages, maxMessages);
            _results.Add(result = new ScenarioResult(scenario, cells, messagesPerRun));
        }
        else
        {
            await run(Math.Max(MinMessages, result.MessagesPerRun / WarmUpFraction));
        }

        RunResult measured = await run(result.MessagesPerRun);
        result.Runs.Add(measured);

        Console.Error.WriteLine(String.Create(CultureInfo.InvariantCulture,
            $"{DateTime.Now:HH:mm:ss} run {result.Runs.Count} {scenario}: {measured.MessagesPerSecond:N0} messages/s, {result.MessagesPerRun:N0} messages"));
    }

    /// <summary>
    /// Repeats the run with four times the messages until one run lasts a quarter of a measured run, and returns its rate.
    /// </summary>
    private static async Task<double> WarmUpAsync(Func<int, Task<RunResult>> run, int maxMessages)
    {
        int count = Math.Min(MinMessages, maxMessages);
        while (true)
        {
            RunResult result = await run(count);
            if (count / result.MessagesPerSecond >= _runDuration.TotalSeconds / WarmUpFraction || count == maxMessages)
                return result.MessagesPerSecond;

            count = Math.Min(count * 4, maxMessages);
        }
    }

    private static int RoundDownToTwoDigits(double value)
    {
        if (value < 10)
            return (int)value;

        double magnitude = Math.Pow(10, Math.Floor(Math.Log10(value)) - 1);
        return (int)(Math.Floor(value / magnitude) * magnitude);
    }
}
