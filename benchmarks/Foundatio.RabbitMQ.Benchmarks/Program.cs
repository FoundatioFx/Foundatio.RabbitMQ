using System;
using System.CommandLine;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Foundatio.Messaging;
using Foundatio.RabbitMQ.Benchmarks;
using RabbitMQ.Client;

Option<string> connectionStringOption = new("--connection-string")
{
    Description = "RabbitMQ connection string",
    DefaultValueFactory = _ => Environment.GetEnvironmentVariable("ConnectionStrings__messaging") ?? "amqp://localhost:5672"
};

Option<string> filterOption = new("--filter")
{
    Description = "Run only the scenarios whose name has all of these space-separated words, for example \"publish confirms=on\"",
    DefaultValueFactory = _ => String.Empty
};

Option<int> runsOption = new("--runs")
{
    Description = "Measured runs per scenario",
    DefaultValueFactory = _ => 5
};

Option<int?> messagesOption = new("--messages")
{
    Description = "Messages per run. By default each scenario is sized from its warm-up so that a run takes about two seconds"
};

Option<double> addedRoundTripOption = new("--added-round-trip-ms")
{
    Description = "Round trip time to add between the measured message bus and the broker, in milliseconds",
    DefaultValueFactory = _ => 0
};

RootCommand rootCommand = new("Throughput benchmark for the Foundatio RabbitMQ message bus")
{
    connectionStringOption,
    filterOption,
    runsOption,
    messagesOption,
    addedRoundTripOption
};

rootCommand.SetAction(parseResult => RunAsync(
    parseResult.GetValue(connectionStringOption),
    parseResult.GetValue(filterOption),
    parseResult.GetValue(runsOption),
    parseResult.GetValue(messagesOption),
    parseResult.GetValue(addedRoundTripOption)));

return await rootCommand.Parse(args).InvokeAsync();

static async Task<int> RunAsync(string? connectionString, string? filter, int runs, int? messages, double addedRoundTripMs)
{
    ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
    ArgumentOutOfRangeException.ThrowIfLessThan(runs, 1);
    ArgumentOutOfRangeException.ThrowIfNegative(addedRoundTripMs);
    if (messages.HasValue)
        ArgumentOutOfRangeException.ThrowIfLessThan(messages.Value, 2, nameof(messages));

    if (!IsOptimized(typeof(RabbitMQMessageBus).Assembly) || !IsOptimized(typeof(BenchmarkMessage).Assembly))
    {
        Console.Error.WriteLine("Build with -c Release. Numbers from a build without optimizations cannot be compared.");
        return 1;
    }

    var brokerUri = new Uri(connectionString);
    var addedRoundTrip = TimeSpan.FromMilliseconds(addedRoundTripMs);

    await using BrokerAdmin admin = await BrokerAdmin.ConnectAsync(connectionString);
    await using LatencyProxy? proxy = addedRoundTrip > TimeSpan.Zero ? CreateProxy(brokerUri) : null;
    string measuredConnectionString = proxy is null
        ? connectionString
        : new UriBuilder(brokerUri) { Host = IPAddress.Loopback.ToString(), Port = proxy.Port }.Uri.AbsoluteUri;

    TimeSpan directRoundTrip = await BrokerAdmin.MeasureRoundTripAsync(connectionString);
    TimeSpan roundTrip = directRoundTrip;
    if (proxy is not null)
    {
        // Relaying takes time as well. Hold segments for that much less, so that the round trip grows by what was asked for.
        proxy.Delay = addedRoundTrip / 2;
        for (int correction = 0; correction < 2; correction++)
        {
            roundTrip = await BrokerAdmin.MeasureRoundTripAsync(measuredConnectionString);
            proxy.Delay -= (roundTrip - directRoundTrip - addedRoundTrip) / 2;
        }

        roundTrip = await BrokerAdmin.MeasureRoundTripAsync(measuredConnectionString);
    }

    WriteEnvironment(Console.Out, brokerUri, admin.ServerVersion, directRoundTrip, roundTrip, runs);

    var publishRunner = new ScenarioRunner(messages, filter ?? String.Empty);
    var consumeRunner = new ScenarioRunner(messages, filter ?? String.Empty);
    var publish = new PublishBenchmark(publishRunner, admin, measuredConnectionString);
    var consume = new ConsumeBenchmark(consumeRunner, admin, measuredConnectionString, connectionString);

    // Every scenario runs once per round, so that its runs are minutes apart. A slow minute on the machine
    // then widens the spread of every scenario a little instead of moving the result of a few.
    for (int round = 0; round < runs; round++)
    {
        await publish.RunAsync();
        await consume.RunAsync();
    }

    MarkdownReport.WriteTable(Console.Out, "Publish", PublishBenchmark.Columns, "Publish", publishRunner.Results);
    MarkdownReport.WriteTable(Console.Out, "Consume", ConsumeBenchmark.Columns, "Per message", consumeRunner.Results);

    return 0;
}

static bool IsOptimized(Assembly assembly)
{
    return assembly.GetCustomAttribute<DebuggableAttribute>() is not { IsJITOptimizerDisabled: true };
}

static LatencyProxy CreateProxy(Uri brokerUri)
{
    const int defaultAmqpPort = 5672;

    if (!brokerUri.Scheme.Equals("amqp", StringComparison.OrdinalIgnoreCase))
        throw new ArgumentException("A round trip can only be added to an amqp:// connection. The proxy cannot present the broker's TLS certificate.");

    return new LatencyProxy(brokerUri.Host, brokerUri.Port > 0 ? brokerUri.Port : defaultAmqpPort);
}

static void WriteEnvironment(TextWriter writer, Uri brokerUri, Version? brokerVersion, TimeSpan directRoundTrip, TimeSpan roundTrip, int runs)
{
    writer.WriteLine("## Environment");
    writer.WriteLine();
    writer.WriteLine(String.Create(CultureInfo.InvariantCulture, $"- Date: {DateTime.UtcNow:yyyy-MM-dd} (UTC)"));
    writer.WriteLine($"- Machine: {GetProcessorName()}, {Environment.ProcessorCount} logical cores, {RuntimeInformation.OSDescription}");
    writer.WriteLine($"- Runtime: {RuntimeInformation.FrameworkDescription}");
    writer.WriteLine($"- Foundatio.RabbitMQ: {GetVersion(typeof(RabbitMQMessageBus).Assembly)}");
    writer.WriteLine($"- RabbitMQ.Client: {GetVersion(typeof(IConnection).Assembly)}");
    writer.WriteLine($"- Broker: RabbitMQ {brokerVersion?.ToString() ?? "of unknown version"} at {brokerUri.Host}");
    writer.WriteLine($"- Round trip to the broker: {MarkdownReport.FormatDuration(roundTrip)} (median), of which {MarkdownReport.FormatDuration(roundTrip - directRoundTrip)} added");
    writer.WriteLine($"- Runs per scenario: {runs}, one per round, each after a warm-up");
    writer.WriteLine();
}

static string GetProcessorName()
{
    const string cpuInfoPath = "/proc/cpuinfo";
    string? name = File.Exists(cpuInfoPath)
        ? File.ReadLines(cpuInfoPath).FirstOrDefault(line => line.StartsWith("model name", StringComparison.Ordinal))?.Split(':', 2).Last().Trim()
        : Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER");

    return String.IsNullOrEmpty(name) ? RuntimeInformation.ProcessArchitecture.ToString() : name;
}

static string GetVersion(Assembly assembly)
{
    return assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? assembly.GetName().Version?.ToString()
        ?? "unknown";
}
